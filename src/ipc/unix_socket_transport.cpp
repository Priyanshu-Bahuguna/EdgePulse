#include "ipc/unix_socket_transport.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

namespace edgepulse::ipc {
namespace {

bool build_sockaddr(const std::string& endpoint,
                    struct sockaddr_un& addr,
                    std::string& error_out) {
  if (endpoint.empty()) {
    error_out = "UNIX socket endpoint path must not be empty";
    return false;
  }
  if (endpoint.size() >= sizeof(addr.sun_path)) {
    error_out = "UNIX socket endpoint path exceeds sun_path limit";
    return false;
  }
  std::memset(&addr, 0, sizeof(addr));
  addr.sun_family = AF_UNIX;
  std::memcpy(addr.sun_path, endpoint.c_str(), endpoint.size() + 1u);
  return true;
}

bool set_nonblocking(int fd) noexcept {
  const int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags < 0) {
    return false;
  }
  return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

}  // namespace

UnixSocketTransport::~UnixSocketTransport() {
  close();
}

void UnixSocketTransport::set_error(const std::string& context, int errnum) {
  last_error_ = context + ": " + std::strerror(errnum);
}

void UnixSocketTransport::close_fd(int& fd) noexcept {
  if (fd >= 0) {
    ::close(fd);
    fd = -1;
  }
}

void UnixSocketTransport::compact_rx_buffer() noexcept {
  const std::size_t avail = rx_tail_ - rx_head_;
  if (avail == 0u) {
    rx_head_ = 0u;
    rx_tail_ = 0u;
    return;
  }
  if (rx_head_ > 0u) {
    std::memmove(rx_buf_.data(), rx_buf_.data() + rx_head_, avail);
    rx_head_ = 0u;
    rx_tail_ = avail;
  }
}

bool UnixSocketTransport::open_server(const std::string& endpoint) {
  close();
  stats_ = TransportStats{};
  last_error_.clear();

  struct sockaddr_un addr {};
  if (!build_sockaddr(endpoint, addr, last_error_)) {
    return false;
  }

  // Remove any stale socket file from a prior crashed daemon.
  if (::unlink(endpoint.c_str()) != 0 && errno != ENOENT) {
    set_error("unlink stale socket failed", errno);
    return false;
  }

  const int fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    set_error("socket(AF_UNIX) failed", errno);
    return false;
  }

  if (::bind(fd, reinterpret_cast<const struct sockaddr*>(&addr), sizeof(addr)) != 0) {
    set_error("bind(AF_UNIX) failed", errno);
    ::close(fd);
    return false;
  }

  if (::listen(fd, 4) != 0) {
    set_error("listen(AF_UNIX) failed", errno);
    ::close(fd);
    ::unlink(endpoint.c_str());
    return false;
  }

  listen_fd_ = fd;
  is_server_ = true;
  bound_ = true;
  endpoint_ = endpoint;
  return true;
}

bool UnixSocketTransport::open_client(const std::string& endpoint) {
  close();
  stats_ = TransportStats{};
  last_error_.clear();

  struct sockaddr_un addr {};
  if (!build_sockaddr(endpoint, addr, last_error_)) {
    return false;
  }

  const int fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    set_error("socket(AF_UNIX) failed", errno);
    return false;
  }

  while (::connect(fd, reinterpret_cast<const struct sockaddr*>(&addr), sizeof(addr)) != 0) {
    if (errno == EINTR) {
      continue;
    }
    set_error("connect(AF_UNIX) failed", errno);
    ::close(fd);
    return false;
  }

  if (!set_nonblocking(fd)) {
    set_error("fcntl(O_NONBLOCK) failed", errno);
    ::close(fd);
    return false;
  }

  data_fd_ = fd;
  is_server_ = false;
  peer_eof_ = false;
  endpoint_ = endpoint;
  return true;
}

PollStatus UnixSocketTransport::accept_client(int timeout_ms, int wake_fd) {
  if (!is_server_ || listen_fd_ < 0) {
    last_error_ = "accept_client called before open_server";
    return PollStatus::kError;
  }

  struct pollfd pfds[2]{};
  nfds_t nfds = 1u;
  pfds[0].fd = listen_fd_;
  pfds[0].events = POLLIN;
  if (wake_fd >= 0) {
    pfds[1].fd = wake_fd;
    pfds[1].events = POLLIN;
    nfds = 2u;
  }

  const int rc = ::poll(pfds, nfds, timeout_ms);
  if (rc < 0) {
    if (errno == EINTR) {
      return PollStatus::kTimeout;
    }
    set_error("poll(accept) failed", errno);
    return PollStatus::kError;
  }
  if (rc == 0) {
    return PollStatus::kTimeout;
  }
  if (nfds == 2u && (pfds[1].revents & POLLIN) != 0) {
    return PollStatus::kWakeup;
  }
  if ((pfds[0].revents & (POLLERR | POLLNVAL)) != 0) {
    last_error_ = "listen socket error in poll";
    return PollStatus::kError;
  }
  if ((pfds[0].revents & POLLIN) == 0) {
    return PollStatus::kTimeout;
  }

  const int client_fd =
      ::accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
  if (client_fd < 0) {
    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
      return PollStatus::kTimeout;
    }
    set_error("accept4(AF_UNIX) failed", errno);
    return PollStatus::kError;
  }

  close_client();
  data_fd_ = client_fd;
  peer_eof_ = false;
  return PollStatus::kReady;
}

void UnixSocketTransport::close_client() {
  if (data_fd_ >= 0 && abrupt_close_ && !is_server_) {
    struct linger lg {};
    lg.l_onoff = 1;
    lg.l_linger = 0;
    ::setsockopt(data_fd_, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
  }
  close_fd(data_fd_);
  rx_head_ = 0u;
  rx_tail_ = 0u;
  peer_eof_ = false;
}

PollStatus UnixSocketTransport::poll_readable(int timeout_ms, int wake_fd) {
  if (data_fd_ < 0) {
    return PollStatus::kDisconnected;
  }

  // Serve already-buffered complete frames without entering poll().
  if ((rx_tail_ - rx_head_) >= protocol::kPacketSize) {
    return PollStatus::kReady;
  }

  // If peer already closed, force one more try_recv_packet drain before returning.
  if (peer_eof_) {
    return PollStatus::kDisconnected;
  }

  struct pollfd pfds[2]{};
  nfds_t nfds = 1u;
  pfds[0].fd = data_fd_;
  pfds[0].events = POLLIN;
  if (wake_fd >= 0) {
    pfds[1].fd = wake_fd;
    pfds[1].events = POLLIN;
    nfds = 2u;
  }

  const int rc = ::poll(pfds, nfds, timeout_ms);
  if (rc < 0) {
    if (errno == EINTR) {
      return PollStatus::kTimeout;
    }
    set_error("poll(read) failed", errno);
    return PollStatus::kError;
  }
  if (rc == 0) {
    return PollStatus::kTimeout;
  }
  if (nfds == 2u && (pfds[1].revents & POLLIN) != 0) {
    return PollStatus::kWakeup;
  }
  // Check POLLIN before POLLHUP so final packets sent just before close are drained.
  if ((pfds[0].revents & POLLIN) != 0) {
    return PollStatus::kReady;
  }
  if ((pfds[0].revents & (POLLHUP | POLLERR | POLLRDHUP)) != 0) {
    return PollStatus::kReady;
  }
  return PollStatus::kTimeout;
}

bool UnixSocketTransport::send_raw(const protocol::PacketBytes& frame) {
  const ssize_t written = send_bytes_raw(frame.data(), frame.size());
  if (written == static_cast<ssize_t>(frame.size())) {
    ++stats_.frames_sent;
    return true;
  }
  return false;
}

ssize_t UnixSocketTransport::send_bytes_raw(const std::uint8_t* data, std::size_t len) {
  if (data_fd_ < 0) {
    last_error_ = "send called on disconnected socket";
    return -1;
  }
  if (len == 0u) {
    return 0;
  }

  std::size_t total_sent = 0u;
  int eagain_waits = 0;
  constexpr int kMaxEagainWaits = 40;  // 40 * 50ms = 2s max stall safeguard

  while (total_sent < len) {
    const ssize_t n = ::send(
        data_fd_, data + total_sent, len - total_sent, MSG_NOSIGNAL);
    if (n > 0) {
      total_sent += static_cast<std::size_t>(n);
      stats_.bytes_sent += static_cast<std::uint64_t>(n);
      eagain_waits = 0;
      continue;
    }
    if (n == 0) {
      break;
    }
    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      if (eagain_waits >= kMaxEagainWaits) {
        if (total_sent == 0u) {
          ++stats_.send_drops;
          return 0;
        }
        set_error("send stalled mid-frame", ETIMEDOUT);
        return -1;
      }
      struct pollfd pfd {};
      pfd.fd = data_fd_;
      pfd.events = POLLOUT;
      const int prc = ::poll(&pfd, 1u, 50);
      if (prc < 0 && errno != EINTR) {
        set_error("poll(POLLOUT) failed", errno);
        return -1;
      }
      if (prc > 0 && (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
        set_error("peer disconnected during send", EPIPE);
        return -1;
      }
      ++eagain_waits;
      continue;
    }
    set_error("send(AF_UNIX) failed", errno);
    return -1;
  }

  return static_cast<ssize_t>(total_sent);
}

PollStatus UnixSocketTransport::decode_buffered_packet(
    protocol::TelemetryPacket& out) noexcept {
  while ((rx_tail_ - rx_head_) >= protocol::kPacketSize) {
    const std::uint8_t* ptr = rx_buf_.data() + rx_head_;
    if (!protocol::has_valid_magic(ptr)) {
      ++rx_head_;
      ++stats_.bad_magic_bytes;
      continue;
    }

    protocol::PacketBytes wire{};
    std::memcpy(wire.data(), ptr, protocol::kPacketSize);
    const protocol::DecodeStatus status = protocol::deserialize_packet(wire, out);
    if (status == protocol::DecodeStatus::kOk) {
      rx_head_ += protocol::kPacketSize;
      if (rx_head_ == rx_tail_) {
        rx_head_ = 0u;
        rx_tail_ = 0u;
      }
      ++stats_.frames_received;
      return PollStatus::kReady;
    }

    // CRC mismatch: count once. If the next frame boundary starts with valid
    // magic, skip the entire corrupted frame cleanly; otherwise advance by 1
    // byte to resynchronize against false magic occurrences inside noise.
    ++stats_.bad_crc_frames;
    const std::size_t avail = rx_tail_ - rx_head_;
    if (avail >= protocol::kPacketSize + 4u &&
        protocol::has_valid_magic(ptr + protocol::kPacketSize)) {
      rx_head_ += protocol::kPacketSize;
    } else {
      ++rx_head_;
    }
  }

  // Keep up to 3 trailing bytes in case a valid magic prefix spans reads.
  return PollStatus::kTimeout;
}

PollStatus UnixSocketTransport::try_recv_packet(protocol::TelemetryPacket& out) {
  if (data_fd_ < 0) {
    return PollStatus::kDisconnected;
  }

  // Try decoding buffered frames before issuing another recv() syscall.
  if (decode_buffered_packet(out) == PollStatus::kReady) {
    return PollStatus::kReady;
  }

  if (peer_eof_) {
    return PollStatus::kDisconnected;
  }

  // Compact unread tail bytes to free contiguous space for recv().
  if (rx_buf_.size() - rx_tail_ < protocol::kPacketSize || rx_head_ == rx_tail_) {
    compact_rx_buffer();
  }

  while (rx_tail_ < rx_buf_.size()) {
    const std::size_t space = rx_buf_.size() - rx_tail_;
    const ssize_t n = ::recv(data_fd_, rx_buf_.data() + rx_tail_, space, MSG_DONTWAIT);
    if (n > 0) {
      const auto bytes = static_cast<std::size_t>(n);
      rx_tail_ += bytes;
      stats_.bytes_received += static_cast<std::uint64_t>(bytes);
      if (bytes < protocol::kPacketSize) {
        ++stats_.short_reads;
      }
      if (decode_buffered_packet(out) == PollStatus::kReady) {
        return PollStatus::kReady;
      }
      if (rx_buf_.size() - rx_tail_ < protocol::kPacketSize) {
        compact_rx_buffer();
      }
      // Continue pulling while kernel buffer has immediately readable bytes
      // so we recover promptly from bad-magic streams or short reads.
      continue;
    }

    if (n == 0) {
      peer_eof_ = true;
      return decode_buffered_packet(out) == PollStatus::kReady
                 ? PollStatus::kReady
                 : PollStatus::kDisconnected;
    }

    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      return PollStatus::kTimeout;
    }
    if (errno == ECONNRESET) {
      peer_eof_ = true;
      return decode_buffered_packet(out) == PollStatus::kReady
                 ? PollStatus::kReady
                 : PollStatus::kDisconnected;
    }
    set_error("recv(AF_UNIX) failed", errno);
    return PollStatus::kError;
  }

  return decode_buffered_packet(out);
}

void UnixSocketTransport::close() {
  close_client();
  close_fd(listen_fd_);
  if (is_server_ && bound_ && !endpoint_.empty()) {
    ::unlink(endpoint_.c_str());
  }
  bound_ = false;
  is_server_ = false;
  endpoint_.clear();
}

}  // namespace edgepulse::ipc
