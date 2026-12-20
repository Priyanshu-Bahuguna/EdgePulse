#include "ipc/shm_ring_transport.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <new>
#include <poll.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>
#endif

namespace edgepulse::ipc {
namespace {

inline void cpu_pause() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
  _mm_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#endif
}

bool wait_on_wake_fd(int wake_fd, int timeout_ms) noexcept {
  if (wake_fd < 0) {
    if (timeout_ms > 0) {
      ::poll(nullptr, 0u, timeout_ms);
    }
    return false;
  }
  struct pollfd pfd {};
  pfd.fd = wake_fd;
  pfd.events = POLLIN;
  const int rc = ::poll(&pfd, 1u, timeout_ms);
  return rc > 0 && (pfd.revents & POLLIN) != 0;
}

}  // namespace

ShmRingTransport::~ShmRingTransport() {
  close();
}

bool ShmRingTransport::normalize_shm_name(const std::string& input,
                                          std::string& normalized,
                                          std::string& error_out) {
  if (input.empty()) {
    error_out = "SHM endpoint name must not be empty";
    return false;
  }
  normalized = (input[0] == '/') ? input : ("/" + input);
  if (normalized.size() < 2u || normalized.size() >= 250u) {
    error_out = "SHM endpoint name length is invalid";
    return false;
  }
  if (normalized.find('/', 1u) != std::string::npos) {
    error_out = "POSIX SHM name must not contain additional '/' characters";
    return false;
  }
  return true;
}

void ShmRingTransport::set_error(const std::string& context, int errnum) {
  last_error_ = context + ": " + std::strerror(errnum);
}

bool ShmRingTransport::is_client_process_dead() const noexcept {
  if (layout_ == nullptr || !is_server_) {
    return false;
  }
  const std::int32_t pid = layout_->header.client_pid.load(std::memory_order_acquire);
  if (pid <= 0 || pid == static_cast<std::int32_t>(::getpid())) {
    return false;
  }
  return ::kill(static_cast<pid_t>(pid), 0) != 0 && errno == ESRCH;
}

void ShmRingTransport::unmap_and_close_fd() noexcept {
  if (layout_ != nullptr) {
    ::munmap(layout_, sizeof(ShmLayout));
    layout_ = nullptr;
  }
  if (shm_fd_ >= 0) {
    ::close(shm_fd_);
    shm_fd_ = -1;
  }
}

bool ShmRingTransport::open_server(const std::string& endpoint) {
  close();
  stats_ = TransportStats{};
  last_error_.clear();

  if (!normalize_shm_name(endpoint, shm_name_, last_error_)) {
    return false;
  }

  if (::shm_unlink(shm_name_.c_str()) != 0 && errno != ENOENT) {
    set_error("shm_unlink stale segment failed", errno);
    return false;
  }

  const int fd = ::shm_open(
      shm_name_.c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600);
  if (fd < 0) {
    set_error("shm_open(server) failed", errno);
    return false;
  }

  if (::ftruncate(fd, static_cast<off_t>(sizeof(ShmLayout))) != 0) {
    set_error("ftruncate(shm) failed", errno);
    ::close(fd);
    ::shm_unlink(shm_name_.c_str());
    return false;
  }

  void* addr = ::mmap(nullptr, sizeof(ShmLayout), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (addr == MAP_FAILED) {
    set_error("mmap(server) failed", errno);
    ::close(fd);
    ::shm_unlink(shm_name_.c_str());
    return false;
  }

  layout_ = new (addr) ShmLayout();
  layout_->header.magic.store(kShmMagic, std::memory_order_relaxed);
  layout_->header.version = kShmVersion;
  layout_->header.slot_size = static_cast<std::uint32_t>(protocol::kPacketSize);
  layout_->header.capacity = static_cast<std::uint32_t>(kCapacity);
  layout_->header.client_connected.store(0u, std::memory_order_relaxed);
  layout_->header.client_pid.store(0, std::memory_order_relaxed);
  layout_->header.dropped_full.store(0u, std::memory_order_relaxed);
  layout_->producer.write_idx.store(0u, std::memory_order_relaxed);
  layout_->consumer.read_idx.store(0u, std::memory_order_relaxed);
  // Release ensures all header fields are visible before client attaches.
  layout_->header.server_ready.store(1u, std::memory_order_release);

  shm_fd_ = fd;
  is_server_ = true;
  created_ = true;
  cached_read_idx_ = 0u;
  cached_write_idx_ = 0u;
  return true;
}

bool ShmRingTransport::open_client(const std::string& endpoint) {
  close();
  stats_ = TransportStats{};
  last_error_.clear();

  if (!normalize_shm_name(endpoint, shm_name_, last_error_)) {
    return false;
  }

  const int fd = ::shm_open(shm_name_.c_str(), O_RDWR | O_CLOEXEC, 0600);
  if (fd < 0) {
    set_error("shm_open(client) failed", errno);
    return false;
  }

  struct stat st {};
  if (::fstat(fd, &st) != 0 || static_cast<std::size_t>(st.st_size) < sizeof(ShmLayout)) {
    last_error_ = "SHM segment size mismatch";
    ::close(fd);
    return false;
  }

  void* addr = ::mmap(nullptr, sizeof(ShmLayout), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (addr == MAP_FAILED) {
    set_error("mmap(client) failed", errno);
    ::close(fd);
    return false;
  }

  auto* layout = static_cast<ShmLayout*>(addr);
  if (layout->header.server_ready.load(std::memory_order_acquire) != 1u ||
      layout->header.magic.load(std::memory_order_relaxed) != kShmMagic ||
      layout->header.version != kShmVersion ||
      layout->header.slot_size != protocol::kPacketSize ||
      layout->header.capacity != kCapacity) {
    last_error_ = "SHM segment header validation failed";
    ::munmap(addr, sizeof(ShmLayout));
    ::close(fd);
    return false;
  }

  // Enforce strict single-producer attachment via CAS (0 -> 1).
  std::uint32_t expected = 0u;
  if (!layout->header.client_connected.compare_exchange_strong(
          expected, 1u, std::memory_order_acq_rel, std::memory_order_relaxed)) {
    last_error_ = "SHM segment already has an active or un-reaped client";
    ::munmap(addr, sizeof(ShmLayout));
    ::close(fd);
    return false;
  }

  layout->header.client_pid.store(static_cast<std::int32_t>(::getpid()),
                                  std::memory_order_release);
  shm_fd_ = fd;
  layout_ = layout;
  is_server_ = false;
  created_ = false;
  cached_read_idx_ = layout_->consumer.read_idx.load(std::memory_order_acquire);
  cached_write_idx_ = layout_->producer.write_idx.load(std::memory_order_relaxed);
  tx_stage_len_ = 0u;
  return true;
}

PollStatus ShmRingTransport::accept_client(int timeout_ms, int wake_fd) {
  if (!is_server_ || layout_ == nullptr) {
    last_error_ = "accept_client called before open_server";
    return PollStatus::kError;
  }

  const std::uint64_t start_ns = protocol::monotonic_now_ns();
  while (true) {
    const std::uint32_t state =
        layout_->header.client_connected.load(std::memory_order_acquire);
    const std::uint64_t write =
        layout_->producer.write_idx.load(std::memory_order_acquire);
    const std::uint64_t read =
        layout_->consumer.read_idx.load(std::memory_order_relaxed);
    // Accept both active (1) and fast-completed (2) sessions, or any unread
    // data, so a short-lived SHM client that finishes before accept wakes is
    // still drained cleanly instead of hanging accept_client().
    if (state == 1u || state == 2u || write != read) {
      cached_write_idx_ = write;
      return PollStatus::kReady;
    }
    if (timeout_ms == 0) {
      return PollStatus::kTimeout;
    }
    int step_ms = 2;
    if (timeout_ms > 0) {
      const std::uint64_t elapsed_ms =
          (protocol::monotonic_now_ns() - start_ns) / 1000000ULL;
      if (elapsed_ms >= static_cast<std::uint64_t>(timeout_ms)) {
        return PollStatus::kTimeout;
      }
      const std::uint64_t rem = static_cast<std::uint64_t>(timeout_ms) - elapsed_ms;
      step_ms = rem < 2ULL ? static_cast<int>(rem) : 2;
    }
    if (wait_on_wake_fd(wake_fd, step_ms)) {
      return PollStatus::kWakeup;
    }
  }
}

void ShmRingTransport::close_client() {
  if (layout_ == nullptr) {
    return;
  }
  if (is_server_) {
    // Only reset indices once server has exited the client session and drained.
    layout_->header.client_pid.store(0, std::memory_order_release);
    layout_->producer.write_idx.store(0u, std::memory_order_relaxed);
    layout_->consumer.read_idx.store(0u, std::memory_order_relaxed);
    cached_read_idx_ = 0u;
    cached_write_idx_ = 0u;
    layout_->header.client_connected.store(0u, std::memory_order_release);
  } else {
    if (!abrupt_close_) {
      layout_->header.client_connected.store(2u, std::memory_order_release);
    } else {
      // Simulate abrupt disconnect: mark closed immediately without waiting.
      layout_->header.client_connected.store(2u, std::memory_order_release);
    }
    unmap_and_close_fd();
    tx_stage_len_ = 0u;
  }
}

PollStatus ShmRingTransport::poll_readable(int timeout_ms, int wake_fd) {
  if (layout_ == nullptr) {
    return PollStatus::kDisconnected;
  }

  const std::uint64_t start_ns = protocol::monotonic_now_ns();
  const std::uint64_t read = layout_->consumer.read_idx.load(std::memory_order_relaxed);

  // Fast check without pausing or entering poll().
  std::uint64_t write = cached_write_idx_;
  if (write == read) {
    write = layout_->producer.write_idx.load(std::memory_order_acquire);
    cached_write_idx_ = write;
  }
  if (write != read) {
    return PollStatus::kReady;
  }

  // Brief busy-spin (~25 us) keeps hot-path tail latency in the sub-microsecond range.
  for (int i = 0; i < 256; ++i) {
    cpu_pause();
    write = layout_->producer.write_idx.load(std::memory_order_acquire);
    if (write != read) {
      cached_write_idx_ = write;
      return PollStatus::kReady;
    }
  }

  while (true) {
    const std::uint32_t state =
        layout_->header.client_connected.load(std::memory_order_acquire);
    write = layout_->producer.write_idx.load(std::memory_order_acquire);
    if (write != read) {
      cached_write_idx_ = write;
      return PollStatus::kReady;
    }
    if (state == 2u || state == 0u || is_client_process_dead()) {
      return PollStatus::kDisconnected;
    }
    if (timeout_ms == 0) {
      return PollStatus::kTimeout;
    }
    int step_ms = 1;
    if (timeout_ms > 0) {
      const std::uint64_t elapsed_ms =
          (protocol::monotonic_now_ns() - start_ns) / 1000000ULL;
      if (elapsed_ms >= static_cast<std::uint64_t>(timeout_ms)) {
        return PollStatus::kTimeout;
      }
      step_ms = 1;
    }
    if (wait_on_wake_fd(wake_fd, step_ms)) {
      return PollStatus::kWakeup;
    }
  }
}

bool ShmRingTransport::send_raw(const protocol::PacketBytes& frame) {
  if (layout_ == nullptr || is_server_) {
    last_error_ = "send_raw called on invalid SHM client handle";
    return false;
  }

  const std::uint64_t write = layout_->producer.write_idx.load(std::memory_order_relaxed);
  int spins = 0;
  constexpr int kMaxPauseSpins = 2000;
  const std::uint64_t start_ns = drop_when_full_ ? 0ULL : protocol::monotonic_now_ns();

  while (write - cached_read_idx_ == kCapacity) {
    cached_read_idx_ = layout_->consumer.read_idx.load(std::memory_order_acquire);
    if (write - cached_read_idx_ < kCapacity) {
      break;
    }
    if (layout_->header.server_ready.load(std::memory_order_acquire) != 1u) {
      last_error_ = "SHM server closed";
      return false;
    }
    if (drop_when_full_) {
      ++stats_.send_drops;
      const std::uint64_t prev =
          layout_->header.dropped_full.load(std::memory_order_relaxed);
      layout_->header.dropped_full.store(prev + 1u, std::memory_order_relaxed);
      return false;
    }
    if (spins < kMaxPauseSpins) {
      cpu_pause();
      ++spins;
    } else {
      const std::uint64_t elapsed_ms =
          (protocol::monotonic_now_ns() - start_ns) / 1000000ULL;
      if (elapsed_ms >= 2000ULL) {
        ++stats_.send_drops;
        const std::uint64_t prev =
            layout_->header.dropped_full.load(std::memory_order_relaxed);
        layout_->header.dropped_full.store(prev + 1u, std::memory_order_relaxed);
        return false;
      }
      ::poll(nullptr, 0u, 1);
    }
  }

  layout_->slots[static_cast<std::size_t>(write & kMask)] = frame;
  layout_->producer.write_idx.store(write + 1u, std::memory_order_release);
  ++stats_.frames_sent;
  stats_.bytes_sent += protocol::kPacketSize;
  return true;
}

ssize_t ShmRingTransport::send_bytes_raw(const std::uint8_t* data, std::size_t len) {
  if (layout_ == nullptr || is_server_) {
    last_error_ = "send_bytes_raw called on invalid SHM client handle";
    return -1;
  }

  std::size_t offset = 0u;
  while (offset < len) {
    if (tx_stage_len_ == 0u && (len - offset) >= protocol::kPacketSize) {
      protocol::PacketBytes frame{};
      std::memcpy(frame.data(), data + offset, protocol::kPacketSize);
      if (!send_raw(frame)) {
        return offset > 0u ? static_cast<ssize_t>(offset) : -1;
      }
      offset += protocol::kPacketSize;
      continue;
    }

    const std::size_t needed = protocol::kPacketSize - tx_stage_len_;
    const std::size_t chunk = (len - offset) < needed ? (len - offset) : needed;
    std::memcpy(tx_stage_.data() + tx_stage_len_, data + offset, chunk);
    tx_stage_len_ += chunk;
    offset += chunk;

    if (tx_stage_len_ == protocol::kPacketSize) {
      if (!send_raw(tx_stage_)) {
        tx_stage_len_ = 0u;
        return -1;
      }
      tx_stage_len_ = 0u;
    }
  }

  return static_cast<ssize_t>(offset);
}

PollStatus ShmRingTransport::try_recv_packet(protocol::TelemetryPacket& out) {
  if (layout_ == nullptr || !is_server_) {
    return PollStatus::kDisconnected;
  }

  while (true) {
    const std::uint64_t read = layout_->consumer.read_idx.load(std::memory_order_relaxed);
    if (cached_write_idx_ == read) {
      cached_write_idx_ = layout_->producer.write_idx.load(std::memory_order_acquire);
      if (cached_write_idx_ == read) {
        const std::uint32_t state =
            layout_->header.client_connected.load(std::memory_order_acquire);
        if (state == 2u || state == 0u || is_client_process_dead()) {
          return PollStatus::kDisconnected;
        }
        return PollStatus::kTimeout;
      }
    }

    const protocol::PacketBytes frame =
        layout_->slots[static_cast<std::size_t>(read & kMask)];
    layout_->consumer.read_idx.store(read + 1u, std::memory_order_release);
    stats_.bytes_received += protocol::kPacketSize;

    const protocol::DecodeStatus status = protocol::deserialize_packet(frame, out);
    if (status == protocol::DecodeStatus::kOk) {
      ++stats_.frames_received;
      return PollStatus::kReady;
    }
    if (status == protocol::DecodeStatus::kBadMagic) {
      stats_.bad_magic_bytes += protocol::kPacketSize;
    } else {
      ++stats_.bad_crc_frames;
    }
  }
}

void ShmRingTransport::close() {
  if (layout_ != nullptr) {
    if (is_server_) {
      layout_->header.server_ready.store(0u, std::memory_order_release);
    } else {
      layout_->header.client_connected.store(2u, std::memory_order_release);
    }
  }
  unmap_and_close_fd();
  if (is_server_ && created_ && !shm_name_.empty()) {
    ::shm_unlink(shm_name_.c_str());
  }
  is_server_ = false;
  created_ = false;
  tx_stage_len_ = 0u;
  shm_name_.clear();
}

}  // namespace edgepulse::ipc
