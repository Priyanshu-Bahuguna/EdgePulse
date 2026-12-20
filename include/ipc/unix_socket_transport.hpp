#ifndef EDGEPULSE_IPC_UNIX_SOCKET_TRANSPORT_HPP_
#define EDGEPULSE_IPC_UNIX_SOCKET_TRANSPORT_HPP_

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

#include "ipc/ipc_transport.hpp"

namespace edgepulse::ipc {

// Non-blocking AF_UNIX SOCK_STREAM transport with explicit 32-byte framing,
// partial-read buffering, byte-by-byte magic resynchronization, CRC32 validation,
// and MSG_NOSIGNAL writes. Zero heap allocations on send/receive hot paths.
class UnixSocketTransport final : public IpcTransport {
 public:
  static constexpr std::size_t kRxBufferCapacity = 4096u;

  UnixSocketTransport() = default;
  ~UnixSocketTransport() override;

  UnixSocketTransport(const UnixSocketTransport&) = delete;
  UnixSocketTransport& operator=(const UnixSocketTransport&) = delete;
  UnixSocketTransport(UnixSocketTransport&&) = delete;
  UnixSocketTransport& operator=(UnixSocketTransport&&) = delete;

  bool open_server(const std::string& endpoint) override;
  bool open_client(const std::string& endpoint) override;
  PollStatus accept_client(int timeout_ms, int wake_fd = -1) override;
  void close_client() override;
  PollStatus poll_readable(int timeout_ms, int wake_fd = -1) override;
  bool send_raw(const protocol::PacketBytes& frame) override;
  ssize_t send_bytes_raw(const std::uint8_t* data, std::size_t len) override;
  PollStatus try_recv_packet(protocol::TelemetryPacket& out) override;
  void close() override;

  // Sets SO_LINGER with timeout 0 on client close to simulate abrupt TCP/socket
  // reset (useful for fault-injection testing in sensor_sim).
  void set_abrupt_close(bool enabled) noexcept { abrupt_close_ = enabled; }

  const TransportStats& stats() const noexcept override { return stats_; }
  std::string last_error() const override { return last_error_; }
  const char* name() const noexcept override { return "unix"; }

 private:
  void set_error(const std::string& context, int errnum);
  void compact_rx_buffer() noexcept;
  PollStatus decode_buffered_packet(protocol::TelemetryPacket& out) noexcept;
  void close_fd(int& fd) noexcept;

  int listen_fd_{-1};
  int data_fd_{-1};
  bool is_server_{false};
  bool bound_{false};
  bool peer_eof_{false};
  bool abrupt_close_{false};
  std::string endpoint_{};
  std::string last_error_{};
  TransportStats stats_{};

  std::array<std::uint8_t, kRxBufferCapacity> rx_buf_{};
  std::size_t rx_head_{0u};
  std::size_t rx_tail_{0u};
};

}  // namespace edgepulse::ipc

#endif  // EDGEPULSE_IPC_UNIX_SOCKET_TRANSPORT_HPP_
