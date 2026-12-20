#ifndef EDGEPULSE_IPC_IPC_TRANSPORT_HPP_
#define EDGEPULSE_IPC_IPC_TRANSPORT_HPP_

#include <cstddef>
#include <cstdint>
#include <string>
#include <sys/types.h>

#include "protocol/telemetry_packet.hpp"

namespace edgepulse::ipc {

enum class PollStatus : std::uint8_t {
  kReady = 0,
  kTimeout = 1,
  kDisconnected = 2,
  kWakeup = 3,
  kError = 4,
};

struct TransportStats {
  std::uint64_t frames_sent{0u};
  std::uint64_t frames_received{0u};
  std::uint64_t bytes_sent{0u};
  std::uint64_t bytes_received{0u};
  std::uint64_t bad_magic_bytes{0u};
  std::uint64_t bad_crc_frames{0u};
  std::uint64_t send_drops{0u};
  std::uint64_t short_reads{0u};
};

// Abstract IPC boundary enabling interchangeable kernel-copy (AF_UNIX) and
// zero-copy (POSIX shm_open + mmap) transports behind one daemon/simulator API.
class IpcTransport {
 public:
  virtual ~IpcTransport() = default;

  // Create and bind the server endpoint (used by edge_daemon).
  virtual bool open_server(const std::string& endpoint) = 0;

  // Connect to an existing server endpoint (used by sensor_sim).
  virtual bool open_client(const std::string& endpoint) = 0;

  // Wait for a client connection up to timeout_ms (-1 = infinite, 0 = poll once).
  // Optional wake_fd (e.g., eventfd) interrupts the wait immediately on shutdown.
  virtual PollStatus accept_client(int timeout_ms, int wake_fd = -1) = 0;

  // Close the active client session while keeping the server endpoint open.
  virtual void close_client() = 0;

  // Wait until packets may be readable, peer disconnects, timeout expires, or
  // wake_fd becomes readable.
  virtual PollStatus poll_readable(int timeout_ms, int wake_fd = -1) = 0;

  // Transmit a pre-serialized 32-byte frame (supports fault-injected payloads).
  virtual bool send_raw(const protocol::PacketBytes& frame) = 0;

  // Serialize a TelemetryPacket with valid magic + CRC32 and transmit it.
  bool send_packet(const protocol::TelemetryPacket& packet) {
    protocol::PacketBytes wire{};
    protocol::serialize_packet(packet, wire);
    return send_raw(wire);
  }

  // Transmit arbitrary raw bytes (for partial-read and bad-magic tests/faults).
  // Returns number of bytes written, or -1 on fatal/disconnect error.
  virtual ssize_t send_bytes_raw(const std::uint8_t* data, std::size_t len) = 0;

  // Non-blocking receive of one validated TelemetryPacket. Handles partial reads,
  // bad-magic resynchronization, and CRC32 rejection with zero heap allocations.
  // Returns kReady, kTimeout (would block), kDisconnected (EOF after drain), or kError.
  virtual PollStatus try_recv_packet(protocol::TelemetryPacket& out) = 0;

  // Tear down client and server endpoints and release OS resources.
  virtual void close() = 0;

  virtual const TransportStats& stats() const noexcept = 0;
  virtual std::string last_error() const = 0;
  virtual const char* name() const noexcept = 0;
};

}  // namespace edgepulse::ipc

#endif  // EDGEPULSE_IPC_IPC_TRANSPORT_HPP_
