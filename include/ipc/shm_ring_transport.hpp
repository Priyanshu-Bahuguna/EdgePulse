#ifndef EDGEPULSE_IPC_SHM_RING_TRANSPORT_HPP_
#define EDGEPULSE_IPC_SHM_RING_TRANSPORT_HPP_

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>

#include "ipc/ipc_transport.hpp"

namespace edgepulse::ipc {

// Phase 2 zero-copy IPC transport backed by POSIX shared memory
// (shm_open + ftruncate + mmap(MAP_SHARED)). Embeds a cache-line-padded SPSC
// ring directly in the shared mapping so steady-state send/receive execute in
// user space with zero kernel data copies and zero syscalls.
class ShmRingTransport final : public IpcTransport {
 public:
  static constexpr std::size_t kCacheLineSize = 64u;
  static constexpr std::size_t kCapacity = 16384u;  // 16384 * 32B = 512 KiB
  static constexpr std::size_t kMask = kCapacity - 1u;
  static constexpr std::uint32_t kShmMagic = 0x45505348u;  // "EPSH"
  static constexpr std::uint32_t kShmVersion = 1u;

  static_assert((kCapacity & (kCapacity - 1u)) == 0u,
                "SHM ring capacity must be a power of two");
  static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
                "Cross-process atomics must be lock-free");

  explicit ShmRingTransport(bool drop_when_full = false) noexcept
      : drop_when_full_(drop_when_full) {}
  ~ShmRingTransport() override;

  ShmRingTransport(const ShmRingTransport&) = delete;
  ShmRingTransport& operator=(const ShmRingTransport&) = delete;
  ShmRingTransport(ShmRingTransport&&) = delete;
  ShmRingTransport& operator=(ShmRingTransport&&) = delete;

  bool open_server(const std::string& endpoint) override;
  bool open_client(const std::string& endpoint) override;
  PollStatus accept_client(int timeout_ms, int wake_fd = -1) override;
  void close_client() override;
  PollStatus poll_readable(int timeout_ms, int wake_fd = -1) override;
  bool send_raw(const protocol::PacketBytes& frame) override;
  ssize_t send_bytes_raw(const std::uint8_t* data, std::size_t len) override;
  PollStatus try_recv_packet(protocol::TelemetryPacket& out) override;
  void close() override;

  void set_abrupt_close(bool enabled) noexcept { abrupt_close_ = enabled; }

  const TransportStats& stats() const noexcept override { return stats_; }
  std::string last_error() const override { return last_error_; }
  const char* name() const noexcept override { return "shm"; }

 private:
  struct alignas(kCacheLineSize) ShmHeader {
    std::atomic<std::uint32_t> magic{0u};
    std::uint32_t version{0u};
    std::uint32_t slot_size{0u};
    std::uint32_t capacity{0u};
    std::atomic<std::uint32_t> server_ready{0u};
    std::atomic<std::uint32_t> client_connected{0u};  // 0=idle, 1=active, 2=closed
    std::atomic<std::int32_t> client_pid{0};
    std::uint32_t reserved{0u};
    std::atomic<std::uint64_t> dropped_full{0u};
  };

  struct alignas(kCacheLineSize) ProducerLine {
    std::atomic<std::uint64_t> write_idx{0u};
  };

  struct alignas(kCacheLineSize) ConsumerLine {
    std::atomic<std::uint64_t> read_idx{0u};
  };

  struct alignas(kCacheLineSize) ShmLayout {
    ShmHeader header{};
    ProducerLine producer{};
    ConsumerLine consumer{};
    alignas(kCacheLineSize) std::array<protocol::PacketBytes, kCapacity> slots{};
  };

  static_assert(sizeof(ShmHeader) == kCacheLineSize,
                "ShmHeader must fit inside one 64-byte cache line");
  static_assert(sizeof(ProducerLine) == kCacheLineSize,
                "ProducerLine must occupy one 64-byte cache line");
  static_assert(sizeof(ConsumerLine) == kCacheLineSize,
                "ConsumerLine must occupy one 64-byte cache line");

  static bool normalize_shm_name(const std::string& input,
                                 std::string& normalized,
                                 std::string& error_out);
  void set_error(const std::string& context, int errnum);
  bool is_client_process_dead() const noexcept;
  void unmap_and_close_fd() noexcept;

  int shm_fd_{-1};
  ShmLayout* layout_{nullptr};
  bool is_server_{false};
  bool created_{false};
  bool drop_when_full_{false};
  bool abrupt_close_{false};
  std::uint64_t cached_read_idx_{0u};
  std::uint64_t cached_write_idx_{0u};
  std::string shm_name_{};
  std::string last_error_{};
  TransportStats stats_{};

  // Small staging buffer so arbitrary send_bytes_raw() calls align to 32-byte slots.
  protocol::PacketBytes tx_stage_{};
  std::size_t tx_stage_len_{0u};
};

}  // namespace edgepulse::ipc

#endif  // EDGEPULSE_IPC_SHM_RING_TRANSPORT_HPP_
