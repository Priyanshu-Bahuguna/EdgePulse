#ifndef EDGEPULSE_CORE_LOCK_FREE_RING_BUFFER_HPP_
#define EDGEPULSE_CORE_LOCK_FREE_RING_BUFFER_HPP_

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace edgepulse::core {

// Lock-free Single-Producer Single-Consumer (SPSC) bounded ring buffer.
//
// Invariants:
//   - Exactly one thread may call try_push() (Producer).
//   - Exactly one thread may call try_pop() (Consumer).
//   - Capacity is a compile-time power of two (>= 2), enabling bitmask indexing
//     (idx & (Capacity - 1)) with zero modulo division on the hot path.
//   - Monotonic uint64_t indices eliminate empty-vs-full ambiguity without
//     wasting a slot. Unsigned subtraction (write - read) remains exact across
//     2^64 wrap-around as long as occupancy <= Capacity.
//   - Producer, consumer, and drop-counter atomics occupy separate 64-byte
//     cache lines to prevent false sharing across CPU cores.
//   - Cached remote indices reduce cross-core cache-line invalidation traffic
//     except when the buffer appears full (producer) or empty (consumer).
//   - Zero heap allocations after construction.
//   - Backpressure policy: drop-newest when full, incrementing dropped_count_.
template <typename T, std::size_t Capacity>
class LockFreeRingBuffer {
  static_assert(Capacity >= 2u, "Ring buffer capacity must be at least 2");
  static_assert((Capacity & (Capacity - 1u)) == 0u,
                "Ring buffer capacity must be a power of two");
  static_assert(std::is_default_constructible_v<T>,
                "T must be default-constructible");
  static_assert(std::is_nothrow_copy_assignable_v<T>,
                "T must be nothrow copy-assignable for lock-free safety");
  static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
                "64-bit atomics must be lock-free on the target platform");

 public:
  static constexpr std::size_t kCacheLineSize = 64u;
  static constexpr std::size_t kMask = Capacity - 1u;

  LockFreeRingBuffer() = default;
  ~LockFreeRingBuffer() = default;

  LockFreeRingBuffer(const LockFreeRingBuffer&) = delete;
  LockFreeRingBuffer& operator=(const LockFreeRingBuffer&) = delete;
  LockFreeRingBuffer(LockFreeRingBuffer&&) = delete;
  LockFreeRingBuffer& operator=(LockFreeRingBuffer&&) = delete;

  static constexpr std::size_t capacity() noexcept { return Capacity; }

  // Producer-only non-blocking push. Drops item (newest) and increments
  // dropped_count_ if the buffer is currently full.
  bool try_push(const T& item) noexcept {
    // Only the producer writes write_idx, so relaxed load is exact and free.
    const std::uint64_t write = producer_.write_idx.load(std::memory_order_relaxed);

    if (write - producer_.cached_read_idx == Capacity) {
      // Acquire synchronizes with consumer's release store to read_idx,
      // ensuring the consumer finished reading the slot before we overwrite it.
      producer_.cached_read_idx = consumer_.read_idx.load(std::memory_order_acquire);
      if (write - producer_.cached_read_idx == Capacity) {
        // Only the producer writes dropped_count, so relaxed load+store avoids
        // an atomic read-modify-write (LOCK XADD) on x86_64.
        const std::uint64_t prev_drops =
            stats_.dropped_count.load(std::memory_order_relaxed);
        stats_.dropped_count.store(prev_drops + 1u, std::memory_order_relaxed);
        return false;
      }
    }

    buffer_[static_cast<std::size_t>(write & kMask)] = item;

    // Release publishes the completed slot write before making write+1 visible.
    producer_.write_idx.store(write + 1u, std::memory_order_release);
    return true;
  }

  // Consumer-only non-blocking pop. Returns false when buffer is empty.
  bool try_pop(T& out) noexcept {
    // Only the consumer writes read_idx, so relaxed load is exact and free.
    const std::uint64_t read = consumer_.read_idx.load(std::memory_order_relaxed);

    if (consumer_.cached_write_idx == read) {
      // Acquire synchronizes with producer's release store to write_idx,
      // ensuring the producer's slot write is fully visible before we read it.
      consumer_.cached_write_idx = producer_.write_idx.load(std::memory_order_acquire);
      if (consumer_.cached_write_idx == read) {
        return false;
      }
    }

    out = buffer_[static_cast<std::size_t>(read & kMask)];

    // Release publishes completion of the slot read before allowing reuse.
    consumer_.read_idx.store(read + 1u, std::memory_order_release);
    return true;
  }

  // Approximate occupancy safe to call from any thread (e.g., stats logger).
  std::size_t size_approx() const noexcept {
    // Load read_idx before write_idx so concurrent progress cannot underflow
    // (write_later >= write_at_read >= read_earlier).
    const std::uint64_t read = consumer_.read_idx.load(std::memory_order_acquire);
    const std::uint64_t write = producer_.write_idx.load(std::memory_order_acquire);
    const std::uint64_t diff = write - read;
    return diff <= Capacity ? static_cast<std::size_t>(diff) : Capacity;
  }

  bool empty_approx() const noexcept { return size_approx() == 0u; }

  std::uint64_t dropped_count() const noexcept {
    return stats_.dropped_count.load(std::memory_order_relaxed);
  }

  void reset_dropped_count() noexcept {
    stats_.dropped_count.store(0u, std::memory_order_relaxed);
  }

  // Exposes cache-line separation metadata for verification tests.
  bool indices_on_distinct_cache_lines() const noexcept {
    const auto p_addr = reinterpret_cast<std::uintptr_t>(&producer_.write_idx);
    const auto c_addr = reinterpret_cast<std::uintptr_t>(&consumer_.read_idx);
    const auto s_addr = reinterpret_cast<std::uintptr_t>(&stats_.dropped_count);
    return (p_addr / kCacheLineSize != c_addr / kCacheLineSize) &&
           (p_addr / kCacheLineSize != s_addr / kCacheLineSize) &&
           (c_addr / kCacheLineSize != s_addr / kCacheLineSize);
  }

 private:
  struct alignas(kCacheLineSize) ProducerState {
    std::atomic<std::uint64_t> write_idx{0u};
    std::uint64_t cached_read_idx{0u};
  };

  struct alignas(kCacheLineSize) ConsumerState {
    std::atomic<std::uint64_t> read_idx{0u};
    std::uint64_t cached_write_idx{0u};
  };

  struct alignas(kCacheLineSize) StatsState {
    std::atomic<std::uint64_t> dropped_count{0u};
  };

  static_assert(sizeof(ProducerState) == kCacheLineSize,
                "ProducerState must occupy exactly one 64-byte cache line");
  static_assert(sizeof(ConsumerState) == kCacheLineSize,
                "ConsumerState must occupy exactly one 64-byte cache line");
  static_assert(sizeof(StatsState) == kCacheLineSize,
                "StatsState must occupy exactly one 64-byte cache line");

  ProducerState producer_{};
  ConsumerState consumer_{};
  StatsState stats_{};
  alignas(kCacheLineSize) std::array<T, Capacity> buffer_{};
};

}  // namespace edgepulse::core

#endif  // EDGEPULSE_CORE_LOCK_FREE_RING_BUFFER_HPP_
