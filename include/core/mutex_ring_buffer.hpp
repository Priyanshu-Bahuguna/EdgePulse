#ifndef EDGEPULSE_CORE_MUTEX_RING_BUFFER_HPP_
#define EDGEPULSE_CORE_MUTEX_RING_BUFFER_HPP_

#include <array>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <type_traits>

namespace edgepulse::core {

// Baseline bounded ring buffer synchronized with std::mutex +
// std::condition_variable. Shares the exact core API of LockFreeRingBuffer for
// direct throughput and tail-latency benchmarking.
template <typename T, std::size_t Capacity>
class MutexRingBuffer {
  static_assert(Capacity >= 2u, "Ring buffer capacity must be at least 2");
  static_assert((Capacity & (Capacity - 1u)) == 0u,
                "Ring buffer capacity must be a power of two");
  static_assert(std::is_default_constructible_v<T>,
                "T must be default-constructible");
  static_assert(std::is_copy_assignable_v<T>,
                "T must be copy-assignable");

 public:
  static constexpr std::size_t kMask = Capacity - 1u;

  MutexRingBuffer() = default;
  ~MutexRingBuffer() = default;

  MutexRingBuffer(const MutexRingBuffer&) = delete;
  MutexRingBuffer& operator=(const MutexRingBuffer&) = delete;
  MutexRingBuffer(MutexRingBuffer&&) = delete;
  MutexRingBuffer& operator=(MutexRingBuffer&&) = delete;

  static constexpr std::size_t capacity() noexcept { return Capacity; }

  // Non-blocking push with drop-newest backpressure policy.
  bool try_push(const T& item) {
    bool notify = false;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (write_idx_ - read_idx_ == Capacity) {
        ++dropped_count_;
        return false;
      }
      const bool was_empty = (write_idx_ == read_idx_);
      buffer_[static_cast<std::size_t>(write_idx_ & kMask)] = item;
      ++write_idx_;
      notify = was_empty;
    }
    // Notify outside the lock to prevent the woken thread from immediately
    // blocking on mutex_ ("hurry up and wait").
    if (notify) {
      not_empty_cv_.notify_one();
    }
    return true;
  }

  // Non-blocking pop. Returns false when buffer is empty.
  bool try_pop(T& out) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (write_idx_ == read_idx_) {
      return false;
    }
    out = buffer_[static_cast<std::size_t>(read_idx_ & kMask)];
    ++read_idx_;
    return true;
  }

  // Blocking pop using std::condition_variable. Drains all queued items even
  // after notify_shutdown() has been called; returns false only when empty AND
  // shutting down.
  bool pop_wait(T& out) {
    std::unique_lock<std::mutex> lock(mutex_);
    not_empty_cv_.wait(lock, [this]() {
      return (write_idx_ != read_idx_) || shutting_down_;
    });
    if (write_idx_ == read_idx_) {
      return false;
    }
    out = buffer_[static_cast<std::size_t>(read_idx_ & kMask)];
    ++read_idx_;
    return true;
  }

  // Signals blocking pop_wait() callers to drain remaining items and exit.
  void notify_shutdown() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      shutting_down_ = true;
    }
    not_empty_cv_.notify_all();
  }

  void reset_shutdown() {
    std::lock_guard<std::mutex> lock(mutex_);
    shutting_down_ = false;
  }

  std::size_t size_approx() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return static_cast<std::size_t>(write_idx_ - read_idx_);
  }

  bool empty_approx() const { return size_approx() == 0u; }

  std::uint64_t dropped_count() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return dropped_count_;
  }

  void reset_dropped_count() {
    std::lock_guard<std::mutex> lock(mutex_);
    dropped_count_ = 0u;
  }

 private:
  mutable std::mutex mutex_{};
  std::condition_variable not_empty_cv_{};
  std::uint64_t write_idx_{0u};
  std::uint64_t read_idx_{0u};
  std::uint64_t dropped_count_{0u};
  bool shutting_down_{false};
  std::array<T, Capacity> buffer_{};
};

}  // namespace edgepulse::core

#endif  // EDGEPULSE_CORE_MUTEX_RING_BUFFER_HPP_
