#ifndef EDGEPULSE_CORE_LATENCY_TRACKER_HPP_
#define EDGEPULSE_CORE_LATENCY_TRACKER_HPP_

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>

namespace edgepulse::core {

struct LatencySnapshot {
  std::uint64_t count{0u};
  std::uint64_t min_ns{0u};
  std::uint64_t max_ns{0u};
  double mean_ns{0.0};
  double ema_ns{0.0};
  std::uint64_t p50_ns{0u};
  std::uint64_t p95_ns{0u};
  std::uint64_t p99_ns{0u};
  std::uint64_t overflow_count{0u};
};

// Fixed-memory, zero-allocation log-linear latency histogram with rolling
// min/max/mean/EMA statistics. Fits in ~30 KiB (L1d-friendly) and records each
// sample in O(1) time without sorting or heap allocations.
//
// Bucket tiers (conservative upper-bound reporting):
//   Tier 0: [   0 ns,   10 us) @  100 ns resolution (100 buckets)
//   Tier 1: [  10 us,    1 ms) @    1 us resolution (990 buckets)
//   Tier 2: [   1 ms,   10 ms) @   10 us resolution (900 buckets)
//   Tier 3: [  10 ms,  100 ms) @  100 us resolution (900 buckets)
//   Tier 4: [ 100 ms,    1  s) @    1 ms resolution (900 buckets)
//   Tier 5: [   1  s,   +inf ) overflow             (  1 bucket )
class LatencyTracker {
 public:
  static constexpr std::size_t kTier0Buckets = 100u;
  static constexpr std::size_t kTier1Buckets = 990u;
  static constexpr std::size_t kTier2Buckets = 900u;
  static constexpr std::size_t kTier3Buckets = 900u;
  static constexpr std::size_t kTier4Buckets = 900u;

  static constexpr std::size_t kTier1Offset = kTier0Buckets;
  static constexpr std::size_t kTier2Offset = kTier1Offset + kTier1Buckets;
  static constexpr std::size_t kTier3Offset = kTier2Offset + kTier2Buckets;
  static constexpr std::size_t kTier4Offset = kTier3Offset + kTier3Buckets;
  static constexpr std::size_t kOverflowBucket = kTier4Offset + kTier4Buckets;
  static constexpr std::size_t kTotalBuckets = kOverflowBucket + 1u;

  explicit LatencyTracker(double ema_alpha = 0.05) noexcept
      : ema_alpha_(ema_alpha) {}

  void record(std::uint64_t latency_ns) noexcept {
    const std::size_t idx = bucket_index(latency_ns);
    ++buckets_[idx];
    ++count_;
    sum_ns_ += static_cast<double>(latency_ns);

    if (count_ == 1u) {
      min_ns_ = latency_ns;
      max_ns_ = latency_ns;
      ema_ns_ = static_cast<double>(latency_ns);
    } else {
      min_ns_ = std::min(min_ns_, latency_ns);
      max_ns_ = std::max(max_ns_, latency_ns);
      ema_ns_ = ema_alpha_ * static_cast<double>(latency_ns) +
                (1.0 - ema_alpha_) * ema_ns_;
    }
  }

  std::uint64_t percentile_ns(double quantile) const noexcept {
    if (count_ == 0u) {
      return 0u;
    }
    const double clamped = std::min(1.0, std::max(0.0, quantile));
    const double raw_rank = std::ceil(clamped * static_cast<double>(count_));
    const std::uint64_t target = std::max<std::uint64_t>(
        1u, std::min<std::uint64_t>(count_, static_cast<std::uint64_t>(raw_rank)));

    std::uint64_t cumulative = 0u;
    for (std::size_t i = 0; i < kTotalBuckets; ++i) {
      cumulative += buckets_[i];
      if (cumulative >= target) {
        const std::uint64_t bound = bucket_upper_bound_ns(i);
        return std::min(max_ns_, std::max(min_ns_, bound));
      }
    }
    return max_ns_;
  }

  LatencySnapshot snapshot() const noexcept {
    LatencySnapshot s{};
    s.count = count_;
    if (count_ == 0u) {
      return s;
    }
    s.min_ns = min_ns_;
    s.max_ns = max_ns_;
    s.mean_ns = sum_ns_ / static_cast<double>(count_);
    s.ema_ns = ema_ns_;
    s.p50_ns = percentile_ns(0.50);
    s.p95_ns = percentile_ns(0.95);
    s.p99_ns = percentile_ns(0.99);
    s.overflow_count = buckets_[kOverflowBucket];
    return s;
  }

  std::uint64_t count() const noexcept { return count_; }

  void reset() noexcept {
    buckets_.fill(0u);
    count_ = 0u;
    min_ns_ = 0u;
    max_ns_ = 0u;
    sum_ns_ = 0.0;
    ema_ns_ = 0.0;
  }

 private:
  static constexpr std::size_t bucket_index(std::uint64_t ns) noexcept {
    if (ns < 10000ULL) {
      return static_cast<std::size_t>(ns / 100ULL);
    }
    if (ns < 1000000ULL) {
      return kTier1Offset + static_cast<std::size_t>((ns - 10000ULL) / 1000ULL);
    }
    if (ns < 10000000ULL) {
      return kTier2Offset + static_cast<std::size_t>((ns - 1000000ULL) / 10000ULL);
    }
    if (ns < 100000000ULL) {
      return kTier3Offset + static_cast<std::size_t>((ns - 10000000ULL) / 100000ULL);
    }
    if (ns < 1000000000ULL) {
      return kTier4Offset + static_cast<std::size_t>((ns - 100000000ULL) / 1000000ULL);
    }
    return kOverflowBucket;
  }

  std::uint64_t bucket_upper_bound_ns(std::size_t idx) const noexcept {
    if (idx < kTier1Offset) {
      return (static_cast<std::uint64_t>(idx) + 1ULL) * 100ULL;
    }
    if (idx < kTier2Offset) {
      return 10000ULL + (static_cast<std::uint64_t>(idx - kTier1Offset) + 1ULL) * 1000ULL;
    }
    if (idx < kTier3Offset) {
      return 1000000ULL +
             (static_cast<std::uint64_t>(idx - kTier2Offset) + 1ULL) * 10000ULL;
    }
    if (idx < kTier4Offset) {
      return 10000000ULL +
             (static_cast<std::uint64_t>(idx - kTier3Offset) + 1ULL) * 100000ULL;
    }
    if (idx < kOverflowBucket) {
      return 100000000ULL +
             (static_cast<std::uint64_t>(idx - kTier4Offset) + 1ULL) * 1000000ULL;
    }
    return max_ns_;
  }

  std::array<std::uint64_t, kTotalBuckets> buckets_{};
  std::uint64_t count_{0u};
  std::uint64_t min_ns_{0u};
  std::uint64_t max_ns_{0u};
  double sum_ns_{0.0};
  double ema_ns_{0.0};
  double ema_alpha_{0.05};
};

// Zero-allocation per-sensor sequence tracker detecting gaps, duplicates, and
// out-of-order deliveries for sensor IDs in [0, MaxSensors).
template <std::size_t MaxSensors = 256u>
class SequenceGapTracker {
 public:
  void observe(std::uint16_t sensor_id, std::uint64_t seq_num) noexcept {
    if (sensor_id >= MaxSensors) {
      ++untracked_sensor_packets_;
      return;
    }
    SensorState& state = states_[sensor_id];
    if (!state.initialized) {
      state.initialized = true;
      state.expected_seq = seq_num + 1u;
      return;
    }
    if (seq_num == state.expected_seq) {
      ++state.expected_seq;
    } else if (seq_num > state.expected_seq) {
      const std::uint64_t missing = seq_num - state.expected_seq;
      total_gaps_ += missing;
      ++gap_events_;
      state.expected_seq = seq_num + 1u;
    } else {
      ++out_of_order_or_dup_;
    }
  }

  std::uint64_t total_missing_packets() const noexcept { return total_gaps_; }
  std::uint64_t gap_events() const noexcept { return gap_events_; }
  std::uint64_t out_of_order_or_dup() const noexcept { return out_of_order_or_dup_; }
  std::uint64_t untracked_sensor_packets() const noexcept {
    return untracked_sensor_packets_;
  }

  void reset() noexcept {
    states_.fill(SensorState{});
    total_gaps_ = 0u;
    gap_events_ = 0u;
    out_of_order_or_dup_ = 0u;
    untracked_sensor_packets_ = 0u;
  }

 private:
  struct SensorState {
    std::uint64_t expected_seq{0u};
    bool initialized{false};
  };

  std::array<SensorState, MaxSensors> states_{};
  std::uint64_t total_gaps_{0u};
  std::uint64_t gap_events_{0u};
  std::uint64_t out_of_order_or_dup_{0u};
  std::uint64_t untracked_sensor_packets_{0u};
};

}  // namespace edgepulse::core

#endif  // EDGEPULSE_CORE_LATENCY_TRACKER_HPP_
