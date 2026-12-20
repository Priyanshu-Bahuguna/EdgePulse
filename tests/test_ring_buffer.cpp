#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <thread>

#include <gtest/gtest.h>

#include "core/lock_free_ring_buffer.hpp"
#include "core/mutex_ring_buffer.hpp"
#include "protocol/telemetry_packet.hpp"

namespace {

using edgepulse::core::LockFreeRingBuffer;
using edgepulse::core::MutexRingBuffer;
using edgepulse::protocol::TelemetryPacket;

std::uint64_t configured_stress_count() {
  const char* env = std::getenv("EDGEPULSE_STRESS_COUNT");
  if (env == nullptr || *env == '\0') {
    return 2000000u;
  }
  char* end = nullptr;
  const unsigned long long v = std::strtoull(env, &end, 10);
  if (end == env || *end != '\0' || v == 0ULL) {
    return 2000000u;
  }
  return static_cast<std::uint64_t>(v);
}

template <typename RingT>
class RingBufferTypedTest : public ::testing::Test {};

using RingBufferTypes = ::testing::Types<
    LockFreeRingBuffer<std::uint64_t, 8u>,
    MutexRingBuffer<std::uint64_t, 8u>>;

TYPED_TEST_SUITE(RingBufferTypedTest, RingBufferTypes);

TYPED_TEST(RingBufferTypedTest, EmptyPopFailsAndZeroItemDrainWorks) {
  TypeParam rb;
  std::uint64_t out = 123u;
  EXPECT_TRUE(rb.empty_approx());
  EXPECT_EQ(rb.size_approx(), 0u);
  EXPECT_FALSE(rb.try_pop(out));
  EXPECT_EQ(out, 123u);
  EXPECT_EQ(rb.dropped_count(), 0u);
}

TYPED_TEST(RingBufferTypedTest, ExactCapacityFillDropsNewestAndDrainsInFifoOrder) {
  TypeParam rb;
  constexpr std::size_t cap = TypeParam::capacity();

  for (std::size_t i = 0; i < cap; ++i) {
    EXPECT_TRUE(rb.try_push(static_cast<std::uint64_t>(i + 1u)));
  }
  EXPECT_EQ(rb.size_approx(), cap);

  // Full buffer drops newest items and increments dropped_count.
  EXPECT_FALSE(rb.try_push(999u));
  EXPECT_FALSE(rb.try_push(1000u));
  EXPECT_EQ(rb.dropped_count(), 2u);

  for (std::size_t i = 0; i < cap; ++i) {
    std::uint64_t out = 0u;
    ASSERT_TRUE(rb.try_pop(out));
    EXPECT_EQ(out, static_cast<std::uint64_t>(i + 1u));
  }
  EXPECT_TRUE(rb.empty_approx());

  std::uint64_t extra = 0u;
  EXPECT_FALSE(rb.try_pop(extra));
}

TYPED_TEST(RingBufferTypedTest, WrapsAroundCleanlyAcrossManyCycles) {
  TypeParam rb;
  std::uint64_t next_in = 1u;
  std::uint64_t next_out = 1u;

  for (std::size_t cycle = 0; cycle < 10000u; ++cycle) {
    const std::size_t batch = (cycle % 5u) + 1u;
    for (std::size_t i = 0; i < batch; ++i) {
      ASSERT_TRUE(rb.try_push(next_in++));
    }
    for (std::size_t i = 0; i < batch; ++i) {
      std::uint64_t val = 0u;
      ASSERT_TRUE(rb.try_pop(val));
      EXPECT_EQ(val, next_out++);
    }
    EXPECT_TRUE(rb.empty_approx());
  }
  EXPECT_EQ(rb.dropped_count(), 0u);
}

TEST(LockFreeRingBufferTest, IndicesAndDropCounterAreOnSeparateCacheLines) {
  LockFreeRingBuffer<TelemetryPacket, 16u> rb;
  EXPECT_TRUE(rb.indices_on_distinct_cache_lines());
}

TEST(LockFreeRingBufferTest, UnsignedCounterWrapArithmeticIsExact) {
  constexpr std::size_t kCap = 16u;
  constexpr std::size_t kMask = kCap - 1u;
  const std::uint64_t max_u64 = std::numeric_limits<std::uint64_t>::max();
  const std::uint64_t read_idx = max_u64 - 2u;
  const std::uint64_t write_idx = read_idx + kCap;  // wraps past 2^64 - 1
  EXPECT_EQ(write_idx - read_idx, kCap);
  EXPECT_EQ(static_cast<std::size_t>((max_u64 + 1u) & kMask), 0u);
}

TEST(LockFreeRingBufferTest, ConcurrentMultiMillionPacketStressPreservesOrder) {
  const std::uint64_t total_items = configured_stress_count();
  auto rb = std::make_unique<LockFreeRingBuffer<std::uint64_t, 4096u>>();
  std::atomic<bool> producer_done{false};
  std::uint64_t received = 0u;
  bool order_ok = true;

  std::thread consumer([&]() {
    std::uint64_t expected = 1u;
    std::uint64_t value = 0u;
    while (true) {
      if (rb->try_pop(value)) {
        if (value != expected) {
          order_ok = false;
          break;
        }
        ++expected;
        ++received;
        continue;
      }
      if (producer_done.load(std::memory_order_acquire)) {
        if (rb->try_pop(value)) {
          if (value != expected) {
            order_ok = false;
          } else {
            ++expected;
            ++received;
          }
          continue;
        }
        break;
      }
      std::this_thread::yield();
    }
  });

  std::thread producer([&]() {
    for (std::uint64_t i = 1u; i <= total_items; ++i) {
      while (!rb->try_push(i)) {
        std::this_thread::yield();
      }
    }
    producer_done.store(true, std::memory_order_release);
  });

  producer.join();
  consumer.join();

  EXPECT_TRUE(order_ok);
  EXPECT_EQ(received, total_items);
  EXPECT_TRUE(rb->empty_approx());
}

TEST(LockFreeRingBufferTest, ConcurrentTelemetryPacketIntegrityStress) {
  const std::uint64_t total_items = configured_stress_count() / 2u;
  auto rb = std::make_unique<LockFreeRingBuffer<TelemetryPacket, 2048u>>();
  std::atomic<bool> producer_done{false};
  std::uint64_t received = 0u;
  bool integrity_ok = true;

  std::thread consumer([&]() {
    TelemetryPacket pkt{};
    std::uint64_t expected_seq = 1u;
    while (true) {
      if (rb->try_pop(pkt)) {
        if (pkt.magic != edgepulse::protocol::kPacketMagic ||
            pkt.seq_num != expected_seq ||
            pkt.sensor_id != static_cast<std::uint16_t>(expected_seq & 0xFFu) ||
            pkt.timestamp_ns != expected_seq * 10u) {
          integrity_ok = false;
          break;
        }
        ++expected_seq;
        ++received;
        continue;
      }
      if (producer_done.load(std::memory_order_acquire)) {
        if (rb->try_pop(pkt)) {
          if (pkt.seq_num == expected_seq) {
            ++expected_seq;
            ++received;
          } else {
            integrity_ok = false;
          }
          continue;
        }
        break;
      }
      std::this_thread::yield();
    }
  });

  std::thread producer([&]() {
    for (std::uint64_t i = 1u; i <= total_items; ++i) {
      TelemetryPacket pkt{};
      pkt.sensor_id = static_cast<std::uint16_t>(i & 0xFFu);
      pkt.seq_num = i;
      pkt.timestamp_ns = i * 10u;
      pkt.value = static_cast<float>(i % 1000u);
      while (!rb->try_push(pkt)) {
        std::this_thread::yield();
      }
    }
    producer_done.store(true, std::memory_order_release);
  });

  producer.join();
  consumer.join();

  EXPECT_TRUE(integrity_ok);
  EXPECT_EQ(received, total_items);
}

TEST(MutexRingBufferTest, PopWaitDrainsQueuedItemsBeforeExitingOnShutdown) {
  MutexRingBuffer<std::uint64_t, 16u> rb;
  for (std::uint64_t i = 1u; i <= 5u; ++i) {
    ASSERT_TRUE(rb.try_push(i));
  }
  rb.notify_shutdown();

  for (std::uint64_t i = 1u; i <= 5u; ++i) {
    std::uint64_t val = 0u;
    ASSERT_TRUE(rb.pop_wait(val));
    EXPECT_EQ(val, i);
  }
  std::uint64_t val = 0u;
  EXPECT_FALSE(rb.pop_wait(val));
}

TEST(MutexRingBufferTest, ConcurrentStressPreservesOrder) {
  const std::uint64_t total_items = std::min<std::uint64_t>(configured_stress_count(), 250000u);
  auto rb = std::make_unique<MutexRingBuffer<std::uint64_t, 4096u>>();
  std::uint64_t received = 0u;
  bool order_ok = true;

  std::thread consumer([&]() {
    std::uint64_t expected = 1u;
    std::uint64_t value = 0u;
    while (rb->pop_wait(value)) {
      if (value != expected) {
        order_ok = false;
        break;
      }
      ++expected;
      ++received;
    }
  });

  std::thread producer([&]() {
    for (std::uint64_t i = 1u; i <= total_items; ++i) {
      while (!rb->try_push(i)) {
        std::this_thread::yield();
      }
    }
    rb->notify_shutdown();
  });

  producer.join();
  consumer.join();

  EXPECT_TRUE(order_ok);
  EXPECT_EQ(received, total_items);
}

}  // namespace
