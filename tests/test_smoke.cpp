#include <atomic>
#include <cstdint>

#include <gtest/gtest.h>

namespace {

TEST(ToolchainSmokeTest, EnforcesCpp17Standard) {
  static_assert(__cplusplus >= 201703L, "C++17 or newer is required");
  EXPECT_GE(__cplusplus, 201703L);
}

TEST(ToolchainSmokeTest, SixtyFourBitAtomicsAreLockFree) {
  // Guarantees SPSC ring buffer indices will not fall back to hidden libatomic locks.
  static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
                "64-bit atomics must be lock-free on the target platform");
  EXPECT_TRUE(std::atomic<std::uint64_t>::is_always_lock_free);
}

}  // namespace
