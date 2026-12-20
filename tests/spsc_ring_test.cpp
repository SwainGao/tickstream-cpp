#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <thread>

#include "tickstream/spsc_ring.hpp"

namespace {

struct Pod {
  std::int64_t seq = 0;
  double price = 0.0;
};

}  // namespace

TEST(SpscRing, EmptyAndFull) {
  tickstream::SpscRing<int> ring(4);
  EXPECT_EQ(ring.capacity(), 4u);
  int out = 0;
  EXPECT_FALSE(ring.try_pop(out));
  for (int i = 0; i < 4; ++i) EXPECT_TRUE(ring.try_push(i));
  EXPECT_FALSE(ring.try_push(99));
  for (int i = 0; i < 4; ++i) {
    ASSERT_TRUE(ring.try_pop(out));
    EXPECT_EQ(out, i);
  }
  EXPECT_FALSE(ring.try_pop(out));
  EXPECT_EQ(ring.size_approx(), 0u);
}

TEST(SpscRing, CapacityRoundsToPowerOfTwo) {
  tickstream::SpscRing<int> ring(3);
  EXPECT_EQ(ring.capacity(), 4u);
  tickstream::SpscRing<int> ring2(1000);
  EXPECT_EQ(ring2.capacity(), 1024u);
}

TEST(SpscRing, WraparoundKeepsFifoOrder) {
  tickstream::SpscRing<Pod> ring(8);
  Pod out;
  std::int64_t next_push = 0;
  std::int64_t next_pop = 0;
  for (int round = 0; round < 1000; ++round) {
    for (int i = 0; i < 3; ++i) {
      Pod p{next_push, static_cast<double>(next_push) * 0.5};
      ASSERT_TRUE(ring.try_push(p));
      ++next_push;
    }
    for (int i = 0; i < 3; ++i) {
      ASSERT_TRUE(ring.try_pop(out));
      EXPECT_EQ(out.seq, next_pop);
      EXPECT_DOUBLE_EQ(out.price, static_cast<double>(next_pop) * 0.5);
      ++next_pop;
    }
  }
}

TEST(SpscRing, CrossThreadStressNoLossInOrder) {
  constexpr std::int64_t kItems = 500000;
  tickstream::SpscRing<Pod> ring(1024);
  std::atomic<bool> producer_done{false};

  std::thread producer([&] {
    std::int64_t seq = 0;
    while (seq < kItems) {
      Pod p{seq, static_cast<double>(seq)};
      if (ring.try_push(p)) ++seq;
      else std::this_thread::yield();
    }
    producer_done.store(true, std::memory_order_release);
  });

  std::int64_t expected = 0;
  Pod out;
  while (expected < kItems) {
    if (ring.try_pop(out)) {
      ASSERT_EQ(out.seq, expected);
      ASSERT_DOUBLE_EQ(out.price, static_cast<double>(expected));
      ++expected;
    } else {
      if (producer_done.load(std::memory_order_acquire) && ring.size_approx() == 0) break;
      std::this_thread::yield();
    }
  }
  producer.join();
  EXPECT_EQ(expected, kItems);
  EXPECT_FALSE(ring.try_pop(out));
}

TEST(SpscRing, EdgeCapacitiesAndEmpty) {
  tickstream::SpscRing<int> r0(0);
  EXPECT_EQ(r0.capacity(), 2u);
  EXPECT_TRUE(r0.empty());
  tickstream::SpscRing<int> r1(1);
  EXPECT_EQ(r1.capacity(), 2u);
  EXPECT_TRUE(r1.try_push(10));
  EXPECT_FALSE(r1.empty());
  EXPECT_TRUE(r1.try_push(20));
  EXPECT_FALSE(r1.try_push(30));
}

TEST(SpscRing, OverAlignedStruct) {
  struct alignas(64) CacheAligned {
    std::uint64_t a = 0;
    std::uint64_t b = 0;
  };
  tickstream::SpscRing<CacheAligned> ring(4);
  for (std::uint64_t i = 0; i < 4; ++i) {
    ASSERT_TRUE(ring.try_push(CacheAligned{i, i * 3}));
  }
  for (std::uint64_t i = 0; i < 4; ++i) {
    CacheAligned out;
    ASSERT_TRUE(ring.try_pop(out));
    EXPECT_EQ(out.a, i);
    EXPECT_EQ(out.b, i * 3);
  }
}

TEST(SpscRing, BatchPushPop) {
  tickstream::SpscRing<int> ring(8);
  const int in[5] = {1, 2, 3, 4, 5};
  EXPECT_EQ(ring.try_push_batch(in), 5u);
  const int in2[5] = {6, 7, 8, 9, 10};
  EXPECT_EQ(ring.try_push_batch(in2), 3u);
  int out[6] = {};
  EXPECT_EQ(ring.try_pop_batch(out), 6u);
  for (int i = 0; i < 6; ++i) EXPECT_EQ(out[i], i + 1);
  EXPECT_EQ(ring.try_pop_batch(out), 2u);
  EXPECT_EQ(out[0], 7);
  EXPECT_EQ(out[1], 8);
  EXPECT_TRUE(ring.empty());
}

TEST(SpscRing, SmallRingStressNoUnderflow) {
  constexpr std::int64_t kItems = 100000;
  tickstream::SpscRing<Pod> ring(4);
  std::atomic<bool> done{false};
  std::thread producer([&] {
    for (std::int64_t seq = 0; seq < kItems;) {
      if (ring.try_push(Pod{seq, static_cast<double>(seq)})) ++seq;
      else std::this_thread::yield();
    }
    done.store(true, std::memory_order_release);
  });
  std::int64_t expected = 0;
  Pod out;
  while (expected < kItems) {
    EXPECT_LE(ring.size_approx(), ring.capacity());
    if (ring.try_pop(out)) {
      ASSERT_EQ(out.seq, expected);
      ++expected;
    } else if (done.load(std::memory_order_acquire) && ring.empty()) {
      break;
    } else {
      std::this_thread::yield();
    }
  }
  producer.join();
  EXPECT_EQ(expected, kItems);
}
