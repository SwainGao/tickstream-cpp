#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <limits>
#include <thread>

#include "tickstream/spsc_ring.hpp"

namespace {

struct Pod {
  std::int64_t seq = 0;
  double price = 0.0;
};

struct WithAddressOperator {
  int data = 0;
  inline static int decoy = -1;

  int* operator&() noexcept { return &decoy; }
  const int* operator&() const noexcept { return &decoy; }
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
      EXPECT_EQ(out.seq, expected);
      EXPECT_DOUBLE_EQ(out.price, static_cast<double>(expected));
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

TEST(SpscRing, RejectsCapacityAndStorageOverflow) {
  constexpr auto max = std::numeric_limits<std::size_t>::max();
  EXPECT_THROW(tickstream::SpscRing<char>{max}, std::bad_alloc);
  EXPECT_THROW(tickstream::SpscRing<Pod>{max / sizeof(Pod) + 1}, std::bad_alloc);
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

TEST(SpscRing, CopiesActualObjectNotOverloadedAddress) {
  tickstream::SpscRing<WithAddressOperator> ring(4);
  const WithAddressOperator in[] = {{11}, {22}};
  const WithAddressOperator sentinel{33};
  ASSERT_TRUE(ring.try_push(sentinel));
  ASSERT_EQ(ring.try_push_batch(in), 2u);

  WithAddressOperator out;
  ASSERT_TRUE(ring.try_pop(out));
  EXPECT_EQ(out.data, 33);
  WithAddressOperator batch[2];
  ASSERT_EQ(ring.try_pop_batch(batch), 2u);
  EXPECT_EQ(batch[0].data, 11);
  EXPECT_EQ(batch[1].data, 22);
  EXPECT_EQ(WithAddressOperator::decoy, -1);
}

TEST(SpscRing, BatchCopiesAcrossWrapInFifoOrder) {
  tickstream::SpscRing<Pod> ring(4);
  const Pod input[] = {{1, 1.5}, {2, 2.5}, {3, 3.5}, {4, 4.5}, {5, 5.5}, {6, 6.5}};
  Pod output[4];
  ASSERT_EQ(ring.try_push_batch(std::span<const Pod>(input, 3)), 3u);
  ASSERT_EQ(ring.try_pop_batch(std::span<Pod>(output, 2)), 2u);
  // Write across the physical end and read from two nonempty segments.
  ASSERT_EQ(ring.try_push_batch(std::span<const Pod>(input + 3, 3)), 3u);
  EXPECT_EQ(ring.try_push_batch(input), 0u);
  ASSERT_EQ(ring.try_pop_batch(output), 4u);
  for (std::size_t i = 0; i < 4; ++i) {
    EXPECT_EQ(output[i].seq, input[i + 2].seq);
    EXPECT_DOUBLE_EQ(output[i].price, input[i + 2].price);
  }
  EXPECT_EQ(ring.try_pop_batch(output), 0u);
}

TEST(SpscRing, CrossThreadBatchesNoLossInOrder) {
  constexpr std::int64_t kItems = 20000;
  tickstream::SpscRing<Pod> ring(8);
  std::atomic<bool> done{false};

  std::thread producer([&] {
    std::array<Pod, 11> input;
    for (std::int64_t seq = 0; seq < kItems;) {
      const auto count = std::min(input.size(), static_cast<std::size_t>(kItems - seq));
      for (std::size_t i = 0; i < count; ++i) {
        const auto index = seq + static_cast<std::int64_t>(i);
        input[i] = Pod{index, static_cast<double>(index) * 0.5};
      }
      const auto pushed = ring.try_push_batch(std::span<const Pod>(input).first(count));
      seq += static_cast<std::int64_t>(pushed);
      if (pushed == 0) std::this_thread::yield();
    }
    done.store(true, std::memory_order_release);
  });

  std::array<Pod, 7> out;
  std::int64_t expected = 0;
  while (expected < kItems) {
    const auto popped = ring.try_pop_batch(out);
    for (std::size_t i = 0; i < popped; ++i) {
      EXPECT_EQ(out[i].seq, expected);
      EXPECT_DOUBLE_EQ(out[i].price, static_cast<double>(expected) * 0.5);
      ++expected;
    }
    if (popped == 0) {
      if (done.load(std::memory_order_acquire) && ring.empty()) break;
      std::this_thread::yield();
    }
  }
  producer.join();
  EXPECT_EQ(expected, kItems);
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
      EXPECT_EQ(out.seq, expected);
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
