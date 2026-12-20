#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "tickstream/types.hpp"

namespace tickstream::detail {

/// Aggregate local receive volume in (now_ms - 1000, now_ms].
/// The caller serializes access and supplies receive times in WS delivery order.
/// Sample now_ms while holding the same lock, after any writes it will observe.
class TradeWindow {
 public:
  struct Snapshot {
    std::uint64_t buy = 0;
    std::uint64_t sell = 0;
    std::uint64_t unknown = 0;
    std::uint64_t trades = 0;
    bool overflow = false;
  };

  void add(std::int64_t recv_ms, std::int64_t size, Side side) noexcept {
    if (size <= 0) return;
    advance(recv_ms);
    // A read can overtake an in-flight WS callback with an older capture time.
    if (age(through_ms_, recv_ms) >= kBuckets) return;
    if (used_ != 0 && recv_ms < back().ms) return;
    if (used_ == 0 || recv_ms != back().ms) {
      buckets_[index(used_)] = Bucket{recv_ms, {}};
      ++used_;
    }
    const auto quantity = static_cast<std::uint64_t>(size);
    buckets_[index(used_ - 1)].counts.add(quantity, side);
    total_.add(quantity, side);
  }

  [[nodiscard]] Snapshot read(std::int64_t now_ms) const noexcept {
    // Expired data is not retained for historical reads.
    if (now_ms < through_ms_) return {};
    advance(now_ms);
    return {total_.buy.narrow(), total_.sell.narrow(), total_.unknown.narrow(),
            total_.trades.narrow(), total_.buy.high != 0 || total_.sell.high != 0 ||
                total_.unknown.high != 0 || total_.trades.high != 0};
  }

  void reset() noexcept {
    clear();
    through_ms_ = std::numeric_limits<std::int64_t>::min();
  }

 private:
  static constexpr std::size_t kBuckets = 1000;

  // Keep the active buckets and their sum exact even if the published u64
  // snapshot saturates. Two limbs fit the sum of up to 2^64 int64 quantities.
  struct Count {
    std::uint64_t low = 0;
    std::uint64_t high = 0;

    void add(std::uint64_t value) noexcept {
      low += value;
      high += low < value;
    }

    void subtract(const Count& value) noexcept {
      high -= value.high + (low < value.low);
      low -= value.low;
    }

    [[nodiscard]] std::uint64_t narrow() const noexcept {
      return high == 0 ? low : std::numeric_limits<std::uint64_t>::max();
    }
  };

  struct Counts {
    Count buy;
    Count sell;
    Count unknown;
    Count trades;

    void add(std::uint64_t size, Side side) noexcept {
      switch (side) {
        case Side::Buy: buy.add(size); break;
        case Side::Sell: sell.add(size); break;
        case Side::Unknown: unknown.add(size); break;
      }
      trades.add(1);
    }

    void subtract(const Counts& expired) noexcept {
      buy.subtract(expired.buy);
      sell.subtract(expired.sell);
      unknown.subtract(expired.unknown);
      trades.subtract(expired.trades);
    }
  };

  struct Bucket {
    std::int64_t ms;
    Counts counts;
  };

  // For newer >= older, unsigned subtraction gives the elapsed duration even
  // across the signed timestamp extremes.
  static std::uint64_t age(std::int64_t newer, std::int64_t older) noexcept {
    return static_cast<std::uint64_t>(newer) - static_cast<std::uint64_t>(older);
  }

  [[nodiscard]] std::size_t index(std::size_t offset) const noexcept {
    const auto i = head_ + offset;
    return i < kBuckets ? i : i - kBuckets;
  }

  const Bucket& back() const noexcept { return buckets_[index(used_ - 1)]; }

  void clear() const noexcept {
    head_ = 0;
    used_ = 0;
    total_ = {};
  }

  void advance(std::int64_t now_ms) const noexcept {
    if (now_ms <= through_ms_) return;
    through_ms_ = now_ms;
    if (used_ == 0) return;
    if (age(now_ms, back().ms) >= kBuckets) {
      clear();
      return;
    }
    // A read touches only newly expired nonempty buckets, once per bucket.
    while (age(now_ms, buckets_[head_].ms) >= kBuckets) {
      total_.subtract(buckets_[head_].counts);
      head_ = index(1);
      --used_;
    }
  }

  std::array<Bucket, kBuckets> buckets_{};
  mutable Counts total_{};
  mutable std::size_t head_ = 0;
  mutable std::size_t used_ = 0;
  mutable std::int64_t through_ms_ = std::numeric_limits<std::int64_t>::min();
};

}  // namespace tickstream::detail
