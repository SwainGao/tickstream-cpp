#include <gtest/gtest.h>

#include <cstdint>
#include <limits>

#include "trade_window.hpp"

namespace {

using tickstream::Side;
using tickstream::detail::TradeWindow;

void expect_window(const TradeWindow& window, std::int64_t now_ms,
                   std::uint64_t buy, std::uint64_t sell,
                   std::uint64_t unknown, std::uint64_t trades,
                   bool overflow = false) {
  const auto value = window.read(now_ms);
  EXPECT_EQ(value.buy, buy);
  EXPECT_EQ(value.sell, sell);
  EXPECT_EQ(value.unknown, unknown);
  EXPECT_EQ(value.trades, trades);
  EXPECT_EQ(value.overflow, overflow);
}

TEST(TradeWindow, TracksSidesAndDuplicatesButIgnoresNonPositiveSize) {
  TradeWindow window;
  expect_window(window, 123, 0, 0, 0, 0);
  window.add(123, 7, Side::Buy);
  window.add(123, 7, Side::Buy);
  window.add(123, 11, Side::Sell);
  window.add(123, 13, Side::Unknown);
  window.add(124, 0, Side::Buy);
  window.add(124, -1, Side::Sell);
  expect_window(window, 124, 14, 11, 13, 4);
}

TEST(TradeWindow, IncludesCurrentMillisecondAndExcludesExactlyOneSecondAgo) {
  TradeWindow window;
  window.add(50, 7, Side::Buy);
  window.add(51, 9, Side::Sell);
  window.add(1049, 11, Side::Unknown);
  expect_window(window, 1049, 7, 9, 11, 3);
  expect_window(window, 1049, 7, 9, 11, 3);
  expect_window(window, 1050, 0, 9, 11, 2);
  expect_window(window, 1051, 0, 0, 11, 1);
  expect_window(window, 2049, 0, 0, 0, 0);
}

TEST(TradeWindow, ReusesAllOneThousandSlotsAndClearsAfterIdleGap) {
  TradeWindow window;
  for (std::int64_t ms = 0; ms < 3000; ++ms) {
    window.add(ms, 1, Side::Buy);
    if (ms >= 999) expect_window(window, ms, 1000, 0, 0, 1000);
  }
  expect_window(window, 5000, 0, 0, 0, 0);
  window.add(5000, 2, Side::Sell);
  expect_window(window, 5000, 0, 2, 0, 1);
}

TEST(TradeWindow, AdmitsAnInFlightReceiveThatPredatesTheLastRead) {
  TradeWindow window;
  window.add(999, 2, Side::Buy);
  expect_window(window, 1002, 2, 0, 0, 1);
  window.add(1000, 11, Side::Sell);
  expect_window(window, 1002, 2, 11, 0, 2);

  expect_window(window, 3000, 0, 0, 0, 0);
  window.add(2000, 19, Side::Sell);
  window.add(2001, 23, Side::Unknown);
  expect_window(window, 3000, 0, 0, 23, 1);
}

TEST(TradeWindow, SaturatesOnlyOutputAndRecoversExactlyAsBucketsExpire) {
  constexpr auto max_size = std::numeric_limits<std::int64_t>::max();
  constexpr auto max_output = std::numeric_limits<std::uint64_t>::max();
  TradeWindow window;
  window.add(1, max_size, Side::Buy);
  window.add(1, max_size, Side::Buy);
  window.add(2, 1, Side::Buy);
  expect_window(window, 2, max_output, 0, 0, 3);  // Exactly representable.
  window.add(4, max_size, Side::Buy);
  window.add(4, max_size, Side::Buy);
  window.add(4, 2, Side::Buy);
  window.add(4, max_size, Side::Sell);
  window.add(5, 13, Side::Buy);
  expect_window(window, 5, max_output, max_size, 0, 8, true);
  expect_window(window, 1001, max_output, max_size, 0, 6, true);
  expect_window(window, 1002, max_output, max_size, 0, 5, true);
  expect_window(window, 1004, 13, 0, 0, 1);
}

TEST(TradeWindow, PreservesTheSmallRemainderWhenTheTotalReturnsToRange) {
  constexpr auto max_size = std::numeric_limits<std::int64_t>::max();
  constexpr auto max_output = std::numeric_limits<std::uint64_t>::max();
  TradeWindow window;
  window.add(10, max_size, Side::Buy);
  window.add(20, max_size, Side::Buy);
  window.add(20, 3, Side::Buy);
  expect_window(window, 20, max_output, 0, 0, 3, true);
  expect_window(window, 1010, static_cast<std::uint64_t>(max_size) + 3, 0, 0, 2);
}

TEST(TradeWindow, ResetStartsFreshAndExtremeTimestampsDoNotOverflow) {
  constexpr auto min_ms = std::numeric_limits<std::int64_t>::min();
  constexpr auto max_ms = std::numeric_limits<std::int64_t>::max();
  TradeWindow window;
  window.add(min_ms, 1, Side::Buy);
  expect_window(window, min_ms + 999, 1, 0, 0, 1);
  expect_window(window, min_ms + 1000, 0, 0, 0, 0);
  window.add(min_ms + 1000, 3, Side::Buy);
  window.add(max_ms, 5, Side::Sell);
  expect_window(window, max_ms, 0, 5, 0, 1);
  window.reset();
  expect_window(window, 0, 0, 0, 0, 0);
  window.add(0, 7, Side::Buy);
  expect_window(window, 0, 7, 0, 0, 1);
}

}  // namespace
