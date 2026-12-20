#include <gtest/gtest.h>

#include <chrono>
#include <limits>
#include "hybrid_state.hpp"
#include "tickstream/hybrid_client.hpp"

namespace {
using namespace tickstream;
using namespace std::chrono_literals;
constexpr std::int64_t utc = 1797606000000000;
constexpr std::int64_t mono = 8000000000;
Quote quote() {
  Quote q;
  q.symbol = "SI";
  q.price = 31;
  q.bid = 32;
  q.ask = 32.25;
  q.ts = q.quote_ts = utc / 1000000;
  q.price_ts = q.ts - 60;
  return q;
}
Tick trade() {
  Tick t;
  t.symbol = "SI";
  t.size = 5;
  t.price = 32.25;
  t.side = Side::Buy;
  t.tsu = utc - 5;
  t.ts = t.tsu / 1000000;
  t.recv_ts_ns = mono;
  return t;
}

class Hybrid : public ::testing::Test {
 protected:
  HybridConfig config;
  detail::HybridState state;
  Hybrid() {
    config.symbol = "SI";
    config.max_age = 2s;
    state.value.subscribed = true;
  }
  MarketState read(std::int64_t now = utc, std::int64_t local = mono) {
    return state.snapshot(config, now, local);
  }
};

TEST_F(Hybrid, TradesAndQuoteNeverOverwriteOneAnother) {
  EXPECT_FALSE(read().ready());
  ASSERT_TRUE(state.tick(trade(), mono, utc));
  ASSERT_TRUE(state.update_quote(quote(), mono, utc));
  auto v = read();
  ASSERT_TRUE(v.ready());
  EXPECT_DOUBLE_EQ(v.trade.price, 32.25);
  EXPECT_EQ(v.trade.ts_us, utc - 5);
  EXPECT_EQ(v.quote.quote_ts, utc / 1000000);
  EXPECT_EQ(v.quote.price_ts, utc / 1000000 - 60);
  EXPECT_DOUBLE_EQ(v.quote.last_price, 31);
  EXPECT_DOUBLE_EQ(v.quote.mid, 32.125);
  EXPECT_DOUBLE_EQ(v.quote.spread, .25);
  EXPECT_EQ(v.volume.buy, 5u);
  EXPECT_EQ(v.tick_count, 1u);
  EXPECT_EQ(read(utc + 1000000, mono + 1000000000).volume.trades, 0u);
}

TEST_F(Hybrid, RepeatedStaleQuoteCannotBeRevivedByLocalReceipt) {
  ASSERT_TRUE(state.update_quote(quote(), mono, utc));
  ASSERT_TRUE(state.update_quote(quote(), mono + 3000000000, utc));
  EXPECT_FALSE(read(utc + 3000000, mono + 3000000000).quote_fresh);
  EXPECT_FALSE(read(utc, mono + 6000000000).quote_fresh);
  EXPECT_FALSE(read(utc - 1, mono + 3000000000).quote_fresh);
  EXPECT_EQ(read().quote_changes, 0u);
}

TEST_F(Hybrid, RejectsInvalidAndOutOfOrderQuotesButAcceptsSameSecondChanges) {
  auto q = quote();
  ASSERT_TRUE(state.update_quote(q, mono, utc));
  q.bid += .125;
  ASSERT_TRUE(state.update_quote(q, mono, utc));
  EXPECT_EQ(read().quote_changes, 1u);
  q.bid = q.ask + 1;
  EXPECT_FALSE(state.update_quote(q, mono, utc));
  EXPECT_FALSE(read().quote_fresh);
  q = quote();
  --q.quote_ts;
  EXPECT_FALSE(state.update_quote(q, mono, utc));
  EXPECT_EQ(read().quote.bid, 32.125);
  q.quote_ts = std::numeric_limits<std::int64_t>::max();
  EXPECT_FALSE(state.update_quote(q, mono, utc));
  q = quote();
  q.delayed = true;
  ASSERT_TRUE(state.update_quote(q, mono, utc));
  EXPECT_FALSE(read().quote_fresh);
}

TEST_F(Hybrid, AClockJumpMustNotPoisonAllSubsequentMarketUpdates) {
  auto t = trade();
  auto q = quote();
  t.tsu += 86400000000LL;
  t.ts = t.tsu / 1000000;
  q.quote_ts += 86400;
  ASSERT_TRUE(state.tick(t, mono, utc));
  ASSERT_TRUE(state.update_quote(q, mono, utc));
  EXPECT_FALSE(read().ready());
  ASSERT_TRUE(state.tick(trade(), mono + 1, utc));
  ASSERT_TRUE(state.update_quote(quote(), mono + 1, utc));
  EXPECT_TRUE(read(utc, mono + 1).ready());
}

TEST_F(Hybrid, GapResetsVolumeAndInvalidatesLastQuoteAndTrade) {
  ASSERT_TRUE(state.update_quote(quote(), mono, utc));
  ASSERT_TRUE(state.tick(trade(), mono, utc));
  ASSERT_TRUE(read().ready());
  state.gap();
  auto v = read();
  EXPECT_EQ(v.volume.trades, 0u);
  EXPECT_FALSE(v.trade_fresh);
  EXPECT_FALSE(v.quote_fresh);
  ASSERT_TRUE(state.tick(trade(), mono, utc));
  ASSERT_TRUE(state.update_quote(quote(), mono, utc));
  EXPECT_TRUE(read().gap_detected);
  EXPECT_FALSE(read().ready());
}

TEST_F(Hybrid, DuplicatePrintsCountAndOlderPrintDoesNotRewindLatest) {
  auto t = trade();
  ASSERT_TRUE(state.tick(t, mono, utc));
  ASSERT_TRUE(state.tick(t, mono, utc));
  t.price -= 1;
  --t.tsu;
  t.side = Side::Sell;
  ASSERT_TRUE(state.tick(t, mono, utc));
  auto v = read();
  EXPECT_EQ(v.volume.buy, 10u);
  EXPECT_EQ(v.volume.sell, 5u);
  EXPECT_EQ(v.tick_count, 3u);
  EXPECT_EQ(v.trade.ts_us, utc - 5);
  EXPECT_DOUBLE_EQ(v.trade.price, 32.25);
  t.size = 0;
  EXPECT_FALSE(state.tick(t, mono, utc));
}

TEST(HybridLifecycle, InvalidConfigNeverStartsTransport) {
  HybridConfig cfg;
  cfg.stream.api_key = cfg.rest.api_key = "loopback";
  cfg.stream.host = "127.0.0.1";
  cfg.rest.base_url = "http://127.0.0.1/v1";
  for (auto name : {"", "SI&symbols=ES", "SI,ES"}) {
    cfg.symbol = name;
    HybridClient client(cfg);
    EXPECT_FALSE(client.start());
    EXPECT_EQ(client.snapshot().failure, HybridFailure::Config);
    client.stop();
  }
  cfg.symbol = "SI";
  cfg.quote_interval = 0ms;
  HybridClient client(cfg);
  EXPECT_FALSE(client.start());
  EXPECT_EQ(client.snapshot().quote_attempts, 0u);
}
}  // namespace
