#include <gtest/gtest.h>
#include <simdjson.h>

#include <cstdio>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "frame_parser.hpp"

namespace {

using tickstream::BookSide;
using tickstream::L3Action;
using tickstream::Side;
using tickstream::TradeAt;
using tickstream::detail::FrameKind;
using tickstream::detail::FrameParser;
using tickstream::detail::ParsedFrame;

std::string read_fixture(const char* name) {
  std::string path = std::string(TS_FIXTURE_DIR) + "/" + name;
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    std::fprintf(stderr, "missing fixture: %s\n", path.c_str());
    return {};
  }
  std::ostringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

simdjson::padded_string load(const char* name) {
  return simdjson::padded_string(read_fixture(name));
}

std::size_t capacity_of(const simdjson::padded_string& p) {
  return p.size() + simdjson::SIMDJSON_PADDING;
}

}  // namespace

TEST(Parser, Tick) {
  auto buf = load("tick.json");
  FrameParser parser;
  int calls = 0;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        ++calls;
        EXPECT_EQ(f.kind, FrameKind::Tick);
        EXPECT_EQ(f.tick.symbol, "ES");
        EXPECT_DOUBLE_EQ(f.tick.price, 5283.25);
        EXPECT_EQ(f.tick.size, 3);
        EXPECT_EQ(f.tick.side, Side::Buy);
        EXPECT_EQ(f.tick.exch, "CME");
        EXPECT_EQ(f.tick.ts, 1749556800);
        EXPECT_EQ(f.tick.tsu, 1749556800412000LL);
        EXPECT_EQ(f.tick.raw_json(), f.raw);
        EXPECT_NE(f.tick.raw_json().find("\"symbol\":\"ES\""), std::string_view::npos);
      },
      err))
      << err;
  EXPECT_EQ(calls, 1);
}

TEST(Parser, Bbo) {
  auto buf = load("bbo.json");
  FrameParser parser;
  std::string err;
  int calls = 0;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        ++calls;
        EXPECT_EQ(f.kind, FrameKind::Bbo);
        EXPECT_EQ(f.bbo.symbol, "NQ");
        EXPECT_DOUBLE_EQ(f.bbo.bid, 27801.25);
        EXPECT_DOUBLE_EQ(f.bbo.ask, 27801.5);
        EXPECT_EQ(f.bbo.bid_size, 6);
        EXPECT_EQ(f.bbo.ask_size, 4);
        EXPECT_EQ(f.bbo.ts, 1794809497);
        EXPECT_EQ(f.bbo.tsu, 1794809497496241LL);
      },
      err))
      << err;
  EXPECT_EQ(calls, 1);
}

TEST(Parser, Book) {
  auto buf = load("book.json");
  FrameParser parser;
  std::string err;
  int calls = 0;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        ++calls;
        EXPECT_EQ(f.kind, FrameKind::Book);
        EXPECT_EQ(f.book.symbol, "ES");
        ASSERT_EQ(f.book.bids.size(), 2u);
        ASSERT_EQ(f.book.asks.size(), 2u);
        EXPECT_DOUBLE_EQ(f.book.bids[0].price, 5283.00);
        EXPECT_EQ(f.book.bids[0].size, 42);
        EXPECT_DOUBLE_EQ(f.book.bids[1].price, 5282.75);
        EXPECT_EQ(f.book.bids[1].size, 88);
        EXPECT_DOUBLE_EQ(f.book.asks[0].price, 5283.25);
        EXPECT_EQ(f.book.asks[0].size, 37);
        EXPECT_DOUBLE_EQ(f.book.asks[1].price, 5283.50);
        EXPECT_EQ(f.book.asks[1].size, 61);
        EXPECT_DOUBLE_EQ(f.book.imbalance, 0.18);
        EXPECT_EQ(f.book.ts, 1749556800);
      },
      err))
      << err;
  EXPECT_EQ(calls, 1);
}

TEST(Parser, L3) {
  auto buf = load("l3.json");
  FrameParser parser;
  std::string err;
  int calls = 0;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        ++calls;
        EXPECT_EQ(f.kind, FrameKind::L3);
        EXPECT_EQ(f.l3.symbol, "NQ");
        EXPECT_EQ(f.l3.contract, "NQZ6");
        EXPECT_EQ(f.l3.order_id, "7412998336104");
        EXPECT_EQ(f.l3.action, L3Action::New);
        EXPECT_EQ(f.l3.side, BookSide::Bid);
        EXPECT_DOUBLE_EQ(f.l3.price, 23481.25);
        EXPECT_EQ(f.l3.size, 3);
        EXPECT_EQ(f.l3.priority, 110934567812LL);
        EXPECT_EQ(f.l3.seq, 0);
        EXPECT_EQ(f.l3.ord, 1789775234000188LL);
        EXPECT_FALSE(f.l3.snap);
        EXPECT_EQ(f.l3.snap_i, 0);
        EXPECT_EQ(f.l3.snap_rows, 0);
        EXPECT_FALSE(f.l3.inferred);
        EXPECT_EQ(f.l3.ts, 1753900800);
        EXPECT_EQ(f.l3.ns, 412903771);
      },
      err))
      << err;
  EXPECT_EQ(calls, 1);
}

TEST(Parser, OptionTrade) {
  auto buf = load("option_trade.json");
  FrameParser parser;
  std::string err;
  int calls = 0;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        ++calls;
        EXPECT_EQ(f.kind, FrameKind::OptionTrade);
        EXPECT_EQ(f.option_trade.symbol, "SPXW");
        EXPECT_EQ(f.option_trade.expiry, "2026-09-18");
        EXPECT_DOUBLE_EQ(f.option_trade.strike, 6600);
        EXPECT_EQ(f.option_trade.right, "C");
        EXPECT_EQ(f.option_trade.occ, "SPXW 260918C06600000");
        EXPECT_EQ(f.option_trade.ts, 1789667131278LL);
        EXPECT_DOUBLE_EQ(f.option_trade.price, 10.9);
        EXPECT_EQ(f.option_trade.size, 5);
        EXPECT_DOUBLE_EQ(f.option_trade.bid, 10.5);
        EXPECT_EQ(f.option_trade.bid_size, 12);
        EXPECT_DOUBLE_EQ(f.option_trade.ask, 10.9);
        EXPECT_EQ(f.option_trade.ask_size, 7);
        EXPECT_EQ(f.option_trade.quote_ts, 1789667131000LL);
        EXPECT_EQ(f.option_trade.at, TradeAt::Ask);
        EXPECT_EQ(f.option_trade.exchange, 65);
        EXPECT_EQ(f.option_trade.condition, 18);
        EXPECT_EQ(f.option_trade.seq, -563040482LL);
      },
      err))
      << err;
  EXPECT_EQ(calls, 1);
}

TEST(Parser, Warnings) {
  {
    auto buf = load("warning_ticks_lagged.json");
    FrameParser parser;
    std::string err;
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          EXPECT_EQ(f.kind, FrameKind::Warning);
          EXPECT_EQ(f.warning.code, "ticks_lagged");
          EXPECT_EQ(f.warning.dropped, 120);
        },
        err))
        << err;
  }
  {
    auto buf = load("warning_l3_lagged.json");
    FrameParser parser;
    std::string err;
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          EXPECT_EQ(f.kind, FrameKind::Warning);
          EXPECT_EQ(f.warning.code, "l3_lagged");
          EXPECT_EQ(f.warning.dropped, 7);
        },
        err))
        << err;
  }
}

TEST(Parser, ErrorFrame) {
  auto buf = load("error_plan_required.json");
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        EXPECT_EQ(f.kind, FrameKind::Error);
        EXPECT_EQ(f.error.code, "plan_required");
        EXPECT_EQ(f.error.message, "book requires Realtime + L2");
      },
      err))
      << err;
}

TEST(Parser, HeartbeatFrames) {
  {
    auto buf = load("ping.json");
    FrameParser parser;
    std::string err;
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) { EXPECT_EQ(f.kind, FrameKind::Ping); }, err))
        << err;
  }
  {
    auto buf = load("pong.json");
    FrameParser parser;
    std::string err;
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          EXPECT_EQ(f.kind, FrameKind::Pong);
          EXPECT_EQ(f.pong.id, 1u);
        },
        err))
        << err;
  }
}

TEST(Parser, Welcome) {
  auto buf = load("welcome.json");
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        EXPECT_EQ(f.kind, FrameKind::Welcome);
        EXPECT_EQ(f.welcome.plan, "realtime");
        ASSERT_TRUE(f.welcome.has_caps);
        EXPECT_TRUE(f.welcome.caps.ticks);
        EXPECT_FALSE(f.welcome.caps.book);
        EXPECT_FALSE(f.welcome.caps.l3);
        EXPECT_FALSE(f.welcome.caps.delayed);
        EXPECT_DOUBLE_EQ(f.welcome.caps.history_years, 1.0);
        ASSERT_TRUE(f.welcome.has_futures);
        EXPECT_EQ(f.welcome.futures.plan, "realtime");
        EXPECT_FALSE(f.welcome.futures.delayed);
        ASSERT_TRUE(f.welcome.has_options);
        EXPECT_EQ(f.welcome.options.plan, "none");
        EXPECT_EQ(f.welcome.options.level, 0);
        EXPECT_DOUBLE_EQ(f.welcome.options.history_years, 0.0);
        ASSERT_EQ(f.welcome.subscribed.size(), 1u);
        EXPECT_EQ(f.welcome.subscribed[0], "ES");
      },
      err))
      << err;
}

TEST(Parser, FeedAndSubscribed) {
  {
    auto buf = load("feed.json");
    FrameParser parser;
    std::string err;
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          EXPECT_EQ(f.kind, FrameKind::Feed);
          EXPECT_EQ(f.feed.state, "restarting");
        },
        err))
        << err;
  }
  {
    auto buf = load("subscribed.json");
    FrameParser parser;
    std::string err;
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          EXPECT_EQ(f.kind, FrameKind::Subscribed);
          EXPECT_EQ(f.subscribed.channel, "ticks");
          ASSERT_EQ(f.subscribed.symbols.size(), 1u);
          EXPECT_EQ(f.subscribed.symbols[0], "ES");
        },
        err))
        << err;
  }
}

TEST(Parser, Flash) {
  auto buf = load("flash.json");
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        EXPECT_EQ(f.kind, FrameKind::Flash);
        EXPECT_EQ(f.flash.symbol, "NQ");
        EXPECT_NE(f.flash.raw_json().find("\"size\":3"), std::string_view::npos);
      },
      err))
      << err;
}

TEST(Parser, OptionChain) {
  auto buf = load("chain.json");
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        EXPECT_EQ(f.kind, FrameKind::OptionChain);
        EXPECT_EQ(f.chain.symbol, "SPY");
        EXPECT_EQ(f.chain.count, 2u);
        ASSERT_EQ(f.chain.rows.size(), 2u);
        const auto& r0 = f.chain.rows[0];
        EXPECT_DOUBLE_EQ(r0.strike, 600);
        EXPECT_EQ(r0.right, "C");
        EXPECT_EQ(r0.expiry, "2026-09-18");
        EXPECT_DOUBLE_EQ(r0.bid.value(), 3.1);
        EXPECT_DOUBLE_EQ(r0.ask.value(), 3.3);
        EXPECT_DOUBLE_EQ(r0.last.value(), 3.2);
        EXPECT_DOUBLE_EQ(r0.volume.value(), 1200);
        EXPECT_DOUBLE_EQ(r0.open_interest.value(), 4500);
        EXPECT_DOUBLE_EQ(r0.iv.value(), 0.21);
        EXPECT_DOUBLE_EQ(r0.iv_error.value(), 0.0);
        EXPECT_DOUBLE_EQ(r0.delta.value(), 0.52);
        EXPECT_DOUBLE_EQ(r0.gamma.value(), 0.011);
        EXPECT_DOUBLE_EQ(r0.theta.value(), -0.05);
        EXPECT_DOUBLE_EQ(r0.vega.value(), 0.18);
        EXPECT_DOUBLE_EQ(r0.rho.value(), 0.07);
        EXPECT_DOUBLE_EQ(r0.vanna.value(), 0.001);
        EXPECT_DOUBLE_EQ(r0.charm.value(), -0.002);
        EXPECT_DOUBLE_EQ(r0.vomma.value(), 0.003);
        EXPECT_DOUBLE_EQ(r0.veta.value(), 0.004);
        const auto& r1 = f.chain.rows[1];
        EXPECT_DOUBLE_EQ(r1.strike, 605);
        EXPECT_FALSE(r1.volume.has_value());
        EXPECT_DOUBLE_EQ(r1.iv_error.value(), 100.0);
      },
      err))
      << err;
}

TEST(Parser, BatchArray) {
  auto buf = load("batch.json");
  FrameParser parser;
  std::string err;
  std::vector<FrameKind> kinds;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        kinds.push_back(f.kind);
        if (f.kind == FrameKind::Tick) {
          EXPECT_DOUBLE_EQ(f.tick.price, 5283.25);
        } else if (f.kind == FrameKind::Bbo) {
          EXPECT_EQ(f.bbo.bid_size, 6);
        }
      },
      err))
      << err;
  ASSERT_EQ(kinds.size(), 2u);
  EXPECT_EQ(kinds[0], FrameKind::Tick);
  EXPECT_EQ(kinds[1], FrameKind::Bbo);
}

TEST(Parser, MalformedJsonFails) {
  auto buf = load("malformed.json");
  FrameParser parser;
  std::string err;
  bool called = false;
  EXPECT_FALSE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame&) { called = true; }, err));
  EXPECT_FALSE(err.empty());
  EXPECT_FALSE(called);
}

TEST(Parser, UnknownTypeIsIgnoredKind) {
  auto buf = simdjson::padded_string(
      std::string("{\"type\":\"something_new\",\"x\":1}"));
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        EXPECT_EQ(f.kind, FrameKind::Unknown);
        EXPECT_EQ(f.raw_json(), "{\"type\":\"something_new\",\"x\":1}");
      },
      err))
      << err;
}

TEST(Parser, ReuseClearsStateBetweenFrames) {
  FrameParser parser;
  std::string err;
  {
    auto buf = load("book.json");
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) { EXPECT_EQ(f.book.bids.size(), 2u); }, err))
        << err;
  }
  {
    auto buf = load("tick.json");
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          EXPECT_EQ(f.kind, FrameKind::Tick);
          EXPECT_TRUE(f.book.bids.empty());
        },
        err))
        << err;
  }
}

TEST(Parser, ExtraControlFrames) {
  {
    auto buf = load("warning_option_tape_lagged.json");
    FrameParser parser;
    std::string err;
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          EXPECT_EQ(f.kind, FrameKind::Warning);
          EXPECT_EQ(f.warning.code, "option_tape_lagged");
          EXPECT_EQ(f.warning.dropped, 42);
        },
        err))
        << err;
  }
  {
    auto buf = load("error_unknown_symbol.json");
    FrameParser parser;
    std::string err;
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          EXPECT_EQ(f.kind, FrameKind::Error);
          EXPECT_EQ(f.error.code, "unknown_symbol");
          EXPECT_EQ(f.error.message, "ZZZZ is not a streamable symbol");
        },
        err))
        << err;
  }
  {
    auto buf = load("error_symbol_limit.json");
    FrameParser parser;
    std::string err;
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          EXPECT_EQ(f.kind, FrameKind::Error);
          EXPECT_EQ(f.error.code, "symbol_limit_reached");
        },
        err))
        << err;
  }
}

TEST(Parser, BookNumberFormats) {
  // Exercises the SWAR digit scanner: whole numbers, negatives, short/long fractions,
  // 8-digit chunk, exponent fallback and whitespace fallback.
  const std::string json =
      R"({"type":"book","symbol":"ES","bids":[[12345678,10],[5300.25,0],[1.5,123]],"asks":[[5300.125,7],[-19.75,3],[2.12345678,99]],"imbalance":-0.5,"ts":1749556800})";
  simdjson::padded_string buf(json);
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        EXPECT_EQ(f.kind, FrameKind::Book);
        ASSERT_EQ(f.book.bids.size(), 3u);
        ASSERT_EQ(f.book.asks.size(), 3u);
        EXPECT_DOUBLE_EQ(f.book.bids[0].price, 12345678.0);
        EXPECT_EQ(f.book.bids[0].size, 10);
        EXPECT_DOUBLE_EQ(f.book.bids[1].price, 5300.25);
        EXPECT_DOUBLE_EQ(f.book.bids[2].price, 1.5);
        EXPECT_EQ(f.book.bids[2].size, 123);
        EXPECT_DOUBLE_EQ(f.book.asks[0].price, 5300.125);
        EXPECT_EQ(f.book.asks[0].size, 7);
        EXPECT_DOUBLE_EQ(f.book.asks[1].price, -19.75);
        EXPECT_EQ(f.book.asks[1].size, 3);
        EXPECT_NEAR(f.book.asks[2].price, 2.12345678, 1e-9);
        EXPECT_EQ(f.book.asks[2].size, 99);
        EXPECT_DOUBLE_EQ(f.book.imbalance, -0.5);
        EXPECT_EQ(f.book.ts, 1749556800);
      },
      err))
      << err;
}

TEST(Parser, PrettyPrintedBookFallsBack) {
  // Whitespace breaks the compact fast path; the on-demand parser must handle it.
  const std::string json =
      "{ \"type\" : \"book\", \"symbol\": \"ES\", \"bids\": [ [ 100.5 , 2 ] ], \"asks\": [ [ 101.0 , 1 ] ], \"imbalance\": 0.1, \"ts\": 5 }";
  simdjson::padded_string buf(json);
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        EXPECT_EQ(f.kind, FrameKind::Book);
        ASSERT_EQ(f.book.bids.size(), 1u);
        EXPECT_DOUBLE_EQ(f.book.bids[0].price, 100.5);
        EXPECT_EQ(f.book.bids[0].size, 2);
        EXPECT_DOUBLE_EQ(f.book.asks[0].price, 101.0);
        EXPECT_DOUBLE_EQ(f.book.imbalance, 0.1);
        EXPECT_EQ(f.book.ts, 5);
      },
      err))
      << err;
}

TEST(Parser, LargeBookFrame) {
  std::string json = "{\"type\":\"book\",\"symbol\":\"ES\",\"bids\":[";
  for (int i = 0; i < 400; ++i) {
    if (i) json += ",";
    json += "[" + std::to_string(5300.0 - i * 0.25) + "," + std::to_string(10 + i) + "]";
  }
  json += "],\"asks\":[";
  for (int i = 0; i < 400; ++i) {
    if (i) json += ",";
    json += "[" + std::to_string(5300.25 + i * 0.25) + "," + std::to_string(20 + i) + "]";
  }
  json += "],\"imbalance\":0.05,\"ts\":1749556800}";
  simdjson::padded_string buf(json);
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        EXPECT_EQ(f.kind, FrameKind::Book);
        ASSERT_EQ(f.book.bids.size(), 400u);
        ASSERT_EQ(f.book.asks.size(), 400u);
        EXPECT_DOUBLE_EQ(f.book.bids[399].price, 5300.0 - 399 * 0.25);
        EXPECT_EQ(f.book.bids[399].size, 10 + 399);
        EXPECT_DOUBLE_EQ(f.book.asks[0].price, 5300.25);
      },
      err))
      << err;
}
