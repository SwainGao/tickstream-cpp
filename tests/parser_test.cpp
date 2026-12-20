#include <gtest/gtest.h>
#include <simdjson.h>

#include <bit>
#include <cmath>
#include <cstdlib>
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
        EXPECT_EQ(f.book.bids[399].price, 5300.0 - 399 * 0.25);
        EXPECT_EQ(f.book.bids[399].size, 10 + 399);
        EXPECT_EQ(f.book.asks[0].price, 5300.25);
      },
      err))
      << err;
}

TEST(Parser, ExactPriceParitySweep) {
  // Bit-exact IEEE-754 parity between fast-path book scanner and strtod/std::from_chars.
  const char* price_strs[] = {
      "0",      "0.0",       "100",    "100.1",  "100.25",   "1.14",        "1.70",
      "1.19",   "7372.75",   "-12.35", "-0.05",  "2.12345678", "0.00000005", "12345678",
      "99.99",  "1.0000001", "1234567.89012345",
  };
  std::string json = R"({"type":"book","symbol":"6E","bids":[)";
  for (std::size_t i = 0; i < std::size(price_strs); ++i) {
    if (i) json += ',';
    json += '[';
    json += price_strs[i];
    json += ",10]";
  }
  json += R"(],"asks":[[1.15,10000000]],"imbalance":0.14,"ts":1749556800,"tsu":1749556800412000})";
  simdjson::padded_string buf(json);
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        ASSERT_EQ(f.kind, FrameKind::Book);
        ASSERT_EQ(f.book.bids.size(), std::size(price_strs));
        for (std::size_t i = 0; i < std::size(price_strs); ++i) {
          const double expected = std::strtod(price_strs[i], nullptr);
          EXPECT_EQ(f.book.bids[i].price, expected) << "index=" << i << " str=" << price_strs[i];
        }
        EXPECT_EQ(f.book.asks[0].price, std::strtod("1.15", nullptr));
        // 8-digit integer size (regression test for kInvPow10[8] OOB read).
        EXPECT_EQ(f.book.asks[0].size, 10000000);
        EXPECT_EQ(f.book.imbalance, std::strtod("0.14", nullptr));
        EXPECT_EQ(f.book.tsu, 1749556800412000LL);
      },
      err))
      << err;
}

TEST(Parser, EightDigitIntAndFallbacks) {
  // 8-digit integer, 19-digit integer, >8 fractional digits, exponent, escaped string.
  const std::string json =
      R"({"type":"book","symbol":"ES","bids":[[100.123456789,12345678],[1.5e2,99999999]],"asks":[[1e-4,1]],"imbalance":0,"ts":12345678})";
  simdjson::padded_string buf(json);
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        ASSERT_EQ(f.kind, FrameKind::Book);
        ASSERT_EQ(f.book.bids.size(), 2u);
        EXPECT_EQ(f.book.bids[0].price, std::strtod("100.123456789", nullptr));
        EXPECT_EQ(f.book.bids[0].size, 12345678);
        EXPECT_EQ(f.book.bids[1].price, 150.0);
        EXPECT_EQ(f.book.bids[1].size, 99999999);
        EXPECT_EQ(f.book.asks[0].price, std::strtod("1e-4", nullptr));
        EXPECT_EQ(f.book.ts, 12345678);
      },
      err))
      << err;
}

TEST(Parser, DirtyPaddingNoOverread) {
  const std::string json =
      R"({"type":"book","symbol":"ES","bids":[[100.14,1234]],"asks":[[100.15,5678]],"imbalance":0.1,"ts":1749556800})";
  std::string buf = json;
  buf.append(simdjson::SIMDJSON_PADDING, '9');  // intentionally dirty non-zero padding
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      buf.data(), json.size(), buf.size(),
      [&](const ParsedFrame& f) {
        ASSERT_EQ(f.kind, FrameKind::Book);
        EXPECT_EQ(f.book.bids[0].price, std::strtod("100.14", nullptr));
        EXPECT_EQ(f.book.bids[0].size, 1234);
        EXPECT_EQ(f.book.asks[0].size, 5678);
        EXPECT_EQ(f.book.ts, 1749556800);
      },
      err))
      << err;
}

TEST(Parser, InvalidJsonNumbersRejected) {
  const char* bad[] = {
      R"({"type":"book","symbol":"ES","bids":[[+10,1]],"asks":[],"ts":1})",
      R"({"type":"book","symbol":"ES","bids":[[10.,1]],"asks":[],"ts":1})",
      R"({"type":"book","symbol":"ES","bids":[[01,1]],"asks":[],"ts":1})",
      R"({"type":"tick","symbol":"ES","price":nan,"size":1,"side":"buy","ts":1})",
      R"({"type":"tick","symbol":"ES","price":inf,"size":1,"side":"buy","ts":1})",
  };
  FrameParser parser;
  for (const char* s : bad) {
    simdjson::padded_string buf{std::string_view{s}};
    std::string err;
    EXPECT_FALSE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf), [](const ParsedFrame&) {},
        err))
        << s;
  }
}

TEST(Parser, JsonNullToleratedInOptionChainAndFrames) {
  const std::string chain =
      R"({"type":"option_chain","symbol":"SPY","count":1,"options":[{"strike":500,"right":"C","expiry":"2026-12-18","bid":null,"ask":2.5,"iv":null,"delta":0.45}]})";
  simdjson::padded_string buf(chain);
  FrameParser parser;
  std::string err;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](const ParsedFrame& f) {
        ASSERT_EQ(f.kind, FrameKind::OptionChain);
        ASSERT_EQ(f.chain.rows.size(), 1u);
        EXPECT_FALSE(f.chain.rows[0].bid.has_value());
        ASSERT_TRUE(f.chain.rows[0].ask.has_value());
        EXPECT_EQ(*f.chain.rows[0].ask, 2.5);
        EXPECT_FALSE(f.chain.rows[0].iv.has_value());
        ASSERT_TRUE(f.chain.rows[0].delta.has_value());
      },
      err))
      << err;

  const std::string tick =
      R"({"type":"tick","symbol":"ES","price":5200.14,"size":2,"side":null,"exch":null,"ts":1,"tsu":2})";
  simdjson::padded_string tbuf(tick);
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(tbuf.data()), tbuf.size(), capacity_of(tbuf),
      [&](const ParsedFrame& f) {
        ASSERT_EQ(f.kind, FrameKind::Tick);
        EXPECT_EQ(f.tick.price, std::strtod("5200.14", nullptr));
        EXPECT_EQ(f.tick.side, Side::Unknown);
      },
      err))
      << err;
}

TEST(Parser, FlatWarningDroppedUnknownEnumsAndPingId) {
  FrameParser parser;
  std::string err;
  {
    const std::string w = R"({"type":"warning","code":"ticks_lagged","dropped":77})";
    simdjson::padded_string buf(w);
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          ASSERT_EQ(f.kind, FrameKind::Warning);
          EXPECT_EQ(f.warning.code, "ticks_lagged");
          EXPECT_EQ(f.warning.dropped, 77);
        },
        err));
  }
  {
    const std::string l3 =
        R"({"type":"l3","symbol":"ES","action":"cancel","side":"X","price":100.1,"size":1,"ts":1,"ns":2})";
    simdjson::padded_string buf(l3);
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          ASSERT_EQ(f.kind, FrameKind::L3);
          EXPECT_EQ(f.l3.action, L3Action::Unknown);
          EXPECT_EQ(f.l3.side, BookSide::Unknown);
        },
        err));
  }
  {
    const std::string ping = R"({"type":"ping","id":123})";
    simdjson::padded_string buf(ping);
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          ASSERT_EQ(f.kind, FrameKind::Ping);
          EXPECT_TRUE(f.has_ping_id);
          EXPECT_EQ(f.ping_id, 123u);
        },
        err));
  }
  {
    const std::string welcome =
        R"({"type":"welcome","plan":"realtime","capabilities":["ticks","book"],"subscribed":["ES"]})";
    simdjson::padded_string buf(welcome);
    ASSERT_TRUE(parser.parse_message(
        const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
        [&](const ParsedFrame& f) {
          ASSERT_EQ(f.kind, FrameKind::Welcome);
          ASSERT_EQ(f.welcome.capabilities.size(), 2u);
          EXPECT_EQ(f.welcome.capabilities[0], "ticks");
          EXPECT_EQ(f.welcome.capabilities[1], "book");
        },
        err));
  }
}

TEST(Parser, FastPathTickBboL3Parity) {
  const std::string compact =
      R"({"type":"tick","symbol":"ES","price":5283.14,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})";
  const std::string pretty =
      R"({ "type": "tick", "symbol": "ES", "price": 5283.14, "size": 3, "side": "buy", "exch": "CME", "ts": 1749556800, "tsu": 1749556800412000 })";
  FrameParser parser;
  std::string err;
  tickstream::Tick a, b;
  simdjson::padded_string cbuf(compact), pbuf(pretty);
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(cbuf.data()), cbuf.size(), capacity_of(cbuf),
      [&](const ParsedFrame& f) { a = f.tick; }, err));
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(pbuf.data()), pbuf.size(), capacity_of(pbuf),
      [&](const ParsedFrame& f) { b = f.tick; }, err));
  EXPECT_EQ(a.price, b.price);
  EXPECT_EQ(a.size, b.size);
  EXPECT_EQ(a.side, b.side);
  EXPECT_EQ(a.ts, b.ts);
  EXPECT_EQ(a.tsu, b.tsu);
}

TEST(Parser, OrderedTickKeepsExactValuesAndBorrowedBytes) {
  struct Case {
    const char* price;
    const char* size;
    const char* ts;
    const char* tsu;
    std::int64_t expected_size;
    std::int64_t expected_ts;
    std::int64_t expected_tsu;
  };
  constexpr Case cases[] = {
      {"5283.14", "3", "1749556800", "1749556800412000", 3, 1749556800, 1749556800412000},
      {"0.00000001", "0", "9", "12", 0, 9, 12},
      {"-0.00", "-10", "-100", "0", -10, -100, 0},
      {"12.34567890123456", "9007199254740993.0", "-9223372036854775808",
       "9223372036854775807", 9007199254740993LL, INT64_MIN, INT64_MAX},
      {"2.5e-8", "10e-1", "1749556800.0", "17495568004120000e-1", 1, 1749556800,
       1749556800412000},
  };
  FrameParser parser;
  std::string err;
  for (const auto& c : cases) {
    for (std::string symbol : {"ES", "LONGER-SYMBOL.123"}) {
      const std::string json = R"({"type":"tick","symbol":")" + symbol +
                               R"(","price":)" + c.price + R"(,"size":)" + c.size +
                               R"(,"side":"sell","exch":"X","ts":)" + c.ts +
                               R"(,"tsu":)" + c.tsu + "} \n";
      std::string buffer = json;
      buffer.append(simdjson::SIMDJSON_PADDING, '9');
      SCOPED_TRACE(json);
      int calls = 0;
      ASSERT_TRUE(parser.parse_message(buffer.data(), json.size(), buffer.size(), [&](auto& f) {
        ++calls;
        ASSERT_EQ(f.kind, FrameKind::Tick);
        EXPECT_EQ(f.tick.symbol, symbol);
        EXPECT_EQ(f.tick.symbol.data(), buffer.data() + 25);
        EXPECT_EQ(f.tick.side, Side::Sell);
        EXPECT_EQ(f.tick.exch, "X");
        EXPECT_EQ(std::bit_cast<std::uint64_t>(f.tick.price),
                  std::bit_cast<std::uint64_t>(std::strtod(c.price, nullptr)));
        EXPECT_EQ(f.tick.size, c.expected_size);
        EXPECT_EQ(f.tick.ts, c.expected_ts);
        EXPECT_EQ(f.tick.tsu, c.expected_tsu);
        EXPECT_EQ(f.tick.raw_json(), json);
        EXPECT_EQ(f.tick.raw_json().data(), buffer.data());
      }, err)) << err;
      EXPECT_EQ(calls, 1);
    }
  }
}

TEST(Parser, OrderedTickRejectsMalformedLookalikesBeforeDispatch) {
  FrameParser parser;
  std::string err;
  for (std::string_view suffix : {
           R"(2.,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})",
           R"(2,"size":03,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})",
           R"(2,"size":3,"side":"bad\q","exch":"CME","ts":1749556800,"tsu":1749556800412000})",
           R"(2,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":9223372036854775808})",
           R"(2,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000)",
       }) {
    std::string json = R"({"type":"tick","symbol":"ES","price":)";
    json += suffix;
    simdjson::padded_string buf(json);
    EXPECT_FALSE(parser.parse_message(buf.data(), buf.size(), capacity_of(buf),
                                      [](auto&) { ADD_FAILURE() << "invalid frame dispatched"; }, err))
        << json;
  }
}

TEST(Parser, TickLayoutCanChangeAfterAnOrderedPrefix) {
  FrameParser parser;
  std::string err;
  for (std::string_view json : {
           R"({"type":"tick","symbol":"SI","price":81.145,"size":7,"side":"sell","tsu":1794809497496241,"ts":1794809497})",
           R"({"type":"tick","symbol":"SI","price":81.145,"size":7,"side":"buy","side":"sell","ts":1794809497,"tsu":1794809497496241})",
           R"({"type":"tick","symbol":"SI","price": 81.145,"size":7,"side":"sell","ts":1794809497,"tsu":1794809497496241})",
           R"({"type":"tick","symbol":"SI","price":81.145,"size":7,"side":"sell","exch":null,"ts":1794809497,"tsu":1794809497496241,"extension":true})",
       }) {
    simdjson::padded_string buf(json);
    SCOPED_TRACE(json);
    int calls = 0;
    ASSERT_TRUE(parser.parse_message(buf.data(), buf.size(), capacity_of(buf), [&](auto& f) {
      ++calls;
      ASSERT_EQ(f.kind, FrameKind::Tick);
      EXPECT_EQ(f.tick.symbol, "SI");
      EXPECT_EQ(f.tick.price, std::strtod("81.145", nullptr));
      EXPECT_EQ(f.tick.size, 7);
      EXPECT_EQ(f.tick.side, Side::Sell);
      EXPECT_TRUE(f.tick.exch.empty());
      EXPECT_EQ(f.tick.ts, 1794809497);
      EXPECT_EQ(f.tick.tsu, 1794809497496241);
      EXPECT_EQ(f.tick.raw_json(), json);
    }, err)) << err;
    EXPECT_EQ(calls, 1);
  }
}

TEST(Parser, EarlyStopBatchReturnsTrue) {
  const std::string batch =
      R"([{"type":"tick","symbol":"ES","price":1,"size":1,"side":"buy","ts":1},{"type":"tick","symbol":"NQ","price":2,"size":2,"side":"sell","ts":2}])";
  simdjson::padded_string buf(batch);
  FrameParser parser;
  std::string err;
  int seen = 0;
  ASSERT_TRUE(parser.parse_message(
      const_cast<char*>(buf.data()), buf.size(), capacity_of(buf),
      [&](ParsedFrame&) -> bool {
        ++seen;
        return false;  // stop early after first frame
      },
      err))
      << err;
  EXPECT_EQ(seen, 1);
}

TEST(Parser, RejectsNarrowingAndFractionalQuantities) {
  FrameParser parser;
  std::string err;
  for (std::string_view json : {
           R"({"type":"l3","snap_i":2147483648})",
           R"({ "type":"l3","snap_rows":-2147483649})",
           R"({"type":"tick","size":-9223372036854775809})",
           R"({"type":"tick","size":3.})",
           R"({"type":"tick","size":9007199254740992.5})",
           R"({"type":"book","bids":[[1.23,3.]],"asks":[]})",
           R"({"type":"option_chain","count":4294967296})",
           R"({"type":"tick","price":1234567890123456.})"}) {
    simdjson::padded_string buf(json);
    EXPECT_FALSE(parser.parse_message(buf.data(), buf.size(), capacity_of(buf),
                                      [](auto&) { ADD_FAILURE() << "invalid frame dispatched"; }, err))
        << json;
  }
}

TEST(Parser, IntegerValuedDecimalsPreserveEveryDigit) {
  FrameParser parser;
  std::string err;
  for (std::string_view json : {
           R"({"type":"tick","size":9007199254740993.0,"ts":-9223372036854775808,"tsu":9223372036854775807})",
           R"({ "type":"tick","size":90071992547409930e-1,"ts":-9223372036854775808,"tsu":9223372036854775807})"}) {
    simdjson::padded_string buf(json);
    int calls = 0;
    ASSERT_TRUE(parser.parse_message(buf.data(), buf.size(), capacity_of(buf), [&](auto& f) {
      ++calls;
      EXPECT_EQ(f.tick.size, 9007199254740993LL);
      EXPECT_EQ(f.tick.ts, INT64_MIN);
      EXPECT_EQ(f.tick.tsu, INT64_MAX);
    }, err)) << err;
    EXPECT_EQ(calls, 1);
  }
}

TEST(Parser, VaryingBookWidthsAndRetainedStorage) {
  FrameParser parser;
  std::string err;
  std::vector<tickstream::Level> expected;
  std::string json = R"({"type":"book","symbol":"NQ","bids":[)";
  for (int i = 0; i < 800; ++i) {
    char price[64];
    std::snprintf(price, sizeof(price), "%.*f", (i / 31) % 10,
                  (i % 47 == 0 ? -1 : 1) * (i * 101.03));
    const auto size = i % 37 == 0 ? 12345678 : i;
    if (i) json += ',';
    json += '[' + std::string(price) + ',' + std::to_string(size) + ']';
    expected.push_back({std::strtod(price, nullptr), size});
  }
  json += R"(],"asks":[[-0.00,1]]})";
  simdjson::padded_string buf(json);
  const tickstream::Level* storage = nullptr;
  for (int pass = 0; pass < 2; ++pass) {
    ASSERT_TRUE(parser.parse_message(buf.data(), buf.size(), capacity_of(buf), [&](auto& f) {
      ASSERT_EQ(f.book.bids.size(), expected.size());
      ASSERT_EQ(f.book.asks.size(), 1u);
      EXPECT_TRUE(std::signbit(f.book.asks[0].price));
      for (std::size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(f.book.bids[i].price, expected[i].price) << i;
        EXPECT_EQ(f.book.bids[i].size, expected[i].size) << i;
      }
      if (pass) { EXPECT_EQ(f.levels.data(), storage); }
      storage = f.levels.data();
      EXPECT_LE(f.levels.capacity(), 2 * f.levels.size());
    }, err)) << err;
    ASSERT_NE(storage, nullptr);
  }
}

TEST(Parser, EscapedKeyAndMixedLayoutReuse) {
  FrameParser parser;
  std::string err;
  const std::string json =
      R"([{"type":"tick","pr\u0069ce":12.34,"size":3e0},{"type":"bbo","bidSize":9,"askSize":7}])";
  simdjson::padded_string buf(json);
  int calls = 0;
  ASSERT_TRUE(parser.parse_message(buf.data(), buf.size(), capacity_of(buf), [&](auto& f) {
    if (++calls == 1) {
      ASSERT_EQ(f.kind, FrameKind::Tick);
      EXPECT_EQ(f.tick.price, 12.34);
      EXPECT_EQ(f.tick.size, 3);
    } else {
      ASSERT_EQ(f.kind, FrameKind::Bbo);
      EXPECT_EQ(f.bbo.bid_size, 9);
      EXPECT_EQ(f.bbo.ask_size, 7);
    }
  }, err)) << err;
  EXPECT_EQ(calls, 2);
}

TEST(Parser, BookLayoutCacheRevalidatesEveryByte) {
  FrameParser parser;
  std::string err;
  for (std::string row : {"[5330.14,03]", "[5330:14,15]", "[5330.14;12]", "[5330.14,1x]",
                          "[5330.14,12}", "[0530.14,12]", "[5\xFF""30.14,12]"}) {
    const std::string json = R"({"type":"book","bids":[[5330.14,12],)" + row +
                             R"(,[5330.25,42]],"asks":[[5340.25,16]],"ts":55})";
    simdjson::padded_string buf(json);
    EXPECT_FALSE(parser.parse_message(buf.data(), buf.size(), capacity_of(buf),
                                      [](auto&) { ADD_FAILURE() << "invalid book dispatched"; }, err))
        << json;
  }
}

TEST(Parser, CountValidationOnlyAppliesToChains) {
  FrameParser parser;
  std::string err;
  simdjson::padded_string buf(std::string_view{
      R"([{"type":"tick","size":5,"count":"external"},{"count":-1,"type":"future"}])"});
  int calls = 0;
  ASSERT_TRUE(parser.parse_message(buf.data(), buf.size(), capacity_of(buf), [&](auto& f) {
    if (++calls == 1) {
      EXPECT_EQ(f.kind, FrameKind::Tick);
      EXPECT_EQ(f.tick.size, 5);
    } else {
      EXPECT_EQ(f.kind, FrameKind::Unknown);
    }
  }, err)) << err;
  EXPECT_EQ(calls, 2);
}

TEST(Parser, AlternatingIntegerAndDecimalBookLayouts) {
  FrameParser parser;
  std::string err;
  simdjson::padded_string buf(std::string_view{
      R"({"type":"book","bids":[[5234,15],[5234,12],[5233.25,18],[5233.14,73],[5232,19],[5231,20]],"asks":[],"ts":1749556800})"});
  int calls = 0;
  ASSERT_TRUE(parser.parse_message(buf.data(), buf.size(), capacity_of(buf), [&](auto& f) {
    ++calls;
    ASSERT_EQ(f.book.bids.size(), 6u);
    const tickstream::Level expected[] = {
        {5234,15}, {5234,12}, {5233.25,18}, {5233.14,73}, {5232,19}, {5231,20}};
    for (std::size_t i = 0; i < std::size(expected); ++i) {
      EXPECT_EQ(f.book.bids[i].price, expected[i].price);
      EXPECT_EQ(f.book.bids[i].size, expected[i].size);
    }
  }, err)) << err;
  EXPECT_EQ(calls, 1);
}
