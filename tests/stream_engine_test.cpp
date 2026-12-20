#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <string_view>
#include <vector>

#include "stream_engine.hpp"
#include "tickstream/stream_client.hpp"

namespace {

using namespace tickstream;
using namespace tickstream::detail;
using std::chrono::milliseconds;
using Clock = std::chrono::steady_clock;

struct Harness {
  StreamConfig config;
  StreamStats stats;
  std::vector<std::string> sent;
  std::vector<milliseconds> reconnect_delays;
  std::vector<milliseconds> ping_delays;
  std::vector<milliseconds> liveness_delays;
  int close_transport_calls = 0;
  std::vector<ConnectionEvent> connections;
  std::vector<std::string> frames;
  std::vector<StreamError> errors;
  int connect_calls = 0;
  Clock::time_point now = Clock::time_point{} + std::chrono::seconds(1000);
  std::unique_ptr<StreamEngine> engine;

  explicit Harness(StreamConfig cfg = {}) : config(std::move(cfg)) {
    if (config.api_key.empty()) config.api_key = "sk_test_key";
    EngineHooks hooks;
    hooks.send = [this](std::string_view f) { sent.emplace_back(f); };
    hooks.connect = [this] { ++connect_calls; };
    hooks.schedule_connect = [this](milliseconds d) { reconnect_delays.push_back(d); };
    hooks.schedule_ping = [this](milliseconds d) { ping_delays.push_back(d); };
    hooks.schedule_liveness = [this](milliseconds d) { liveness_delays.push_back(d); };
    hooks.close_transport = [this] { ++close_transport_calls; };
    hooks.now = [this] { return now; };
    hooks.on_connection = [this](const ConnectionEvent& ev) { connections.push_back(ev); };
    hooks.on_frame = [this](ParsedFrame& f) { record(f); };
    hooks.on_error = [this](const StreamError& err) { errors.push_back(err); };
    engine = std::make_unique<StreamEngine>(config, std::move(hooks));
  }

  void record(ParsedFrame& f) {
    switch (f.kind) {
      case FrameKind::Tick:
        frames.push_back("tick:" + std::string(f.tick.symbol) + ":" + std::to_string(f.tick.price));
        break;
      case FrameKind::Bbo:
        frames.push_back("bbo:" + std::string(f.bbo.symbol));
        break;
      case FrameKind::Book:
        frames.push_back("book:" + std::string(f.book.symbol) + ":" + std::to_string(f.book.bids.size()) +
                         ":" + std::to_string(f.book.asks.size()));
        break;
      case FrameKind::L3:
        frames.push_back("l3:" + std::string(f.l3.order_id) + ":" + std::to_string(static_cast<int>(f.l3.action)));
        break;
      case FrameKind::OptionTrade:
        frames.push_back("option_trade:" + std::string(f.option_trade.symbol));
        break;
      case FrameKind::OptionChain:
        frames.push_back("chain:" + std::string(f.chain.symbol) + ":" + std::to_string(f.chain.rows.size()));
        break;
      case FrameKind::Flash:
        frames.push_back("flash:" + std::string(f.flash.symbol));
        break;
      case FrameKind::Welcome:
        frames.push_back("welcome:" + std::string(f.welcome.plan));
        break;
      case FrameKind::Subscribed:
        frames.push_back("subscribed");
        break;
      case FrameKind::Feed:
        frames.push_back("feed:" + std::string(f.feed.state));
        break;
      case FrameKind::Warning:
        frames.push_back("warning:" + std::string(f.warning.code) + ":" + std::to_string(f.warning.dropped));
        break;
      case FrameKind::Error:
        frames.push_back("error:" + std::string(f.error.code));
        break;
      case FrameKind::Pong:
        frames.push_back("pong:" + std::to_string(f.pong.id) + ":" + std::to_string(f.pong.rtt_ns));
        break;
      case FrameKind::Ping:
        frames.push_back("ping");
        break;
      case FrameKind::Unknown:
        frames.push_back("unknown");
        break;
    }
  }

  StreamStats snapshot() const { return engine->stats(); }
};

TEST(StreamEngine, StartEmitsConnectingAndDials) {
  Harness h;
  h.engine->start();
  ASSERT_EQ(h.connections.size(), 1u);
  EXPECT_EQ(h.connections[0].phase, ConnectionEvent::Phase::Connecting);
  EXPECT_FALSE(h.connections[0].resumed);
  EXPECT_EQ(h.connections[0].attempt, 1u);
  EXPECT_EQ(h.connect_calls, 1);
  EXPECT_TRUE(h.sent.empty());
}

TEST(StreamEngine, OpenSendsSubscriptionsAndConnectedEvent) {
  Harness h;
  h.engine->start();
  std::string_view a[] = {"es", "nq"};
  std::string_view b[] = {"NQ"};
  auto id1 = h.engine->subscribe(Channel::Ticks, a);
  auto id2 = h.engine->subscribe(Channel::Book, b);
  EXPECT_TRUE(id1.valid());
  EXPECT_TRUE(id2.valid());
  EXPECT_NE(id1, id2);
  EXPECT_TRUE(h.sent.empty());  // not connected yet

  h.engine->on_opened();
  ASSERT_EQ(h.sent.size(), 2u);
  EXPECT_EQ(h.sent[0], R"({"op":"subscribe","channel":"ticks","symbols":["ES","NQ"]})");
  EXPECT_EQ(h.sent[1], R"({"op":"subscribe","channel":"book","symbols":["NQ"]})");
  ASSERT_EQ(h.connections.size(), 2u);
  EXPECT_EQ(h.connections[1].phase, ConnectionEvent::Phase::Connected);
  EXPECT_FALSE(h.connections[1].resumed);
  EXPECT_EQ(h.connections[1].attempt, 1u);
  ASSERT_EQ(h.ping_delays.size(), 1u);
  EXPECT_EQ(h.ping_delays[0], milliseconds(5000));
}

TEST(StreamEngine, SubscribeValidationAndUnsubscribe) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.sent.clear();

  // Empty symbols: invalid handle, no frame.
  auto bad = h.engine->subscribe(Channel::Ticks, {});
  EXPECT_FALSE(bad.valid());
  EXPECT_TRUE(h.sent.empty());

  std::string_view s[] = {"es"};
  auto id = h.engine->subscribe(Channel::L3, s);
  ASSERT_TRUE(id.valid());
  ASSERT_EQ(h.sent.size(), 1u);
  EXPECT_EQ(h.sent[0], R"({"op":"subscribe","channel":"l3","symbols":["ES"]})");

  h.engine->unsubscribe(id);
  ASSERT_EQ(h.sent.size(), 2u);
  EXPECT_EQ(h.sent[1], R"({"op":"unsubscribe","channel":"l3","symbols":["ES"]})");

  // Unknown/invalid handle is a no-op.
  h.engine->unsubscribe(id);
  h.engine->unsubscribe(SubscriptionId());
  EXPECT_EQ(h.sent.size(), 2u);
}

TEST(StreamEngine, PingProbeAndRtt) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.sent.clear();

  h.engine->on_ping_due();
  ASSERT_EQ(h.sent.size(), 1u);
  EXPECT_EQ(h.sent[0], R"({"op":"ping","id":1})");
  EXPECT_EQ(h.ping_delays.back(), milliseconds(5000));

  h.now += std::chrono::milliseconds(3);
  h.engine->on_text(R"({"type":"pong","id":1})");
  ASSERT_EQ(h.frames.size(), 1u);
  EXPECT_EQ(h.frames[0], "pong:1:3000000");

  // A pong for an unknown id is delivered with rtt 0.
  h.engine->on_text(R"({"type":"pong","id":99})");
  ASSERT_EQ(h.frames.size(), 2u);
  EXPECT_EQ(h.frames[1], "pong:99:0");
}

TEST(StreamEngine, ServerPingAutoPong) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.sent.clear();
  h.engine->on_text(R"({"type":"ping"})");
  ASSERT_EQ(h.sent.size(), 1u);
  EXPECT_EQ(h.sent[0], R"({"op":"pong"})");
  EXPECT_TRUE(h.frames.empty());

  StreamConfig cfg;
  cfg.auto_pong = false;
  Harness h2(cfg);
  h2.engine->start();
  h2.engine->on_opened();
  h2.sent.clear();
  h2.engine->on_text(R"({"type":"ping"})");
  EXPECT_TRUE(h2.sent.empty());
}

TEST(StreamEngine, DispatchAndStats) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  const std::string tick =
      R"({"type":"tick","symbol":"ES","price":5283.25,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})";
  h.engine->on_text(tick);
  ASSERT_EQ(h.frames.size(), 1u);
  EXPECT_EQ(h.frames[0], "tick:ES:5283.250000");
  EXPECT_EQ(h.snapshot().frames_received, 1u);
  EXPECT_EQ(h.snapshot().bytes_received, tick.size());

  h.engine->on_text(R"({"type":"warning","warning":{"code":"ticks_lagged","dropped":12}})");
  ASSERT_EQ(h.frames.size(), 2u);
  EXPECT_EQ(h.frames[1], "warning:ticks_lagged:12");
  EXPECT_EQ(h.snapshot().lag_warnings, 1u);

  h.engine->on_text(R"({"type":"warning","warning":{"code":"l3_lagged","dropped":1}})");
  EXPECT_EQ(h.snapshot().lag_warnings, 2u);

  h.engine->on_text(R"({"type":"error","error":{"code":"plan_required","message":"nope"}})");
  ASSERT_EQ(h.frames.size(), 4u);
  EXPECT_EQ(h.frames[3], "error:plan_required");

  // Unknown type is ignored but counted as a frame.
  h.engine->on_text(R"({"type":"future_thing","x":1})");
  EXPECT_EQ(h.frames.back(), "unknown");
}

TEST(StreamEngine, ParseErrorKeepsConnectionAlive) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.engine->on_text(R"({"type":"tick","symbol":"ES","price":52.)");
  EXPECT_EQ(h.snapshot().parse_errors, 1u);
  ASSERT_EQ(h.errors.size(), 1u);
  EXPECT_EQ(h.errors[0].code, "parse_error");
  h.engine->on_text(R"({"type":"tick","symbol":"ES","price":1,"size":1,"side":"sell","exch":"CME","ts":1,"tsu":1})");
  EXPECT_EQ(h.frames.size(), 1u);
  EXPECT_EQ(h.snapshot().parse_errors, 1u);
  EXPECT_EQ(h.snapshot().frames_received, 1u);
}

TEST(StreamEngine, ReconnectBackoffAndResubscribe) {
  Harness h;
  h.engine->start();
  std::string_view a[] = {"es"};
  std::string_view b[] = {"nq"};
  auto id1 = h.engine->subscribe(Channel::Ticks, a);
  h.engine->subscribe(Channel::Book, b);
  h.engine->on_opened();
  h.sent.clear();
  h.connections.clear();

  // Unsubscribe before the drop: must not be re-sent after reconnect.
  h.engine->unsubscribe(id1);
  ASSERT_EQ(h.sent.size(), 1u);
  h.sent.clear();
  h.engine->on_closed(0, "closed");
  ASSERT_EQ(h.connections.size(), 1u);
  EXPECT_EQ(h.connections[0].phase, ConnectionEvent::Phase::Disconnected);
  ASSERT_EQ(h.reconnect_delays.size(), 1u);
  EXPECT_EQ(h.reconnect_delays[0], milliseconds(1000));

  h.engine->on_connect_due();
  ASSERT_EQ(h.connections.size(), 2u);
  EXPECT_EQ(h.connections[1].phase, ConnectionEvent::Phase::Connecting);
  EXPECT_EQ(h.connections[1].attempt, 2u);

  h.engine->on_opened();
  EXPECT_EQ(h.snapshot().reconnects, 1u);
  bool saw_resumed = false;
  for (const auto& ev : h.connections) {
    if (ev.phase == ConnectionEvent::Phase::Connected && ev.resumed) saw_resumed = true;
  }
  EXPECT_TRUE(saw_resumed);
  // Only the active subscription (book) is re-sent.
  ASSERT_EQ(h.sent.size(), 1u);
  EXPECT_EQ(h.sent[0], R"({"op":"subscribe","channel":"book","symbols":["NQ"]})");
}

TEST(StreamEngine, BackoffGrowsCapsAndResets) {
  StreamConfig cfg;
  cfg.reconnect_max_backoff = milliseconds(3000);
  Harness h(cfg);
  h.engine->start();

  h.engine->on_open_failed("open failed");
  h.engine->on_connect_due();
  h.engine->on_open_failed("open failed");
  h.engine->on_connect_due();
  h.engine->on_open_failed("open failed");
  h.engine->on_connect_due();
  h.engine->on_open_failed("open failed");
  ASSERT_EQ(h.reconnect_delays.size(), 4u);
  EXPECT_EQ(h.reconnect_delays[0], milliseconds(1000));
  EXPECT_EQ(h.reconnect_delays[1], milliseconds(2000));
  EXPECT_EQ(h.reconnect_delays[2], milliseconds(3000));
  EXPECT_EQ(h.reconnect_delays[3], milliseconds(3000));

  // Success resets the backoff.
  h.engine->on_connect_due();
  h.engine->on_opened();
  h.engine->on_closed(0, "closed");
  ASSERT_EQ(h.reconnect_delays.size(), 5u);
  EXPECT_EQ(h.reconnect_delays[4], milliseconds(1000));
}

TEST(StreamEngine, BackoffCannotWrapNegative) {
  StreamConfig cfg;
  cfg.reconnect_min_backoff = milliseconds::max() / 2 + milliseconds(1);
  cfg.reconnect_max_backoff = milliseconds::max();
  Harness h(cfg);
  h.engine->start();
  h.engine->on_open_failed("first");
  h.engine->on_connect_due();
  h.engine->on_open_failed("second");
  ASSERT_EQ(h.reconnect_delays.size(), 2u);
  EXPECT_GT(h.reconnect_delays[0], milliseconds::zero());
  EXPECT_GE(h.reconnect_delays[1], h.reconnect_delays[0]);
  EXPECT_LE(h.reconnect_delays[1], std::chrono::duration_cast<milliseconds>(Clock::duration::max()));
}

TEST(StreamEngine, ConnectionLimitBackoffSurvivesRejectedUpgrades) {
  StreamConfig cfg;
  cfg.reconnect_min_backoff = std::chrono::seconds(45);
  cfg.reconnect_max_backoff = std::chrono::seconds(100);
  Harness h(cfg);
  h.engine->start();
  for (int i = 0; i < 3; ++i) {
    h.engine->on_opened();
    h.engine->on_closed(4029, "");
    h.engine->on_connect_due();
  }
  EXPECT_EQ(h.reconnect_delays, (std::vector<milliseconds>{milliseconds(45000),
                                                         milliseconds(90000),
                                                         milliseconds(100000)}));
  h.engine->on_opened();
  h.engine->on_closed(1000, "closed normally");
  EXPECT_EQ(h.reconnect_delays.back(), milliseconds(45000));
}

TEST(StreamEngine, ConnectionLimitCoolingIsNotShortenedByJitter) {
  StreamConfig cfg;
  cfg.reconnect_min_backoff = milliseconds(1);
  cfg.reconnect_max_backoff = milliseconds(2);
  cfg.reconnect_jitter = 1.0;
  Harness h(cfg);
  h.engine->start();
  h.engine->on_opened();
  h.engine->on_closed(4029, "");
  EXPECT_EQ(h.reconnect_delays, (std::vector<milliseconds>{milliseconds(45000)}));
}

TEST(StreamEngine, ReconnectThrottleFrameSurvivesGenericCloseAndBeatsJitter) {
  StreamConfig cfg;
  cfg.reconnect_min_backoff = milliseconds(1);
  cfg.reconnect_max_backoff = milliseconds(2);
  cfg.reconnect_jitter = 1.0;
  Harness h(cfg);
  h.engine->start();
  h.engine->on_opened();
  h.engine->on_text(
      R"({"type":"error","error":{"code":"reconnecting_too_fast","message":"wait a minute"}})");
  EXPECT_EQ(h.frames, (std::vector<std::string>{"error:reconnecting_too_fast"}));
  EXPECT_TRUE(h.reconnect_delays.empty());
  h.engine->on_closed(4029, "too_many_connections");
  EXPECT_EQ(h.reconnect_delays, (std::vector<milliseconds>{milliseconds(60000)}));
  h.engine->on_connect_due();
  h.engine->on_opened();
  h.engine->on_closed(1000, "closed normally");
  EXPECT_EQ(h.reconnect_delays.back(), milliseconds(1));
}

TEST(StreamEngine, ReconnectThrottleOnOpenFailureWaitsOneMinute) {
  Harness h;
  h.engine->start();
  h.engine->on_open_failed("reconnecting_too_fast");
  EXPECT_EQ(h.reconnect_delays, (std::vector<milliseconds>{milliseconds(60000)}));
}

TEST(StreamEngine, AutoReconnectDisabledStops) {
  StreamConfig cfg;
  cfg.auto_reconnect = false;
  Harness h(cfg);
  h.engine->start();
  h.engine->on_opened();
  h.engine->on_closed(0, "closed");
  EXPECT_TRUE(h.reconnect_delays.empty());
  h.connections.clear();
  h.engine->on_connect_due();
  EXPECT_TRUE(h.connections.empty());
}

TEST(StreamEngine, StopSilencesEngine) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.frames.clear();
  h.sent.clear();
  h.connections.clear();
  h.engine->stop();
  h.engine->on_text(R"({"type":"tick","symbol":"ES","price":1,"size":1,"side":"buy","exch":"CME","ts":1,"tsu":1})");
  h.engine->on_closed(0, "closed");
  h.engine->on_ping_due();
  EXPECT_TRUE(h.frames.empty());
  EXPECT_TRUE(h.sent.empty());
  EXPECT_TRUE(h.connections.empty());
  EXPECT_TRUE(h.reconnect_delays.empty());
}

TEST(StreamEngine, DisconnectCarriesReason) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.connections.clear();
  h.engine->on_closed(4029, "too_many_connections");
  ASSERT_EQ(h.connections.size(), 1u);
  EXPECT_EQ(h.connections[0].phase, ConnectionEvent::Phase::Disconnected);
  EXPECT_EQ(h.connections[0].close_code, 4029);
  EXPECT_EQ(h.connections[0].reason, "too_many_connections");
}

TEST(StreamEngine, LivenessTimeoutReconnects) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  ASSERT_FALSE(h.liveness_delays.empty());
  EXPECT_EQ(h.liveness_delays.back(), milliseconds(45000));
  h.liveness_delays.clear();
  h.connections.clear();

  // Activity during the window keeps the connection alive and reschedules remaining.
  h.now += milliseconds(20000);
  h.engine->on_text(R"({"type":"tick","symbol":"ES","price":1,"size":1,"side":"buy","exch":"CME","ts":1,"tsu":1})");
  h.now += milliseconds(25000);
  h.engine->on_liveness_due();
  EXPECT_EQ(h.close_transport_calls, 0);
  EXPECT_TRUE(h.connections.empty());
  ASSERT_EQ(h.liveness_delays.size(), 1u);
  EXPECT_EQ(h.liveness_delays[0], milliseconds(20000));

  // No activity for full timeout: treated as a disconnect and scheduled for reconnect.
  h.now += milliseconds(20000);
  h.engine->on_liveness_due();
  EXPECT_EQ(h.close_transport_calls, 1);
  ASSERT_EQ(h.connections.size(), 1u);
  EXPECT_EQ(h.connections[0].phase, ConnectionEvent::Phase::Disconnected);
  EXPECT_EQ(h.connections[0].reason, "liveness_timeout");
  ASSERT_EQ(h.reconnect_delays.size(), 1u);
  EXPECT_EQ(h.reconnect_delays[0], milliseconds(1000));
  EXPECT_EQ(h.snapshot().liveness_timeouts, 1u);
}

TEST(StreamEngine, LivenessDisabledByZero) {
  StreamConfig cfg;
  cfg.liveness_timeout = milliseconds(0);
  Harness h(cfg);
  h.engine->start();
  h.engine->on_opened();
  EXPECT_TRUE(h.liveness_delays.empty());
  h.engine->on_liveness_due();
  EXPECT_EQ(h.close_transport_calls, 0);
  EXPECT_TRUE(h.reconnect_delays.empty());
}

TEST(StreamEngine, JitterWithinBounds) {
  StreamConfig cfg;
  cfg.reconnect_min_backoff = milliseconds(1000);
  cfg.reconnect_max_backoff = milliseconds(1000);
  cfg.reconnect_jitter = 0.5;
  Harness h(cfg);
  h.engine->start();
  h.engine->on_open_failed("x");
  ASSERT_EQ(h.reconnect_delays.size(), 1u);
  EXPECT_GE(h.reconnect_delays[0].count(), 500);
  EXPECT_LE(h.reconnect_delays[0].count(), 1000);
  // Deterministic across a fresh engine with the same seed.
  Harness h2(cfg);
  h2.engine->start();
  h2.engine->on_open_failed("x");
  ASSERT_EQ(h2.reconnect_delays.size(), 1u);
  EXPECT_EQ(h.reconnect_delays[0], h2.reconnect_delays[0]);
}

TEST(StreamEngine, ChannelFrameStatsAndUnknown) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.engine->on_text(R"({"type":"tick","symbol":"ES","price":1,"size":1,"side":"buy","exch":"CME","ts":1,"tsu":1})");
  h.engine->on_text(R"({"type":"tick","symbol":"ES","price":2,"size":1,"side":"sell","exch":"CME","ts":1,"tsu":1})");
  h.engine->on_text(R"({"type":"bbo","symbol":"ES","bid":1,"ask":2,"bid_size":1,"ask_size":1,"ts":1,"tsu":1})");
  h.engine->on_text(R"({"type":"book","symbol":"ES","bids":[[1,1]],"asks":[[2,1]],"imbalance":0,"ts":1})");
  h.engine->on_text(R"({"type":"mystery","x":1})");
  const StreamStats st = h.snapshot();
  EXPECT_EQ(st.channel_frames[static_cast<int>(Channel::Ticks)], 2u);
  EXPECT_EQ(st.channel_frames[static_cast<int>(Channel::Book)], 2u);
  EXPECT_EQ(st.unknown_frames, 1u);
  EXPECT_EQ(st.frames_received, 5u);
}

TEST(StreamEngine, HandlerExceptionCounter) {
  Harness h;
  h.engine->note_handler_exception();
  EXPECT_EQ(h.snapshot().handler_exceptions, 1u);
}

TEST(StreamEngine, BuildUrl) {
  StreamConfig cfg;
  cfg.api_key = "sk_live_a b";
  Harness h(cfg);
  EXPECT_EQ(h.engine->build_url(), "wss://stream.tick-stream.xyz/v1/stream?key=sk_live_a%20b");

  StreamConfig plain;
  plain.api_key = "k";
  plain.tls = false;
  plain.host = "127.0.0.1";
  plain.port = 8080;
  Harness h2(plain);
  EXPECT_EQ(h2.engine->build_url(), "ws://127.0.0.1:8080/v1/stream?key=k");
}

TEST(StreamEngine, InvalidChannelRejected) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.sent.clear();
  std::string_view syms[] = {"ES"};
  auto id = h.engine->subscribe(static_cast<Channel>(255), syms);
  EXPECT_FALSE(id.valid());
  EXPECT_TRUE(h.sent.empty());
}

TEST(StreamEngine, SubscriptionRefCountAndDedup) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.sent.clear();
  std::string_view s1[] = {"es", "ES", "nq"};
  auto id1 = h.engine->subscribe(Channel::Ticks, s1);
  ASSERT_TRUE(id1.valid());
  ASSERT_EQ(h.sent.size(), 1u);
  EXPECT_EQ(h.sent[0], R"({"op":"subscribe","channel":"ticks","symbols":["ES","NQ"]})");

  // Overlapping handle for ES must not re-send subscribe.
  std::string_view s2[] = {"ES"};
  auto id2 = h.engine->subscribe(Channel::Ticks, s2);
  ASSERT_TRUE(id2.valid());
  EXPECT_EQ(h.sent.size(), 1u);

  // Removing id2 leaves ES active because id1 still holds a ref.
  h.engine->unsubscribe(id2);
  EXPECT_EQ(h.sent.size(), 1u);

  // Removing id1 unsubscribes both ES and NQ.
  h.engine->unsubscribe(id1);
  ASSERT_EQ(h.sent.size(), 2u);
  EXPECT_EQ(h.sent[1], R"({"op":"unsubscribe","channel":"ticks","symbols":["ES","NQ"]})");
}

TEST(StreamEngine, PingIntervalZeroDoesNotSpin) {
  StreamConfig cfg;
  cfg.ping_interval = milliseconds(0);
  Harness h(cfg);
  h.engine->start();
  h.engine->on_opened();
  EXPECT_TRUE(h.ping_delays.empty());
  h.engine->on_ping_due();
  EXPECT_TRUE(h.sent.empty());
}

TEST(StreamEngine, DuplicateDisconnectIsIdempotent) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.connections.clear();
  h.engine->on_closed(1000, "first");
  h.engine->on_closed(0, "second");
  EXPECT_EQ(h.connections.size(), 1u);
  EXPECT_EQ(h.connections[0].close_code, 1000);
  EXPECT_EQ(h.connections[0].reason, "first");
  EXPECT_EQ(h.reconnect_delays.size(), 1u);
}

TEST(StreamEngine, StopInsideConnectedCallbackDoesNotArmTimers) {
  Harness h;
  std::unique_ptr<StreamEngine> e;
  EngineHooks hooks;
  hooks.send = [&](std::string_view f) { h.sent.emplace_back(f); };
  hooks.schedule_ping = [&](milliseconds d) { h.ping_delays.push_back(d); };
  hooks.schedule_liveness = [&](milliseconds d) { h.liveness_delays.push_back(d); };
  hooks.on_connection = [&](const ConnectionEvent& ev) {
    if (ev.phase == ConnectionEvent::Phase::Connected) e->stop();
  };
  e = std::make_unique<StreamEngine>(h.config, std::move(hooks));
  e->start();
  e->on_opened();
  EXPECT_TRUE(h.ping_delays.empty());
  EXPECT_TRUE(h.liveness_delays.empty());
}

TEST(StreamEngine, DisconnectDuringAutoPongStopsDispatchOfOldBatch) {
  StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  std::unique_ptr<StreamEngine> engine;
  int delivered_frames = 0;
  int disconnects = 0;
  EngineHooks hooks;
  // The transport disconnects synchronously when its control write queue is full.
  hooks.send = [&](std::string_view) { engine->on_closed(0, "write_queue_overflow"); };
  hooks.on_connection = [&](const ConnectionEvent& ev) {
    if (ev.phase == ConnectionEvent::Phase::Disconnected) ++disconnects;
  };
  hooks.on_frame = [&](ParsedFrame&) { ++delivered_frames; };
  engine = std::make_unique<StreamEngine>(std::move(cfg), std::move(hooks));
  engine->start();
  engine->on_opened();
  engine->on_text(R"([{"type":"ping","id":3},{"type":"future_frame"},false])");
  EXPECT_EQ(disconnects, 1);
  EXPECT_EQ(delivered_frames, 0);
  EXPECT_EQ(engine->stats().frames_received, 1u);
  EXPECT_EQ(engine->stats().parse_errors, 0u);
}

TEST(StreamEngine, ServerPingEchoesId) {
  Harness h;
  h.engine->start();
  h.engine->on_opened();
  h.sent.clear();
  h.engine->on_text(R"({"type":"ping","id":42})");
  ASSERT_EQ(h.sent.size(), 1u);
  EXPECT_EQ(h.sent[0], R"({"op":"pong","id":42})");
}

TEST(StreamEngine, BuildTargetHandlesExistingQuery) {
  StreamConfig cfg;
  cfg.api_key = "k";
  cfg.path = "/v1/stream?symbols=ES";
  Harness h(cfg);
  EXPECT_EQ(h.engine->build_target(), "/v1/stream?symbols=ES&key=k");
}

}  // namespace
