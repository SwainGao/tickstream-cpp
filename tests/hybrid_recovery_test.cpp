// Exercise both transports with explicit on-wire transitions and no external service.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <optional>
#include <future>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>

#include "tickstream/hybrid_client.hpp"

namespace {
namespace asio = boost::asio;
namespace beast = boost::beast;
namespace http = beast::http;
namespace websocket = beast::websocket;

using tcp = asio::ip::tcp;
using Ws = websocket::stream<tcp::socket>;
using namespace std::chrono;
using namespace tickstream;

constexpr auto kIoTimeout = 3s;
constexpr auto kInterval = 20ms;
constexpr auto kWelcome = R"({"type":"welcome","caps":{"ticks":true},"subscribed":["SI"]})";
constexpr auto kEmptyWelcome = R"({"type":"welcome","caps":{"ticks":true},"subscribed":[]})";
constexpr auto kTicksAck = R"({"type":"subscribed","channel":"ticks","symbols":["SI"]})";

template <typename Predicate>
bool eventually(Predicate predicate, steady_clock::duration timeout = kIoTimeout) {
  const auto deadline = steady_clock::now() + timeout;
  do {
    if (predicate()) return true;
    std::this_thread::sleep_for(1ms);
  } while (steady_clock::now() < deadline);
  return predicate();
}

// The test itself drives the two peers, so withholding a reply or confirmation
// requires no server-thread sleeps or cross-thread socket operations.
class HybridRecovery : public ::testing::Test {
 protected:
  void SetUp() override {
    config_.symbol = "si";
    config_.stream.api_key = config_.rest.api_key = "loopback";
    config_.stream.host = "127.0.0.1";
    config_.stream.port = ws_listener_.local_endpoint().port();
    config_.stream.tls = false;
    config_.stream.ping_interval = 60s;
    config_.stream.liveness_timeout = 0ms;
    config_.stream.connect_timeout = kIoTimeout;
    config_.stream.reconnect_min_backoff = 10ms;
    config_.stream.reconnect_max_backoff = 10ms;
    config_.rest.base_url =
        "http://127.0.0.1:" + std::to_string(http_listener_.local_endpoint().port()) + "/v1";
    config_.rest.timeout = 8s;
    config_.quote_interval = kInterval;
    config_.max_age = 30s;
  }

  // Cancel and drain a timed-out operation before its buffers leave scope.
  template <typename Start, typename Cancel>
  bool run(Start start, Cancel cancel) {
    io_.restart();
    beast::error_code ec;
    bool done = false;
    start([&](beast::error_code result, auto...) {
      ec = result;
      done = true;
    });
    io_.run_for(kIoTimeout);
    if (!done) {
      beast::error_code ignored;
      cancel(ignored);
      io_.restart();
      io_.run();
      ADD_FAILURE() << "loopback peer timed out";
      return false;
    }
    EXPECT_FALSE(ec) << ec.message();
    return !ec;
  }

  bool accept(tcp::acceptor& listener, tcp::socket& peer) {
    return run([&](auto done) { listener.async_accept(peer, done); },
               [&](auto& ec) { listener.cancel(ec); });
  }

  bool upgrade(Ws& peer) {
    if (!accept(ws_listener_, peer.next_layer())) return false;
    beast::flat_buffer buffer;
    http::request<http::string_body> request;
    if (!run([&](auto done) { http::async_read(peer.next_layer(), buffer, request, done); },
             [&](auto& ec) { peer.next_layer().close(ec); })) return false;
    EXPECT_EQ(request.target(), "/v1/stream?symbols=SI&key=loopback");
    return run([&](auto done) { peer.async_accept(request, done); },
               [&](auto& ec) { peer.next_layer().close(ec); });
  }

  bool frame(Ws& peer, const std::string& message) {
    peer.text(true);
    return run([&](auto done) { peer.async_write(asio::buffer(message), done); },
               [&](auto& ec) { peer.next_layer().close(ec); });
  }

  bool request_quote(tcp::socket& peer) {
    return accept(http_listener_, peer) && read_quote(peer);
  }

  bool read_rest(tcp::socket& peer, const char* target) {
    beast::flat_buffer buffer;
    http::request<http::string_body> request;
    if (!run([&](auto done) { http::async_read(peer, buffer, request, done); },
             [&](auto& ec) { peer.close(ec); })) return false;
    EXPECT_EQ(request.method(), http::verb::get);
    EXPECT_EQ(request.target(), target);
    EXPECT_EQ(request[http::field::authorization], "Bearer loopback");
    return true;
  }

  bool read_quote(tcp::socket& peer) { return read_rest(peer, "/v1/quote?symbol=SI"); }

  bool reply(tcp::socket& peer, http::status code, std::string body, bool keep_alive = false) {
    http::response<http::string_body> result{code, 11};
    result.set(http::field::content_type, "application/json");
    result.keep_alive(keep_alive);
    if (code == http::status::too_many_requests) result.set(http::field::retry_after, "30");
    result.body() = std::move(body);
    result.prepare_payload();
    const bool sent = run([&](auto done) { http::async_write(peer, result, done); },
                          [&](auto& ec) { peer.close(ec); });
    if (!keep_alive) {
      beast::error_code ignored;
      peer.close(ignored);
    }
    return sent;
  }

  static std::string tick(double price) {
    const auto us = duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
    return R"({"type":"tick","symbol":"SI","size":3,"side":"buy","exch":"CME","price":)" +
           std::to_string(price) + R"(,"tsu":)" + std::to_string(us) +
           R"(,"ts":)" + std::to_string(us / 1000000) + "}";
  }

  static std::string quote(double bid) {
    const auto s = std::to_string(duration_cast<seconds>(system_clock::now().time_since_epoch()).count());
    return R"({"symbol":"SI","price":32.5,"bid":)" + std::to_string(bid) +
           R"(,"ask":)" + std::to_string(bid + 0.25) + R"(,"ts":)" + s +
           R"(,"quote_ts":)" + s + R"(,"price_ts":)" + s +
           R"(,"delayed":false,"delay_secs":0})";
  }

  void verify_recovery(bool confirm_before_reply);
  void verify_stop_from_handler(bool from_quote);

  asio::io_context io_;
  const tcp::endpoint loopback_{asio::ip::make_address("127.0.0.1"), 0};
  tcp::acceptor ws_listener_{io_, loopback_};
  tcp::acceptor http_listener_{io_, loopback_};
  HybridConfig config_;
};

void HybridRecovery::verify_recovery(bool confirm_before_reply) {
  config_.stop_on_quote_error = true;
  std::atomic<int> callbacks{0};
  HybridClient client(config_, {}, [&](const MarketState&) { ++callbacks; });
  Ws first(io_);
  Ws second(io_);
  tcp::socket http1(io_), late(io_), http3(io_);

  ASSERT_TRUE(client.start());
  ASSERT_TRUE(upgrade(first));
  ASSERT_TRUE(frame(first, kWelcome));
  ASSERT_TRUE(frame(first, tick(32.5)));
  ASSERT_TRUE(request_quote(http1));
  ASSERT_TRUE(reply(http1, http::status::ok, quote(32)));
  ASSERT_TRUE(eventually([&] { return client.snapshot().ready(); }));

  ASSERT_TRUE(request_quote(late));
  EXPECT_EQ(client.snapshot().quote_attempts, 2u);
  first.next_layer().close();
  ASSERT_TRUE(upgrade(second));
  ASSERT_TRUE(frame(second, kEmptyWelcome));
  ASSERT_TRUE(eventually([&] {
    const auto state = client.snapshot();
    return state.connected && state.gap_detected && !state.subscribed;
  }));
  const auto gap = client.snapshot();
  EXPECT_EQ(gap.volume.trades, 0u);
  EXPECT_EQ(gap.trade.ts_us, 0);
  EXPECT_EQ(gap.quote.quote_ts, 0);
  EXPECT_FALSE(gap.ready());

  if (confirm_before_reply) {
    ASSERT_TRUE(frame(second, kTicksAck));
    ASSERT_TRUE(eventually([&] { return client.snapshot().subscribed; }));
  }
  ASSERT_TRUE(reply(late, http::status::ok, quote(80)));
  if (!confirm_before_reply) {
    // Give the worker several polling intervals to try and violate the gate.
    ASSERT_FALSE(eventually([&] {
      const auto state = client.snapshot();
      return state.quote_attempts != 2 || state.quote_successes != 1 ||
             state.failure != HybridFailure::None || callbacks != 1;
    }, 5 * kInterval)) << "unconfirmed reconnect: failure="
                       << static_cast<int>(client.snapshot().failure)
                       << ", attempts=" << client.snapshot().quote_attempts
                       << ", successes=" << client.snapshot().quote_successes;
    ASSERT_TRUE(frame(second, kTicksAck));
  }
  ASSERT_TRUE(eventually([&] {
    const auto state = client.snapshot();
    return state.failure != HybridFailure::None || state.quote_attempts == 3;
  }));
  ASSERT_EQ(client.snapshot().failure, HybridFailure::None);
  ASSERT_TRUE(frame(second, tick(33)));
  ASSERT_TRUE(request_quote(http3));
  // The serial worker is now in a new GET; it has definitely handled the
  // old response, while the new response is still withheld.
  const auto pending = client.snapshot();
  EXPECT_EQ(pending.quote_attempts, 3u);
  EXPECT_EQ(pending.quote_successes, 1u);
  EXPECT_EQ(pending.quote.quote_ts, 0);
  EXPECT_FALSE(pending.quote_fresh);
  EXPECT_EQ(callbacks, 1);
  ASSERT_TRUE(reply(http3, http::status::ok, quote(33)));
  ASSERT_TRUE(eventually([&] {
    const auto state = client.snapshot();
    return state.tick_count == 2 && state.quote_successes == 2 && callbacks == 2;
  }));
  const auto recovered = client.snapshot();
  EXPECT_EQ(recovered.failure, HybridFailure::None);
  EXPECT_TRUE(recovered.subscribed);
  EXPECT_TRUE(recovered.trade_fresh);
  EXPECT_TRUE(recovered.quote_fresh);
  EXPECT_DOUBLE_EQ(recovered.trade.price, 33);
  EXPECT_DOUBLE_EQ(recovered.quote.bid, 33);
  EXPECT_TRUE(recovered.gap_detected);
  EXPECT_FALSE(recovered.ready());
}

TEST_F(HybridRecovery, WaitsForReconfirmationAfterDiscardingLateQuote) {
  verify_recovery(false);
}

TEST_F(HybridRecovery, DiscardsLateQuoteEvenAfterReconfirmation) {
  verify_recovery(true);
}

TEST_F(HybridRecovery, PrepareUsesMappingSocketButWaitsForSubscriptionBeforeQuoting) {
  config_.max_quotes = 1;
  std::vector<RestTransfer> requests;
  std::vector<ConnectTiming> upgrades;
  config_.rest.on_transfer = [&](const RestTransfer& t) { requests.push_back(t); };
  config_.on_connect_timing = [&](const ConnectTiming& t) { upgrades.push_back(t); };
  HybridClient client(config_);
  tcp::socket peer(io_);
  auto result = std::async(std::launch::async, [&] { return client.prepare(); });
  ASSERT_TRUE(accept(http_listener_, peer));
  ASSERT_TRUE(read_rest(peer, "/v1/symbols"));
  ASSERT_TRUE(reply(peer, http::status::ok,
      R"({"futures":[{"symbol":"SI","exchange":"COMEX","contract":"SIH7"}]})", true));
  const auto mapped = result.get();
  ASSERT_TRUE(mapped.ok());
  EXPECT_EQ(mapped->contract, "SIH7");
  EXPECT_FALSE(client.prepare().ok());  // No second request.
  EXPECT_FALSE(client.snapshot().ready());
  EXPECT_EQ(client.snapshot().quote_attempts, 0u);
  Ws ws(io_);
  ASSERT_TRUE(client.start());
  ASSERT_TRUE(upgrade(ws));
  ASSERT_TRUE(frame(ws, kEmptyWelcome));
  ASSERT_TRUE(eventually([&] { return client.snapshot().connected; }));
  EXPECT_FALSE(eventually([&] { return client.snapshot().quote_attempts > 0; }, 3 * kInterval));
  EXPECT_FALSE(client.prepare().ok());
  ASSERT_TRUE(frame(ws, kTicksAck));
  ASSERT_TRUE(read_quote(peer));  // Same accepted TCP socket.
  ASSERT_TRUE(reply(peer, http::status::ok, quote(32)));
  ASSERT_TRUE(eventually([&] { return client.snapshot().polling_done; }));
  EXPECT_EQ(client.snapshot().quote_successes, 1u);
  EXPECT_FALSE(client.snapshot().ready());
  client.stop();
  ASSERT_EQ(requests.size(), 2u);
  EXPECT_EQ(requests[0].new_connections, 1);
  EXPECT_EQ(requests[1].new_connections, 0);
  ASSERT_EQ(upgrades.size(), 1u);
  EXPECT_EQ(upgrades[0].outcome, ConnectTiming::Outcome::Connected);
}

TEST_F(HybridRecovery, PrepareDoesNotRetryOrStartFeedAfterFailure) {
  config_.rest.max_retries = 2;
  config_.rest.timeout = 1s;
  for (auto [status, body] : {
           std::pair{http::status::forbidden, "{}"},
           std::pair{http::status::too_many_requests, "{}"},
           std::pair{http::status::service_unavailable, "{}"},
           std::pair{http::status::ok, R"({"futures":[{"symbol":"ES","contract":"ESH7"}]})"},
           std::pair{http::status::ok, R"({"futures":[{"symbol":"SI","contract":""}]})"},
           std::pair{http::status::ok, R"({"futures":[{"symbol":"SI","contract":"SIH7"},{"symbol":"SI","contract":"SIK7"}]})"}}) {
    HybridClient client(config_);
    tcp::socket peer(io_);
    auto result = std::async(std::launch::async, [&] { return client.prepare(); });
    ASSERT_TRUE(accept(http_listener_, peer));
    ASSERT_TRUE(read_rest(peer, "/v1/symbols"));
    ASSERT_TRUE(reply(peer, status, body));
    const auto mapping = result.get();
    ASSERT_FALSE(mapping.ok());
    EXPECT_EQ(mapping.error().http_status, static_cast<int>(status));
    if (status == http::status::too_many_requests) {
      EXPECT_EQ(mapping.error().retry_after_seconds, 30);
    }
    EXPECT_FALSE(client.start());
    EXPECT_EQ(client.snapshot().quote_attempts, 0u);
  }
}

TEST_F(HybridRecovery, FailedUpgradeStillReportsTimingWhenRetriesAreDisabled) {
  config_.stream.auto_reconnect = false;
  std::vector<ConnectTiming> attempts;
  config_.on_connect_timing = [&](const ConnectTiming& t) { attempts.push_back(t); };
  HybridClient client(config_);
  ASSERT_TRUE(client.start());
  tcp::socket peer(io_);
  ASSERT_TRUE(accept(ws_listener_, peer));
  peer.close();
  ASSERT_TRUE(eventually([&] { return client.snapshot().failure == HybridFailure::Stream; }));
  client.stop();
  ASSERT_EQ(attempts.size(), 1u);
  EXPECT_EQ(attempts[0].outcome, ConnectTiming::Outcome::Failed);
  EXPECT_EQ(client.snapshot().quote_attempts, 0u);
}

TEST_F(HybridRecovery, TransferObserverCanRequestStopWithoutSelfJoinOrPublishing) {
  HybridClient* owner = nullptr;
  config_.rest.on_transfer = [&](const RestTransfer&) { owner->stop(); };
  HybridClient client(config_);
  owner = &client;
  Ws ws(io_);
  tcp::socket peer(io_);
  ASSERT_TRUE(client.start());
  ASSERT_TRUE(upgrade(ws));
  ASSERT_TRUE(frame(ws, kWelcome));
  ASSERT_TRUE(request_quote(peer));
  ASSERT_TRUE(reply(peer, http::status::ok, quote(32)));
  ASSERT_TRUE(eventually([&] { return client.snapshot().polling_done; }));
  client.stop();
  EXPECT_EQ(client.snapshot().quote_successes, 0u);
  EXPECT_EQ(client.snapshot().failure, HybridFailure::None);
}

TEST_F(HybridRecovery, StrategyReadsLiveStateWhileRestReplyIsWithheld) {
  config_.max_age = 2s;
  config_.max_quotes = 2;
  HybridClient client(config_);
  Ws ws(io_);
  tcp::socket first(io_), withheld(io_);
  EXPECT_FALSE(client.try_ready_snapshot());
  ASSERT_TRUE(client.start());
  ASSERT_TRUE(upgrade(ws));
  ASSERT_TRUE(frame(ws, kWelcome));
  ASSERT_TRUE(frame(ws, tick(32.5)));
  ASSERT_TRUE(request_quote(first));
  ASSERT_TRUE(reply(first, http::status::ok, quote(32)));
  ASSERT_TRUE(request_quote(withheld));

  // The second GET has reached the peer and cannot finish until we reply.
  std::optional<MarketState> initial;
  ASSERT_TRUE(eventually([&] {
    initial = client.try_ready_snapshot();
    return initial.has_value();
  }, 250ms));
  EXPECT_EQ(initial->quote_attempts, 2u);
  EXPECT_EQ(initial->quote_successes, 1u);
  EXPECT_DOUBLE_EQ(initial->trade.price, 32.5);

  ASSERT_TRUE(frame(ws, tick(33)));
  ASSERT_TRUE(eventually([&] {
    const auto state = client.try_ready_snapshot();
    return state && state->tick_count == 2u && state->trade.price == 33 &&
           state->quote_successes == 1u && state->quote.bid == 32;
  }, 250ms));
  EXPECT_DOUBLE_EQ(initial->trade.price, 32.5);  // The copy is independent of later ticks.

  ASSERT_TRUE(eventually([&] { return !client.snapshot().quote_fresh; }));
  ASSERT_TRUE(frame(ws, tick(34)));
  ASSERT_TRUE(eventually([&] {
    const auto state = client.snapshot();
    return state.tick_count == 3 && state.trade_fresh;
  }));
  EXPECT_FALSE(client.try_ready_snapshot());

  ASSERT_TRUE(reply(withheld, http::status::ok, quote(34)));
  ASSERT_TRUE(eventually([&] {
    const auto state = client.try_ready_snapshot();
    return state && state->quote.bid == 34;
  }));
  ws.next_layer().close();
  ASSERT_TRUE(eventually([&] { return !client.snapshot().connected; }));
  EXPECT_FALSE(client.try_ready_snapshot());

  client.stop();
  ASSERT_TRUE(client.snapshot().stopped);
  EXPECT_FALSE(client.try_ready_snapshot());
}

TEST_F(HybridRecovery, NewHybridReusesRestSocketButNotSessionState) {
  config_.rest.connection_pool = std::make_shared<RestConnectionPool>();
  config_.max_quotes = 1;  // Finish REST polling without closing the pooled socket.
  tcp::socket http_peer(io_);
  {
    HybridClient old(config_);
    Ws first(io_);
    Ws reconnected(io_);
    ASSERT_TRUE(old.start());
    ASSERT_TRUE(upgrade(first));
    ASSERT_TRUE(frame(first, kEmptyWelcome));
    first.next_layer().close();
    ASSERT_TRUE(upgrade(reconnected));
    ASSERT_TRUE(frame(reconnected, kWelcome));
    ASSERT_TRUE(frame(reconnected, tick(32.5)));
    ASSERT_TRUE(request_quote(http_peer));
    ASSERT_TRUE(reply(http_peer, http::status::ok, quote(32), true));
    ASSERT_TRUE(eventually([&] {
      const auto state = old.snapshot();
      return state.polling_done && state.tick_count == 1 && state.quote_successes == 1;
    }));
    const auto before_stop = old.snapshot();
    EXPECT_TRUE(before_stop.gap_detected);
    EXPECT_EQ(before_stop.quote_attempts, 1u);
    EXPECT_DOUBLE_EQ(before_stop.quote.bid, 32);
    old.stop();
    EXPECT_TRUE(old.snapshot().stopped);
  }

  HybridClient fresh(config_);
  Ws ws(io_);
  ASSERT_TRUE(fresh.start());
  ASSERT_TRUE(upgrade(ws));
  ASSERT_TRUE(frame(ws, kEmptyWelcome));
  ASSERT_TRUE(eventually([&] { return fresh.snapshot().connected; }));
  ASSERT_FALSE(eventually([&] { return fresh.snapshot().quote_attempts != 0; }, 5 * kInterval));
  const auto unconfirmed = fresh.snapshot();
  EXPECT_FALSE(unconfirmed.subscribed);
  EXPECT_FALSE(unconfirmed.gap_detected);
  EXPECT_FALSE(unconfirmed.ready());
  EXPECT_EQ(unconfirmed.tick_count, 0u);
  EXPECT_EQ(unconfirmed.volume.trades, 0u);
  EXPECT_EQ(unconfirmed.trade.ts_us, 0);
  EXPECT_EQ(unconfirmed.quote.quote_ts, 0);
  EXPECT_EQ(unconfirmed.quote_successes, 0u);
  EXPECT_EQ(unconfirmed.last_http, 0);

  ASSERT_TRUE(frame(ws, kTicksAck));
  // Observe the new request on the original accepted socket, not the listener.
  ASSERT_TRUE(read_quote(http_peer));
  EXPECT_EQ(fresh.snapshot().quote_attempts, 1u);
  ASSERT_TRUE(frame(ws, tick(33)));
  ASSERT_TRUE(reply(http_peer, http::status::ok, quote(33)));
  ASSERT_TRUE(eventually([&] { return fresh.snapshot().ready(); }));
  const auto ready = fresh.snapshot();
  EXPECT_EQ(ready.tick_count, 1u);
  EXPECT_EQ(ready.volume.trades, 1u);
  EXPECT_DOUBLE_EQ(ready.trade.price, 33);
  EXPECT_DOUBLE_EQ(ready.quote.bid, 33);
  EXPECT_EQ(ready.quote_successes, 1u);
  EXPECT_EQ(ready.quote_changes, 0u);
  fresh.stop();
}

TEST_F(HybridRecovery, LateUnauthorizedResponseStillTerminatesSession) {
  HybridClient client(config_);
  Ws first(io_);
  Ws second(io_);
  tcp::socket late(io_);

  ASSERT_TRUE(client.start());
  ASSERT_TRUE(upgrade(first));
  ASSERT_TRUE(frame(first, kWelcome));
  ASSERT_TRUE(request_quote(late));
  first.next_layer().close();
  ASSERT_TRUE(upgrade(second));
  ASSERT_TRUE(frame(second, kWelcome));
  ASSERT_TRUE(eventually([&] {
    const auto state = client.snapshot();
    return state.subscribed && state.gap_detected;
  }));
  ASSERT_TRUE(reply(late, http::status::unauthorized, R"({"error":{"code":"unauthorized"}})"));
  ASSERT_TRUE(eventually([&] { return client.snapshot().polling_done; }));
  const auto terminal = client.snapshot();
  EXPECT_EQ(terminal.failure, HybridFailure::Quote);
  EXPECT_FALSE(terminal.connected);
  EXPECT_FALSE(terminal.subscribed);
  EXPECT_EQ(terminal.last_http, 401);
  EXPECT_EQ(terminal.quote_attempts, 1u);
  EXPECT_EQ(terminal.quote_successes, 0u);
  EXPECT_FALSE(terminal.ready());
}

TEST_F(HybridRecovery, StopInterruptsSubscriptionGate) {
  HybridClient client(config_);
  Ws ws(io_);
  ASSERT_TRUE(client.start());
  ASSERT_TRUE(upgrade(ws));
  ASSERT_TRUE(frame(ws, kEmptyWelcome));
  ASSERT_TRUE(eventually([&] { return client.snapshot().connected; }));
  const auto start = steady_clock::now();
  client.stop();
  EXPECT_LT(steady_clock::now() - start, 2s);
  const auto state = client.snapshot();
  EXPECT_TRUE(state.stopped);
  EXPECT_TRUE(state.polling_done);
  EXPECT_FALSE(state.connected);
  EXPECT_FALSE(state.subscribed);
  EXPECT_EQ(state.quote_attempts, 0u);
  EXPECT_EQ(state.failure, HybridFailure::None);
}

TEST_F(HybridRecovery, StopInterruptsRetryAfterWait) {
  config_.rest.max_retry_after = 30s;
  HybridClient client(config_);
  Ws ws(io_);
  tcp::socket request(io_);
  ASSERT_TRUE(client.start());
  ASSERT_TRUE(upgrade(ws));
  ASSERT_TRUE(frame(ws, kWelcome));
  ASSERT_TRUE(request_quote(request));
  ASSERT_TRUE(reply(request, http::status::too_many_requests, R"({"error":{"code":"rate_limited"}})"));
  ASSERT_TRUE(eventually([&] { return client.snapshot().last_http == 429; }));
  ASSERT_FALSE(eventually([&] { return client.snapshot().quote_attempts != 1; }, 5 * kInterval));
  const auto start = steady_clock::now();
  client.stop();
  EXPECT_LT(steady_clock::now() - start, 2s);
  const auto state = client.snapshot();
  EXPECT_TRUE(state.stopped);
  EXPECT_TRUE(state.polling_done);
  EXPECT_EQ(state.quote_attempts, 1u);
  EXPECT_EQ(state.failure, HybridFailure::None);
}

TEST_F(HybridRecovery, MissingSubscriptionConfirmationFailsWithoutRest) {
  config_.subscription_timeout = 150ms;
  HybridClient client(config_);
  Ws ws(io_);
  ASSERT_TRUE(client.start());
  ASSERT_TRUE(upgrade(ws));
  ASSERT_TRUE(frame(ws, kEmptyWelcome));
  ASSERT_TRUE(eventually([&] { return client.snapshot().polling_done; }, 2s));
  const auto state = client.snapshot();
  EXPECT_EQ(state.failure, HybridFailure::SubscriptionTimeout);
  EXPECT_EQ(state.quote_attempts, 0u);
  EXPECT_FALSE(state.subscribed);
  EXPECT_FALSE(state.ready());
}

void HybridRecovery::verify_stop_from_handler(bool from_quote) {
  // For the tick case, finish the only GET first so stop need not wait for
  // a synchronous HTTP response that the test itself has yet to send.
  config_.max_quotes = 1;
  std::atomic<int> stops{0};
  HybridClient* ptr = nullptr;
  const auto stop_in_handler = [&] {
    ptr->stop();
    ++stops;
  };
  HybridClient::TickHandler on_tick;
  HybridClient::QuoteHandler on_quote;
  if (from_quote) {
    on_quote = [&](const MarketState&) { stop_in_handler(); };
  } else {
    on_tick = [&](const Tick&, const MarketState&) { stop_in_handler(); };
  }
  HybridClient client(config_, std::move(on_tick), std::move(on_quote));
  ptr = &client;
  Ws ws(io_);
  tcp::socket request(io_);

  ASSERT_TRUE(client.start());
  ASSERT_TRUE(upgrade(ws));
  ASSERT_TRUE(frame(ws, kWelcome));
  ASSERT_TRUE(request_quote(request));
  ASSERT_TRUE(reply(request, http::status::ok, quote(32)));
  if (!from_quote) {
    ASSERT_TRUE(eventually([&] { return client.snapshot().polling_done; }));
    ASSERT_TRUE(frame(ws, "[" + tick(32.5) + "," + tick(33) + "]"));
  }
  ASSERT_TRUE(eventually([&] { return stops > 0; }));
  const auto start = steady_clock::now();
  client.stop();
  EXPECT_LT(steady_clock::now() - start, 2s);
  const auto state = client.snapshot();
  EXPECT_EQ(stops, 1);
  EXPECT_EQ(state.tick_count, from_quote ? 0u : 1u);
  EXPECT_EQ(state.quote_attempts, 1u);
  EXPECT_EQ(state.quote_successes, 1u);
  EXPECT_EQ(state.failure, HybridFailure::None);
  EXPECT_TRUE(state.stopped);
  EXPECT_TRUE(state.polling_done);
  EXPECT_FALSE(state.connected);
  EXPECT_FALSE(state.subscribed);
}

TEST_F(HybridRecovery, TickHandlerCanRequestStop) {
  verify_stop_from_handler(false);
}

TEST_F(HybridRecovery, QuoteHandlerCanRequestStop) {
  verify_stop_from_handler(true);
}
}  // namespace
