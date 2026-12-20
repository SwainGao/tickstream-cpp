// One short, non-recording subscription. Never print frames, URLs or error text.
#include <tickstream/stream_client.hpp>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <future>
#include <iostream>
#include <string>
#include <vector>

using namespace tickstream;
using namespace std::chrono;
using namespace std::chrono_literals;

// Keep only elapsed times in RAM. Suppress tail estimates for small samples.
static void summary(std::vector<std::int64_t>& v) {
  if (v.empty()) {
    std::cout << "null";
    return;
  }
  std::ranges::sort(v);
  auto percentile = [&](std::size_t p) { return v[(v.size() * p - 1) / 100]; };
  std::cout << R"({"n":)" << v.size() << R"(,"min":)" << v.front()
            << R"(,"p50":)" << percentile(50)
            << R"(,"p95":)" << (v.size() >= 20 ? std::to_string(percentile(95)) : "null")
            << R"(,"p99":)" << (v.size() >= 100 ? std::to_string(percentile(99)) : "null")
            << R"(,"max":)" << v.back() << '}';
}

int main(int argc, char** argv) try {
  if (argc != 3) return 2;
  const std::string mode = argv[1], symbol = argv[2];
  if (symbol != "SI") return 2;
  StreamConfig cfg;
  // Both reference SDKs select ticks in the upgrade, not in a later frame.
  // StreamClient appends the credential internally. Never log its target.
  cfg.path = "/v1?symbols=" + symbol;
  cfg.auto_reconnect = false;
  cfg.ping_interval = 0ms;
  if (mode != "live") {
    const auto port = std::stoi(mode);
    if (port < 1 || port > 65535) return 2;
    cfg.api_key = "loopback";
    cfg.host = "127.0.0.1";
    cfg.port = static_cast<std::uint16_t>(port);
    cfg.tls = false;
  }

  // Callback state is read by the main thread only after stop() joins.
  std::promise<void> done;
  auto finished = done.get_future();
  bool signalled = false, connected = false, welcome = false, ack = false;
  bool delayed = false, rejected = false, disconnected = false;
  steady_clock::time_point start, deadline, connected_at, ready_at, first;
  std::vector<std::int64_t> age_us, dispatch_ns;
  age_us.reserve(4096);
  dispatch_ns.reserve(4096);
  std::size_t received = 0, unconfirmed = 0;
  std::size_t missing_time = 0, invalid = 0, negative = 0, old = 0, cross_day = 0;
  std::size_t fresh = 0, feed_events = 0, warnings = 0;
  bool welcome_match = false, explicit_ack = false, caps_seen = false, ticks_enabled = false;
  bool book_enabled = false, futures_realtime = false;
  auto ready = [&] {
    if (welcome && ack && ready_at == steady_clock::time_point{}) ready_at = steady_clock::now();
  };
  auto signal = [&] {
    if (!signalled) {
      signalled = true;
      done.set_value();
    }
  };
  StreamHandlers handlers;
  handlers.on_connection = [&](const ConnectionEvent& ev) {
    if (ev.phase == ConnectionEvent::Phase::Connected) {
      connected = true;
      connected_at = steady_clock::now();
    }
    if (ev.phase == ConnectionEvent::Phase::Disconnected && !signalled) {
      disconnected = true;
      signal();
    }
  };
  handlers.on_welcome = [&](const Welcome& w) {
    welcome = true;
    caps_seen = w.has_caps;
    futures_realtime = w.has_futures && w.futures.plan == "realtime";
    ticks_enabled = w.caps.ticks;
    book_enabled = w.caps.book;
    delayed = w.caps.delayed || w.futures.delayed;
    welcome_match = std::ranges::find(w.subscribed, symbol) != w.subscribed.end();
    ack = ack || welcome_match;
    ready();
  };
  handlers.on_subscribed = [&](const Subscribed& s) {
    if (s.channel == "ticks" && std::ranges::find(s.symbols, symbol) != s.symbols.end())
      explicit_ack = true;
    ack = ack || explicit_ack;
    ready();
  };
  handlers.on_error = [&](const StreamError&) {
    rejected = true;
    signal();
  };
  handlers.on_feed = [&](const FeedEvent&) { ++feed_events; };
  handlers.on_warning = [&](const Warning&) { ++warnings; };
  handlers.on_tick = [&](const Tick& t) {
    const auto callback = steady_clock::now();
    const auto now = time_point_cast<microseconds>(system_clock::now());
    if (callback >= deadline || t.symbol != symbol) return;
    if (!welcome || !ack) {
      ++unconfirmed;
      return;
    }
    ++received;
    if (t.size <= 0 || !std::isfinite(t.price) || t.price <= 0 ||
        (!t.exch.empty() && t.exch != "CME" && t.exch != "COMEX")) {
      ++invalid;
      return;
    }
    if (t.recv_ts_ns > 0)
      dispatch_ns.push_back(duration_cast<nanoseconds>(callback.time_since_epoch()).count() - t.recv_ts_ns);
    if (t.tsu <= 0) {
      ++missing_time;
      return;
    }
    const sys_time<microseconds> stamp{microseconds{t.tsu}};
    if (t.ts && t.ts != floor<seconds>(stamp).time_since_epoch().count()) {
      ++invalid;
      return;
    }
    // No freshness cut in the latency distribution. Report skew and old prints separately.
    age_us.push_back((now - stamp).count());
    negative += stamp > now;
    old += stamp < now - 10s;
    cross_day += floor<days>(stamp) != floor<days>(now);
    if (!delayed && stamp <= now && stamp >= now - 10s) {
      if (fresh == 0) first = callback;
      ++fresh;
    }
  };

  StreamClient client(cfg, handlers);
  start = steady_clock::now();
  deadline = start + (mode == "live" ? 25s : 1s);
  client.start();
  finished.wait_until(deadline);
  const auto end = std::min(deadline, steady_clock::now());
  client.stop();
  const auto stats = client.stats();
  auto us = [](auto elapsed) { return duration_cast<microseconds>(elapsed).count(); };
  const bool measuring = welcome && ack && ready_at < end;
  std::cout << std::boolalpha << R"({"connected":)" << connected
            << R"(,"welcome":)" << welcome << R"(,"ack":)" << ack
            << R"(,"connect_us":)" << (connected ? std::to_string(us(connected_at - start)) : "null")
            << R"(,"ready_us":)" << (measuring ? std::to_string(us(ready_at - start)) : "null")
            << R"(,"observed_us":)" << (measuring ? us(end - ready_at) : 0)
            << R"(,"first_tick_us":)" << (!fresh ? "null" : std::to_string(us(first - ready_at)))
            << R"(,"ticks_received":)" << received << R"(,"fresh_ticks":)" << fresh
            << R"(,"welcome_match":)" << welcome_match << R"(,"explicit_ack":)" << explicit_ack
            << R"(,"caps_seen":)" << caps_seen << R"(,"ticks_enabled":)" << ticks_enabled
            << R"(,"futures_realtime":)" << futures_realtime
            << R"(,"handler_exceptions":)" << stats.handler_exceptions
            << R"(,"book_enabled":)" << book_enabled << R"(,"warnings":)" << warnings
            << R"(,"feed_events":)" << feed_events << R"(,"missing_tsu":)" << missing_time
            << R"(,"invalid_ticks":)" << invalid << R"(,"negative_age":)" << negative
            << R"(,"over_10s":)" << old << R"(,"different_utc_day":)" << cross_day
            << R"(,"unconfirmed_ticks":)" << unconfirmed
            << R"(,"unknown_frames":)" << stats.unknown_frames
            << R"(,"delayed":)" << delayed << R"(,"fresh_tick":)" << (fresh > 0)
            << R"(,"error":)" << rejected << R"(,"disconnected":)" << disconnected
            << R"(,"parse_errors":)" << stats.parse_errors
            << R"(,"reconnects":)" << stats.reconnects << R"(,"stopped":true,"exchange_age_us":)";
  summary(age_us);
  std::cout << R"(,"dispatch_ns":)";
  summary(dispatch_ns);
  std::cout << '}';
  return 0;
} catch (...) {
  return 3;
}
