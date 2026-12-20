// Manual live smoke tool (never run by automated tests).
//
//   TICKSTREAM_API_KEY=sk_live_... ./build/ts_smoke [symbol]
//
// Connects the WebSocket stream, subscribes to the ticks and book channels,
// prints the first frames of each type, then calls a few REST endpoints.

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

#include "tickstream/rest_client.hpp"
#include "tickstream/stream_client.hpp"

int main(int argc, char** argv) {
  const char* key = std::getenv("TICKSTREAM_API_KEY");
  if (!key || !*key) {
    std::fprintf(stderr, "set TICKSTREAM_API_KEY\n");
    return 2;
  }
  const std::string symbol = argc > 1 ? argv[1] : "ES";

  tickstream::RestConfig rc;
  tickstream::RestClient rest(rc);
  if (auto q = rest.get_quote(symbol); q.ok()) {
    std::printf("quote %s price=%g bid=%g ask=%g\n", q.value().symbol.c_str(), q.value().price,
                q.value().bid, q.value().ask);
  } else {
    std::printf("quote error: %s %s\n", q.error().code.c_str(), q.error().message.c_str());
  }
  if (auto s = rest.get_symbols(); s.ok()) {
    std::printf("symbols: %zu futures, %zu options\n", s.value().futures.size(),
                s.value().options.size());
  } else {
    std::printf("symbols error: %s %s\n", s.error().code.c_str(), s.error().message.c_str());
  }
  if (auto m = rest.get_metrics(); m.ok()) {
    std::printf("metrics: feedAgeSecs=%lld symbolsWarm=%lld liveStreams=%lld\n",
                static_cast<long long>(m.value().feed_age_secs),
                static_cast<long long>(m.value().symbols_warm),
                static_cast<long long>(m.value().streams_active));
  } else {
    std::printf("metrics error: %s %s\n", m.error().code.c_str(), m.error().message.c_str());
  }

  std::atomic<int> ticks{0};
  std::atomic<int> books{0};
  std::atomic<bool> connected{false};

  tickstream::StreamConfig sc;
  sc.auto_reconnect = false;
  tickstream::StreamHandlers handlers;
  handlers.on_welcome = [](const tickstream::Welcome& w) {
    std::printf("welcome plan=%.*s\n", static_cast<int>(w.plan.size()), w.plan.data());
  };
  handlers.on_connection = [&](const tickstream::ConnectionEvent& ev) {
    if (ev.phase == tickstream::ConnectionEvent::Phase::Connected) connected = true;
    std::printf("connection phase=%d resumed=%d attempt=%u\n", static_cast<int>(ev.phase),
                static_cast<int>(ev.resumed), ev.attempt);
  };
  handlers.on_tick = [&](const tickstream::Tick& t) {
    if (ticks.fetch_add(1) == 0) {
      std::printf("first tick %.*s price=%g size=%lld side=%d raw=%.*s\n",
                  static_cast<int>(t.symbol.size()), t.symbol.data(), t.price,
                  static_cast<long long>(t.size), static_cast<int>(t.side),
                  static_cast<int>(t.raw_json().size()), t.raw_json().data());
    }
  };
  handlers.on_book = [&](const tickstream::BookFrame& b) {
    if (books.fetch_add(1) == 0) {
      std::printf("first book %.*s bids=%zu asks=%zu imbalance=%g\n",
                  static_cast<int>(b.symbol.size()), b.symbol.data(), b.bids.size(),
                  b.asks.size(), b.imbalance);
    }
  };
  handlers.on_warning = [](const tickstream::Warning& w) {
    std::printf("warning %.*s dropped=%lld\n", static_cast<int>(w.code.size()), w.code.data(),
                static_cast<long long>(w.dropped));
  };
  handlers.on_error = [](const tickstream::StreamError& e) {
    std::printf("stream error %.*s: %.*s\n", static_cast<int>(e.code.size()), e.code.data(),
                static_cast<int>(e.message.size()), e.message.data());
  };

  tickstream::StreamClient client(sc, std::move(handlers));
  client.start();
  std::string sym = symbol;
  auto id_ticks = client.subscribe(tickstream::Channel::Ticks, std::string_view(sym));
  auto id_book = client.subscribe(tickstream::Channel::Book, std::string_view(sym));
  std::printf("subscriptions: ticks=%llu book=%llu\n",
              static_cast<unsigned long long>(id_ticks.value()),
              static_cast<unsigned long long>(id_book.value()));

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
  while (std::chrono::steady_clock::now() < deadline) {
    if (connected && ticks.load() > 0 && books.load() > 0) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  client.stop();
  const auto stats = client.stats();
  std::printf("stats frames=%llu bytes=%llu parse_errors=%llu reconnects=%llu warnings=%llu "
              "last_rtt_ns=%lld max_frame_bytes=%llu\n",
              static_cast<unsigned long long>(stats.frames_received),
              static_cast<unsigned long long>(stats.bytes_received),
              static_cast<unsigned long long>(stats.parse_errors),
              static_cast<unsigned long long>(stats.reconnects),
              static_cast<unsigned long long>(stats.lag_warnings),
              static_cast<long long>(stats.last_rtt_ns),
              static_cast<unsigned long long>(stats.max_frame_bytes));
  return 0;
}
