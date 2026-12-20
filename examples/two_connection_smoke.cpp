// Manual live smoke: two WebSocket connections (two I/O threads) subscribing to
// different symbols on the same API key. Never run by automated tests.
//
//   TICKSTREAM_API_KEY=... ./build/ts_two_conn_smoke [symbol_a] [symbol_b]

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>

#include "tickstream/stream_client.hpp"

namespace {

struct Counters {
  std::atomic<int> ticks{0};
  std::atomic<bool> connected{false};
  std::atomic<bool> welcome{false};
  std::atomic<int> errors{0};
};

}  // namespace

int main(int argc, char** argv) {
  const char* key = std::getenv("TICKSTREAM_API_KEY");
  if (!key || !*key) {
    std::fprintf(stderr, "set TICKSTREAM_API_KEY\n");
    return 2;
  }
  const std::string sym_a = argc > 1 ? argv[1] : "ES";
  const std::string sym_b = argc > 2 ? argv[2] : "NQ";

  tickstream::StreamConfig cfg;
  cfg.auto_reconnect = false;
  cfg.ping_interval = std::chrono::milliseconds(5000);

  Counters counters[2];
  tickstream::StreamHandlers handlers[2];
  for (int i = 0; i < 2; ++i) {
    handlers[i].on_welcome = [&counters, i](const tickstream::Welcome& w) {
      counters[i].welcome = true;
      std::printf("conn%d welcome plan=%.*s ticks=%d\n", i, static_cast<int>(w.plan.size()),
                  w.plan.data(), w.has_caps && w.caps.ticks ? 1 : 0);
    };
    handlers[i].on_connection = [&counters, i](const tickstream::ConnectionEvent& ev) {
      if (ev.phase == tickstream::ConnectionEvent::Phase::Connected) {
        counters[i].connected = true;
      }
      std::printf("conn%d connection phase=%d resumed=%d\n", i, static_cast<int>(ev.phase),
                  static_cast<int>(ev.resumed));
    };
    handlers[i].on_tick = [&counters, i](const tickstream::Tick& t) {
      if (counters[i].ticks.fetch_add(1) == 0) {
        std::printf("conn%d first tick %.*s price=%g\n", i, static_cast<int>(t.symbol.size()),
                    t.symbol.data(), t.price);
      }
    };
    handlers[i].on_error = [&counters, i](const tickstream::StreamError& e) {
      counters[i].errors.fetch_add(1);
      std::printf("conn%d stream error %.*s: %.*s\n", i, static_cast<int>(e.code.size()),
                  e.code.data(), static_cast<int>(e.message.size()), e.message.data());
    };
  }

  std::unique_ptr<tickstream::StreamClient> clients[2];
  for (int i = 0; i < 2; ++i) {
    clients[i] = std::make_unique<tickstream::StreamClient>(cfg, std::move(handlers[i]));
    clients[i]->start();
  }
  clients[0]->subscribe(tickstream::Channel::Ticks, std::string_view(sym_a));
  clients[1]->subscribe(tickstream::Channel::Ticks, std::string_view(sym_b));

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (std::chrono::steady_clock::now() < deadline) {
    if (counters[0].connected && counters[1].connected && counters[0].welcome &&
        counters[1].welcome) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  std::this_thread::sleep_for(std::chrono::seconds(3));

  for (int i = 0; i < 2; ++i) clients[i]->stop();
  for (int i = 0; i < 2; ++i) {
    const auto st = clients[i]->stats();
    std::printf("conn%d stats frames=%llu ticks=%llu bytes=%llu parse_errors=%llu errors=%d\n", i,
                static_cast<unsigned long long>(st.frames_received),
                static_cast<unsigned long long>(st.channel_frames[static_cast<int>(tickstream::Channel::Ticks)]),
                static_cast<unsigned long long>(st.bytes_received),
                static_cast<unsigned long long>(st.parse_errors), counters[i].errors.load());
  }
  return 0;
}
