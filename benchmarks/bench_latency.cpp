// Per-stage latency histograms (P50/P99/P99.9/max) compared against the plan's
// targets. Report-only: never fails the build.
//
// Stages measured (in-process, no network):
//   parse        bytes -> ParsedFrame, no callback
//   dispatch     parsed Tick -> std::function handler
//   e2e_tick     StreamEngine::on_text(tick frame) -> callback
//   e2e_book400  StreamEngine::on_text(400-level book frame) -> callback

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <string>
#include <vector>

#include "stream_engine.hpp"
#include "tickstream/stream_client.hpp"

namespace {

using Clock = std::chrono::steady_clock;
using tickstream::StreamConfig;
using tickstream::detail::EngineHooks;
using tickstream::detail::FrameKind;
using tickstream::detail::FrameParser;
using tickstream::detail::ParsedFrame;
using tickstream::detail::StreamEngine;

const std::string kTick =
    R"({"type":"tick","symbol":"ES","price":5283.25,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})";
const std::string kL3 =
    R"({"type":"l3","symbol":"NQ","contract":"NQZ6","order_id":"7412998336104","action":"new","side":"bid","price":23481.25,"size":3,"priority":110934567812,"seq":0,"ord":1789775234000188,"snap":false,"snap_i":0,"snap_rows":0,"inferred":false,"ts":1753900800,"ns":412903771})";

std::string make_book(int levels) {
  std::string json = R"({"type":"book","symbol":"ES","bids":[)";
  for (int i = 0; i < levels; ++i) {
    if (i) json += ',';
    json += '[' + std::to_string(5300.0 - i * 0.25) + ',' + std::to_string(10 + i) + ']';
  }
  json += R"(],"asks":[)";
  for (int i = 0; i < levels; ++i) {
    if (i) json += ',';
    json += '[' + std::to_string(5300.25 + i * 0.25) + ',' + std::to_string(20 + i) + ']';
  }
  json += R"(],"imbalance":0.05,"ts":1749556800})";
  return json;
}

struct Stats {
  std::vector<std::uint64_t> samples;
  std::uint64_t p50 = 0, p99 = 0, p999 = 0, max = 0;

  void compute() {
    std::sort(samples.begin(), samples.end());
    auto at = [&](double q) -> std::uint64_t {
      if (samples.empty()) return 0;
      std::size_t idx = static_cast<std::size_t>(q * static_cast<double>(samples.size() - 1));
      if (idx >= samples.size()) idx = samples.size() - 1;
      return samples[idx];
    };
    p50 = at(0.50);
    p99 = at(0.99);
    p999 = at(0.999);
    max = samples.back();
  }
};

template <typename Fn>
Stats measure(int iterations, Fn&& fn, int warmup = 2000) {
  for (int i = 0; i < warmup; ++i) fn();
  Stats s;
  s.samples.reserve(static_cast<std::size_t>(iterations));
  for (int i = 0; i < iterations; ++i) {
    const auto t0 = Clock::now();
    fn();
    const auto t1 = Clock::now();
    s.samples.push_back(static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count()));
  }
  s.compute();
  return s;
}

bool check(const char* name, const Stats& s, std::uint64_t target_p99, std::uint64_t target_p999 = 0,
           bool has_p999 = false) {
  const bool p99_ok = s.p99 <= target_p99;
  const bool p999_ok = !has_p999 || s.p999 <= target_p999;
  const bool pass = p99_ok && p999_ok;
  std::printf("%-14s p50=%6lluns p99=%7lluns p99.9=%7lluns max=%8lluns", name,
              static_cast<unsigned long long>(s.p50), static_cast<unsigned long long>(s.p99),
              static_cast<unsigned long long>(s.p999), static_cast<unsigned long long>(s.max));
  if (has_p999) {
    std::printf("  target p99<=%lluns p99.9<=%lluns  %s\n", static_cast<unsigned long long>(target_p99),
                static_cast<unsigned long long>(target_p999), pass ? "PASS" : "MISS");
  } else {
    std::printf("  target p99<=%lluns  %s\n", static_cast<unsigned long long>(target_p99),
                pass ? "PASS" : "MISS");
  }
  return pass;
}

}  // namespace

int main() {
  std::printf("tickstream-cpp latency histogram benchmark (report only)\n");
  std::printf("host: linux %s\n\n", "x86-64");

  // --- parse: bytes -> ParsedFrame, no callback ---------------------------------
  {
    auto buf = simdjson::padded_string(kTick);
    FrameParser parser;
    std::string err;
    std::uint64_t sink = 0;
    const int n = 300000;
    Stats s = measure(n, [&] {
      parser.parse_message(buf.data(), buf.size(), buf.size() + simdjson::SIMDJSON_PADDING,
                           [&](ParsedFrame& f) { sink += static_cast<std::uint64_t>(f.kind); }, err);
    });
    check("parse_tick", s, 5000);
  }

  // --- dispatch: parsed Tick -> std::function handler ---------------------------
  {
    auto buf = simdjson::padded_string(kTick);
    FrameParser parser;
    std::string err;
    tickstream::Tick parsed;
    parser.parse_message(buf.data(), buf.size(), buf.size() + simdjson::SIMDJSON_PADDING,
                         [&](ParsedFrame& f) { parsed = f.tick; }, err);
    std::function<void(const tickstream::Tick&)> handler = [](const tickstream::Tick&) {};
    const int n = 300000;
    Stats s = measure(n, [&] { handler(parsed); });
    check("dispatch", s, 1000);
  }

  // --- StreamEngine end-to-end: tick frame --------------------------------------
  {
    StreamConfig cfg;
    cfg.api_key = "sk_test_key";
    std::function<void(const tickstream::Tick&)> on_tick = [](const tickstream::Tick& t) {
      volatile double p = t.price;
      (void)p;
    };
    EngineHooks hooks;
    hooks.send = [](std::string_view) {};
    hooks.connect = [] {};
    hooks.schedule_connect = [](std::chrono::milliseconds) {};
    hooks.schedule_ping = [](std::chrono::milliseconds) {};
    hooks.now = [] { return Clock::now(); };
    hooks.on_connection = [](const tickstream::ConnectionEvent&) {};
    hooks.on_frame = [&](ParsedFrame& f) {
      if (f.kind == FrameKind::Tick) on_tick(f.tick);
    };
    hooks.on_error = [](const tickstream::StreamError&) {};
    StreamEngine engine(cfg, std::move(hooks));
    engine.start();
    engine.on_opened();
    std::string_view msg = kTick;
    const int n = 300000;
    Stats s = measure(n, [&] { engine.on_text(msg); });
    check("e2e_tick", s, 20000, 100000, true);
  }

  // --- StreamEngine end-to-end: 400-level book frame ----------------------------
  {
    const std::string book = make_book(400);
    StreamConfig cfg;
    cfg.api_key = "sk_test_key";
    std::uint64_t levels = 0;
    EngineHooks hooks;
    hooks.send = [](std::string_view) {};
    hooks.connect = [] {};
    hooks.schedule_connect = [](std::chrono::milliseconds) {};
    hooks.schedule_ping = [](std::chrono::milliseconds) {};
    hooks.now = [] { return Clock::now(); };
    hooks.on_connection = [](const tickstream::ConnectionEvent&) {};
    hooks.on_frame = [&](ParsedFrame& f) {
      if (f.kind == FrameKind::Book) levels += f.book.bids.size() + f.book.asks.size();
    };
    hooks.on_error = [](const tickstream::StreamError&) {};
    StreamEngine engine(cfg, std::move(hooks));
    engine.start();
    engine.on_opened();
    std::string_view msg = book;
    const int n = 100000;
    Stats s = measure(n, [&] { engine.on_text(msg); });
    (void)levels;
    check("e2e_book400", s, 20000, 100000, true);
  }

  // --- StreamEngine end-to-end: L3 frame ----------------------------------------
  {
    StreamConfig cfg;
    cfg.api_key = "sk_test_key";
    volatile double p = 0;
    EngineHooks hooks;
    hooks.send = [](std::string_view) {};
    hooks.connect = [] {};
    hooks.schedule_connect = [](std::chrono::milliseconds) {};
    hooks.schedule_ping = [](std::chrono::milliseconds) {};
    hooks.now = [] { return Clock::now(); };
    hooks.on_connection = [](const tickstream::ConnectionEvent&) {};
    hooks.on_frame = [&](ParsedFrame& f) {
      if (f.kind == FrameKind::L3) p = f.l3.price;
    };
    hooks.on_error = [](const tickstream::StreamError&) {};
    StreamEngine engine(cfg, std::move(hooks));
    engine.start();
    engine.on_opened();
    std::string_view msg = kL3;
    Stats s = measure(300000, [&] { engine.on_text(msg); });
    (void)p;
    check("e2e_l3", s, 20000, 100000, true);
  }

  return 0;
}
