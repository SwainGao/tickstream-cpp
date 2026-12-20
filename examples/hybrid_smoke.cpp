// A single SI session. The live campaign is reserved before opening either socket.
// Never print prices, frames, server messages, credentials, or the WS target.
#include "tickstream/hybrid_client.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string_view>
#include <thread>

using namespace tickstream;
using namespace std::chrono;

int main(int argc, char** argv) try {
  const bool live = argc == 2 && std::string_view(argv[1]) == "--live";
  HybridConfig cfg;
  cfg.symbol = "SI";
  cfg.max_quotes = 5;
  cfg.stop_on_quote_error = true;
  cfg.stream.path = "/v1";
  cfg.stream.ping_interval = 0ms;
  cfg.stream.auto_reconnect = false;
  cfg.rest.timeout = 5s;
  cfg.rest.connect_timeout = 4s;
  if (live) {
    const auto* key = std::getenv("TICKSTREAM_API_KEY");
    if (!key || !*key || !std::filesystem::is_regular_file("tools/hybrid/run.py") ||
        !std::filesystem::create_directory("build-hybrid-smoke/reserved-si-7")) return 2;
  } else {
    if (argc != 3 || std::string_view(argv[1]) != "--loopback") return 2;
    const std::string_view text(argv[2]);
    std::uint16_t port = 0;
    const auto end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, port);
    if (parsed.ec != std::errc{} || parsed.ptr != end || port == 0) return 2;
    cfg.stream.host = "127.0.0.1";
    cfg.stream.port = port;
    cfg.stream.tls = false;
    cfg.rest.base_url = "http://127.0.0.1:" + std::to_string(port) + "/v1";
    cfg.stream.api_key = cfg.rest.api_key = "loopback";
    cfg.quote_interval = 50ms;
  }

  std::array<std::int64_t, 5> elapsed{};
  std::size_t samples = 0;
  int quotes_at_first = -1;
  steady_clock::time_point begin;
  std::int64_t first_us = -1, min_age = 0, max_age = 0, min_dispatch = 0, max_dispatch = 0;
  // Only the WS thread writes these aggregates. Read them after stop() joins.
  HybridClient client(cfg, [&](const Tick& tick, const MarketState& s) {
    const auto now = steady_clock::now();
    const auto dispatch = duration_cast<nanoseconds>(now.time_since_epoch()).count() - tick.recv_ts_ns;
    const auto age = duration_cast<microseconds>(system_clock::now().time_since_epoch()).count() - tick.tsu;
    if (s.tick_count == 1) {
      quotes_at_first = static_cast<int>(s.quote_successes);
      first_us = duration_cast<microseconds>(now - begin).count();
      min_age = max_age = age;
      min_dispatch = max_dispatch = dispatch;
    } else {
      min_age = std::min(min_age, age);
      max_age = std::max(max_age, age);
      min_dispatch = std::min(min_dispatch, dispatch);
      max_dispatch = std::max(max_dispatch, dispatch);
    }
  }, [&](const MarketState& s) {
    if (samples < elapsed.size()) elapsed[samples++] = s.last_quote_us;
  });
  begin = steady_clock::now();
  const auto deadline = begin + (live ? 40s : 4s);
  const bool started = client.start();
  MarketState state;
  std::int64_t ready_us = -1;
  for (;;) {
    state = client.snapshot();
    const auto now = steady_clock::now();
    if (state.subscribed && ready_us < 0)
      ready_us = duration_cast<microseconds>(now - begin).count();
    if (!started || state.failure != HybridFailure::None || state.polling_done || now >= deadline) break;
    std::this_thread::sleep_for(5ms);
  }
  client.stop();
  const auto duration_us = duration_cast<microseconds>(steady_clock::now() - begin).count();
  const auto final = client.snapshot();
  const bool ok = final.failure == HybridFailure::None && state.subscribed && !final.gap_detected &&
                  state.polling_done && state.quote_successes == cfg.max_quotes;
  const int rc = !ok ? 1 : state.ready() ? 0 : 3;
  const auto first = quotes_at_first;
  // A GET is only scheduled after confirmation. A subsequent terminal error
  // clears active membership but does not erase that earlier acknowledgement.
  const bool confirmed = state.subscribed || state.quote_attempts != 0;
  std::cout << std::boolalpha << R"({"status":")" << (rc == 1 ? "FAIL" : rc == 0 ? "PASS" : "NO_DATA")
            << R"(","tick_count":)" << final.tick_count << R"(,"tick_timing":)";
  if (first_us < 0) {
    std::cout << "null";
  } else {
    std::cout << R"({"first_us":)" << first_us
              << R"(,"age_min_us":)" << min_age << R"(,"age_max_us":)" << max_age
              << R"(,"dispatch_min_ns":)" << min_dispatch << R"(,"dispatch_max_ns":)" << max_dispatch
              << R"(,"session_hz":)" << final.tick_count * 1e6 / std::max<std::int64_t>(1, duration_us) << '}';
  }
  std::cout << R"(,"quote_attempts":)" << final.quote_attempts
            << R"(,"quote_successes":)" << state.quote_successes
            << R"(,"quote_fresh":)" << state.quote_fresh
            << R"(,"subscribed":)" << confirmed
            << R"(,"last_http":)" << state.last_http
            << R"(,"quotes_at_first_tick":)" << (first < 0 ? "null" : std::to_string(first))
            << R"(,"quote_changes":)" << state.quote_changes
            << R"(,"quote_ts":)" << state.quote.quote_ts
            << R"(,"trade_fresh":)" << state.trade_fresh
            << R"(,"gap_detected":)" << final.gap_detected
            << R"(,"delayed":)" << (state.stream_delayed || state.quote.delayed)
            << R"(,"ready_us":)" << ready_us << R"(,"duration_us":)" << duration_us
            << R"(,"quote_elapsed_us":[)";
  for (std::size_t i = 0; i < samples; ++i) std::cout << (i ? "," : "") << elapsed[i];
  std::cout << "]}\n";
  return rc;
} catch (...) {
  return 2;
}
