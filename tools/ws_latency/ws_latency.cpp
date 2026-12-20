// Installed-SDK consumer: one session, one symbol, aggregate output only.
#include "tickstream/stream_client.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

namespace {

using namespace std::chrono;
using namespace tickstream;
using Clock = steady_clock;
constexpr std::size_t kMaxTicks = 10000;
constexpr auto kMaxSourceAge = 3s;
constexpr std::string_view kSymbol = "SI";

std::int64_t as_us(Clock::duration d) { return duration_cast<microseconds>(d).count(); }

enum class End {
  Pending, Cap, Window, Unconfirmed, Rejected, Delayed, Stale, Future, Invalid,
  PrematureTick, WrongSymbol, ProviderGap, FeedState, Disconnected, ConnectFailed,
  ParseError, StreamError, InvalidTrade, Config,
};

const char* reason(End value) {
  switch (value) {
    case End::Pending: return "incomplete";
    case End::Cap: return "tick_limit";
    case End::Window: return "window_complete";
    case End::Unconfirmed: return "confirmation_timeout";
    case End::Rejected: return "subscription_rejected";
    case End::Delayed: return "delayed_source";
    case End::Stale: return "stale_source";
    case End::Future: return "future_source";
    case End::InvalidTrade: return "invalid_trade";
    case End::Invalid: return "invalid_timestamp";
    case End::PrematureTick: return "tick_before_confirmation";
    case End::WrongSymbol: return "unexpected_symbol";
    case End::ProviderGap: return "provider_gap";
    case End::FeedState: return "feed_state_change";
    case End::Disconnected: return "disconnected";
    case End::ConnectFailed: return "connect_failed";
    case End::ParseError: return "parse_error";
    case End::StreamError: return "stream_error";
    case End::Config: return "configuration";
  }
  return "incomplete";
}

struct Sample {
  std::int64_t dispatch_ns;
  std::int64_t age_us;
  std::int64_t source_us;
  Clock::time_point arrived;
};

struct Probe {
  Probe(Clock::duration confirmation, Clock::duration observing)
      : confirmation_timeout(confirmation), window(observing) {
    samples.reserve(kMaxTicks);
  }

  void confirm(std::span<const std::string_view> symbols) {
    if (!connected || confirmed != Clock::time_point{} ||
        std::ranges::find(symbols, kSymbol) == symbols.end()) return;
    const auto now = Clock::now();
    if (now >= begin + confirmation_timeout) {
      finish(End::Unconfirmed, now);
      return;
    }
    {
      std::lock_guard lock(gate_mutex);
      confirmed = now;
    }
    gate.notify_one();
  }

  void finish(End why, Clock::time_point now) {
    {
      std::lock_guard lock(gate_mutex);
      if (end != End::Pending) return;
      end = why;
      ended_at = now;
    }
    gate.notify_one();
    client->stop();
  }

  void tick(const Tick& t, Clock::time_point arrived, std::int64_t utc_us) {
    if (end != End::Pending) return;
    if (confirmed == Clock::time_point{}) {
      finish(End::PrematureTick, arrived);
      return;
    }
    if (arrived >= confirmed + window) return;
    if (t.symbol != kSymbol) {
      finish(End::WrongSymbol, arrived);
      return;
    }
    ++count;
    if (!(t.price > 0) || !std::isfinite(t.price) || t.size <= 0) {
      finish(End::InvalidTrade, arrived);
      return;
    }
    const auto mono = duration_cast<nanoseconds>(arrived.time_since_epoch()).count();
    if (t.recv_ts_ns <= 0 || t.recv_ts_ns > mono || t.tsu <= 0 || utc_us <= 0 ||
        (t.ts != 0 && t.ts != t.tsu / 1'000'000)) {
      finish(End::Invalid, arrived);
      return;
    }
    const auto age_us = utc_us - t.tsu;
    samples.push_back({mono - t.recv_ts_ns, age_us, t.tsu, arrived});
    if (age_us < 0) {
      finish(End::Future, arrived);
    } else if (age_us >= duration_cast<microseconds>(kMaxSourceAge).count()) {
      finish(End::Stale, arrived);
    } else if (count == kMaxTicks) {
      finish(End::Cap, arrived);
    }
  }

  void wait() {
    std::unique_lock lock(gate_mutex);
    gate.wait_until(lock, begin + confirmation_timeout, [&] {
      return end != End::Pending || confirmed != Clock::time_point{};
    });
    if (end == End::Pending && confirmed != Clock::time_point{}) {
      gate.wait_until(lock, confirmed + window, [&] { return end != End::Pending; });
    }
  }

  const Clock::duration confirmation_timeout;
  const Clock::duration window;
  StreamClient* client = nullptr;
  Clock::time_point begin{};
  std::mutex gate_mutex;
  std::condition_variable gate;
  Clock::time_point confirmed{}, ended_at{};
  End end = End::Pending;
  // I/O-thread-only until stop() joins; never take gate_mutex per ordinary tick.
  bool connected = false, welcome = false;
  ConnectTiming timing{};
  std::size_t count = 0;
  std::int64_t reported_dropped = 0;
  std::vector<Sample> samples;
};

void distribution(std::vector<std::int64_t>& values) {
  if (values.empty()) {
    std::cout << "null";
    return;
  }
  std::ranges::sort(values);
  const auto at = [&](std::size_t permille) {
    // Nearest rank, with the 1-based rank rounded up.
    return values[(values.size() * permille + 999) / 1000 - 1];
  };
  std::cout << R"({"min":)" << values.front() << R"(,"p50":)" << at(500)
            << R"(,"max":)" << values.back();
  // Publish a tail percentile only with at least ten observations in that tail.
  if (values.size() >= 200) std::cout << R"(,"p95":)" << at(950);
  if (values.size() >= 1000) std::cout << R"(,"p99":)" << at(990);
  if (values.size() >= 10000) std::cout << R"(,"p99_9":)" << at(999);
  std::cout << '}';
}

void stage(const ConnectStageTiming& timing) {
  if (timing.status == ConnectStageTiming::Status::Succeeded) {
    std::cout << duration_cast<microseconds>(timing.elapsed).count();
  } else {
    std::cout << "null";
  }
}

int print_summary(const Probe& p) {
  const bool confirmed = p.confirmed != Clock::time_point{};
  const End end = p.end == End::Pending ? (confirmed ? End::Window : End::Unconfirmed) : p.end;
  const bool complete = end == End::Cap || end == End::Window;
  const bool quiet = complete && p.count == 0;
  const bool gap = end == End::Disconnected || end == End::ProviderGap || end == End::FeedState ||
                   end == End::ParseError || end == End::PrematureTick || end == End::WrongSymbol;
  const auto sample_end = end == End::Window ? p.confirmed + p.window : p.ended_at;
  const auto elapsed_us = confirmed ? as_us(std::max(sample_end, p.confirmed) - p.confirmed) : 0;
  const double rate = elapsed_us > 0 ? p.count * 1e6 / elapsed_us : 0.0;
  std::vector<std::int64_t> arrival, ages, source;
  arrival.reserve(p.samples.size());
  ages.reserve(p.samples.size());
  source.reserve(p.samples.size());
  std::size_t out_of_order = 0;
  std::int64_t max_interval = 0;
  for (std::size_t i = 0; i < p.samples.size(); ++i) {
    const auto& s = p.samples[i];
    arrival.push_back(s.dispatch_ns);
    ages.push_back(s.age_us);
    source.push_back(s.source_us);
    if (i > 0) {
      if (s.source_us < source[i - 1]) ++out_of_order;
      max_interval = std::max(max_interval, as_us(s.arrived - p.samples[i - 1].arrived));
    }
  }
  std::ranges::sort(source);
  std::size_t repeats = 0;
  for (std::size_t i = 1; i < source.size(); ++i) {
    if (source[i] == source[i - 1]) ++repeats;
  }

  std::cout << std::boolalpha << R"({"status":")" << (quiet ? "NO_DATA" : complete ? "PASS" : "FAIL")
            << R"(","reason":")" << (quiet ? "no_ticks" : reason(end))
            << R"(","confirmed":)" << confirmed << R"(,"gap_detected":)" << gap
            << R"(,"gap_detection":"protocol_signals_only_no_trade_sequence")"
            << R"(,"tick_count":)" << p.count << R"(,"timing_samples":)" << p.samples.size()
            << R"(,"reported_dropped":)" << p.reported_dropped
            << R"(,"source_out_of_order":)" << out_of_order
            << R"(,"source_timestamp_repeats":)" << repeats
            << R"(,"duplicate_trade_count":null,"duplicate_detection":"no_trade_id")"
            << R"(,"observation_us":)" << elapsed_us
            << R"(,"ticks_per_second":)" << rate << R"(,"first_tick_us":)";
  if (p.samples.empty()) std::cout << "null";
  else std::cout << as_us(p.samples.front().arrived - p.confirmed);
  std::cout << R"(,"max_inter_tick_us":)";
  if (p.samples.size() < 2) std::cout << "null";
  else std::cout << max_interval;
  std::cout << R"(,"dns_us":)";
  stage(p.timing.dns);
  std::cout << R"(,"tcp_us":)";
  stage(p.timing.tcp);
  std::cout << R"(,"tls_us":)";
  stage(p.timing.tls);
  std::cout << R"(,"upgrade_us":)";
  stage(p.timing.ws_upgrade);
  std::cout << R"(,"connect_us":)";
  if (p.timing.attempt) std::cout << duration_cast<microseconds>(p.timing.total).count();
  else std::cout << "null";
  std::cout << R"(,"start_to_confirmation_us":)";
  if (confirmed) std::cout << as_us(p.confirmed - p.begin);
  else std::cout << "null";
  std::cout << R"(,"dispatch_ns":)";
  distribution(arrival);
  std::cout << R"(,"source_apparent_age_us":)";
  distribution(ages);
  std::cout << "}\n";
  return quiet ? 3 : complete ? 0 : end == End::Config ? 2 : 1;
}

int bad_config() {
  std::cout << R"({"status":"FAIL","reason":"configuration"})" << '\n';
  return 2;
}

}  // namespace

int main(int argc, char** argv) try {
  StreamConfig cfg;
  const bool live = argc == 2 && std::string_view(argv[1]) == "--live";
  if (live) {
    const char* key = std::getenv("TICKSTREAM_API_KEY");
    if (!key || !*key) return bad_config();
    cfg.api_key = key;
    cfg.host = "stream.tick-stream.xyz";
    cfg.port = 443;
    cfg.tls = true;
  } else {
    if (argc != 3 || std::string_view(argv[1]) != "--loopback") return bad_config();
    const std::string_view text(argv[2]);
    const auto end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, cfg.port);
    if (parsed.ec != std::errc{} || parsed.ptr != end || cfg.port == 0) return bad_config();
    cfg.host = "127.0.0.1";
    cfg.tls = false;
    cfg.api_key = "loopback";
  }
  cfg.path = "/v1?symbols=SI";
  cfg.auto_reconnect = false;
  cfg.connect_timeout = live ? 4s : 750ms;
  cfg.ping_interval = 0ms;
  cfg.liveness_timeout = 0ms;
  cfg.capture_recv_ts = true;

  Probe probe(live ? 6s : 1500ms, live ? 30s : 500ms);
  StreamHandlers h;
  h.on_connect_timing = [&](const ConnectTiming& timing) { probe.timing = timing; };
  h.on_connection = [&](const ConnectionEvent& e) {
    if (e.phase == ConnectionEvent::Phase::Connected) probe.connected = true;
    if (e.phase == ConnectionEvent::Phase::Disconnected) {
      probe.finish(probe.connected ? End::Disconnected : End::ConnectFailed, Clock::now());
    }
  };
  h.on_welcome = [&](const Welcome& w) {
    if (w.caps.delayed || w.futures.delayed) {
      probe.finish(End::Delayed, Clock::now());
      return;
    }
    if (w.has_caps && !w.caps.ticks) {
      probe.finish(End::Rejected, Clock::now());
      return;
    }
    probe.welcome = true;
    probe.confirm(w.subscribed);
  };
  h.on_subscribed = [&](const Subscribed& s) {
    if (probe.welcome && s.channel == "ticks") probe.confirm(s.symbols);
  };
  h.on_tick = [&](const Tick& t) {
    const auto arrived = Clock::now();
    const auto utc_us = duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
    probe.tick(t, arrived, utc_us);
  };
  h.on_warning = [&](const Warning& w) {
    if (w.code != "ticks_lagged") return;
    probe.reported_dropped = std::max<std::int64_t>(0, w.dropped);
    probe.finish(End::ProviderGap, Clock::now());
  };
  h.on_feed = [&](const FeedEvent&) { probe.finish(End::FeedState, Clock::now()); };
  h.on_error = [&](const StreamError& e) {
    auto why = probe.confirmed == Clock::time_point{} ? End::Rejected : End::StreamError;
    if (e.code == "config_error") why = End::Config;
    if (e.code == "parse_error") why = End::ParseError;
    if (e.code == "handler_exception") why = End::StreamError;
    probe.finish(why, Clock::now());
  };

  StreamClient client(std::move(cfg), std::move(h));
  probe.client = &client;
  probe.begin = Clock::now();
  client.start();
  probe.wait();
  client.stop();
  return print_summary(probe);
} catch (...) {
  std::cout << R"({"status":"FAIL","reason":"internal_error"})" << '\n';
  return 1;
}
