// Installed SDK; one SI socket. Fingerprints and JSON are computed only after
// both hot threads stop. Never log raw frames, server text or exception text.
#include <tickstream/stream_client.hpp>
#include <tickstream/tick_queue.hpp>

#include <openssl/hmac.h>
#include <sched.h>

#include <algorithm>
#include <bit>
#include <charconv>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <latch>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {
using namespace std::chrono;
using namespace tickstream;
using Ns = std::int64_t;
constexpr std::size_t kLimit = 100000;
constexpr std::string_view kHex = "0123456789abcdef";
constexpr auto kTestSalt = "0000000000000000000000000000000000000000000000000000000000000000";

Ns mono() { return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count(); }

// This measures local anchor uncertainty and subsequent movement, NOT NTP error.
struct Anchor {
  Ns offset, error;

  static Anchor read() {
    const auto before = mono();
    const auto utc = duration_cast<nanoseconds>(system_clock::now().time_since_epoch()).count();
    const auto width = mono() - before;
    return {utc - before - width / 2, (width + 1) / 2};
  }
};

std::string fingerprint(std::string_view key, std::string_view message) {
  unsigned char bytes[EVP_MAX_MD_SIZE];
  unsigned length = 0;
  if (!HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
            reinterpret_cast<const unsigned char*>(message.data()), message.size(),
            bytes, &length) || length != 32) throw std::runtime_error("fingerprint");
  std::string hex;
  hex.reserve(64);
  for (unsigned i = 0; i < length; ++i) {
    hex += kHex[bytes[i] >> 4];
    hex += kHex[bytes[i] & 15];
  }
  return hex;
}

// No trade ID on Tick. Preserve duplicates and serialize without ABI padding,
// host byte order or floating-point text conversion.
std::string identity(const QueuedTick& tick) {
  std::string out = "tick-v1";
  auto append = [&](std::uint64_t value) {
    for (int shift = 56; shift >= 0; shift -= 8) out += static_cast<char>(value >> shift);
  };
  append(tick.tsu);
  append(std::bit_cast<std::uint64_t>(tick.price));
  append(tick.size);
  out += static_cast<char>(tick.side);
  for (auto field : {tick.symbol(), tick.exch()}) {
    out += static_cast<char>(field.size());
    out += field;
  }
  return out;
}

bool pin(int cpu) {
  if (cpu < 0) return true;
  cpu_set_t mask;
  CPU_ZERO(&mask);
  CPU_SET(cpu, &mask);
  return sched_setaffinity(0, sizeof mask, &mask) == 0;
}

struct Session {
  explicit Session(bool live)
      : window(live ? 90s : 500ms), timeout(live ? 6s : 1500ms) {}

  const nanoseconds window, timeout;
  TickQueue queue{4096};
  // Each side owns its own preallocated arrays. Read jointly only after join.
  std::vector<Ns> callback = std::vector<Ns>(kLimit);
  std::vector<Ns> consumed = std::vector<Ns>(kLimit);
  std::vector<QueuedTick> rows = std::vector<QueuedTick>(kLimit);
  alignas(128) std::size_t popped = 0;
  alignas(128) std::size_t pushed = 0;

  void consume(std::stop_token stop) {
    while (popped < kLimit) {
      // Main requests stop after joining I/O. Check once more for a final
      // published row after observing the stop, then drain until empty.
      const bool done = stop.stop_requested();
      if (queue.try_pop(rows[popped])) {
        consumed[popped++] = mono();
      } else if (done) {
        break;
      } else {
#if defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
#endif
      }
    }
  }

  Anchor initial{};
  Ns max_error = 0, max_step = 0;
  std::mutex mutex;
  std::condition_variable gate;
  Ns deadline = 0, start = 0, failed_at = 0;
  std::string_view failure;

  // Only the I/O thread changes start and failure. Main waits under mutex.
  void fail(std::string_view code) {
    if (!failure.empty()) return;
    {
      std::lock_guard lock(mutex);
      failure = code;
      failed_at = mono();
    }
    gate.notify_one();
  }

  void confirm(std::span<const std::string_view> symbols) {
    if (!connected || !welcome || !failure.empty()) return;
    if (symbols.size() != 1 || symbols.front() != "SI") return fail("unexpected_subscription");
    if (start) return;
    const auto now = mono();
    if (now >= deadline) return fail("confirmation_timeout");
    {
      std::lock_guard lock(mutex);
      start = now;
    }
    gate.notify_one();
  }

  void wait() {
    max_error = initial.error;
    std::unique_lock lock(mutex);
    while (failure.empty()) {
      const auto left = nanoseconds((start ? start + window.count() : deadline) - mono());
      if (left <= 0ns) break;
      gate.wait_for(lock, std::min(left, nanoseconds(1s)));
      check_clock();
    }
  }

  void check_clock() {
    const auto current = Anchor::read();
    max_error = std::max(max_error, current.error);
    max_step = std::max(max_step, std::abs(current.offset - initial.offset));
  }

  bool connected = false, welcome = false, disconnected = false;
  bool delayed = false, realtime = false, stale = false;
  std::int64_t reported_dropped = 0;
  Ns age_us(Ns received, Ns tsu) const { return (received + initial.offset) / 1000 - tsu; }

  void tick(const Tick& t, Ns entry) {
    if (!failure.empty()) return;
    if (!start) return fail("tick_before_confirmation");
    if (t.recv_ts_ns >= start + window.count()) return;
    if (t.symbol != "SI") return fail("unexpected_symbol");
    if (!(t.price > 0) || !std::isfinite(t.price) || t.size <= 0) return fail("invalid_trade");
    if (t.recv_ts_ns < start || t.recv_ts_ns > entry || t.tsu <= 0 ||
        (t.ts && t.ts != t.tsu / 1000000)) return fail("invalid_timestamp");
    const auto age = age_us(t.recv_ts_ns, t.tsu);
    if (age < 0) return fail("future_source");
    if (age >= 3000000) {
      stale = true;
      return fail("stale_source");
    }
    if (pushed == kLimit) return fail("tick_limit");
    callback[pushed] = entry;
    if (!queue.try_push(t)) return fail("queue_rejected");
    ++pushed;
  }

  StreamHandlers handlers(int io_cpu) {
    StreamHandlers h;
    h.on_connection = [this](const ConnectionEvent& e) {
      if (e.phase == ConnectionEvent::Phase::Connected) connected = true;
      if (e.phase == ConnectionEvent::Phase::Disconnected) {
        disconnected = true;
        if (e.close_code == 4029) return fail("connection_limit");
        fail(connected ? "disconnected" : "connect_failed");
      }
    };
    h.on_welcome = [this, io_cpu](const Welcome& w) {
      welcome = true;
      if (io_cpu >= 0 && sched_getcpu() != io_cpu) return fail("io_affinity");
      delayed = w.caps.delayed || w.futures.delayed ||
                w.futures.plan == "delayed" || w.plan == "delayed";
      if (delayed) return fail("delayed_source");
      if (!w.has_caps || !w.caps.ticks) return fail("subscription_rejected");
      const auto plan = w.futures.plan.empty() ? w.plan : w.futures.plan;
      if (plan != "realtime") return fail("non_realtime");
      realtime = true;
      if (!w.subscribed.empty()) confirm(w.subscribed);
    };
    h.on_subscribed = [this](const Subscribed& s) {
      if (s.channel != "ticks") return fail("unexpected_subscription");
      confirm(s.symbols);
    };
    h.on_tick = [this](const Tick& t) { tick(t, mono()); };
    h.on_warning = [this](const Warning& w) {
      if (w.code != "ticks_lagged") return;
      reported_dropped = std::max<std::int64_t>(0, w.dropped);
      fail("provider_gap");
    };
    h.on_feed = [this](const FeedEvent&) { fail("feed_state_change"); };
    h.on_error = [this](const StreamError& e) {
      if (e.code == "parse_error") return fail("parse_error");
      if (e.code == "too_many_connections" || e.code == "reconnecting_too_fast" ||
          e.code == "websocket_http_429") return fail("connection_limit");
      fail(start ? "stream_error" : "subscription_rejected");
    };
    return h;
  }

  int report(bool live, std::string_view salt) {
    if (!start && failure.empty()) fail("confirmation_timeout");
    if (pushed != popped) fail("queue_mismatch");
    std::size_t inversions = 0;
    for (std::size_t i = 0; i < popped; ++i) {
      if (i && rows[i].tsu < rows[i - 1].tsu) ++inversions;
      if (consumed[i] < callback[i] || callback[i] < rows[i].recv_ts_ns ||
          (i && rows[i].recv_ts_ns < rows[i - 1].recv_ts_ns)) fail("invalid_timing");
    }
    const bool failed = !failure.empty();
    const bool gap = queue.gap_detected() || (failed && start) ||
                     failure == "tick_before_confirmation" || disconnected;
    const auto end = failed ? failed_at : start + window.count();
    std::ostringstream out;
    out << std::boolalpha << R"({"status":")" << (failed ? "FAIL" : popped ? "PASS" : "NO_DATA")
        << R"(","reason":")" << (failed ? failure : popped ? "window_complete" : "no_ticks")
        << R"(","symbol":"SI","source":")" << (live ? "wss://stream.tick-stream.xyz/v1?symbols=SI" : "loopback")
        << R"(","pair_key_id":")" << fingerprint(salt, "pair-key-id")
        << R"(","welcome":)" << welcome << R"(,"confirmed":)" << (start != 0)
        << R"(,"realtime":)" << realtime << R"(,"delayed":)" << delayed << R"(,"stale":)" << stale
        << R"(,"disconnected":)" << disconnected << R"(,"gap_detected":)" << gap
        << R"(,"reported_dropped":)" << reported_dropped
        << R"(,"dropped_full":)" << queue.dropped_full()
        << R"(,"dropped_oversize":)" << queue.dropped_oversize()
        << R"(,"tick_count":)" << popped << R"(,"source_out_of_order":)" << inversions
        << R"(,"start_utc_ns":)" << (start ? start + initial.offset : 0)
        << R"(,"end_utc_ns":)" << end + initial.offset
        << R"(,"clock_error_ns":)" << max_error << R"(,"clock_step_ns":)" << max_step
        << R"(,"ticks":[)";
    for (std::size_t i = 0; i < popped; ++i) {
      const auto& row = rows[i];
      const auto recv = row.recv_ts_ns;
      if (i) out << ',';
      out << R"({"seq":)" << i << R"(,"id":")" << fingerprint(salt, identity(row))
          << R"(","recv_utc_ns":)" << recv + initial.offset
          << R"(,"dispatch_ns":)" << callback[i] - recv
          << R"(,"consume_ns":)" << consumed[i] - recv
          << R"(,"age_us":)" << age_us(recv, row.tsu) << '}';
    }
    out << "]}\n";
    std::cout << out.view();
    return failed ? 1 : popped ? 0 : 3;
  }
};

bool parse(std::string_view text, auto& value) {
  const auto end = text.data() + text.size();
  const auto parsed = std::from_chars(text.data(), end, value);
  return parsed.ec == std::errc{} && parsed.ptr == end;
}

int bad_config() {
  std::cout << R"({"status":"FAIL","reason":"configuration"})" << '\n';
  return 2;
}

int self_test() {
  Tick t{};
  t.symbol = "SI";
  t.exch = "SIM";
  t.price = 12.5;
  t.size = 3;
  t.side = Side::Buy;
  t.tsu = 1700000000123456;
  t.recv_ts_ns = mono();
  TickQueue queue(2);
  QueuedTick row;
  const bool ok = queue.try_push(t) && queue.try_pop(row) && row.recv_ts_ns == t.recv_ts_ns &&
                  fingerprint(kTestSalt, identity(row)) ==
                  "443a9dfa22041a9689ef2cea119f30fc441c1616cb7a604e5da5d4710dcadefd";
  std::cout << (ok ? R"({"status":"PASS","reason":"self_test"})"
                   : R"({"status":"FAIL","reason":"self_test"})") << '\n';
  return ok ? 0 : 1;
}
}  // namespace

int main(int argc, char** argv) try {
  if (argc == 2 && std::string_view(argv[1]) == "--self-test") return self_test();
  StreamConfig cfg;
  const bool live = argc > 1 && std::string_view(argv[1]) == "--live";
  const int next = live ? 2 : 3;
  if (argc != next && argc != next + 2) return bad_config();
  int cpu = -1;
  if (argc > next && (!parse(argv[next], cfg.io_cpu_core) || !parse(argv[next + 1], cpu) ||
                      cfg.io_cpu_core < 0 || cfg.io_cpu_core >= CPU_SETSIZE ||
                      cpu < 0 || cpu >= CPU_SETSIZE || cpu == cfg.io_cpu_core)) return bad_config();
  const char* salt = std::getenv("TICKSTREAM_PAIR_SALT");
  if (live) {
    const char* key = std::getenv("TICKSTREAM_API_KEY");
    if (!key || !*key || !salt) return bad_config();
    cfg.api_key = key;
    cfg.host = "stream.tick-stream.xyz";
    cfg.port = 443;
    cfg.tls = true;
  } else {
    if (std::string_view(argv[1]) != "--loopback" || !parse(argv[2], cfg.port) || !cfg.port)
      return bad_config();
    cfg.api_key = "loopback";
    cfg.host = "127.0.0.1";
    cfg.tls = false;
    if (!salt) salt = kTestSalt;
  }
  if (std::string_view(salt).size() != 64 ||
      std::string_view(salt).find_first_not_of(kHex) != std::string_view::npos) return bad_config();

  cfg.path = "/v1?symbols=SI";
  cfg.capture_recv_ts = cfg.busy_poll = true;
  cfg.auto_reconnect = false;
  cfg.connect_timeout = live ? 4s : 750ms;
  cfg.ping_interval = cfg.liveness_timeout = 0ms;

  Session session(live);
  std::latch ready(1);
  bool pinned = false;
  std::jthread worker([&](std::stop_token token) {
    pinned = pin(cpu);
    ready.count_down();
    if (pinned) session.consume(token);
  });
  ready.wait();
  if (!pinned) return bad_config();
  auto handlers = session.handlers(cfg.io_cpu_core);
  StreamClient client(std::move(cfg), std::move(handlers));
  session.initial = Anchor::read();
  session.deadline = mono() + session.timeout.count();
  client.start();
  session.wait();
  client.stop();
  session.check_clock();
  worker.request_stop();
  worker.join();
  return session.report(live, salt);
} catch (...) {
  std::cout << R"({"status":"FAIL","reason":"internal_error"})" << '\n';
  return 1;
}
