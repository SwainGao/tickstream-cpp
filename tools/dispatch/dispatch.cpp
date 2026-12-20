// Linux, synthetic TLS 1.3 loopback only. Run via matrix.py.
#include <tickstream/stream_client.hpp>
#include <tickstream/tick_queue.hpp>

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <sched.h>
#include <time.h>
#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {
using namespace tickstream;
using namespace std::chrono;
namespace net = boost::asio;
namespace ws = boost::beast::websocket;
using tcp = net::ip::tcp;
using Clock = steady_clock;
using Ns = std::int64_t;
constexpr Ns kEpoch = 1749556800000000;
constexpr int kWarm = 1024;

void require(bool condition, const char* why) {
  if (!condition) {
    std::cerr << "dispatch: " << why << std::endl;
    std::_Exit(1);
  }
}

int number(std::string_view s, int low, int high) {
  int v{};
  auto end = s.data() + s.size();
  auto r = std::from_chars(s.data(), end, v);
  require(r.ec == std::errc{} && r.ptr == end && low <= v && v <= high, "bad parameter");
  return v;
}

Ns now() { return duration_cast<nanoseconds>(Clock::now().time_since_epoch()).count(); }
Ns cpu() {
  timespec ts{};
  require(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts) == 0, "thread clock");
  return ts.tv_sec * Ns{1000000000} + ts.tv_nsec;
}

void pin(int core) {
  if (core < 0) return;
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(core, &set);
  require(sched_setaffinity(0, sizeof set, &set) == 0, "cannot pin thread");
}

// Diagnostics only. Thread clocks and context switches perturb the hot path;
// normal comparison runs use the four existing timestamps only.
struct Sample {
  Ns wall{}, thread{};
  long preempt{}, voluntary{};
  void take() {
    rusage u{};
    require(getrusage(RUSAGE_THREAD, &u) == 0, "thread usage");
    *this = {now(), cpu(), u.ru_nivcsw, u.ru_nvcsw};
  }
};

// Each lane has only one writer. Cross-lane timestamps are read after join.
struct alignas(128) Lane {
  Lane(int n, bool trace) : at(n), samples(trace ? n : 0) {}
  std::vector<Ns> at;
  std::vector<Sample> samples;
  Ns start_cpu{}, used_cpu{};
  int count{};
  void record(Ns time) {
    require(count < static_cast<int>(at.size()), "extra tick");
    if (count == kWarm) start_cpu = cpu();
    if (!samples.empty()) samples[count].take();
    at[count++] = time;
    if (count == static_cast<int>(at.size())) used_cpu = cpu() - start_cpu;
  }
};

// Intervals between consecutive observations bracketing the affected tick.
// They can extend outside the latency window; report the span, not a claim
// that every ns of missing CPU time was inside the window.
void explain(std::string_view name, const Lane& lane, int i, Ns since) {
  int j = i - 1;
  while (j > 0 && lane.samples[j].wall > since) --j;
  const auto& a = lane.samples[j];
  const auto& b = lane.samples[i];
  const auto span = b.wall - a.wall;
  std::cout << ',' << name << "_span_ns=" << span
            << ',' << name << "_off_ns=" << span - (b.thread - a.thread)
            << ',' << name << "_preempt=" << b.preempt - a.preempt
            << ',' << name << "_voluntary=" << b.voluntary - a.voluntary;
}

void distribution(std::string_view name, const std::vector<Ns>& from, const std::vector<Ns>& to) {
  std::vector<Ns> d;
  for (std::size_t i = kWarm; i < to.size(); ++i) {
    require(from[i] > 0 && to[i] >= from[i], "invalid timing");
    d.push_back(to[i] - from[i]);
  }
  std::sort(d.begin(), d.end());
  auto p = [&](unsigned permille) { return d[(d.size() * permille + 999) / 1000 - 1]; };
  std::cout << ',' << name << "_p50_ns=" << p(500) << ',' << name << "_p95_ns=" << p(950);
  if (d.size() >= 1000) std::cout << ',' << name << "_p99_ns=" << p(990);
  if (d.size() >= 10000) std::cout << ',' << name << "_p999_ns=" << p(999);
  std::cout << ',' << name << "_max_ns=" << d.back();
}
}  // namespace

int main(int argc, char** argv) try {
  const bool trace = argc == 9 && std::string_view(argv[8]) == "--trace";
  require(argc == 8 || trace, "expected: busy queue samples burst sender_cpu io_cpu worker_cpu");
  const bool busy = number(argv[1], 0, 1);
  const bool queued = number(argv[2], 0, 1);
  const int count = number(argv[3], 64, 100000);
  const bool burst = number(argv[4], 0, 1);
  const int sender_cpu = number(argv[5], -1, CPU_SETSIZE - 1);
  const int io_cpu = number(argv[6], -1, CPU_SETSIZE - 1);
  const int worker_cpu = number(argv[7], -1, CPU_SETSIZE - 1);
  const int n = count + kWarm;
  std::vector<Ns> sent(n), ready(n);
  Lane callbacks(n, trace), strategy(n, trace);
  std::vector<Ns> written(trace ? n : 0);
  std::vector<std::string> messages;
  messages.reserve(n);
  for (int i = 0; i < n; ++i) {
    messages.push_back(R"({"type":"tick","symbol":"SI","price":32.125,"size":)" +
                       std::to_string(i % 9 + 1) +
                       R"(,"side":"buy","exch":"CME","ts":1749556800,"tsu":)" +
                       std::to_string(kEpoch + i) + "}");
  }

  net::io_context io;
  net::ssl::context tls(net::ssl::context::tls_server);
  require(SSL_CTX_set_min_proto_version(tls.native_handle(), TLS1_3_VERSION) == 1, "TLS 1.3");
  tls.use_certificate_file("server.crt", net::ssl::context::pem);
  tls.use_private_key_file("server.key", net::ssl::context::pem);
  tcp::acceptor acceptor(io, {net::ip::address_v4::loopback(), 0});
  StreamConfig cfg;
  cfg.host = "127.0.0.1";
  cfg.port = acceptor.local_endpoint().port();
  cfg.tls = true;
  cfg.ca_file = "server.crt";
  cfg.api_key = "loopback";
  cfg.path = "/v1?symbols=SI";
  cfg.auto_reconnect = false;
  cfg.ping_interval = cfg.liveness_timeout = 0ms;
  cfg.busy_poll = busy;
  cfg.io_cpu_core = io_cpu;
  auto queue = queued ? std::make_unique<TickQueue>(4096) : nullptr;
  std::atomic<bool> welcomed{false}, finished{false};
  const auto consume = [&](const auto& t, std::string_view symbol, std::string_view exch, Ns entry) {
    const auto i = strategy.count;
    strategy.record(entry);
    require(symbol == "SI" && exch == "CME" && t.ts == kEpoch / 1000000 &&
            t.tsu == kEpoch + i && t.price == 32.125 && t.size == i % 9 + 1 &&
            t.side == Side::Buy && t.recv_ts_ns > 0, "missing, reordered or corrupt tick");
    ready[i] = t.recv_ts_ns;
    // Deliberate wall-time stall to model a nontrivial strategy in bursts.
    if (burst) while (now() - entry < 10000) {}
  };

  StreamHandlers h;
  h.on_error = [](const auto&) { require(false, "stream error"); };
  h.on_warning = [](const auto&) { require(false, "unexpected warning"); };
  h.on_welcome = [&](const Welcome& w) {
    require(io_cpu < 0 || sched_getcpu() == io_cpu, "I/O affinity");
    require(w.subscribed.size() == 1 && w.subscribed.front() == "SI", "subscription");
    welcomed.store(true);
  };
  h.on_tick = [&](const Tick& t) {
    auto entry = now();
    callbacks.record(entry);
    if (queue) require(queue->try_push(t), "tick rejected by queue");
    else consume(t, t.symbol, t.exch, entry);
  };
  h.on_pong = [&](const Pong& p) {
    require(p.id == 765 && callbacks.count == n, "incomplete stream");
    finished.store(true);
  };
  StreamClient client(cfg, std::move(h));
  std::jthread worker;
  if (queue) {
    worker = std::jthread([&](std::stop_token stop) {
      pin(worker_cpu);
      QueuedTick t;
      while (strategy.count != n && !stop.stop_requested()) {
        if (queue->try_pop(t)) {
          const auto entry = now();
          consume(t, t.symbol(), t.exch(), entry);
        } else {
#if defined(__x86_64__) || defined(__i386__)
          __builtin_ia32_pause();
#endif
        }
      }
    });
  }
  // Let an unpinned I/O thread inherit the original affinity, not the sender's.
  client.start();
  pin(sender_cpu);
  ws::stream<net::ssl::stream<tcp::socket>> server(acceptor.accept(), tls);
  server.next_layer().next_layer().set_option(tcp::no_delay(true));
  server.next_layer().handshake(net::ssl::stream_base::server);
  server.accept();
  server.text(true);
  auto send = [&](std::string_view s) { server.write(net::buffer(s)); };
  send(R"({"type":"welcome","caps":{"ticks":true},"subscribed":["SI"]})");
  while (!welcomed.load()) std::this_thread::sleep_for(100us);
  const int batch = burst ? 16 : 1;
  const auto interval = batch * 100us;
  auto due = Clock::now();
  int late = 0;
  for (int i = 0; i < n; ++i) {
    if (i % batch == 0) {
      due += interval;
      std::this_thread::sleep_until(due);
      const auto wake = Clock::now();
      if (wake > due + interval) {
        due = wake;
        if (i >= kWarm) ++late;
      }
    }
    sent[i] = now();
    send(messages[i]);
    if (trace) written[i] = now();
  }
  send(R"({"type":"pong","id":765})");
  while (!finished.load()) std::this_thread::sleep_for(100us);
  client.stop();
  if (worker.joinable()) worker.join();
  require(callbacks.count == n && strategy.count == n && (!queue || !queue->gap_detected()), "gap");
  std::cout << "count=" << count << ",late=" << late
            << ",duration_ns=" << strategy.at.back() - sent[kWarm]
            << ",io_cpu_ns=" << callbacks.used_cpu
            << ",worker_cpu_ns=" << (queued ? strategy.used_cpu : 0);
  int worst = kWarm, slow = 0, episodes = 0;
  bool previous = false;
  for (int i = kWarm; i < n; ++i) {
    auto elapsed = strategy.at[i] - sent[i];
    if (elapsed > strategy.at[worst] - sent[worst]) worst = i;
    bool delayed = elapsed >= 1000000;
    slow += delayed;
    episodes += delayed && !previous;
    previous = delayed;
  }
  std::cout << ",worst_index=" << worst - kWarm << ",slow_1ms=" << slow
            << ",episodes_1ms=" << episodes
            << ",worst_frame_ns=" << ready[worst] - sent[worst]
            << ",worst_dispatch_ns=" << callbacks.at[worst] - ready[worst]
            << ",worst_handoff_ns=" << strategy.at[worst] - callbacks.at[worst];
  if (trace) {
    std::cout << ",write_ns=" << written[worst] - sent[worst];
    explain("io", callbacks, worst, sent[worst]);
    if (queued) explain("worker", strategy, worst, callbacks.at[worst]);
  }
  distribution("strategy", sent, strategy.at);
  distribution("frame", sent, ready);
  distribution("dispatch", ready, callbacks.at);
  distribution("handoff", callbacks.at, strategy.at);
  std::cout << '\n';
} catch (const std::exception& e) {
  std::cerr << "dispatch failed: " << e.what() << '\n';
  return 1;
}
