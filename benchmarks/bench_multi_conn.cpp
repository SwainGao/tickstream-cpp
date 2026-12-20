// Experiment: does fanning out over N WebSocket connections increase delivered
// tick throughput? Runs a loopback server that blasts a fixed number of tick
// frames per connection and compares 1, 2 and 4 connections (each connection is
// its own StreamClient with its own I/O thread). --latency measures one
// connection from SDK frame receipt to callback entry, not network transit.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>

#include "tickstream/stream_client.hpp"

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = asio::ip::tcp;
using Clock = std::chrono::steady_clock;

namespace {

constexpr long long kTickTsu = 1749556800412000;
constexpr std::uint64_t kLatencyEndId = 987654;

double tick_price(int index) { return 5000.0 + (index % 1000) * 0.25; }

class BlastServer {
 public:
  BlastServer(int conns, int msgs_per_conn, bool latency)
      : acceptor_(ioc_, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0)),
        latency_(latency) {
    port_ = acceptor_.local_endpoint().port();
    // Pre-build the frames once so the server is not the bottleneck.
    frames_.reserve(static_cast<std::size_t>(msgs_per_conn));
    for (int i = 0; i < msgs_per_conn; ++i) {
      char buf[224];
      std::snprintf(buf, sizeof(buf),
                    R"({"type":"tick","symbol":"ES","price":%.2f,"size":1,"side":"buy","exch":"CME","ts":1749556800,"tsu":%lld})",
                    tick_price(i), kTickTsu + (latency_ ? i : 0));
      frames_.emplace_back(buf);
    }
    accept_next(conns);
    accept_thread_ = std::thread([this] { ioc_.run(); });
  }

  ~BlastServer() {
    stop_.store(true, std::memory_order_release);
    ioc_.stop();
    accept_thread_.join();
    for (auto& t : workers_) t.join();
  }

  std::uint16_t port() const { return port_; }
  void release() { go_.store(true, std::memory_order_release); }

 private:
  void accept_next(int remaining) {
    acceptor_.async_accept([this, remaining](beast::error_code ec, tcp::socket sock) {
      if (ec) return;
      workers_.emplace_back([this, sock = std::move(sock)]() mutable {
        serve(std::move(sock));
      });
      if (remaining > 1) accept_next(remaining - 1);
    });
  }

  void serve(tcp::socket sock) {
    websocket::stream<tcp::socket> ws(std::move(sock));
    beast::error_code ec;
    ws.accept(ec);
    if (ec) return;
    ws.text(true);
    ws.write(asio::buffer(std::string(
                 R"({"type":"welcome","plan":"test","caps":{"ticks":true},"subscribed":[]})")),
             ec);
    if (ec) return;
    while (!go_.load(std::memory_order_acquire)) {
      if (stop_.load(std::memory_order_acquire)) return;
      std::this_thread::yield();
    }
    for (const auto& f : frames_) {
      ws.write(asio::buffer(f), ec);
      if (ec) return;
    }
    if (latency_) {
      // An ordered marker lets the client detect a short stream or trailing
      // extra ticks instead of stopping as soon as it observes N callbacks.
      const std::string end = R"({"type":"pong","id":)" + std::to_string(kLatencyEndId) + "}";
      ws.write(asio::buffer(end), ec);
      if (ec) return;
    }
    beast::flat_buffer buf;
    ws.read(buf, ec);  // keep the socket open until its client stops
  }

  asio::io_context ioc_;
  tcp::acceptor acceptor_;
  bool latency_;
  std::uint16_t port_ = 0;
  std::atomic<bool> go_{false};
  std::atomic<bool> stop_{false};
  std::thread accept_thread_;
  std::vector<std::thread> workers_;
  std::vector<std::string> frames_;
};

// One writer per count; keep different callbacks off the same cache line.
struct alignas(64) ClientCount {
  int ticks = 0;
  bool welcomed = false;
  int first_invalid = -1;
};

template <bool Latency = false>
bool run_case(int conns, int msgs_per_conn) {
  BlastServer server(conns, msgs_per_conn, Latency);

  tickstream::StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.host = "127.0.0.1";
  cfg.port = server.port();
  cfg.tls = false;
  cfg.auto_reconnect = false;
  cfg.ping_interval = std::chrono::milliseconds(0);
  cfg.liveness_timeout = std::chrono::milliseconds(0);

  std::mutex mu;
  std::condition_variable cv;
  int ready = 0;
  int finished = 0;
  bool disconnected = false;
  Clock::time_point end;

  std::vector<std::int64_t> samples;
  if constexpr (Latency) samples.resize(static_cast<std::size_t>(conns) * msgs_per_conn);

  std::vector<ClientCount> counts(static_cast<std::size_t>(conns));
  std::vector<std::unique_ptr<tickstream::StreamClient>> clients;
  for (int c = 0; c < conns; ++c) {
    auto& count = counts[static_cast<std::size_t>(c)];
    tickstream::StreamHandlers handlers;
    handlers.on_welcome = [&, counter = &count](const tickstream::Welcome&) {
      if (counter->welcomed) return;
      counter->welcomed = true;
      std::lock_guard lock(mu);
      ++ready;
      cv.notify_one();
    };
    handlers.on_connection = [&](const tickstream::ConnectionEvent& ev) {
      if (ev.phase != tickstream::ConnectionEvent::Phase::Disconnected) return;
      std::lock_guard lock(mu);
      disconnected = true;
      cv.notify_one();
    };
    if constexpr (Latency) {
      auto* sample = samples.data() + static_cast<std::size_t>(c) * msgs_per_conn;
      handlers.on_tick = [&, counter = &count, sample](const tickstream::Tick& tick) {
        const auto entered = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                 Clock::now().time_since_epoch()).count();
        const int i = counter->ticks++;
        if (i >= msgs_per_conn) return;  // Report excess ticks via the final count.
        sample[i] = entered - tick.recv_ts_ns;
        if (counter->first_invalid < 0 &&
            (tick.recv_ts_ns <= 0 || sample[i] < 0 || tick.tsu != kTickTsu + i ||
             tick.ts != kTickTsu / 1000000 || tick.price != tick_price(i) ||
             tick.symbol != "ES" || tick.exch != "CME" || tick.size != 1 ||
             tick.side != tickstream::Side::Buy)) {
          counter->first_invalid = i;
        }
      };
      handlers.on_pong = [&](const tickstream::Pong& pong) {
        if (pong.id != kLatencyEndId) return;
        std::lock_guard lock(mu);
        ++finished;
        cv.notify_one();
      };
    } else {
      handlers.on_tick = [&, counter = &count](const tickstream::Tick&) {
        if (++counter->ticks != msgs_per_conn) return;
        const auto completed_at = Clock::now();
        std::lock_guard lock(mu);
        end = std::max(end, completed_at);
        ++finished;
        cv.notify_one();
      };
    }
    clients.push_back(std::make_unique<tickstream::StreamClient>(cfg, std::move(handlers)));
  }
  for (auto& c : clients) c->start();

  Clock::time_point start;
  bool completed;
  {
    std::unique_lock lock(mu);
    cv.wait_for(lock, std::chrono::seconds(10), [&] { return ready == conns || disconnected; });
    if (ready != conns || disconnected) {
      std::fprintf(stderr, "conns=%d: benchmark failed before start (%d/%d welcomes)\n",
                   conns, ready, conns);
      return false;
    }

    start = Clock::now();
    server.release();
    cv.wait_for(lock, std::chrono::seconds(20), [&] { return finished == conns || disconnected; });
    completed = finished == conns && !disconnected;
  }
  for (auto& c : clients) c->stop();

  bool valid = completed;
  for (std::size_t c = 0; c < counts.size(); ++c) {
    const auto stats = clients[c]->stats();
    if constexpr (Latency) {
      if (counts[c].first_invalid >= 0) {
        std::fprintf(stderr, "client=%zu: invalid or out-of-order tick at index %d\n",
                     c, counts[c].first_invalid);
        valid = false;
      }
    }
    if (counts[c].ticks != msgs_per_conn || stats.parse_errors != 0 ||
        stats.handler_exceptions != 0) {
      std::fprintf(stderr, "conns=%d client=%zu: ticks=%d/%d parse_errors=%llu handler_exceptions=%llu\n",
                   conns, c, counts[c].ticks, msgs_per_conn,
                   static_cast<unsigned long long>(stats.parse_errors),
                   static_cast<unsigned long long>(stats.handler_exceptions));
      valid = false;
    }
  }
  if (!valid) {
    std::fprintf(stderr, "conns=%d: benchmark incomplete; results not reported\n", conns);
    return false;
  }

  if constexpr (Latency) {
    std::sort(samples.begin(), samples.end());
    const auto percentile = [&](std::size_t per_mille) {
      return samples[(samples.size() * per_mille + 999) / 1000 - 1];  // nearest rank
    };
    std::printf("conns=%d recv_to_callback samples=%zu p50=%lldns p95=%lldns "
                "p99=%lldns p99.9=%lldns max=%lldns\n",
                conns, samples.size(), static_cast<long long>(percentile(500)),
                static_cast<long long>(percentile(950)), static_cast<long long>(percentile(990)),
                static_cast<long long>(percentile(999)), static_cast<long long>(samples.back()));
  } else {
    const double elapsed_ms = std::chrono::duration<double, std::milli>(end - start).count();
    const auto total = static_cast<long long>(conns) * msgs_per_conn;
    const double agg = static_cast<double>(total) / (elapsed_ms / 1000.0);
    std::printf("conns=%d msgs=%lld/%lld elapsed=%.2fms aggregate=%.0f msg/s per_conn=%.0f msg/s\n",
                conns, total, total, elapsed_ms, agg, agg / conns);
  }
  return true;
}

}  // namespace

int main(int argc, char* argv[]) {
  constexpr int kMsgs = 20000;
  if (argc == 2 && std::string_view(argv[1]) == "--latency") return run_case<true>(1, kMsgs) ? 0 : 1;
  if (argc != 1) {
    std::fprintf(stderr, "usage: %s [--latency]\n", argv[0]);
    return 2;
  }
  bool ok = true;
  for (int conns : {1, 2, 4}) ok = run_case(conns, kMsgs) && ok;
  return ok ? 0 : 1;
}
