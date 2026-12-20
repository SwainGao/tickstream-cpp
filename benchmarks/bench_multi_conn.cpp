// Experiment: does fanning out over N WebSocket connections increase delivered
// tick throughput? Runs a loopback server that blasts a fixed number of tick
// frames per connection and compares 1, 2 and 4 connections (each connection is
// its own StreamClient with its own I/O thread).

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <memory>
#include <mutex>
#include <string>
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

class BlastServer {
 public:
  BlastServer(int conns, int msgs_per_conn)
      : conns_(conns),
        msgs_(msgs_per_conn),
        acceptor_(ioc_, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0)) {
    port_ = acceptor_.local_endpoint().port();
    // Pre-build the frames once so the server is not the bottleneck.
    frames_.reserve(static_cast<std::size_t>(msgs_));
    for (int i = 0; i < msgs_; ++i) {
      char buf[224];
      std::snprintf(buf, sizeof(buf),
                    R"({"type":"tick","symbol":"ES","price":%.2f,"size":1,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})",
                    5000.0 + (i % 1000) * 0.25);
      frames_.emplace_back(buf);
    }
    accept_thread_ = std::thread([this] { accept_loop(); });
  }

  ~BlastServer() {
    stop_ = true;
    beast::error_code ec;
    acceptor_.close(ec);
    if (accept_thread_.joinable()) accept_thread_.join();
    for (auto& t : workers_) {
      if (t.joinable()) t.join();
    }
  }

  std::uint16_t port() const { return port_; }
  void release() { go_.store(true, std::memory_order_release); }

 private:
  void accept_loop() {
    for (int i = 0; i < conns_ && !stop_; ++i) {
      tcp::socket sock(ioc_);
      beast::error_code ec;
      acceptor_.accept(sock, ec);
      if (ec) return;
      auto ws = std::make_shared<websocket::stream<tcp::socket>>(std::move(sock));
      ws->accept(ec);
      if (ec) return;
      workers_.emplace_back([this, ws] { serve(*ws); });
    }
  }

  void serve(websocket::stream<tcp::socket>& ws) {
    beast::error_code ec;
    ws.text(true);
    ws.write(asio::buffer(std::string(
                 R"({"type":"welcome","plan":"test","caps":{"ticks":true},"subscribed":[]})")),
             ec);
    if (ec) return;
    while (!go_.load(std::memory_order_acquire) && !stop_) std::this_thread::yield();
    for (const auto& f : frames_) {
      ws.write(asio::buffer(f), ec);
      if (ec) return;
    }
    beast::flat_buffer buf;
    while (!stop_) {
      buf.clear();
      ws.read(buf, ec);
      if (ec) return;
    }
  }

  int conns_ = 0;
  int msgs_ = 0;
  asio::io_context ioc_;
  tcp::acceptor acceptor_;
  std::uint16_t port_ = 0;
  std::atomic<bool> go_{false};
  std::atomic<bool> stop_{false};
  std::thread accept_thread_;
  std::vector<std::thread> workers_;
  std::vector<std::string> frames_;
};

void run_case(int conns, int msgs_per_conn) {
  BlastServer server(conns, msgs_per_conn);

  tickstream::StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.host = "127.0.0.1";
  cfg.port = server.port();
  cfg.tls = false;
  cfg.auto_reconnect = false;
  cfg.ping_interval = std::chrono::milliseconds(60000);
  cfg.liveness_timeout = std::chrono::milliseconds(0);

  std::mutex mu;
  std::condition_variable cv;
  int connected = 0;
  std::atomic<std::int64_t> received{0};

  std::vector<std::unique_ptr<tickstream::StreamClient>> clients;
  for (int c = 0; c < conns; ++c) {
    tickstream::StreamHandlers handlers;
    handlers.on_connection = [&](const tickstream::ConnectionEvent& ev) {
      if (ev.phase == tickstream::ConnectionEvent::Phase::Connected) {
        std::lock_guard<std::mutex> lock(mu);
        ++connected;
        cv.notify_all();
      }
    };
    handlers.on_tick = [&](const tickstream::Tick&) {
      if (received.fetch_add(1, std::memory_order_relaxed) + 1 >=
          static_cast<std::int64_t>(conns) * msgs_per_conn) {
        std::lock_guard<std::mutex> lock(mu);
        cv.notify_all();
      }
    };
    clients.push_back(std::make_unique<tickstream::StreamClient>(cfg, std::move(handlers)));
  }
  for (auto& c : clients) c->start();
  {
    std::unique_lock<std::mutex> lock(mu);
    if (!cv.wait_for(lock, std::chrono::seconds(10), [&] { return connected == conns; })) {
      std::printf("conns=%d: clients failed to connect\n", conns);
      return;
    }
  }

  const auto t0 = Clock::now();
  server.release();
  {
    std::unique_lock<std::mutex> lock(mu);
    cv.wait_for(lock, std::chrono::seconds(20), [&] {
      return received.load(std::memory_order_relaxed) >=
             static_cast<std::int64_t>(conns) * msgs_per_conn;
    });
  }
  const auto t1 = Clock::now();
  for (auto& c : clients) c->stop();

  const double elapsed_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
  const std::int64_t got = received.load();
  const std::int64_t total = static_cast<std::int64_t>(conns) * msgs_per_conn;
  const double agg = static_cast<double>(got) / (elapsed_ms / 1000.0);
  std::printf("conns=%d msgs=%lld/%lld elapsed=%.2fms aggregate=%.0f msg/s per_conn=%.0f msg/s\n",
              conns, static_cast<long long>(got), static_cast<long long>(total), elapsed_ms,
              agg, agg / conns);
}

}  // namespace

int main() {
  constexpr int kMsgs = 20000;
  run_case(1, kMsgs);
  run_case(2, kMsgs);
  run_case(4, kMsgs);
  return 0;
}
