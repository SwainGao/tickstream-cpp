// Two WebSocket connections on two I/O threads, each pushing parsed ticks into
// its own lock-free SPSC ring consumed by one dispatcher thread.

#include <gtest/gtest.h>

#include <atomic>
#include <cstdio>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>

#include "tickstream/spsc_ring.hpp"
#include "tickstream/stream_client.hpp"

namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = asio::ip::tcp;

struct RingTick {
  std::int64_t seq = 0;
  double price = 0.0;
};

std::string make_tick(const char* symbol, int /*conn_index*/, int seq) {
  // price encodes (symbol, seq) for verification
  const double base = (std::string_view(symbol) == "ES") ? 0.0 : 100000.0;
  const double price = base + static_cast<double>(seq);
  char buf[256];
  std::snprintf(buf, sizeof(buf),
                R"({"type":"tick","symbol":"%s","price":%.1f,"size":1,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})",
                symbol, price);
  return std::string(buf);
}

class MultiServer {
 public:
  MultiServer(std::vector<std::string> symbols, int msgs_per_conn, int max_conns)
      : symbols_(std::move(symbols)),
        msgs_per_conn_(msgs_per_conn),
        acceptor_(ioc_, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0)) {
    port_ = acceptor_.local_endpoint().port();
    acceptor_thread_ = std::thread([this, max_conns] { run(max_conns); });
  }

  ~MultiServer() {
    stop_ = true;
    beast::error_code ec;
    acceptor_.close(ec);
    if (acceptor_thread_.joinable()) acceptor_thread_.join();
    for (auto& t : handlers_) {
      if (t.joinable()) t.join();
    }
  }

  std::uint16_t port() const { return port_; }

 private:
  void run(int max_conns) {
    for (int i = 0; i < max_conns && !stop_; ++i) {
      tcp::socket sock(ioc_);
      beast::error_code ec;
      acceptor_.accept(sock, ec);
      if (ec) return;
      auto ws = std::make_shared<websocket::stream<tcp::socket>>(std::move(sock));
      ws->accept(ec);
      if (ec) return;
      const int idx = i;
      handlers_.emplace_back([this, ws, idx] { serve(*ws, idx); });
    }
  }

  void serve(websocket::stream<tcp::socket>& ws, int idx) {
    beast::error_code ec;
    ws.text(true);
    const std::string welcome =
        R"({"type":"welcome","plan":"test","caps":{"ticks":true},"subscribed":[]})";
    ws.write(asio::buffer(welcome), ec);
    if (ec) return;
    const char* symbol = symbols_[static_cast<std::size_t>(idx) % symbols_.size()].c_str();
    for (int i = 0; i < msgs_per_conn_; ++i) {
      const std::string msg = make_tick(symbol, idx, i);
      ws.write(asio::buffer(msg), ec);
      if (ec) return;
    }
    beast::flat_buffer buf;
    while (!stop_) {
      buf.clear();
      ws.read(buf, ec);
      if (ec) return;
    }
  }

  std::vector<std::string> symbols_;
  int msgs_per_conn_ = 0;
  asio::io_context ioc_;
  tcp::acceptor acceptor_;
  std::uint16_t port_ = 0;
  std::atomic<bool> stop_{false};
  std::thread acceptor_thread_;
  std::vector<std::thread> handlers_;
};

}  // namespace

TEST(MultiConnection, TwoThreadsFanIntoSpscRings) {
  constexpr int kMsgsPerConn = 500;
  constexpr int kConns = 2;
  MultiServer server({"ES", "NQ"}, kMsgsPerConn, kConns);

  tickstream::StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.host = "127.0.0.1";
  cfg.port = server.port();
  cfg.tls = false;
  cfg.auto_reconnect = false;
  cfg.ping_interval = std::chrono::milliseconds(60000);
  cfg.liveness_timeout = std::chrono::milliseconds(0);

  tickstream::SpscRing<RingTick> rings[kConns] = {tickstream::SpscRing<RingTick>(1024),
                                                  tickstream::SpscRing<RingTick>(1024)};
  std::atomic<int> dropped{0};

  std::vector<std::unique_ptr<tickstream::StreamClient>> clients;
  for (int c = 0; c < kConns; ++c) {
    tickstream::StreamHandlers handlers;
    handlers.on_tick = [&rings, &dropped](const tickstream::Tick& t) {
      RingTick rt{-1, t.price};
      rt.seq = static_cast<std::int64_t>(t.price);
      const int ring = (t.symbol == "ES") ? 0 : 1;
      if (!rings[ring].try_push(rt)) dropped.fetch_add(1);
    };
    clients.push_back(std::make_unique<tickstream::StreamClient>(cfg, std::move(handlers)));
  }

  // One consumer thread drains both rings (single consumer per ring).
  std::atomic<std::int64_t> consumed{0};
  std::atomic<bool> consumer_stop{false};
  std::int64_t expected_seq[kConns] = {0, 0};
  std::int64_t last_value[kConns] = {-1, -1};
  std::atomic<int> order_errors{0};
  std::thread consumer([&] {
    while (!consumer_stop.load(std::memory_order_acquire)) {
      bool got = false;
      for (int c = 0; c < kConns; ++c) {
        RingTick rt;
        if (rings[c].try_pop(rt)) {
          got = true;
          const std::int64_t expected = static_cast<std::int64_t>(c * 100000 + expected_seq[c]);
          if (rt.seq != expected) ++order_errors;
          ++expected_seq[c];
          consumed.fetch_add(1, std::memory_order_release);
        }
      }
      if (!got) std::this_thread::yield();
    }
  });

  for (auto& client : clients) client->start();

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (consumed.load(std::memory_order_acquire) < kConns * kMsgsPerConn &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  const std::int64_t got = consumed.load();
  consumer_stop.store(true, std::memory_order_release);
  consumer.join();
  for (auto& client : clients) client->stop();

  EXPECT_EQ(got, kConns * kMsgsPerConn);
  EXPECT_EQ(dropped.load(), 0);
  EXPECT_EQ(order_errors.load(), 0);
  EXPECT_EQ(expected_seq[0], kMsgsPerConn);
  EXPECT_EQ(expected_seq[1], kMsgsPerConn);
}
