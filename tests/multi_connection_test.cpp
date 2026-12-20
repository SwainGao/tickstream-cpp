// Two WebSocket connections on two I/O threads, each pushing parsed ticks into
// its own lock-free SPSC ring consumed by one dispatcher thread.

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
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

#include "tickstream/spsc_ring.hpp"
#include "tickstream/stream_client.hpp"

namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = asio::ip::tcp;

constexpr std::array<std::string_view, 2> kSymbols{"ES", "NQ"};
constexpr std::array<double, 2> kPrices{5000.0, 20000.0};

struct RingTick {
  double price;
  bool symbol_matches;
};

std::string make_tick(std::size_t symbol_index, int seq) {
  // Fractional prices also catch truncation during parsing or handoff.
  const auto symbol = kSymbols[symbol_index];
  char buf[256];
  std::snprintf(buf, sizeof(buf),
                R"({"type":"tick","symbol":"%.*s","price":%.2f,"size":1,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})",
                static_cast<int>(symbol.size()), symbol.data(), kPrices[symbol_index] + seq * 0.25);
  return std::string(buf);
}

class MultiServer {
 public:
  MultiServer(int msgs_per_conn, int max_conns)
      : msgs_per_conn_(msgs_per_conn),
        max_conns_(max_conns),
        acceptor_(ioc_, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0)) {
    port_ = acceptor_.local_endpoint().port();
    accept_next(max_conns);
    acceptor_thread_ = std::thread([this] { ioc_.run(); });
  }

  ~MultiServer() {
    {
      std::lock_guard lock(gate_mu_);
      stopping_ = true;
    }
    gate_.notify_all();
    ioc_.stop();
    acceptor_thread_.join();
    // Clients are stopped (or destroyed) before the server, so blocking reads
    // on accepted sockets have already been released.
    for (auto& t : handlers_) t.join();
  }

  std::uint16_t port() const { return port_; }

 private:
  void accept_next(int remaining) {
    acceptor_.async_accept([this, remaining](beast::error_code ec, tcp::socket sock) {
      if (ec) return;
      handlers_.emplace_back([this, sock = std::move(sock)]() mutable {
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
    const std::string welcome =
        R"({"type":"welcome","plan":"test","caps":{"ticks":true},"subscribed":[]})";
    ws.write(asio::buffer(welcome), ec);
    if (ec) return;
    beast::flat_buffer buf;
    ws.read(buf, ec);
    if (ec) return;
    const auto request = beast::buffers_to_string(buf.data());
    std::size_t symbol_index;
    if (request == R"({"op":"subscribe","channel":"ticks","symbols":["ES"]})") {
      symbol_index = 0;
    } else if (request == R"({"op":"subscribe","channel":"ticks","symbols":["NQ"]})") {
      symbol_index = 1;
    } else {
      return;
    }
    {
      // Neither connection can deliver ticks before both subscriptions arrive.
      std::unique_lock lock(gate_mu_);
      if (++subscribed_ == max_conns_) gate_.notify_all();
      gate_.wait(lock, [&] { return stopping_ || subscribed_ == max_conns_; });
      if (stopping_) return;
    }
    for (int i = 0; i < msgs_per_conn_; ++i) {
      const std::string msg = make_tick(symbol_index, i);
      ws.write(asio::buffer(msg), ec);
      if (ec) return;
    }
    buf.clear();
    ws.read(buf, ec);  // keep the socket open until its client stops
  }

  const int msgs_per_conn_;
  const int max_conns_;
  asio::io_context ioc_;
  tcp::acceptor acceptor_;
  std::uint16_t port_ = 0;
  std::thread acceptor_thread_;
  std::vector<std::thread> handlers_;
  std::mutex gate_mu_;
  std::condition_variable gate_;
  int subscribed_ = 0;
  bool stopping_ = false;
};

}  // namespace

TEST(MultiConnection, TwoThreadsFanIntoSpscRings) {
  constexpr int kMsgsPerConn = 500;
  constexpr auto kConns = kSymbols.size();
  MultiServer server(kMsgsPerConn, kConns);

  tickstream::StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.host = "127.0.0.1";
  cfg.port = server.port();
  cfg.tls = false;
  cfg.auto_reconnect = false;
  cfg.ping_interval = std::chrono::milliseconds(0);
  cfg.liveness_timeout = std::chrono::milliseconds(0);

  tickstream::SpscRing<RingTick> rings[kConns] = {tickstream::SpscRing<RingTick>(1024),
                                                  tickstream::SpscRing<RingTick>(1024)};
  std::atomic<int> dropped{0};

  // One consumer thread drains both rings (single consumer per ring).
  std::atomic<std::size_t> consumed{0};
  std::array<int, kConns> next{};
  std::array<int, kConns> data_errors{};
  std::array<std::thread::id, kConns> io_threads;
  std::jthread consumer([&](std::stop_token stop) {
    while (true) {
      const bool producers_stopped = stop.stop_requested();
      bool got = false;
      for (std::size_t c = 0; c < kConns; ++c) {
        RingTick rt;
        if (rings[c].try_pop(rt)) {
          got = true;
          if (!rt.symbol_matches || rt.price != kPrices[c] + next[c] * 0.25) ++data_errors[c];
          ++next[c];
          consumed.fetch_add(1, std::memory_order_relaxed);
        }
      }
      if (!got) {
        if (producers_stopped) return;
        std::this_thread::yield();
      }
    }
  });

  std::array<std::unique_ptr<tickstream::StreamClient>, kConns> clients;
  for (std::size_t c = 0; c < kConns; ++c) {
    tickstream::StreamHandlers handlers;
    handlers.on_welcome = [&io_threads, c](const tickstream::Welcome&) {
      io_threads[c] = std::this_thread::get_id();
    };
    handlers.on_tick = [&rings, &dropped, c](const tickstream::Tick& t) {
      if (!rings[c].try_push(RingTick{t.price, t.symbol == kSymbols[c]})) {
        dropped.fetch_add(1, std::memory_order_relaxed);
      }
    };
    clients[c] = std::make_unique<tickstream::StreamClient>(cfg, std::move(handlers));
  }
  for (std::size_t c = 0; c < kConns; ++c) {
    clients[c]->start();
    ASSERT_TRUE(clients[c]->subscribe(tickstream::Channel::Ticks, kSymbols[c]).valid());
  }

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (consumed.load(std::memory_order_relaxed) < kConns * kMsgsPerConn &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  for (auto& client : clients) client->stop();
  consumer.request_stop();
  consumer.join();

  EXPECT_EQ(dropped.load(), 0);
  EXPECT_NE(io_threads[0], io_threads[1]);
  for (std::size_t c = 0; c < kConns; ++c) {
    EXPECT_NE(io_threads[c], std::thread::id{}) << kSymbols[c] << " did not receive welcome";
    EXPECT_EQ(next[c], kMsgsPerConn) << kSymbols[c];
    EXPECT_EQ(data_errors[c], 0) << kSymbols[c];
    EXPECT_EQ(clients[c]->stats().parse_errors, 0u) << kSymbols[c];
  }
}

TEST(MultiConnection, ServerStopsWhileWaitingForAnotherClient) {
  MultiServer server(0, 2);
  tickstream::StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.host = "127.0.0.1";
  cfg.port = server.port();
  cfg.tls = false;
  cfg.auto_reconnect = false;

  std::mutex mu;
  std::condition_variable cv;
  bool welcome = false;
  tickstream::StreamHandlers handlers;
  handlers.on_welcome = [&](const tickstream::Welcome&) {
    std::lock_guard lock(mu);
    welcome = true;
    cv.notify_one();
  };
  tickstream::StreamClient client(cfg, std::move(handlers));
  client.start();
  {
    std::unique_lock lock(mu);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&] { return welcome; }));
  }
  client.stop();
}
