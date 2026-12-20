// Lifecycle, threading and framing edge cases for StreamClient against an
// in-process loopback WebSocket server. No external network is used.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>

#include "tickstream/stream_client.hpp"

namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = asio::ip::tcp;

const std::string kTick1 =
    R"({"type":"tick","symbol":"ES","price":5283.25,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})";
const std::string kWelcome =
    R"({"type":"welcome","plan":"test","caps":{"ticks":true},"subscribed":[]})";

/// Loopback server with a per-connection script. Each accepted connection runs
/// `handler(ws, index)` on the server thread.
class ScriptedServer {
 public:
  using Handler = std::function<void(websocket::stream<tcp::socket>&, int)>;

  explicit ScriptedServer(Handler handler, int max_connections = 4)
      : acceptor_(ioc_, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0)),
        handler_(std::move(handler)),
        max_connections_(max_connections) {
    port_ = acceptor_.local_endpoint().port();
    thread_ = std::thread([this] { run(); });
  }

  ~ScriptedServer() { stop(); }

  std::uint16_t port() const { return port_; }
  int connections() const { return connections_.load(); }

  void stop() {
    stop_ = true;
    beast::error_code ec;
    acceptor_.close(ec);
    if (thread_.joinable()) thread_.join();
  }

 private:
  void run() {
    for (int i = 0; i < max_connections_ && !stop_; ++i) {
      tcp::socket sock(ioc_);
      beast::error_code ec;
      acceptor_.accept(sock, ec);
      if (ec) return;
      websocket::stream<tcp::socket> ws(std::move(sock));
      ws.accept(ec);
      if (ec) return;
      ++connections_;
      handler_(ws, i);
    }
  }

  asio::io_context ioc_;
  tcp::acceptor acceptor_;
  std::uint16_t port_ = 0;
  Handler handler_;
  int max_connections_ = 0;
  std::atomic<bool> stop_{false};
  std::atomic<int> connections_{0};
  std::thread thread_;
};

void send_text(websocket::stream<tcp::socket>& ws, const std::string& text) {
  beast::error_code ec;
  ws.text(true);
  ws.write(asio::buffer(text), ec);
}

void read_until_closed(websocket::stream<tcp::socket>& ws) {
  beast::flat_buffer buf;
  while (true) {
    buf.clear();
    beast::error_code ec;
    ws.read(buf, ec);
    if (ec) return;
  }
}

tickstream::StreamConfig local_config(std::uint16_t port) {
  tickstream::StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.host = "127.0.0.1";
  cfg.port = port;
  cfg.tls = false;
  cfg.ping_interval = std::chrono::milliseconds(60000);
  cfg.liveness_timeout = std::chrono::milliseconds(0);
  return cfg;
}

}  // namespace

TEST(StreamClientLifecycle, ConfigErrorReportedSynchronously) {
  const char* saved = std::getenv("TICKSTREAM_API_KEY");
  std::string saved_value = saved ? saved : "";
  unsetenv("TICKSTREAM_API_KEY");

  bool called = false;
  std::string code, message;
  tickstream::StreamConfig cfg;  // empty api_key, no server needed
  tickstream::StreamHandlers handlers;
  handlers.on_error = [&](const tickstream::StreamError& e) {
    called = true;
    code.assign(e.code);
    message.assign(e.message);
  };
  tickstream::StreamClient client(cfg, std::move(handlers));
  client.start();
  EXPECT_TRUE(called);
  EXPECT_EQ(code, "config_error");
  EXPECT_NE(message.find("api_key"), std::string::npos);
  client.stop();  // no thread started: no-op

  if (saved) setenv("TICKSTREAM_API_KEY", saved_value.c_str(), 1);
}

TEST(StreamClientLifecycle, InvalidCaFileIsConfigError) {
  bool called = false;
  std::string code;
  tickstream::StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.ca_file = "/nonexistent/ca-bundle.pem";
  tickstream::StreamHandlers handlers;
  handlers.on_error = [&](const tickstream::StreamError& e) {
    called = true;
    code.assign(e.code);
  };
  tickstream::StreamClient client(cfg, std::move(handlers));
  client.start();
  EXPECT_TRUE(called);
  EXPECT_EQ(code, "config_error");
  client.stop();
}

TEST(StreamClientLifecycle, HandlerExceptionIsCaughtAndStreamContinues) {
  ScriptedServer server(
      [](websocket::stream<tcp::socket>& ws, int) {
        send_text(ws, kWelcome);
        send_text(ws, kTick1);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        send_text(ws, kTick1);
        read_until_closed(ws);
      },
      1);

  std::atomic<int> ticks{0};
  std::atomic<int> errors{0};
  std::mutex mu;
  std::condition_variable cv;

  tickstream::StreamConfig cfg = local_config(server.port());
  cfg.auto_reconnect = false;
  tickstream::StreamHandlers handlers;
  handlers.on_tick = [&](const tickstream::Tick&) {
    if (ticks.fetch_add(1) == 0) throw std::runtime_error("boom");
    cv.notify_all();
  };
  handlers.on_error = [&](const tickstream::StreamError& e) {
    if (std::string_view(e.code) == "handler_exception") {
      errors.fetch_add(1);
      cv.notify_all();
    }
  };
  tickstream::StreamClient client(cfg, std::move(handlers));
  client.start();
  {
    std::unique_lock<std::mutex> lock(mu);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5),
                            [&] { return ticks.load() >= 2 && errors.load() >= 1; }));
  }
  client.stop();
  EXPECT_EQ(ticks.load(), 2);
  EXPECT_EQ(errors.load(), 1);
  EXPECT_EQ(client.stats().handler_exceptions, 1u);
}

TEST(StreamClientLifecycle, StopFromCallbackDoesNotDeadlock) {
  ScriptedServer server(
      [](websocket::stream<tcp::socket>& ws, int) {
        send_text(ws, kWelcome);
        send_text(ws, kTick1);
        read_until_closed(ws);
      },
      1);

  std::atomic<bool> stop_returned{false};
  tickstream::StreamClient* client_ptr = nullptr;
  tickstream::StreamConfig cfg = local_config(server.port());
  cfg.auto_reconnect = false;
  tickstream::StreamHandlers handlers;
  handlers.on_tick = [&](const tickstream::Tick&) {
    client_ptr->stop();
    stop_returned = true;
  };
  tickstream::StreamClient client(cfg, std::move(handlers));
  client_ptr = &client;
  client.start();

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!stop_returned && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_TRUE(stop_returned.load());
  // Second stop from the owner thread joins the I/O thread.
  client.stop();
  SUCCEED();
}

TEST(StreamClientLifecycle, RestartAfterStop) {
  ScriptedServer server(
      [](websocket::stream<tcp::socket>& ws, int index) {
        send_text(ws, kWelcome);
        std::string tick = kTick1;
        if (index > 0) {
          tick = R"({"type":"tick","symbol":"NQ","price":1.0,"size":1,"side":"buy","exch":"CME","ts":1,"tsu":1})";
        }
        send_text(ws, tick);
        read_until_closed(ws);
      },
      2);

  std::mutex mu;
  std::condition_variable cv;
  std::vector<std::string> symbols;

  tickstream::StreamConfig cfg = local_config(server.port());
  cfg.auto_reconnect = false;
  tickstream::StreamHandlers handlers;
  handlers.on_tick = [&](const tickstream::Tick& t) {
    std::lock_guard<std::mutex> lock(mu);
    symbols.emplace_back(t.symbol);
    cv.notify_all();
  };
  tickstream::StreamClient client(cfg, std::move(handlers));
  client.start();
  {
    std::unique_lock<std::mutex> lock(mu);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&] { return symbols.size() >= 1; }));
    ASSERT_EQ(symbols[0], "ES");
  }
  client.stop();
  client.start();
  {
    std::unique_lock<std::mutex> lock(mu);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&] { return symbols.size() >= 2; }));
    ASSERT_EQ(symbols[1], "NQ");
  }
  client.stop();
  EXPECT_GE(server.connections(), 2);
}

TEST(StreamClientLifecycle, FragmentedMessageReassembled) {
  ScriptedServer server(
      [](websocket::stream<tcp::socket>& ws, int) {
        send_text(ws, kWelcome);
        beast::error_code ec;
        ws.text(true);
        const auto first = asio::buffer(kTick1.data(), 40);
        const auto rest = asio::buffer(kTick1.data() + 40, kTick1.size() - 40);
        ws.write_some(false, first, ec);
        if (ec) return;
        ws.write_some(true, rest, ec);
        if (ec) return;
        read_until_closed(ws);
      },
      1);

  std::mutex mu;
  std::condition_variable cv;
  int ticks = 0;
  std::string symbol;
  tickstream::StreamConfig cfg = local_config(server.port());
  cfg.auto_reconnect = false;
  tickstream::StreamHandlers handlers;
  handlers.on_tick = [&](const tickstream::Tick& t) {
    std::lock_guard<std::mutex> lock(mu);
    ++ticks;
    symbol.assign(t.symbol);
    cv.notify_all();
  };
  tickstream::StreamClient client(cfg, std::move(handlers));
  client.start();
  {
    std::unique_lock<std::mutex> lock(mu);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&] { return ticks >= 1; }));
    EXPECT_EQ(symbol, "ES");
  }
  client.stop();
  EXPECT_EQ(client.stats().parse_errors, 0u);
}

TEST(StreamClientLifecycle, ConcurrentSubscribeUnsubscribe) {
  std::atomic<int> server_frames{0};
  ScriptedServer server(
      [&](websocket::stream<tcp::socket>& ws, int) {
        send_text(ws, kWelcome);
        beast::flat_buffer buf;
        while (true) {
          buf.clear();
          beast::error_code ec;
          ws.read(buf, ec);
          if (ec) return;
          server_frames.fetch_add(1);
        }
      },
      1);

  tickstream::StreamConfig cfg = local_config(server.port());
  cfg.auto_reconnect = false;
  std::mutex ready_mu;
  std::condition_variable ready_cv;
  bool connected = false;
  tickstream::StreamHandlers handlers;
  handlers.on_connection = [&](const tickstream::ConnectionEvent& ev) {
    if (ev.phase == tickstream::ConnectionEvent::Phase::Connected) {
      std::lock_guard<std::mutex> lock(ready_mu);
      connected = true;
      ready_cv.notify_all();
    }
  };
  tickstream::StreamClient client(cfg, std::move(handlers));
  client.start();
  {
    std::unique_lock<std::mutex> lock(ready_mu);
    ASSERT_TRUE(ready_cv.wait_for(lock, std::chrono::seconds(5), [&] { return connected; }));
  }

  constexpr int kThreads = 8;
  constexpr int kOps = 40;
  std::vector<std::thread> threads;
  std::atomic<int> valid_ids{0};
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      std::string sym = (t % 2 == 0) ? "ES" : "NQ";
      for (int i = 0; i < kOps; ++i) {
        auto id = client.subscribe(tickstream::Channel::Ticks, std::string_view(sym));
        if (id.valid()) valid_ids.fetch_add(1);
        client.unsubscribe(id);
      }
    });
  }
  for (auto& th : threads) th.join();
  EXPECT_EQ(valid_ids.load(), kThreads * kOps);

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (server_frames.load() < kThreads * kOps * 2 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  client.stop();
  EXPECT_GE(server_frames.load(), kThreads * kOps);  // at least one frame per op
}
