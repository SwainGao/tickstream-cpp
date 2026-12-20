// Integration test for the real Boost.Beast transport against a loopback,
// in-process WebSocket server. No external network is used.

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cctype>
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
#include "tickstream/tick_queue.hpp"

namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = asio::ip::tcp;

class LocalServer {
 public:
  enum class Script { Reconnect, QueuePressure };

  explicit LocalServer(Script script = Script::Reconnect)
      : acceptor_(ioc_, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0)),
        script_(script) {
    port_ = acceptor_.local_endpoint().port();
    thread_ = std::thread([this] {
      accept(0);
      ioc_.run();
    });
  }

  ~LocalServer() { stop(); }

  void stop() {
    stop_ = true;
    ioc_.stop();
    if (thread_.joinable()) thread_.join();
  }

  std::uint16_t port() const { return port_; }

  std::mutex mu;
  std::condition_variable cv;
  std::vector<std::string> received;
  int connections = 0;
  std::atomic<bool> stop_{false};

 private:
  void send_text(websocket::stream<tcp::socket>& ws, const std::string& text) {
    beast::error_code ec;
    ws.text(true);
    ws.write(asio::buffer(text), ec);
  }

  void record(const std::string& text) {
    {
      std::lock_guard<std::mutex> lock(mu);
      received.push_back(text);
    }
    cv.notify_all();
  }

  void serve_queue_pressure(websocket::stream<tcp::socket>& ws) {
    beast::flat_buffer buf;
    auto read = [&](std::string& msg) {
      buf.clear();
      beast::error_code ec;
      ws.read(buf, ec);
      if (ec) return false;
      msg = beast::buffers_to_string(buf.data());
      record(msg);
      return true;
    };
    std::string msg;
    if (!read(msg)) return;  // Wait for the subscription before sending data.
    send_text(ws, R"({"type":"tick","symbol":"ES","price":5283.25,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})");
    send_text(ws, R"({"type":"tick","symbol":"SI","price":31.75,"size":7,"side":"sell","exch":"COMEX","ts":1749556801,"tsu":1749556801123456})");
    send_text(ws, R"({"type":"tick","symbol":"ES","price":5284,"size":1,"side":"sell","exch":"CME","ts":1749556802,"tsu":1749556802210000})");
    send_text(ws, R"({"type":"ping","id":42})");
    bool sent_warning = false;
    // Read through disconnect to catch unexpected outbound application frames.
    while (read(msg)) {
      if (!sent_warning && msg == R"({"op":"pong","id":42})") {
        sent_warning = true;
        // Callback stop on the warning must also suppress the rest of this batch.
        send_text(ws, R"([{"type":"warning","warning":{"code":"ticks_lagged","dropped":12}},)"
                      R"({"type":"tick","symbol":"ES","price":5285,"size":2,"side":"buy","exch":"CME","ts":1749556803}])");
      }
    }
  }

  void serve_connection(websocket::stream<tcp::socket>& ws, int index) {
    {
      std::lock_guard<std::mutex> lock(mu);
      ++connections;
    }
    cv.notify_all();
    send_text(ws, R"({"type":"welcome","plan":"test","capabilities":["ticks","book"],"subscribed":[]})");

    if (script_ == Script::QueuePressure) {
      serve_queue_pressure(ws);
      return;
    }

    if (index == 0) {
      // Read the two subscribe frames, then push data, then drop the socket.
      std::vector<std::string> subs;
      beast::flat_buffer buf;
      for (int i = 0; i < 2; ++i) {
        buf.clear();
        beast::error_code ec;
        ws.read(buf, ec);
        if (ec) return;
        std::string msg(static_cast<const char*>(buf.data().data()), buf.size());
        record(msg);
        subs.push_back(msg);
        if (subs.size() == 2) break;
      }
      send_text(ws, R"({"type":"tick","symbol":"ES","price":5283.25,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})");
      send_text(ws, R"({"type":"book","symbol":"NQ","bids":[[100.0,2],[99.5,5]],"asks":[[100.5,1]],"imbalance":-0.1,"ts":1749556801})");
      // Give the client a moment to consume, then drop the connection.
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      beast::error_code ec;
      ws.next_layer().shutdown(tcp::socket::shutdown_both, ec);
      ws.next_layer().close(ec);
      return;
    }

    // Reconnected connection: read the re-subscribe frames, then send a tick and
    // keep serving until the client disconnects.
    beast::flat_buffer buf;
    int got = 0;
    while (!stop_ && got < 2) {
      buf.clear();
      beast::error_code ec;
      ws.read(buf, ec);
      if (ec) return;
      std::string msg(static_cast<const char*>(buf.data().data()), buf.size());
      record(msg);
      ++got;
    }
    send_text(ws, R"({"type":"tick","symbol":"ES","price":5290.0,"size":1,"side":"sell","exch":"CME","ts":1749556802,"tsu":1749556802123456})");
    while (!stop_) {
      buf.clear();
      beast::error_code ec;
      ws.read(buf, ec);
      if (ec) return;
    }
  }

  void accept(int index) {
    // A pending accept must not prevent teardown when the client fails to connect.
    acceptor_.async_accept([this, index](beast::error_code ec, tcp::socket sock) {
      if (ec || stop_) return;
      websocket::stream<tcp::socket> ws(std::move(sock));
      ws.accept(ec);
      if (ec) return;
      serve_connection(ws, index);
      if (script_ == Script::Reconnect && index == 0 && !stop_) accept(1);
    });
  }

  asio::io_context ioc_;
  tcp::acceptor acceptor_;
  Script script_;
  std::uint16_t port_ = 0;
  std::thread thread_;
};

struct Collected {
  std::mutex mu;
  std::condition_variable cv;
  int ticks = 0;
  int books = 0;
  int welcomes = 0;
  int pongs = 0;
  int last_rtt = -1;
  std::vector<int> phases;
  bool connected = false;
  bool resumed = false;
};

}  // namespace

TEST(StreamClientIntegration, SubscribeDispatchAndReconnect) {
  LocalServer server;
  Collected c;

  tickstream::StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.host = "127.0.0.1";
  cfg.port = server.port();
  cfg.tls = false;
  cfg.reconnect_min_backoff = std::chrono::milliseconds(50);
  cfg.reconnect_max_backoff = std::chrono::milliseconds(100);
  cfg.ping_interval = std::chrono::milliseconds(30000);

  tickstream::StreamHandlers handlers;
  handlers.on_welcome = [&](const tickstream::Welcome& w) {
    EXPECT_EQ(w.plan, "test");
    std::lock_guard<std::mutex> lock(c.mu);
    ++c.welcomes;
  };
  handlers.on_tick = [&](const tickstream::Tick& t) {
    EXPECT_EQ(t.symbol, "ES");
    std::lock_guard<std::mutex> lock(c.mu);
    ++c.ticks;
    c.cv.notify_all();
  };
  handlers.on_book = [&](const tickstream::BookFrame& b) {
    EXPECT_EQ(b.symbol, "NQ");
    std::lock_guard<std::mutex> lock(c.mu);
    ++c.books;
    c.cv.notify_all();
  };
  handlers.on_connection = [&](const tickstream::ConnectionEvent& ev) {
    std::lock_guard<std::mutex> lock(c.mu);
    c.phases.push_back(static_cast<int>(ev.phase));
    if (ev.phase == tickstream::ConnectionEvent::Phase::Connected) {
      c.connected = true;
      if (ev.resumed) c.resumed = true;
    }
    c.cv.notify_all();
  };

  tickstream::StreamClient client(cfg, std::move(handlers));
  client.start();
  std::string s1 = "es", s2 = "nq";
  std::string_view v1[1] = {s1};
  std::string_view v2[1] = {s2};
  auto id1 = client.subscribe(tickstream::Channel::Ticks, v1);
  auto id2 = client.subscribe(tickstream::Channel::Book, v2);
  ASSERT_TRUE(id1.valid());
  ASSERT_TRUE(id2.valid());

  {
    std::unique_lock<std::mutex> lock(c.mu);
    ASSERT_TRUE(c.cv.wait_for(lock, std::chrono::seconds(5),
                              [&] { return c.ticks >= 1 && c.books >= 1 && c.welcomes >= 1; }));
  }
  // Wait for the reconnect and its second tick.
  {
    std::unique_lock<std::mutex> lock(c.mu);
    ASSERT_TRUE(c.cv.wait_for(lock, std::chrono::seconds(5),
                              [&] { return c.resumed && c.ticks >= 2; }));
  }
  client.stop();
  const auto stats = client.stats();
  EXPECT_GE(stats.frames_received, 5u);
  EXPECT_EQ(stats.parse_errors, 0u);

  // Server saw: two initial subscribe frames (upper-cased), then two re-subscribe
  // frames after the reconnect.
  {
    std::lock_guard<std::mutex> lock(server.mu);
    int ticks_subs = 0, book_subs = 0;
    for (const auto& m : server.received) {
      if (m.find("\"op\":\"subscribe\"") == std::string::npos) continue;
      if (m.find("\"channel\":\"ticks\"") != std::string::npos) {
        ++ticks_subs;
        EXPECT_NE(m.find("\"ES\""), std::string::npos) << m;
      }
      if (m.find("\"channel\":\"book\"") != std::string::npos) {
        ++book_subs;
        EXPECT_NE(m.find("\"NQ\""), std::string::npos) << m;
      }
    }
    EXPECT_EQ(ticks_subs, 2);
    EXPECT_EQ(book_subs, 2);
  }
  EXPECT_GE(server.connections, 2);
}

TEST(StreamClientIntegration, RttProbeRoundTrip) {
  // Server that replies pong to every ping probe.
  asio::io_context ioc;
  tcp::acceptor acceptor(ioc, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
  const std::uint16_t port = acceptor.local_endpoint().port();
  std::atomic<bool> stop{false};
  std::atomic<bool> served{false};
  std::thread server([&] {
    tcp::socket sock(ioc);
    beast::error_code ec;
    acceptor.accept(sock, ec);
    if (ec) return;
    websocket::stream<tcp::socket> ws(std::move(sock));
    ws.accept(ec);
    if (ec) return;
    ws.text(true);
    ws.write(asio::buffer(std::string(
                 R"({"type":"welcome","plan":"test","capabilities":[],"subscribed":[]})")),
             ec);
    served = true;
    beast::flat_buffer buf;
    while (!stop) {
      buf.clear();
      ws.read(buf, ec);
      if (ec) return;
      std::string msg(static_cast<const char*>(buf.data().data()), buf.size());
      const auto idpos = msg.find("\"id\":");
      if (msg.find("\"op\":\"ping\"") != std::string::npos && idpos != std::string::npos) {
        std::string id;
        for (std::size_t i = idpos + 5; i < msg.size() && std::isdigit(static_cast<unsigned char>(msg[i])); ++i) {
          id.push_back(msg[i]);
        }
        ws.text(true);
        ws.write(asio::buffer(std::string("{\"type\":\"pong\",\"id\":") + id + "}"), ec);
        if (ec) return;
      }
    }
  });
  struct ServerJoinGuard {
    tcp::acceptor& acc;
    std::atomic<bool>& stop_flag;
    std::thread& th;
    ~ServerJoinGuard() {
      stop_flag = true;
      beast::error_code ec;
      acc.close(ec);
      if (th.joinable()) th.join();
    }
  } join_guard{acceptor, stop, server};

  tickstream::StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.host = "127.0.0.1";
  cfg.port = port;
  cfg.tls = false;
  cfg.ping_interval = std::chrono::milliseconds(50);
  cfg.auto_reconnect = false;

  std::mutex mu;
  std::condition_variable cv;
  int pongs = 0;
  std::int64_t last_rtt = -1;
  tickstream::StreamHandlers handlers;
  handlers.on_pong = [&](const tickstream::Pong& p) {
    EXPECT_GT(p.id, 0u);
    std::lock_guard<std::mutex> lock(mu);
    ++pongs;
    last_rtt = p.rtt_ns;
    cv.notify_all();
  };
  tickstream::StreamClient client(cfg, std::move(handlers));
  client.start();
  {
    std::unique_lock<std::mutex> lock(mu);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&] { return pongs >= 2; }));
    EXPECT_GE(last_rtt, 0);
  }
  client.stop();
  EXPECT_TRUE(served);
}

class StreamClientQueueHandoff : public testing::TestWithParam<bool> {};

TEST_P(StreamClientQueueHandoff, FullQueueDoesNotStallWireOrCallbackStop) {
  using namespace std::chrono_literals;
  LocalServer server(LocalServer::Script::QueuePressure);
  tickstream::TickQueue queue(2);
  tickstream::StreamConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.host = "127.0.0.1";
  cfg.port = server.port();
  cfg.tls = false;
  cfg.auto_reconnect = false;
  cfg.ping_interval = 0ms;
  if (GetParam()) cfg.busy_poll = true;
  else EXPECT_FALSE(cfg.busy_poll);

  std::mutex mu;
  std::condition_variable cv;
  bool callback_stopped = false;
  std::vector<bool> accepted;
  std::vector<std::int64_t> received_ns;
  tickstream::StreamClient* stream = nullptr;
  tickstream::StreamHandlers handlers;
  handlers.on_tick = [&](const tickstream::Tick& tick) {
    accepted.push_back(queue.try_push(tick));
    received_ns.push_back(tick.recv_ts_ns);
  };
  handlers.on_warning = [&](const tickstream::Warning& warning) {
    EXPECT_EQ(warning.code, "ticks_lagged");
    EXPECT_EQ(warning.dropped, 12);
    EXPECT_EQ(queue.dropped_full(), 1u);
    EXPECT_TRUE(queue.gap_detected());
    queue.mark_gap();
    stream->stop();
    {
      std::lock_guard lock(mu);
      callback_stopped = true;
    }
    cv.notify_one();
  };
  {
    tickstream::StreamClient client(cfg, std::move(handlers));
    stream = &client;
    client.start();
    ASSERT_TRUE(client.subscribe(tickstream::Channel::Ticks, {"es", "si"}).valid());
    {
      // The consumer stays parked until the server sees a pong and the resulting
      // warning returns from callback stop. The timeout only bounds test failure.
      std::unique_lock lock(mu);
      ASSERT_TRUE(cv.wait_for(lock, 5s, [&] { return callback_stopped; }));
    }
    client.stop();
    EXPECT_EQ(client.stats().parse_errors, 0u);
  }
  server.stop();
  EXPECT_EQ(server.connections, 1);
  EXPECT_EQ(server.received, (std::vector<std::string>{
                                 R"({"op":"subscribe","channel":"ticks","symbols":["ES","SI"]})",
                                 R"({"op":"pong","id":42})"}));
  EXPECT_EQ(accepted, (std::vector<bool>{true, true, false}));
  ASSERT_EQ(received_ns.size(), 3u);
  EXPECT_EQ(queue.dropped_full(), 1u);
  EXPECT_EQ(queue.dropped_oversize(), 0u);
  EXPECT_TRUE(queue.gap_detected());

  // Parse storage has now been reused and destroyed. Only the retained owned
  // rows remain; dropping the third tick must not replace either of them.
  const std::array expected{
      tickstream::Tick{"ES", 5283.25, 3, tickstream::Side::Buy, "CME",
                       1749556800, 1749556800412000, received_ns[0], {}},
      tickstream::Tick{"SI", 31.75, 7, tickstream::Side::Sell, "COMEX",
                       1749556801, 1749556801123456, received_ns[1], {}},
  };
  tickstream::QueuedTick row;
  for (const auto& tick : expected) {
    ASSERT_TRUE(queue.try_pop(row));
    EXPECT_EQ(row.symbol(), tick.symbol);
    EXPECT_EQ(row.exch(), tick.exch);
    EXPECT_DOUBLE_EQ(row.price, tick.price);
    EXPECT_EQ(row.size, tick.size);
    EXPECT_EQ(row.side, tick.side);
    EXPECT_EQ(row.ts, tick.ts);
    EXPECT_EQ(row.tsu, tick.tsu);
    EXPECT_EQ(row.recv_ts_ns, tick.recv_ts_ns);
    EXPECT_GT(row.recv_ts_ns, 0);
  }
  EXPECT_FALSE(queue.try_pop(row));
}

INSTANTIATE_TEST_SUITE_P(DefaultAndBusyPoll, StreamClientQueueHandoff,
                         testing::Bool(), [](const testing::TestParamInfo<bool>& info) {
                           return info.param ? "BusyPoll" : "Default";
                         });
