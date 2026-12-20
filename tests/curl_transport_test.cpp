// Real libcurl transport integration tests against a tiny POSIX loopback HTTP
// server. Works even when TS_BUILD_STREAM=OFF (no Boost dependency).

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <string>
#include <thread>
#include <vector>

#include "tickstream/detail/http_transport.hpp"
#include "tickstream/rest_client.hpp"

namespace {

using namespace tickstream;
using tickstream::detail::CurlTransportOptions;
using tickstream::detail::HttpRequest;
using tickstream::detail::make_curl_transport;

class LoopbackHttpServer {
 public:
  using Handler = std::function<std::string(const std::string& raw_request)>;

  explicit LoopbackHttpServer(Handler handler) : handler_(std::move(handler)) {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    EXPECT_GE(listen_fd_, 0);
    int opt = 1;
    ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    EXPECT_EQ(::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
    socklen_t len = sizeof(addr);
    EXPECT_EQ(::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len), 0);
    port_ = ntohs(addr.sin_port);
    EXPECT_EQ(::listen(listen_fd_, 16), 0);
    thread_ = std::thread([this] { serve_loop(); });
  }

  ~LoopbackHttpServer() {
    stop_ = true;
    ::shutdown(listen_fd_, SHUT_RDWR);
    ::close(listen_fd_);
    if (thread_.joinable()) thread_.join();
  }

  std::string base_url() const { return "http://127.0.0.1:" + std::to_string(port_); }
  int accepted_connections() const { return accepted_connections_.load(); }

 private:
  void serve_loop() {
    while (!stop_) {
      int fd = ::accept(listen_fd_, nullptr, nullptr);
      if (fd < 0) return;
      ++accepted_connections_;
      while (!stop_ && serve_request(fd)) {
      }
      ::shutdown(fd, SHUT_RDWR);
      ::close(fd);
    }
  }

  bool serve_request(int fd) {
    std::string req;
    char buf[4096];
    while (true) {
      const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
      if (n <= 0) return false;
      req.append(buf, static_cast<std::size_t>(n));
      const auto hdr_end = req.find("\r\n\r\n");
      if (hdr_end != std::string::npos) {
        // Check Content-Length for POST body completion.
        auto pos = req.find("Content-Length:");
        if (pos == std::string::npos) pos = req.find("content-length:");
        if (pos == std::string::npos) break;
        const long cl = std::strtol(req.c_str() + pos + 15, nullptr, 10);
        if (static_cast<long>(req.size() - hdr_end - 4) >= cl) break;
      }
    }
    const std::string resp = handler_(req);
    std::size_t sent = 0;
    while (sent < resp.size()) {
      const ssize_t n = ::send(fd, resp.data() + sent, resp.size() - sent, MSG_NOSIGNAL);
      if (n <= 0) return false;
      sent += static_cast<std::size_t>(n);
    }
    return resp.find("\r\nConnection: keep-alive\r\n") != std::string::npos;
  }

  int listen_fd_ = -1;
  std::uint16_t port_ = 0;
  Handler handler_;
  std::atomic<bool> stop_{false};
  std::atomic<int> accepted_connections_{0};
  std::thread thread_;
};

std::string http_json(int status, const char* reason, const std::string& body,
                      const std::string& extra_headers = "", bool keep_alive = false) {
  return "HTTP/1.1 " + std::to_string(status) + " " + reason + "\r\n" +
         "Content-Type: application/json\r\n" + extra_headers +
         "Content-Length: " + std::to_string(body.size()) + "\r\n" +
         (keep_alive ? "Connection: keep-alive\r\n\r\n" : "Connection: close\r\n\r\n") + body;
}

}  // namespace

TEST(CurlTransport, GetAndPostAndHeaders) {
  LoopbackHttpServer server([](const std::string& req) {
    if (req.find("GET /v1/quote") == 0) {
      return http_json(200, "OK", R"({"symbol":"ES","price":5200.25,"bid":5200.0,"ask":5200.5,"ts":1})",
                       "X-History-Years: 5\r\n");
    }
    if (req.find("POST /v1/exec/order") == 0) {
      const auto pos = req.find("\r\n\r\n");
      const std::string body = (pos == std::string::npos) ? "" : req.substr(pos + 4);
      return http_json(200, "OK", body);
    }
    return http_json(404, "Not Found", R"({"error":{"code":"no_data","message":"nope"}})");
  });

  RestConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.base_url = server.base_url() + "/v1";
  RestClient client(cfg);

  auto q = client.get_quote("ES");
  ASSERT_TRUE(q.ok()) << q.error().message;
  EXPECT_EQ(q.value().symbol, "ES");
  EXPECT_DOUBLE_EQ(q.value().price, 5200.25);
  ASSERT_TRUE(q.value().meta.history_years.has_value());
  EXPECT_EQ(*q.value().meta.history_years, 5u);

  auto p = client.post_raw("/exec/order", R"({"symbol":"ES","qty":1})");
  ASSERT_TRUE(p.ok()) << p.error().message;
  EXPECT_EQ(p.value().body, R"({"symbol":"ES","qty":1})");

  // Empty POST body must not hang waiting on stdin.
  auto pe = client.post_raw("/exec/order", "");
  ASSERT_TRUE(pe.ok()) << pe.error().message;
  EXPECT_EQ(pe.value().body, "");
}

TEST(CurlTransport, PooledConnectionDoesNotCarryRequestState) {
  LoopbackHttpServer server([](const std::string& req) {
    if (req.starts_with("POST /v1/write ")) {
      EXPECT_NE(req.find("Authorization: Bearer sk_test_key\r\n"), std::string::npos);
      EXPECT_TRUE(req.ends_with(R"({"quantity":1})"));
      return http_json(200, "OK", "written", "", true);
    }
    EXPECT_TRUE(req.starts_with("GET /v1/public "));
    EXPECT_EQ(req.find("Authorization:"), std::string::npos);
    EXPECT_TRUE(req.ends_with("\r\n\r\n"));
    return http_json(200, "OK", "public", "", true);
  });

  {
    RestConfig cfg;
    cfg.api_key = "sk_test_key";
    cfg.base_url = server.base_url() + "/v1";
    cfg.timeout = std::chrono::seconds(2);
    RestClient client(cfg);
    auto write = client.post_raw("/write", R"({"quantity":1})");
    ASSERT_TRUE(write.ok()) << write.error().message;
    EXPECT_EQ(write->body, "written");
    auto read = client.get_raw("/public", {}, false);
    ASSERT_TRUE(read.ok()) << read.error().message;
    EXPECT_EQ(read->body, "public");
    EXPECT_EQ(server.accepted_connections(), 1);
  }
}

TEST(CurlTransport, HeaderResetOn100ContinueAnd301) {
  LoopbackHttpServer server([](const std::string& req) {
    if (req.find("GET /v1/cont") == 0) {
      return std::string("HTTP/1.1 100 Continue\r\nX-History-Clamped: true\r\n\r\n") +
             http_json(200, "OK", R"({"ok":true})");
    }
    return http_json(301, "Moved Permanently", R"({"moved":true})", "Location: /v1/new\r\n");
  });

  RestConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.base_url = server.base_url() + "/v1";
  RestClient client(cfg);

  auto r = client.get_raw("/cont");
  ASSERT_TRUE(r.ok()) << r.error().message;
  EXPECT_FALSE(r.value().meta.history_clamped);  // reset after 100 Continue

  auto r301 = client.get_raw("/old");
  ASSERT_FALSE(r301.ok());
  EXPECT_EQ(r301.error().category, ErrorCategory::Api);
  EXPECT_EQ(r301.error().http_status, 301);
}

TEST(CurlTransport, TimeoutAndResponseSizeCap) {
  LoopbackHttpServer server([](const std::string& req) {
    if (req.find("GET /slow") == 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(300));
      return http_json(200, "OK", R"({"ok":true})");
    }
    return http_json(200, "OK", std::string(4096, 'x'));
  });

  CurlTransportOptions slow_opts;
  slow_opts.timeout = std::chrono::milliseconds(80);
  auto slow_tr = make_curl_transport(slow_opts);
  HttpRequest req;
  req.url = server.base_url() + "/slow";
  auto res = slow_tr->perform(req);
  ASSERT_FALSE(res.ok());
  EXPECT_EQ(res.error().category, ErrorCategory::Timeout);

  CurlTransportOptions cap_opts;
  cap_opts.max_response_bytes = 512;
  auto cap_tr = make_curl_transport(cap_opts);
  HttpRequest big;
  big.url = server.base_url() + "/big";
  auto big_res = cap_tr->perform(big);
  ASSERT_FALSE(big_res.ok());
  EXPECT_EQ(big_res.error().category, ErrorCategory::Transport);
}

TEST(CurlTransport, ConcurrentRequestsThreadSafe) {
  LoopbackHttpServer server([](const std::string&) {
    return http_json(200, "OK", R"({"symbol":"ES","price":100.5,"bid":100.25,"ask":100.75,"ts":1})");
  });

  RestConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.base_url = server.base_url() + "/v1";
  RestClient client(cfg);

  std::atomic<int> ok_count{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&] {
      for (int i = 0; i < 15; ++i) {
        auto q = client.get_quote("ES");
        if (q.ok() && q.value().symbol == "ES") ok_count.fetch_add(1);
      }
    });
  }
  for (auto& th : threads) th.join();
  EXPECT_EQ(ok_count.load(), 60);
}
