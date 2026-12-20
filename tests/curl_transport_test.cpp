// Real libcurl transport integration tests against a tiny POSIX loopback HTTP
// server. Works even when TS_BUILD_STREAM=OFF (no Boost dependency).

#include <gtest/gtest.h>
#include <curl/curl.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <mutex>
#include <optional>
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

class ScopedEnv {
 public:
  explicit ScopedEnv(const char* name) : name_(name) {
    if (const char* value = std::getenv(name_)) previous_ = value;
  }
  ~ScopedEnv() {
    if (previous_) {
      ::setenv(name_, previous_->c_str(), 1);
    } else {
      ::unsetenv(name_);
    }
  }

 private:
  const char* name_;
  std::optional<std::string> previous_;
};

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
    if (thread_.joinable()) thread_.join();
    ::close(listen_fd_);
    {
      std::lock_guard lock(clients_mu_);
      for (int fd : clients_) ::shutdown(fd, SHUT_RDWR);
    }
    for (auto& worker : workers_) worker.join();
  }

  std::string base_url() const { return "http://127.0.0.1:" + std::to_string(port_); }
  int accepted_connections() const { return accepted_connections_.load(); }

 private:
  void serve_loop() {
    while (!stop_) {
      int fd = ::accept(listen_fd_, nullptr, nullptr);
      if (fd < 0) return;
      ++accepted_connections_;
      {
        std::lock_guard lock(clients_mu_);
        clients_.push_back(fd);
      }
      workers_.emplace_back([this, fd] {
        while (!stop_ && serve_request(fd)) {
        }
        std::lock_guard lock(clients_mu_);
        std::erase(clients_, fd);
        ::shutdown(fd, SHUT_RDWR);
        ::close(fd);
      });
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
  std::mutex clients_mu_;
  std::vector<int> clients_;
  std::vector<std::thread> workers_;
};

std::string http_json(int status, const char* reason, const std::string& body,
                      const std::string& extra_headers = "", bool keep_alive = false) {
  return "HTTP/1.1 " + std::to_string(status) + " " + reason + "\r\n" +
         "Content-Type: application/json\r\n" + extra_headers +
         "Content-Length: " + std::to_string(body.size()) + "\r\n" +
         (keep_alive ? "Connection: keep-alive\r\n\r\n" : "Connection: close\r\n\r\n") + body;
}

long observed_http_version(long protocol) {
#if LIBCURL_VERSION_NUM >= 0x073200
  return curl_version_info(CURLVERSION_NOW)->version_num >= 0x073200 ? protocol : 0;
#else
  (void)protocol;
  return 0;
#endif
}

}  // namespace

TEST(CurlTransport, RecreatedRestClientsWithSameConfig) {
  std::atomic<int> requests{0};
  LoopbackHttpServer server([&](const std::string& req) {
    EXPECT_TRUE(req.starts_with("GET /v1/quote?symbol=ES "));
    return http_json(200, "OK", "{\"symbol\":\"ES\",\"price\":" +
                                   std::to_string(++requests) + "}", "", true);
  });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = server.base_url() + "/v1";
  cfg.timeout = std::chrono::seconds(2);
  cfg.connection_pool = std::make_shared<RestConnectionPool>();
  for (int price = 1; price <= 3; ++price) {
    if (price == 2) cfg.base_url += '/';
    RestClient client(cfg);
    const auto quote = client.get_quote("ES");
    ASSERT_TRUE(quote.ok()) << quote.error().message;
    EXPECT_EQ(quote->price, price);
  }
  EXPECT_EQ(requests.load(), 3);
  EXPECT_EQ(server.accepted_connections(), 1);
}

TEST(CurlTransport, ReportsEachTransferWhileSharingConnections) {
  std::atomic<int> requests{0};
  LoopbackHttpServer server([&](const std::string&) {
    const auto number = ++requests;
    const int status = number == 2 ? 503 : number == 4 ? 403 : 200;
    return http_json(status, "reply", "body", "", true);
  });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  cfg.connection_pool = std::make_shared<RestConnectionPool>();
  cfg.max_retries = 1;
  cfg.retry_delay = std::chrono::milliseconds(0);
  std::vector<RestTransfer> first;
  std::vector<RestTransfer> second;
  cfg.on_transfer = [&](const RestTransfer& info) { first.push_back(info); };
  ASSERT_TRUE(RestClient(cfg).get_raw("/warm").ok());
  cfg.on_transfer = [&](const RestTransfer& info) {
    second.push_back(info);
    throw 1;
  };
  RestClient reader(cfg);
  ASSERT_TRUE(reader.get_raw("/retry").ok());
  const auto forbidden = reader.get_raw("/forbidden");
  ASSERT_FALSE(forbidden.ok());
  EXPECT_EQ(forbidden.error().http_status, 403);
  EXPECT_EQ(server.accepted_connections(), 1);
  ASSERT_EQ(first.size(), 1u);
  ASSERT_EQ(second.size(), 3u);
  EXPECT_EQ(first[0].attempt, 1u);
  EXPECT_EQ(first[0].new_connections, 1);
  EXPECT_EQ(first[0].http_status, 200);
  EXPECT_EQ(first[0].http_version, observed_http_version(11));
  EXPECT_TRUE(first[0].transport_ok);
  EXPECT_GE(first[0].dns_us, 0);
  EXPECT_GE(first[0].tcp_us, 0);
#if LIBCURL_VERSION_NUM >= 0x080700
  EXPECT_EQ(first[0].tls_us, curl_version_info(CURLVERSION_NOW)->version_num >= 0x080700 ? 0 : -1);
#else
  EXPECT_EQ(first[0].tls_us, -1);
#endif
  EXPECT_GE(first[0].ttfb_us, first[0].dns_us + first[0].tcp_us);
  EXPECT_GE(first[0].total_us, first[0].ttfb_us);
  EXPECT_EQ(second[0].attempt, 1u);
  EXPECT_EQ(second[0].http_status, 503);
  EXPECT_EQ(second[1].attempt, 2u);
  EXPECT_EQ(second[1].http_status, 200);
  EXPECT_EQ(second[2].attempt, 1u);
  EXPECT_EQ(second[2].http_status, 403);
  for (const auto& info : second) {
    EXPECT_TRUE(info.transport_ok);
    EXPECT_EQ(info.http_version, observed_http_version(11));
    EXPECT_EQ(info.new_connections, 0);
    EXPECT_EQ(info.dns_us, 0);
    EXPECT_EQ(info.tcp_us, 0);
    EXPECT_EQ(info.tls_us, 0);
    EXPECT_GT(info.ttfb_us, 0);
    EXPECT_GE(info.total_us, info.ttfb_us);
  }
}

TEST(CurlTransport, ReportsResponseProtocolNotRequestPreference) {
  LoopbackHttpServer server([](const std::string& request) {
    if (request.starts_with("GET /old ")) {
      return std::string("HTTP/1.0 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    }
    return http_json(200, "OK", "");
  });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  std::vector<RestTransfer> seen;
  cfg.on_transfer = [&](const RestTransfer& transfer) { seen.push_back(transfer); };
  RestClient client(cfg);
  ASSERT_TRUE(client.get_raw("/old").ok());
  ASSERT_TRUE(client.get_raw("/new").ok());
  ASSERT_EQ(seen.size(), 2u);
  EXPECT_EQ(seen[0].http_version, observed_http_version(10));
  EXPECT_EQ(seen[1].http_version, observed_http_version(11));
}

TEST(CurlTransport, ExplicitHttp11UsesHttp11AndKeepsItsOwnPoolScope) {
  LoopbackHttpServer server([](const std::string& request) {
    if (request.starts_with("GET /forced ")) {
      EXPECT_TRUE(request.starts_with("GET /forced HTTP/1.1\r\n"));
      EXPECT_EQ(request.find("Upgrade:"), std::string::npos);
    }
    return http_json(200, "OK", "", "", true);
  });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  cfg.connection_pool = std::make_shared<RestConnectionPool>();
  cfg.protocol = RestProtocol::Http11;
  cfg.on_transfer = [](const RestTransfer& event) {
    EXPECT_EQ(event.http_version, observed_http_version(11));
  };
  ASSERT_TRUE(RestClient(cfg).get_raw("/forced").ok());
  ASSERT_TRUE(RestClient(cfg).get_raw("/forced").ok());
  EXPECT_EQ(server.accepted_connections(), 1);
  auto automatic = cfg;
  automatic.protocol = RestProtocol::Automatic;
  ASSERT_TRUE(RestClient(automatic).get_raw("/automatic").ok());
  EXPECT_EQ(server.accepted_connections(), 2);
  ASSERT_TRUE(RestClient(cfg).get_raw("/forced").ok());
  EXPECT_EQ(server.accepted_connections(), 2);
}

TEST(CurlTransport, Http2TlsDoesNotUpgradePlainHttp) {
  LoopbackHttpServer server([](const std::string& request) {
    EXPECT_TRUE(request.starts_with("GET /value HTTP/1.1\r\n"));
    EXPECT_EQ(request.find("Upgrade:"), std::string::npos);
    return http_json(200, "OK", "", "", true);
  });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  cfg.protocol = RestProtocol::Http2Tls;
  auto result = RestClient(cfg).get_raw("/value");
  if ((curl_version_info(CURLVERSION_NOW)->features & CURL_VERSION_HTTP2) == 0) {
    ASSERT_FALSE(result.ok());
    EXPECT_EQ(result.error().category, ErrorCategory::Config);
    EXPECT_EQ(server.accepted_connections(), 0);
  } else {
    ASSERT_TRUE(result.ok()) << result.error().message;
    EXPECT_EQ(server.accepted_connections(), 1);
  }
}

TEST(CurlTransport, Http3OnlyRejectsPlainHttpBeforeTransfer) {
  LoopbackHttpServer server([](const std::string&) { return http_json(200, "OK", ""); });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  cfg.protocol = RestProtocol::Http3Only;
  cfg.on_transfer = [](const RestTransfer&) { ADD_FAILURE() << "invalid policy started a transfer"; };
  const auto result = RestClient(cfg).get_raw("/cleartext");
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.error().category, ErrorCategory::Config);
  EXPECT_NE(result.error().message.find("https"), std::string::npos);
  EXPECT_EQ(server.accepted_connections(), 0);
}

TEST(CurlTransport, Http3OnlyRejectsUnsupportedLibraryBeforeTransfer) {
#if LIBCURL_VERSION_NUM >= 0x075800
  const auto* version = curl_version_info(CURLVERSION_NOW);
  if (version->version_num >= 0x075800 && (version->features & CURL_VERSION_HTTP3) != 0) {
    GTEST_SKIP() << "linked libcurl supports Http3Only";
  }
#endif
  LoopbackHttpServer server([](const std::string&) { return http_json(200, "OK", ""); });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = "https" + server.base_url().substr(4);
  cfg.timeout = std::chrono::milliseconds(100);
  cfg.protocol = RestProtocol::Http3Only;
  cfg.on_transfer = [](const RestTransfer&) { ADD_FAILURE() << "unsupported policy started a transfer"; };
  const auto result = RestClient(cfg).get_raw("/unsupported");
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.error().category, ErrorCategory::Config);
  EXPECT_NE(result.error().message.find("HTTP/3"), std::string::npos);
  EXPECT_EQ(server.accepted_connections(), 0);
}

TEST(CurlTransport, IdleAgeStopsReuseAndKeepaliveIsPartOfThePoolScope) {
  LoopbackHttpServer server([](const std::string&) { return http_json(200, "OK", "", "", true); });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  cfg.connection_pool = std::make_shared<RestConnectionPool>();
  cfg.max_idle_age = std::chrono::seconds(1);
  cfg.tcp_keepalive = true;
  ASSERT_TRUE(RestClient(cfg).get_raw("/first").ok());
  ASSERT_TRUE(RestClient(cfg).get_raw("/reuse").ok());
  EXPECT_EQ(server.accepted_connections(), 1);
  std::this_thread::sleep_for(std::chrono::milliseconds(2100));
  EXPECT_EQ(server.accepted_connections(), 1);
  ASSERT_TRUE(RestClient(cfg).get_raw("/expired").ok());
  EXPECT_EQ(server.accepted_connections(), 2);
  RestConfig other = cfg;
  other.tcp_keepalive = false;
  ASSERT_TRUE(RestClient(other).get_raw("/keepalive-differs").ok());
  EXPECT_EQ(server.accepted_connections(), 3);
  other = cfg;
  other.max_idle_age = std::chrono::seconds(0);
  ASSERT_TRUE(RestClient(other).get_raw("/idle-age-differs").ok());
  EXPECT_EQ(server.accepted_connections(), 4);
  other.max_idle_age = std::chrono::seconds(-1);
  const auto invalid = RestClient(other).get_raw("/invalid-age");
  ASSERT_FALSE(invalid.ok());
  EXPECT_EQ(invalid.error().category, ErrorCategory::Config);
  EXPECT_EQ(server.accepted_connections(), 4);
}

TEST(CurlTransport, TransferFailsAndRetriesWithoutInventingHttpStatusOrFirstByte) {
  std::atomic<int> requests{0};
  LoopbackHttpServer server([&](const std::string&) {
    if (++requests == 1) return std::string{};
    return http_json(200, "OK", "complete");
  });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  cfg.max_retries = 1;
  cfg.retry_delay = std::chrono::milliseconds(0);
  std::vector<RestTransfer> attempts;
  cfg.on_transfer = [&](const RestTransfer& info) { attempts.push_back(info); };
  auto result = RestClient(cfg).get_raw("/drop");
  ASSERT_TRUE(result.ok());
  ASSERT_EQ(attempts.size(), 2u);
  EXPECT_FALSE(attempts[0].transport_ok);
  EXPECT_EQ(attempts[0].attempt, 1u);
  EXPECT_EQ(attempts[0].http_status, 0);
  EXPECT_EQ(attempts[0].http_version, 0);
  EXPECT_EQ(attempts[0].new_connections, 1);
  EXPECT_EQ(attempts[0].ttfb_us, -1);
  EXPECT_GE(attempts[0].total_us, 0);
  EXPECT_TRUE(attempts[1].transport_ok);
  EXPECT_EQ(attempts[1].attempt, 2u);
  EXPECT_EQ(attempts[1].http_status, 200);

  attempts.clear();
  cfg.max_retries = 0;
  cfg.max_response_bytes = 1;
  const auto capped = RestClient(cfg).get_raw("/capped");
  ASSERT_FALSE(capped.ok());
  ASSERT_EQ(attempts.size(), 1u);
  EXPECT_FALSE(attempts[0].transport_ok);
  EXPECT_EQ(attempts[0].http_status, 200);  // The body failed after a valid response header.
  EXPECT_EQ(attempts[0].http_version, observed_http_version(11));
  EXPECT_GT(attempts[0].ttfb_us, 0);
  EXPECT_GE(attempts[0].total_us, attempts[0].ttfb_us);

  attempts.clear();
  cfg.max_idle_age = std::chrono::seconds(-1);
  const auto invalid = RestClient(cfg).get_raw("/invalid");
  ASSERT_FALSE(invalid.ok());
  EXPECT_TRUE(attempts.empty());
  EXPECT_EQ(requests.load(), 3);
}

TEST(CurlTransport, TransferDoesNotReportProxyConnectStatusAsAnOriginResponse) {
  LoopbackHttpServer proxy([](const std::string& req) {
    EXPECT_TRUE(req.starts_with("CONNECT 127.0.0.1:1 "));
    return http_json(502, "Proxy Refused Tunnel", "");
  });
  ScopedEnv lower_proxy("https_proxy"), upper_proxy("HTTPS_PROXY"),
            lower_bypass("no_proxy"), upper_bypass("NO_PROXY");
  ASSERT_EQ(::setenv("https_proxy", proxy.base_url().c_str(), 1), 0);
  ASSERT_EQ(::setenv("HTTPS_PROXY", proxy.base_url().c_str(), 1), 0);
  ASSERT_EQ(::setenv("no_proxy", "", 1), 0);
  ASSERT_EQ(::setenv("NO_PROXY", "", 1), 0);
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = "https://127.0.0.1:1";
  cfg.timeout = std::chrono::seconds(2);
  std::vector<RestTransfer> attempts;
  cfg.on_transfer = [&](const RestTransfer& info) { attempts.push_back(info); };
  const auto result = RestClient(cfg).get_raw("/through-proxy");
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(proxy.accepted_connections(), 1);
  ASSERT_EQ(attempts.size(), 1u);
  EXPECT_FALSE(attempts[0].transport_ok);
  EXPECT_EQ(attempts[0].http_status, 0);
  EXPECT_EQ(attempts[0].http_version, 0);
  EXPECT_EQ(attempts[0].tls_us, -1);
}

TEST(CurlTransport, NoNewConnectionOnFailureDoesNotMeanReuse) {
  // Hold a loopback port without listening on it so the connection is refused
  // and cannot accidentally reach another process that reused the port.
  const int socket = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(socket, 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t size = sizeof(address);
  const int bound = ::bind(socket, reinterpret_cast<sockaddr*>(&address), size);
  const int named = ::getsockname(socket, reinterpret_cast<sockaddr*>(&address), &size);
  if (bound != 0 || named != 0) {
    ::close(socket);
    FAIL() << "cannot reserve test port";
  }
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = "https://127.0.0.1:" + std::to_string(ntohs(address.sin_port));
  cfg.timeout = std::chrono::seconds(2);
  std::vector<RestTransfer> attempts;
  cfg.on_transfer = [&](const RestTransfer& info) { attempts.push_back(info); };
  const auto result = RestClient(cfg).get_raw("/refused");
  ::close(socket);
  ASSERT_FALSE(result.ok());
  ASSERT_EQ(attempts.size(), 1u);
  EXPECT_FALSE(attempts[0].transport_ok);
  EXPECT_EQ(attempts[0].new_connections, 0);
  EXPECT_EQ(attempts[0].http_status, 0);
  EXPECT_EQ(attempts[0].http_version, 0);
  EXPECT_EQ(attempts[0].tcp_us, -1);
  EXPECT_EQ(attempts[0].tls_us, -1);
  EXPECT_EQ(attempts[0].ttfb_us, -1);
}

TEST(CurlTransport, PrivateConnectionsRemainTheDefault) {
  LoopbackHttpServer server([](const std::string&) { return http_json(200, "OK", "", "", true); });
  RestConfig cfg;
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  for (int i = 0; i < 3; ++i) ASSERT_TRUE(RestClient(cfg).get_raw("/public", {}, false).ok());
  EXPECT_EQ(server.accepted_connections(), 3);
}

TEST(CurlTransport, SharedPoolUsesPrivateConnectionsForMismatchedSettings) {
  LoopbackHttpServer server([](const std::string& req) {
    const bool other_key = req.starts_with("GET /other-key ");
    const auto header = other_key ? "Authorization: Bearer rotated\r\n"
                                  : "Authorization: Bearer original\r\n";
    EXPECT_NE(req.find(header), std::string::npos);
    return http_json(200, "OK", "reply", "", true);
  });
  RestConfig cfg;
  cfg.api_key = "original";
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  cfg.connection_pool = std::make_shared<RestConnectionPool>();
  ASSERT_TRUE(RestClient(cfg).get_raw("/origin").ok());
  EXPECT_EQ(server.accepted_connections(), 1);

  RestConfig changed = cfg;
  changed.api_key = "rotated";
  ASSERT_TRUE(RestClient(changed).get_raw("/other-key").ok());
  EXPECT_EQ(server.accepted_connections(), 2);
  changed = cfg;
  changed.base_url += "/another-base";
  ASSERT_TRUE(RestClient(changed).get_raw("/origin").ok());
  EXPECT_EQ(server.accepted_connections(), 3);
  changed = cfg;
  changed.connect_timeout = std::chrono::milliseconds(200);
  ASSERT_TRUE(RestClient(changed).get_raw("/origin").ok());
  EXPECT_EQ(server.accepted_connections(), 4);
  changed = cfg;
  changed.timeout = std::chrono::seconds(1);
  ASSERT_TRUE(RestClient(changed).get_raw("/origin").ok());
  EXPECT_EQ(server.accepted_connections(), 5);
  changed = cfg;
  changed.ca_file = "other-ca.pem";
  ASSERT_TRUE(RestClient(changed).get_raw("/origin").ok());
  EXPECT_EQ(server.accepted_connections(), 6);
  changed = cfg;
  changed.max_response_bytes = 1;
  const auto capped = RestClient(changed).get_raw("/origin");
  ASSERT_FALSE(capped.ok());
  EXPECT_EQ(capped.error().category, ErrorCategory::Transport);
  EXPECT_EQ(server.accepted_connections(), 7);

  ASSERT_TRUE(RestClient(cfg).get_raw("/origin").ok());
  EXPECT_EQ(server.accepted_connections(), 7);
}

TEST(CurlTransport, SharedPoolCanReconnectAndRetryRead) {
  std::atomic<int> attempts{0};
  LoopbackHttpServer server([&](const std::string&) {
    switch (++attempts) {
      case 1: return http_json(200, "OK", "first");  // Server closes after a valid response.
      case 2: return std::string{};  // Then drops a fresh connection after the request.
      default: return http_json(200, "OK", "new", "", true);
    }
  });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  cfg.connection_pool = std::make_shared<RestConnectionPool>();
  const auto first = RestClient(cfg).get_raw("/value");
  ASSERT_TRUE(first.ok());
  EXPECT_EQ(first->body, "first");
  cfg.max_retries = 1;
  cfg.retry_delay = std::chrono::milliseconds(0);
  const auto second = RestClient(cfg).get_raw("/value");
  ASSERT_TRUE(second.ok()) << second.error().message;
  EXPECT_EQ(second->body, "new");
  EXPECT_EQ(attempts.load(), 3);
  EXPECT_EQ(server.accepted_connections(), 3);
}

TEST(CurlTransport, PoolMatchesTheResolvedApiKey) {
  ScopedEnv saved("TICKSTREAM_API_KEY");
  LoopbackHttpServer server([](const std::string& req) {
    const auto auth = req.starts_with("GET /new ") ? "Authorization: Bearer env-new\r\n"
                                                  : "Authorization: Bearer env-original\r\n";
    EXPECT_NE(req.find(auth), std::string::npos);
    return http_json(200, "OK", "", "", true);
  });
  RestConfig cfg;
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  cfg.connection_pool = std::make_shared<RestConnectionPool>();
  ASSERT_EQ(::setenv("TICKSTREAM_API_KEY", "env-original", 1), 0);
  RestClient original(cfg);
  ASSERT_TRUE(original.get_raw("/original").ok());
  ASSERT_EQ(::setenv("TICKSTREAM_API_KEY", "env-new", 1), 0);
  ASSERT_TRUE(RestClient(cfg).get_raw("/new").ok());
  EXPECT_EQ(server.accepted_connections(), 2);
  ASSERT_TRUE(original.get_raw("/original").ok());
  cfg.api_key = "env-original";
  ASSERT_TRUE(RestClient(cfg).get_raw("/original").ok());
  EXPECT_EQ(server.accepted_connections(), 2);
}

TEST(CurlTransport, SharedPoolServesConcurrentClientsAndOutlivesItsOwner) {
  LoopbackHttpServer server([](const std::string& req) {
    EXPECT_NE(req.find("Authorization: Bearer test-key\r\n"), std::string::npos);
    return http_json(200, "OK", "reply", "", true);
  });
  RestConfig cfg;
  cfg.api_key = "test-key";
  cfg.base_url = server.base_url();
  cfg.timeout = std::chrono::seconds(2);
  cfg.connection_pool = std::make_shared<RestConnectionPool>();
  std::atomic<int> observed{0};
  std::atomic<long> opened{0};
  cfg.on_transfer = [&](const RestTransfer& info) {
    EXPECT_EQ(info.attempt, 1u);
    EXPECT_TRUE(info.transport_ok);
    ++observed;
    opened += info.new_connections;
  };
  constexpr int clients = 4;
  constexpr int requests = 8;
  std::barrier start(clients);
  std::atomic<int> successes{0};
  std::vector<std::thread> workers;
  for (int i = 0; i < clients; ++i) {
    workers.emplace_back([&] {
      start.arrive_and_wait();
      for (int j = 0; j < requests; ++j) {
        const auto read = RestClient(cfg).get_raw("/read");
        if (read.ok() && read->body == "reply") ++successes;
      }
    });
  }
  for (auto& worker : workers) worker.join();
  EXPECT_EQ(successes.load(), clients * requests);
  EXPECT_EQ(observed.load(), clients * requests);
  EXPECT_EQ(opened.load(), server.accepted_connections());
  EXPECT_LE(server.accepted_connections(), clients);
  const int connections = server.accepted_connections();
  RestClient survivor(cfg);
  cfg.connection_pool.reset();
  ASSERT_TRUE(survivor.get_raw("/read").ok());
  EXPECT_EQ(observed.load(), clients * requests + 1);
  EXPECT_EQ(server.accepted_connections(), connections);
}

TEST(CurlTransport, WarmTransportDoesNotReplayDroppedPost) {
  for (const bool pooled : {false, true}) {
    SCOPED_TRACE(pooled);
    std::atomic<int> writes{0};
    LoopbackHttpServer server([&](const std::string& req) {
      if (req.starts_with("POST ")) {
        ++writes;
        return std::string{};  // Request arrived, but the server disappears before replying.
      }
      return http_json(200, "OK", "warm", "", true);
    });
    RestConfig cfg;
    cfg.api_key = "test-key";
    cfg.base_url = server.base_url();
    cfg.timeout = std::chrono::seconds(2);
    cfg.max_retries = 2;
    if (pooled) cfg.connection_pool = std::make_shared<RestConnectionPool>();
    RestClient writer(cfg);
    ASSERT_TRUE((pooled ? RestClient(cfg).get_raw("/warm") : writer.get_raw("/warm")).ok());
    const auto write = writer.post_raw("/write", R"({"qty":1})");
    ASSERT_FALSE(write.ok());
    EXPECT_EQ(write.error().category, ErrorCategory::Transport);
    EXPECT_EQ(writes.load(), 1);
    EXPECT_EQ(server.accepted_connections(), 2);
  }
}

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
  std::atomic<int> reads{0};
  LoopbackHttpServer server([&](const std::string& req) {
    if (req.starts_with("POST /v1/write ")) {
      EXPECT_NE(req.find("Authorization: Bearer sk_test_key\r\n"), std::string::npos);
      EXPECT_TRUE(req.ends_with(R"({"quantity":1})"));
      return http_json(200, "OK", "written", "", true);
    }
    const auto line = ++reads == 1 ? "GET /v1/public?param=a%2Fb%20c " : "GET /v1/public ";
    EXPECT_TRUE(req.starts_with(line));
    EXPECT_EQ(req.find("Authorization:"), std::string::npos);
    EXPECT_EQ(req.find("Content-Type:"), std::string::npos);
    EXPECT_NE(req.find("Accept: application/json\r\n"), std::string::npos);
    EXPECT_NE(req.find("User-Agent: tickstream-cpp/"), std::string::npos);
    EXPECT_TRUE(req.ends_with("\r\n\r\n"));
    return http_json(200, "OK", "public", "", true);
  });

  {
    RestConfig cfg;
    cfg.api_key = "sk_test_key";
    cfg.base_url = server.base_url() + "/v1";
    cfg.timeout = std::chrono::seconds(2);
    cfg.connection_pool = std::make_shared<RestConnectionPool>();
    auto write = RestClient(cfg).post_raw("/write", R"({"quantity":1})");
    ASSERT_TRUE(write.ok()) << write.error().message;
    EXPECT_EQ(write->body, "written");
    const std::pair<std::string_view, std::string_view> params[] = {{"param", "a/b c"}};
    auto read = RestClient(cfg).get_raw("public", params, false);
    ASSERT_TRUE(read.ok()) << read.error().message;
    EXPECT_EQ(read->body, "public");
    ASSERT_TRUE(RestClient(cfg).get_raw("/public", {}, false).ok());
    EXPECT_EQ(reads.load(), 2);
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
