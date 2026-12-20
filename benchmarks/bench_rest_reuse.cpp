// End-to-end synchronous REST over HTTP/1.1 loopback (no TLS or artificial delay).
#include "tickstream/rest_client.hpp"

#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {
using namespace tickstream;
using Clock = std::chrono::steady_clock;

constexpr std::string_view quote_json =
    R"({"symbol":"SI","price":32.125,"bid":32.12,"ask":32.13,"ts":1797606000,)"
    R"("price_ts":1797605990,"quote_ts":1797606000,"delayed":false,"delay_secs":0})";
constexpr std::string_view symbols_json =
    R"({"futures":[{"symbol":"SI","exchange":"COMEX","contract":"SIH7"}],"options":[]})";
constexpr char api_key[] = "offline-reuse-benchmark";
constexpr std::string_view quote_line = "GET /v1/quote?symbol=SI HTTP/1.1\r\n";
constexpr std::string_view symbols_line = "GET /v1/symbols HTTP/1.1\r\n";
constexpr std::string_view auth_line = "\r\nAuthorization: Bearer offline-reuse-benchmark\r\n";

class Socket {
 public:
  explicit Socket(int fd) : fd_(fd) {}
  ~Socket() {
    if (fd_ >= 0) ::close(fd_);
  }
  Socket(const Socket&) = delete;
  Socket& operator=(const Socket&) = delete;
  int fd() const { return fd_; }

 private:
  int fd_;
};

enum class Request { Quote, Symbols };

std::string http_ok(std::string_view body) {
  return "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
         "Connection: keep-alive\r\nContent-Length: " +
         std::to_string(body.size()) + "\r\n\r\n" + std::string(body);
}

// Exactly one active client's connection at a time. Clients (and their pool)
// are destroyed before finish() joins the server thread.
class LoopbackServer {
 public:
  explicit LoopbackServer(std::span<const Request> expected = {})
      : quote_response_(http_ok(quote_json)),
        symbols_response_(expected.empty() ? "" : http_ok(symbols_json)),
        expected_(expected),
        listener_(::socket(AF_INET, SOCK_STREAM, 0)) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t size = sizeof(address);
    if (listener_.fd() < 0 ||
        ::bind(listener_.fd(), reinterpret_cast<const sockaddr*>(&address), size) < 0 ||
        ::getsockname(listener_.fd(), reinterpret_cast<sockaddr*>(&address), &size) < 0 ||
        ::listen(listener_.fd(), 4) < 0) {
      throw std::runtime_error("cannot start loopback server");
    }
    url_ = "http://127.0.0.1:" + std::to_string(ntohs(address.sin_port)) + "/v1";
    thread_ = std::thread([this] { serve(); });
  }

  ~LoopbackServer() { finish(); }

  void finish() {
    if (!thread_.joinable()) return;
    ::shutdown(listener_.fd(), SHUT_RDWR);
    thread_.join();
  }

  const std::string& url() const { return url_; }
  // Read only after finish(), which synchronizes with the server.
  std::size_t connections() const { return connections_; }
  std::size_t requests() const { return requests_; }

 private:
  void serve() {
    while (true) {
      Socket connection(::accept(listener_.fd(), nullptr, nullptr));
      const int fd = connection.fd();
      if (fd < 0) return;
      ++connections_;
      const int one = 1;
      // Bound teardown even if a candidate accidentally leaves a socket open.
      const timeval timeout{2, 0};
      if (::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) < 0 ||
          ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0) return;
      while (expected_.empty() || requests_ < expected_.size()) {
        const auto route = expected_.empty() ? Request::Quote : expected_[requests_];
        if (!reply(fd, route)) break;
        ++requests_;
      }
    }
  }

  bool reply(int fd, Request route) const {
    // This fixture accepts only our sequential bodyless GET requests.
    std::array<char, 4096> buffer;
    std::size_t used = 0;
    while (used < buffer.size()) {
      const auto n = ::recv(fd, buffer.data() + used, buffer.size() - used, 0);
      if (n <= 0) return false;
      used += static_cast<std::size_t>(n);
      const std::string_view request(buffer.data(), used);
      if (!request.ends_with("\r\n\r\n")) continue;
      const auto line = route == Request::Quote ? quote_line : symbols_line;
      if (!request.starts_with(line) || request.find(auth_line) == std::string_view::npos)
        return false;
      std::string_view remaining(route == Request::Quote ? quote_response_ : symbols_response_);
      while (!remaining.empty()) {
        const auto sent = ::send(fd, remaining.data(), remaining.size(), 0);
        if (sent <= 0) return false;
        remaining.remove_prefix(static_cast<std::size_t>(sent));
      }
      return true;
    }
    return false;
  }

  std::string quote_response_;
  std::string symbols_response_;
  std::span<const Request> expected_;
  Socket listener_;
  std::string url_;
  std::thread thread_;
  std::size_t connections_ = 0;
  std::size_t requests_ = 0;
};

enum class Mode { NewClient, SharedPool, SingleClient };

constexpr std::size_t requests_per_session = 4;
constexpr std::size_t sessions = 2500;

void check_quote(const Result<Quote>& quote) {
  if (!quote) throw std::runtime_error("get_quote: " + quote.error().message);
  const auto& q = *quote;
  if (q.meta.status != 200 || q.symbol != "SI" || q.price != 32.125 || q.bid != 32.12 ||
      q.ask != 32.13 || q.ts != 1797606000 || q.price_ts != 1797605990 ||
      q.quote_ts != 1797606000 || !q.has_delayed || q.delayed ||
      !q.has_delay_secs || q.delay_secs != 0 || q.raw_json() != quote_json) {
    throw std::runtime_error("unexpected quote");
  }
}

void stats(std::string_view group, std::vector<double>& samples) {
  std::sort(samples.begin(), samples.end());
  const auto mean = std::accumulate(samples.begin(), samples.end(), 0.0) / samples.size();
  const auto percentile = [&](std::size_t p) {
    return samples[(p * samples.size() + 99) / 100 - 1];  // nearest rank
  };
  std::cout << "  " << group << " (n=" << samples.size() << "): mean=" << mean
            << " p50=" << percentile(50) << " p95=" << percentile(95)
            << " p99=" << percentile(99) << " us\n";
}

void run(Mode mode, std::string_view name, std::size_t session_count, bool report) {
  LoopbackServer server;
  std::vector<double> first;
  std::vector<double> later;
  first.reserve(session_count);
  later.reserve(session_count * (requests_per_session - 1));
  {
    RestConfig cfg;
    cfg.api_key = api_key;
    cfg.base_url = server.url();
    cfg.timeout = cfg.connect_timeout = std::chrono::seconds(2);
    cfg.strict_l1_parsing = true;
    if (mode == Mode::SharedPool) cfg.connection_pool = std::make_shared<RestConnectionPool>();
    std::optional<RestClient> client;
    for (std::size_t i = 0; i < session_count; ++i) {
      for (std::size_t j = 0; j < requests_per_session; ++j) {
        const auto start = Clock::now();
        if (!client) client.emplace(cfg);
        const auto quote = client->get_quote("SI");
        const auto elapsed = std::chrono::duration<double, std::micro>(Clock::now() - start);
        check_quote(quote);
        (j == 0 ? first : later).push_back(elapsed.count());
      }
      if (mode != Mode::SingleClient) client.reset();
    }
  }
  server.finish();

  const auto expected_requests = session_count * requests_per_session;
  const auto expected_connections = mode == Mode::NewClient ? session_count : 1;
  if (report) {
    std::cout << name << ": connections=" << server.connections()
              << " successful_requests=" << (first.size() + later.size()) << '\n';
    stats("session first", first);
    stats("session later", later);
  }
  if (server.connections() != expected_connections || server.requests() != expected_requests)
    throw std::runtime_error("unexpected accepted connection/request counts");
}

std::string_view mapped_root(const Result<Symbols>& symbols) {
  if (!symbols) throw std::runtime_error("get_symbols: " + symbols.error().message);
  if (symbols->meta.status != 200 || symbols->futures.size() != 1 ||
      !symbols->options.empty() || symbols->raw_json() != symbols_json) {
    throw std::runtime_error("unexpected symbol map");
  }
  const auto& future = symbols->futures.front();
  if (future.symbol != "SI" || future.exchange != "COMEX" || future.contract != "SIH7")
    throw std::runtime_error("unexpected SI root, exchange or contract month");
  return future.symbol;
}

double elapsed_us(Clock::time_point start, Clock::time_point end) {
  return std::chrono::duration<double, std::micro>(end - start).count();
}

struct TransferSamples {
  std::vector<double> wall;
  std::vector<RestTransfer> transfers;

  explicit TransferSamples(std::size_t count) {
    wall.reserve(count);
    transfers.reserve(count);
  }

  void record(double wall_us, const RestTransfer& transfer) {
    if (transfer.attempt != 1 || !transfer.transport_ok || transfer.http_status != 200 ||
        (transfer.new_connections != 0 && transfer.new_connections != 1)) {
      throw std::runtime_error("unexpected libcurl transfer");
    }
    wall.push_back(wall_us);
    transfers.push_back(transfer);
  }

  std::size_t connections() const {
    return std::accumulate(transfers.begin(), transfers.end(), std::size_t{0},
                           [](auto sum, const auto& t) { return sum + t.new_connections; });
  }

  void print(std::string_view label) {
    const auto fresh = connections();
    const auto reused = transfers.size() - fresh;
    std::cout << label << ": curl_new=" << fresh << " reused=" << reused << '/'
              << transfers.size() << " (" << 100.0 * reused / transfers.size() << "%)\n";
    stats("SDK wall", wall);
    const auto print_phase = [&](std::string_view name, std::int64_t RestTransfer::*field) {
      std::vector<double> values;
      values.reserve(transfers.size());
      for (const auto& transfer : transfers) {
        if (transfer.*field >= 0) values.push_back(transfer.*field);
      }
      if (values.empty()) {
        std::cout << "  " << name << ": unavailable\n";
      } else {
        stats(name, values);
      }
    };
    print_phase("curl DNS", &RestTransfer::dns_us);
    print_phase("curl TCP", &RestTransfer::tcp_us);
    print_phase("curl TLS", &RestTransfer::tls_us);
    print_phase("curl TTFB", &RestTransfer::ttfb_us);
    print_phase("curl total", &RestTransfer::total_us);
  }
};

void run_warmup() {
  constexpr std::size_t pairs = 1250;
  std::vector<Request> expected;
  expected.reserve(3 * pairs);
  for (std::size_t i = 0; i < pairs; ++i) {
    if (i % 2 == 0)
      expected.insert(expected.end(), {Request::Quote, Request::Symbols, Request::Quote});
    else
      expected.insert(expected.end(), {Request::Symbols, Request::Quote, Request::Quote});
  }
  LoopbackServer server(expected);
  TransferSamples cold(pairs), warmup(pairs), warmed(pairs);
  std::vector<double> warm_total;
  warm_total.reserve(pairs);

  std::array<RestTransfer, 2> observed{};
  std::size_t observed_count = 0;
  RestConfig cfg;
  cfg.api_key = api_key;
  cfg.base_url = server.url();
  cfg.timeout = cfg.connect_timeout = std::chrono::seconds(2);
  cfg.strict_l1_parsing = true;
  cfg.on_transfer = [&](const RestTransfer& transfer) {
    if (observed_count < observed.size()) observed[observed_count] = transfer;
    ++observed_count;
  };

  const auto cold_session = [&] {
    observed_count = 0;
    const auto start = Clock::now();
    RestClient client(cfg);
    const auto quote = client.get_quote("SI");
    const auto end = Clock::now();
    check_quote(quote);
    if (observed_count != 1) throw std::runtime_error("expected one cold transfer");
    cold.record(elapsed_us(start, end), observed[0]);
  };
  const auto warm_session = [&] {
    observed_count = 0;
    const auto start = Clock::now();
    RestClient client(cfg);
    const auto symbols = client.get_symbols();
    const auto root = mapped_root(symbols);
    const auto symbols_end = Clock::now();
    const auto quote = client.get_quote(root);
    const auto end = Clock::now();
    check_quote(quote);
    if (observed_count != 2) throw std::runtime_error("expected one symbol and one quote transfer");
    warmup.record(elapsed_us(start, symbols_end), observed[0]);
    warmed.record(elapsed_us(symbols_end, end), observed[1]);
    warm_total.push_back(elapsed_us(start, end));
  };

  // Alternate which arm goes first in each adjacent cold/warm pair. Each
  // session destroys its private client before the next starts.
  for (std::size_t i = 0; i < pairs; ++i) {
    if (i % 2 == 0) {
      cold_session();
      warm_session();
    } else {
      warm_session();
      cold_session();
    }
  }
  server.finish();

  const auto new_connections = cold.connections() + warmup.connections() + warmed.connections();
  if (server.requests() != expected.size() || server.connections() != new_connections ||
      cold.connections() != pairs || warmup.connections() != pairs) {
    throw std::runtime_error("wire requests/TCP counts do not match the session transfers");
  }

  std::cout << pairs << " interleaved cold/warm pairs; HTTP/1.1 loopback; "
                       "no TLS or injected delay\n"
               "Cold and warmup wall time include client construction; warmup also includes "
               "the root lookup. Teardown excluded.\n"
            << "accepted_tcp=" << server.connections() << " curl_new=" << new_connections
            << " successful_requests=" << server.requests() << '\n'
            << std::fixed << std::setprecision(2);
  cold.print("Cold first quote");
  warmup.print("Warmup /symbols + root mapping");
  warmed.print("First quote after warmup");
  stats("Warm session total (including warmup)", warm_total);
}

}  // namespace

int main(int argc, char* argv[]) {
  const bool warmup = argc == 2 && std::string_view(argv[1]) == "--warmup";
  if (argc != 1 && !warmup) {
    std::cerr << "usage: " << argv[0] << " [--warmup]\n";
    return 2;
  }
  try {
    // This standalone program never sends the synthetic request to a proxy.
    if (::setenv("no_proxy", "*", 1) < 0) throw std::runtime_error("cannot disable proxies");
    std::signal(SIGPIPE, SIG_IGN);
    run(Mode::SingleClient, "", 1, false);  // Untimed process warmup; close its connection.
    if (warmup) {
      run_warmup();
      return 0;
    }
    std::cout << sessions << " sessions x " << requests_per_session
              << " quotes; HTTP/1.1 loopback, sequential, no TLS or injected delay\n"
                 "Request latency includes client construction when needed, not teardown.\n"
              << std::fixed << std::setprecision(2);
    run(Mode::NewClient, "new client each session (private connection cache)", sessions, true);
    run(Mode::SharedPool, "new client each session (shared connection pool)", sessions, true);
    run(Mode::SingleClient, "one long-lived client", sessions, true);
  } catch (const std::exception& e) {
    std::cerr << "REST reuse benchmark: " << e.what() << '\n';
    return 1;
  }
}
