// Standalone loopback soak. Arguments: [--strategy] [trades] [sessions].
#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <boost/asio.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>

#include "tickstream/hybrid_client.hpp"

namespace {
namespace net = boost::asio;
namespace beast = boost::beast;
namespace http = beast::http;
namespace ws = beast::websocket;
using tcp = net::ip::tcp;
using Clock = std::chrono::steady_clock;
using namespace std::chrono;
using namespace tickstream;

constexpr auto kPollInterval = 25ms;
constexpr auto kDeadline = 70s;
constexpr auto kReadInterval = 100us;
constexpr auto kKey = "loopback-soak";

void require(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

std::int64_t utc_us() {
  return duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
}

bool wait_until(Clock::time_point deadline, auto predicate) {
  while (!predicate()) {
    if (Clock::now() >= deadline) return false;
    std::this_thread::sleep_for(1ms);
  }
  return true;
}

net::awaitable<void> await_until(Clock::time_point deadline, auto predicate,
                                const char* message) {
  net::steady_timer timer(co_await net::this_coro::executor);
  while (!predicate()) {
    require(Clock::now() < deadline, message);
    timer.expires_after(1ms);
    co_await timer.async_wait(net::use_awaitable);
  }
}

double price(std::uint64_t seq) { return 30.0 + (seq % 64) * .125; }
std::int64_t size(std::uint64_t seq) { return 1 + seq % 13; }
Side side(std::uint64_t seq) { return seq % 2 ? Side::Buy : Side::Sell; }
double bid(std::uint64_t seq) { return 32.0 + seq * .25; }

struct Probe {
  explicit Probe(std::uint64_t count_)
      : count(count_), expected_quotes(std::max<std::uint64_t>(3, count / 20000)),
        stamp(utc_us() - static_cast<std::int64_t>(count) - 1) {}

  bool coherent(const MarketState& s) const {
    if (s.failure != HybridFailure::None || s.gap_detected || s.stream_delayed ||
        s.tick_count > count || s.quote_attempts > expected_quotes ||
        s.quote_successes > s.quote_attempts || s.volume.overflow ||
        s.volume.trades > s.tick_count || s.volume.unknown != 0) return false;
    if (s.tick_count && (s.trade.ts_us != stamp + static_cast<std::int64_t>(s.tick_count) ||
        s.trade.recv_ns <= 0 || s.trade.price != price(s.tick_count) ||
        s.trade.size != size(s.tick_count) || s.trade.side != side(s.tick_count))) return false;
    if (s.quote_successes && (s.quote.bid != bid(s.quote_successes) ||
        s.quote.ask != s.quote.bid + .5 || s.quote.mid != s.quote.bid + .25 ||
        s.quote.last_price != s.quote.mid || s.quote.spread != .5 || s.quote.delayed ||
        s.quote.quote_ts <= 0 || s.quote.price_ts != s.quote.quote_ts ||
        s.quote.recv_ns <= 0 || s.quote_changes != s.quote_successes - 1 ||
        s.last_http != 200)) return false;
    return true;
  }

  void fail(const char* diagnostic) {
    const char* empty = nullptr;
    error.compare_exchange_strong(empty, diagnostic);
  }

  const std::uint64_t count, expected_quotes;
  const std::int64_t stamp;
  std::atomic<const char*> error{nullptr};
  std::atomic<std::uint64_t> ticks{0}, quotes{0}, first_rest_ticks{0};
  std::atomic<bool> first_request{false}, first_response{false};
};

class Loopback {
 public:
  explicit Loopback(Probe& probe, Clock::time_point deadline)
      : probe_(probe), deadline_(deadline),
        ws_listener_(io_, {net::ip::address_v4::loopback(), 0}),
        http_listener_(io_, {net::ip::address_v4::loopback(), 0}),
        ws_port_(ws_listener_.local_endpoint().port()),
        http_port_(http_listener_.local_endpoint().port()),
        ws_done_(net::co_spawn(io_, serve_stream(), net::use_future)),
        http_done_(net::co_spawn(io_, serve_quotes(), net::use_future)),
        worker_([this] { io_.run_until(deadline_ + 2s); }) {}

  ~Loopback() {
    io_.stop();
    worker_.join();
  }

  std::uint16_t ws_port() const { return ws_port_; }
  std::uint16_t http_port() const { return http_port_; }

  void finish() {
    require(ws_done_.wait_for(2s) == std::future_status::ready,
            "WS peer did not disconnect after stop");
    ws_done_.get();
    require(http_done_.wait_for(2s) == std::future_status::ready, "HTTP fixture did not finish");
    http_done_.get();
  }

  void check_server_errors() {
    if (ws_done_.valid() && ws_done_.wait_for(0s) == std::future_status::ready) ws_done_.get();
    if (http_done_.valid() && http_done_.wait_for(0s) == std::future_status::ready) http_done_.get();
  }

 private:
  net::awaitable<void> serve_stream() {
    auto socket = co_await ws_listener_.async_accept(net::use_awaitable);
    socket.set_option(tcp::no_delay(true));
    beast::flat_buffer buffer;
    http::request<http::empty_body> request;
    co_await http::async_read(socket, buffer, request, net::use_awaitable);
    require(request.target() == "/v1/stream?symbols=SI&key=loopback-soak", "wrong WS target");
    ws::stream<tcp::socket> stream(std::move(socket));
    co_await stream.async_accept(request, net::use_awaitable);
    stream.text(true);
    const std::string welcome =
        R"({"type":"welcome","subscribed":["SI"],"caps":{"ticks":true},"delayed":false})";
    co_await stream.async_write(net::buffer(welcome), net::use_awaitable);
    co_await await_until(deadline_, [&] { return probe_.first_request.load(); },
                         "no REST request after WS subscription");

    std::string frame;
    frame.reserve(160);
    for (std::uint64_t n = 1; n <= probe_.count; ++n) {
      // The final tick must see the fully updated quote. Neither side can skip
      // the first request gate or satisfy the overlap check with an idle WS.
      if (n == probe_.count) {
        co_await await_until(deadline_, [&] { return probe_.quotes == probe_.expected_quotes; },
                             "final REST quote not published");
      }
      const auto ts = probe_.stamp + static_cast<std::int64_t>(n);
      frame = R"({"type":"tick","symbol":"SI","exch":"CME","tsu":)";
      frame += std::to_string(ts);
      frame += R"(,"ts":)" + std::to_string(ts / 1000000);
      frame += R"(,"price":)" + std::to_string(price(n));
      frame += R"(,"size":)" + std::to_string(size(n));
      frame += side(n) == Side::Buy ? R"(,"side":"buy"})" : R"(,"side":"sell"})";
      co_await stream.async_write(net::buffer(frame), net::use_awaitable);
    }
    beast::error_code ec;
    co_await stream.async_read(buffer, net::redirect_error(net::use_awaitable, ec));
    require(ec == ws::error::closed || ec == net::error::eof ||
            ec == net::error::connection_reset, "WS did not close cleanly");
  }

  net::awaitable<void> serve_quotes() {
    auto socket = co_await http_listener_.async_accept(net::use_awaitable);
    beast::flat_buffer buffer;
    auto last_response = Clock::time_point::min();
    for (std::uint64_t n = 1; n <= probe_.expected_quotes; ++n) {
      http::request<http::empty_body> request;
      co_await http::async_read(socket, buffer, request, net::use_awaitable);
      require(request.method() == http::verb::get && request.target() == "/v1/quote?symbol=SI" &&
              request[http::field::authorization] == "Bearer loopback-soak", "wrong REST request");
      if (n == 1) {
        probe_.first_request = true;
        co_await await_until(deadline_, [&] { return probe_.first_rest_ticks >= 128; },
                             "no WS progress during first HTTP request");
        net::steady_timer delay(io_, 50ms);
        co_await delay.async_wait(net::use_awaitable);
        probe_.first_response = true;
      } else {
        require(Clock::now() - last_response >= kPollInterval,
                "REST polls did not wait after response");
        // Keep both protocols active for the whole run, not only the first 100 ms.
        const auto threshold = (n - 1) * probe_.count / probe_.expected_quotes;
        co_await await_until(deadline_, [&] { return probe_.ticks >= threshold; },
                             "no WS progress between quotes");
      }
      const auto ts = std::to_string(utc_us() / 1000000);
      http::response<http::string_body> response{http::status::ok, request.version()};
      response.keep_alive(true);
      response.set(http::field::content_type, "application/json");
      response.body() = R"({"symbol":"SI","price":)" + std::to_string(bid(n) + .25) +
          R"(,"bid":)" + std::to_string(bid(n)) + R"(,"ask":)" + std::to_string(bid(n) + .5) +
          R"(,"ts":)" + ts + R"(,"quote_ts":)" + ts + R"(,"price_ts":)" + ts +
          R"(,"delayed":false,"delay_secs":0})";
      response.prepare_payload();
      last_response = Clock::now();
      co_await http::async_write(socket, response, net::use_awaitable);
    }
  }

  Probe& probe_;
  Clock::time_point deadline_;
  net::io_context io_;
  tcp::acceptor ws_listener_, http_listener_;
  const std::uint16_t ws_port_, http_port_;
  std::future<void> ws_done_, http_done_;
  std::thread worker_;
};

void run(std::uint64_t count, bool strategy) {
  const auto start = Clock::now();
  const auto deadline = start + kDeadline;
  Probe probe(count);
  Loopback server(probe, deadline);
  HybridConfig config;
  config.symbol = "SI";
  config.stream.api_key = config.rest.api_key = kKey;
  config.stream.host = "127.0.0.1";
  config.stream.port = server.ws_port();
  config.stream.tls = false;
  config.stream.auto_reconnect = false;
  config.stream.ping_interval = 0ms;
  config.stream.liveness_timeout = 0ms;
  config.stream.connect_timeout = 5s;
  config.rest.base_url = "http://127.0.0.1:" + std::to_string(server.http_port()) + "/v1";
  config.rest.connect_timeout = 5s;
  config.rest.timeout = 10s;
  config.quote_interval = kPollInterval;
  config.max_quotes = probe.expected_quotes;
  config.max_age = 120s;
  config.stop_on_quote_error = true;
  HybridClient client(
      config,
      [&](const Tick& tick, const MarketState& state) {
        const auto n = probe.ticks.load() + 1;
        if (tick.symbol != "SI" || tick.exch != "CME" ||
            tick.tsu != probe.stamp + static_cast<std::int64_t>(n) ||
            tick.ts != tick.tsu / 1000000 || tick.price != price(n) ||
            tick.size != size(n) || tick.side != side(n) || tick.recv_ts_ns <= 0 ||
            state.tick_count != n || state.trade.recv_ns != tick.recv_ts_ns ||
            !state.subscribed || !probe.coherent(state) ||
            (n == count && !state.ready())) {
          probe.fail("trade loss, order, payload or state mismatch");
        }
        if (!probe.first_response) ++probe.first_rest_ticks;
        probe.ticks.store(n);
      },
      [&](const MarketState& state) {
        const auto n = probe.quotes.load() + 1;
        if (state.quote_successes != n || state.quote_attempts != n || !state.subscribed ||
            !state.quote_fresh || !probe.coherent(state) ||
            (n == 1 && (state.tick_count < 128 || state.last_quote_us < 50000))) {
          probe.fail("quote count, overlap, payload or state mismatch");
        }
        probe.quotes.store(n);
      });
  constexpr std::size_t kReaders = 4;
  // At most one sample per read interval; allow room for teardown, as well.
  constexpr auto kSampleCapacity = (kDeadline + 10s) / kReadInterval;
  struct Reads {
    std::uint64_t all = 0, active = 0, ready = 0;
    std::vector<std::int64_t> samples;
  };
  std::array<Reads, kReaders> reads{};
  if (strategy) {
    for (auto& reader : reads) reader.samples.reserve(kSampleCapacity);
  }
  std::atomic<std::size_t> observed_ready{0};
  std::array<std::jthread, kReaders> readers;
  for (std::size_t i = 0; i < readers.size(); ++i) {
    readers[i] = std::jthread([&, i](std::stop_token stop) {
      auto& r = reads[i];
      MarketState previous;
      const auto check = [&](const MarketState& state) {
        if (!probe.coherent(state) || state.tick_count < previous.tick_count ||
            state.quote_successes < previous.quote_successes ||
            (state.stopped && (state.connected || state.subscribed || state.ready()))) {
          probe.fail("snapshot regressed or was inconsistent");
        }
        if (state.tick_count > 0 && state.tick_count < count) ++r.active;
        previous = state;
      };
      while (!stop.stop_requested()) {
        if (strategy) {
          const auto begin = Clock::now();
          const auto state = client.try_ready_snapshot();
          const auto ns = duration_cast<nanoseconds>(Clock::now() - begin).count();
          if (r.samples.size() == r.samples.capacity()) {
            probe.fail("strategy sample capacity exceeded");
            break;
          }
          r.samples.push_back(ns);
          if (state) {
            if (!state->ready() || !state->connected) probe.fail("strategy returned unready state");
            check(*state);
            if (++r.ready == 1) ++observed_ready;
          }
        } else {
          check(client.snapshot());
        }
        ++r.all;
        std::this_thread::sleep_for(kReadInterval);
      }
    });
  }

  require(client.start(), "hybrid start refused");
  const auto finished = wait_until(deadline, [&] {
    const auto state = client.snapshot();
    if (state.failure != HybridFailure::None) probe.fail("SDK reported a hybrid failure");
    return probe.error.load() != nullptr ||
           (probe.ticks >= count && probe.quotes >= probe.expected_quotes && state.polling_done &&
            (!strategy || observed_ready == kReaders));
  });
  if (!finished || probe.error.load()) server.check_server_errors();
  require(finished, "timed out awaiting ordered trades and complete REST polling");
  if (const auto* error = probe.error.load()) throw std::runtime_error(error);

  const auto before_stop = client.snapshot();
  require(before_stop.ready() && before_stop.polling_done && before_stop.tick_count == count &&
          before_stop.quote_successes == probe.expected_quotes, "final live snapshot not ready");
  const auto stop_started = Clock::now();
  client.stop();
  const auto stop_elapsed = duration_cast<milliseconds>(Clock::now() - stop_started);
  server.finish();
  for (auto& reader : readers) reader.request_stop();
  for (auto& reader : readers) reader.join();
  if (const auto* error = probe.error.load()) throw std::runtime_error(error);

  const auto final = client.snapshot();
  require(final.stopped && !final.connected && !final.subscribed && !final.ready() &&
          probe.coherent(final) && final.tick_count == count && probe.ticks == count &&
          final.quote_attempts == probe.expected_quotes && final.quote_successes == probe.expected_quotes &&
          probe.quotes == probe.expected_quotes, "stop changed final accounting or left a connection active");
  std::uint64_t reader_total = 0;
  for (const auto& reader : reads) {
    if (!strategy) require(reader.active > 0, "snapshot reader did not observe live delivery");
    reader_total += reader.all;
  }
  std::cout << "PASS trades=" << probe.ticks.load() << " quotes=" << probe.quotes.load()
            << " ticks_during_first_rest=" << probe.first_rest_ticks.load()
            << (strategy ? " strategy_readers=" : " snapshot_readers=") << kReaders
            << " snapshots=" << reader_total
            << " elapsed_ms=" << duration_cast<milliseconds>(stop_started - start).count()
            << " stop_ms=" << stop_elapsed.count() << '\n';
  if (strategy) {
    require(!client.try_ready_snapshot(), "stopped strategy returned ready state");
    std::vector<std::int64_t> samples;
    samples.reserve(reader_total);
    std::uint64_t ready = 0;
    for (const auto& reader : reads) {
      samples.insert(samples.end(), reader.samples.begin(), reader.samples.end());
      ready += reader.ready;
    }
    std::sort(samples.begin(), samples.end());
    const auto percentile = [&](std::size_t p) {
      return samples[(p * samples.size() + 99) / 100 - 1];
    };
    std::cout << "try_ready_snapshot samples=" << samples.size() << " ready=" << ready
              << " unavailable=" << (reader_total - ready) << " p50_ns=" << percentile(50)
              << " p95_ns=" << percentile(95) << " p99_ns=" << percentile(99)
              << " max_ns=" << samples.back() << '\n';
  }
}
}  // namespace

int main(int argc, char** argv) {
  const auto number = [](std::string_view raw) {
    std::uint64_t count = 0;
    const auto [end, error] = std::from_chars(raw.data(), raw.data() + raw.size(), count);
    if (error != std::errc{} || end != raw.data() + raw.size()) count = 0;
    return count;
  };
  const bool strategy = argc > 1 && std::string_view(argv[1]) == "--strategy";
  if (strategy) {
    --argc;
    ++argv;
  }
  const auto count = argc > 1 ? number(argv[1]) : 100000;
  const auto sessions = argc > 2 ? number(argv[2]) : 1;
  if (argc > 3 || count < 256 || count > 10'000'000 || !sessions || sessions > 1000) {
    std::cerr << "usage: tickstream_hybrid_soak [--strategy] [trades: 256..10000000] [sessions: 1..1000]\n";
    return 2;
  }
  try {
    for (std::uint64_t i = 0; i < sessions; ++i) {
      run(count, strategy);
      std::cout.flush();
    }
  } catch (const std::exception& error) {
    std::cerr << "FAIL: " << error.what() << '\n';
    return 1;
  }
}
