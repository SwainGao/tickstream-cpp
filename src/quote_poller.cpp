#include "quote_poller.hpp"

#include <algorithm>
#include <condition_variable>
#include <mutex>
#include <utility>

namespace tickstream::detail {
using namespace std::chrono_literals;
using Milliseconds = std::chrono::milliseconds;

constexpr unsigned kMaxBackoffExponent = 10;

bool terminal_quote_error(const Error& error) noexcept {
  const auto status = error.http_status;
  return error.category == ErrorCategory::Config ||
         (status >= 400 && status < 500 && status != 429);
}

namespace {
Milliseconds failure_delay(const Error& error, Milliseconds base_delay,
                           std::chrono::seconds max_retry_after, unsigned exponent) {
  if (error.retry_after_seconds) {
    const auto capped = std::clamp(std::chrono::seconds(*error.retry_after_seconds),
                                   0s, std::max(0s, max_retry_after));
    if (capped > std::chrono::duration_cast<std::chrono::seconds>(Milliseconds::max())) {
      return Milliseconds::max();
    }
    return std::chrono::duration_cast<Milliseconds>(capped);
  }
  const auto multiplier = 1u << exponent;
  if (base_delay <= 0ms) return 0ms;
  if (base_delay > Milliseconds::max() / multiplier) return Milliseconds::max();
  return base_delay * multiplier;
}

RestConfig quote_config(RestConfig config) {
  config.strict_l1_parsing = true;
  config.max_retries = 0;
  return config;
}
}  // namespace

QuotePoller::QuotePoller(RestConfig config, std::shared_ptr<HttpTransport> transport)
    : base_delay_(config.retry_delay), max_retry_after_(config.max_retry_after),
      client_(quote_config(std::move(config)), std::move(transport)) {}

void QuotePoller::run(std::stop_token stop, const std::string& symbol, Milliseconds interval,
                      std::size_t max_requests, QuoteSink sink,
                      std::function<bool()> before_request) const {
  std::condition_variable_any wait;
  std::mutex mutex;
  unsigned exponent = 0;
  while (!stop.stop_requested()) {
    if (before_request && !before_request()) return;
    if (stop.stop_requested()) return;

    const auto started = std::chrono::steady_clock::now();
    const auto result = client_.get_quote(symbol);
    const auto latency = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - started);
    if (!sink(result, latency)) return;
    if (max_requests != 0 && --max_requests == 0) return;

    auto delay = interval;
    if (result) {
      exponent = 0;
    } else {
      if (terminal_quote_error(result.error())) return;
      delay = std::max(delay, failure_delay(result.error(), base_delay_, max_retry_after_, exponent));
      exponent = std::min(exponent + 1, kMaxBackoffExponent);
    }

    // Bound each clock conversion even when config durations saturate
    // milliseconds. Stop can interrupt any chunk without a polling timeout.
    constexpr auto kWaitChunk = std::chrono::duration_cast<Milliseconds>(24h);
    std::unique_lock lock(mutex);
    while (delay > 0ms && !stop.stop_requested()) {
      const auto chunk = std::min(delay, kWaitChunk);
      wait.wait_for(lock, stop, chunk, [] { return false; });
      delay -= chunk;
    }
  }
}

}  // namespace tickstream::detail
