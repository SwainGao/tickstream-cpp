#pragma once

#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <stop_token>
#include <string>

#include "tickstream/rest_client.hpp"

namespace tickstream::detail {

using QuoteSink = std::function<bool(const Result<Quote>&, std::chrono::microseconds)>;

bool terminal_quote_error(const Error& error) noexcept;

/// One strict, no-retry REST client for both an optional mapping query and
/// the subsequent quote loop, even when no external pool was supplied.
class QuotePoller {
 public:
  explicit QuotePoller(RestConfig config, std::shared_ptr<HttpTransport> transport = {});
  Result<Symbols> symbols() const { return client_.get_symbols(); }

  /// Before each GET, wait for the optional subscription gate. A false gate
  /// or sink stops the loop; zero max_requests is unbounded. The interval
  /// starts at completion. Stop interrupts backoff, not an in-flight GET.
  void run(std::stop_token stop, const std::string& symbol, std::chrono::milliseconds interval,
           std::size_t max_requests, QuoteSink sink,
           std::function<bool()> before_request = {}) const;

 private:
  std::chrono::milliseconds base_delay_;
  std::chrono::seconds max_retry_after_;
  RestClient client_;
};

}  // namespace tickstream::detail
