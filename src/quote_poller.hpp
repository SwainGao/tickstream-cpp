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

/// Synchronously poll after the WS subscription is confirmed. The first request
/// is immediate; subsequent requests wait at least interval after completion.
/// A zero max_requests leaves the request count unbounded. Return false from
/// sink to stop immediately. The optional gate runs before each GET and may
/// wait for WS readiness or return false to stop. Stop can interrupt the
/// interval/backoff wait, not an in-flight GET.
void poll_quotes(std::stop_token stop, RestConfig config, const std::string& symbol,
                 std::chrono::milliseconds interval, std::size_t max_requests,
                 std::shared_ptr<HttpTransport> transport, QuoteSink sink,
                 std::function<bool()> before_request = {});

}  // namespace tickstream::detail
