#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace tickstream {

/// Classification of a failed call.
enum class ErrorCategory : std::uint8_t {
  /// The API answered with an error envelope (or a non-2xx response without one).
  Api,
  /// Network / connection failure; `code` is "network_error".
  Transport,
  /// The call timed out.
  Timeout,
  /// A response or frame could not be decoded.
  Parse,
  /// Local configuration or argument is invalid.
  Config,
};

/// A failed call. Server-provided `code` and `message` are preserved verbatim;
/// `requires` names the missing entitlement on gated packages when the server sent one.
struct Error {
  ErrorCategory category = ErrorCategory::Api;
  int http_status = 0;
  std::string code;
  std::string message;
  /// Missing entitlement named by a 403 response, when the server sent one.
  std::string requires_plan;
  /// Retry-After on an API error (e.g. 503 history_busy / chain_loading), when sent.
  std::optional<std::int64_t> retry_after_seconds;
  /// Extra guidance from 403 envelopes (e.g. `your_request_types`), when sent.
  std::vector<std::string> your_request_types;
};

/// Minimal outcome type: either a value or an Error.
template <class T>
class Result {
 public:
  Result(T value) : value_(std::move(value)) {}
  Result(Error error) : error_(std::move(error)) {}

  bool ok() const noexcept { return value_.has_value(); }
  explicit operator bool() const noexcept { return ok(); }

  const T& value() const& { return *value_; }
  T& value() & { return *value_; }
  T&& value() && { return std::move(*value_); }
  const T& operator*() const& { return *value_; }
  T& operator*() & { return *value_; }

  const Error& error() const { return error_; }

 private:
  std::optional<T> value_;
  Error error_;
};

/// Response metadata exposed on every REST result.
struct RestMeta {
  int status = 0;
  std::optional<std::int64_t> retry_after_seconds;  // Retry-After
  bool history_clamped = false;                     // X-History-Clamped / body
  std::optional<std::uint32_t> history_years;       // X-History-Years
  std::string end_clamped;                          // x-end-clamped
};

}  // namespace tickstream
