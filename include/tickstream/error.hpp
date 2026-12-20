#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <variant>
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
/// `requires_plan` names the missing entitlement on gated packages when the server sent one.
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

  /// True when the response is a 403 plan/entitlement gate.
  bool is_gated() const noexcept {
    return category == ErrorCategory::Api && http_status == 403 &&
           (!requires_plan.empty() ||
            (code.size() >= 9 && code.compare(code.size() - 9, 9, "_required") == 0));
  }
};

/// Outcome type holding either a value `T` or an `Error`.
template <class T>
class Result {
 public:
  Result(T value) : storage_(std::in_place_index<0>, std::move(value)) {}
  Result(Error error) : storage_(std::in_place_index<1>, std::move(error)) {}

  bool ok() const noexcept { return storage_.index() == 0; }
  explicit operator bool() const noexcept { return ok(); }

  const T& value() const& { return std::get<0>(storage_); }
  T& value() & { return std::get<0>(storage_); }
  T&& value() && { return std::move(std::get<0>(storage_)); }
  const T& operator*() const& { return std::get<0>(storage_); }
  T& operator*() & { return std::get<0>(storage_); }
  const T* operator->() const { return &std::get<0>(storage_); }
  T* operator->() { return &std::get<0>(storage_); }

  const Error& error() const& {
    if (storage_.index() == 1) return std::get<1>(storage_);
    static const Error kEmpty{};
    return kEmpty;
  }
  Error&& error() && { return std::move(std::get<1>(storage_)); }

 private:
  std::variant<T, Error> storage_;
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
