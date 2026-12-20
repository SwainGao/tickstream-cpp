#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tickstream/detail/http_transport.hpp"
#include "tickstream/error.hpp"
#include "tickstream/types.hpp"

namespace tickstream {

namespace detail {
class RestClientImpl;
}

/// Optional, thread-safe connection pool for multiple default REST clients.
/// Keeps idle connections alive between clients while the pool is retained.
class RestConnectionPool {
 public:
  RestConnectionPool();
  ~RestConnectionPool();
  RestConnectionPool(const RestConnectionPool&) = delete;
  RestConnectionPool& operator=(const RestConnectionPool&) = delete;

 private:
  friend class detail::RestClientImpl;
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

/// One actual libcurl attempt. Durations are in microseconds; -1 means unknown.
/// Phase timers use libcurl 7.61+; determining a direct TLS path requires 8.7+.
struct RestTransfer {
  std::uint64_t attempt = 0;   ///< 1-based, including retries of the same REST request.
  long http_status = 0;       ///< HTTP response code, or 0 if absent (excludes proxy CONNECT).
  bool transport_ok = false;  ///< True even for a complete HTTP error response.
  long new_connections = -1;  ///< libcurl's new connection count; 0 does not by itself mean reuse.
  std::int64_t dns_us = -1;    ///< Name lookup phase (may be a cached lookup).
  std::int64_t tcp_us = -1;    ///< TCP phase after lookup; ends at the proxy if present.
  std::int64_t tls_us = -1;    ///< TLS setup after TCP; unknown for ambiguous proxy paths.
  std::int64_t ttfb_us = -1;   ///< Cumulative time to the first byte reported by libcurl.
  std::int64_t total_us = -1;  ///< Cumulative libcurl transfer time, before callback and parsing.
  long http_version = 0;      ///< Observed response protocol: 10/11/20/30 for HTTP/1.0/1.1/2/3; 0 unknown.
};

/// Configuration for RestClient.
struct RestConfig {
  /// API key. Empty means read the TICKSTREAM_API_KEY environment variable.
  std::string api_key;
  std::string base_url = "https://api.tick-stream.xyz/v1";
  std::chrono::milliseconds timeout{30000};
  std::chrono::milliseconds connect_timeout{10000};
  /// Automatic retries for idempotent GET requests on 5xx, transport failures
  /// and timeouts. POST requests and 4xx responses are never auto-retried.
  std::uint32_t max_retries = 0;
  /// Base delay between retries (exponential backoff; Retry-After overrides up to max_retry_after).
  std::chrono::milliseconds retry_delay{500};
  /// Upper bound on how long the client will sleep honoring a Retry-After header.
  std::chrono::seconds max_retry_after{60};
  /// Optional custom CA bundle path (empty -> system trust store).
  std::string ca_file;
  /// Maximum response body size accepted by the default libcurl transport.
  std::size_t max_response_bytes = 64u * 1024u * 1024u;
  /// Validate required /quote fields and tick rows in /ticks and /history/ticks.
  /// Tick pages must match the count, the requested symbol (if echoed), and carry
  /// a boolean truncated flag. Zero-count pages may omit ticks and truncated.
  /// Invalid data returns ErrorCategory::Parse. The default keeps permissive decoding.
  bool strict_l1_parsing = false;
  /// Share idle libcurl connections with clients using the same resolved API
  /// key, base URL, timeouts, CA path, response size limit, max_idle_age,
  /// tcp_keepalive and protocol as the first default client attached to this
  /// pool. Other configurations use their own connections; custom transports
  /// ignore this field. Use a new pool on credential or trust-store rotation.
  std::shared_ptr<RestConnectionPool> connection_pool;
  /// Runs synchronously after each libcurl attempt, before any retry. Exceptions
  /// do not affect the request. It may be called concurrently on a shared
  /// RestClient. Injected transports do not emit events.
  std::function<void(const RestTransfer&)> on_transfer;
  /// How long a connection may have been idle when libcurl considers reusing
  /// it. Zero leaves libcurl's default in place; positive values require
  /// libcurl 7.65+. This setting does not close sockets in the background.
  std::chrono::seconds max_idle_age{0};
  /// Enable libcurl's socket-level TCP keepalive. Does not send HTTP requests.
  bool tcp_keepalive = false;
  /// Protocol policy for libcurl. An unavailable protocol fails before sending
  /// a request. Injected transports ignore this setting.
  RestProtocol protocol = RestProtocol::Automatic;
};

// ---------------------------------------------------------------------------
// REST result types (owned values; raw_json() returns the response body)
// ---------------------------------------------------------------------------

struct SymbolInfo {
  std::string symbol;
  std::string name;
  std::string exchange;
  std::string contract;
  std::string contract_since;
  bool subscribed = false;
  bool streaming = false;
};

struct Symbols {
  RestMeta meta;
  std::vector<SymbolInfo> futures;
  std::vector<SymbolInfo> options;
  std::string note;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

struct Metrics {
  RestMeta meta;
  std::int64_t as_of = 0;
  std::int64_t feed_age_secs = 0;
  std::int64_t symbols_warm = 0;
  std::int64_t option_roots_warm = 0;
  std::int64_t streams_active = 0;
  std::int64_t streams_rounded_to = 0;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

struct Quote {
  RestMeta meta;
  std::string symbol;
  double price = 0.0;
  double bid = 0.0;
  double ask = 0.0;
  std::int64_t ts = 0;
  std::int64_t price_ts = 0;
  std::int64_t quote_ts = 0;
  bool delayed = false;
  std::int64_t delay_secs = 0;
  std::string raw;
  /// Whether the server supplied the corresponding well-typed delay field.
  bool has_delayed = false;
  bool has_delay_secs = false;
  std::string_view raw_json() const noexcept { return raw; }
};

/// Tick row as returned by /v1/ticks and /v1/history/ticks: `ts` is microseconds.
struct RecentTick {
  std::int64_t ts_us = 0;
  double price = 0.0;
  std::int64_t size = 0;
  std::string side;
};

struct TickPage {
  RestMeta meta;
  std::uint64_t count = 0;
  bool truncated = false;
  std::string order;
  bool has_window = false;
  std::int64_t window_start = 0;
  std::int64_t window_end = 0;
  std::string note;
  std::vector<RecentTick> rows;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

struct L3Row {
  std::string symbol;
  std::string contract;
  std::string order_id;
  L3Action action = L3Action::New;
  BookSide side = BookSide::Bid;
  double price = 0.0;
  std::int64_t size = 0;
  std::int64_t priority = 0;
  std::int64_t seq = 0;
  std::int64_t ord = 0;
  bool snap = false;
  std::int32_t snap_i = 0;
  std::int32_t snap_rows = 0;
  bool inferred = false;
  std::int64_t ts = 0;
  std::int64_t ns = 0;
};

struct L3Page {
  RestMeta meta;
  std::uint64_t count = 0;
  bool truncated = false;
  std::vector<L3Row> rows;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

struct TickHistory {
  RestMeta meta;
  std::string symbol;
  std::int64_t start = 0;
  std::int64_t end = 0;
  std::uint64_t count = 0;
  bool truncated = false;
  std::optional<std::int64_t> snapshot_until;
  bool history_clamped = false;
  std::vector<RecentTick> rows;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

struct BookHistoryRow {
  std::int64_t ts_us = 0;
  BookSide side = BookSide::Bid;
  std::int32_t level = 0;
  double price = 0.0;
  std::int64_t size = 0;
  std::int32_t flag = 0;
};

struct BookHistory {
  RestMeta meta;
  std::string symbol;
  std::uint64_t count = 0;
  bool truncated = false;
  bool history_clamped = false;
  std::vector<BookHistoryRow> rows;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// Owned counterpart of the streaming OptionChainRow.
struct OptionChainDataRow {
  double strike = 0.0;
  std::string right;
  std::string expiry;
  std::optional<double> bid;
  std::optional<double> ask;
  std::optional<double> last;
  std::optional<double> volume;
  std::optional<double> open_interest;
  std::optional<double> iv;
  std::optional<double> iv_error;
  std::optional<double> delta;
  std::optional<double> gamma;
  std::optional<double> theta;
  std::optional<double> vega;
  std::optional<double> rho;
  std::optional<double> vanna;
  std::optional<double> charm;
  std::optional<double> vomma;
  std::optional<double> veta;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

struct OptionChainResult {
  RestMeta meta;
  std::string symbol;
  std::uint32_t count = 0;
  std::vector<OptionChainDataRow> rows;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// One named field of a generic option-history row.
struct RowField {
  std::string name;
  enum class Kind : std::uint8_t { String, Number, Boolean, Other, Integer } kind = Kind::Other;
  double number = 0.0;
  std::int64_t integer = 0;
  bool boolean = false;
  std::string text;
};

/// One row of an option-history response: named fields + the original JSON object.
struct Row {
  std::vector<RowField> fields;
  std::string raw;

  bool has(std::string_view name) const noexcept;
  std::optional<double> number(std::string_view name) const noexcept;
  std::optional<std::int64_t> integer(std::string_view name) const noexcept;
  std::optional<std::string_view> string(std::string_view name) const noexcept;
  bool boolean(std::string_view name, bool default_value = false) const noexcept;
  std::string_view raw_json() const noexcept { return raw; }
};

struct ContractKey {
  std::string symbol;
  std::string expiration;
  double strike = 0.0;
  std::string right;
};

struct ContractRows {
  ContractKey key;
  std::vector<Row> data;
};

struct OptionRows {
  RestMeta meta;
  std::vector<ContractRows> contracts;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

struct Expirations {
  RestMeta meta;
  std::string symbol;
  std::vector<std::string> expirations;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

struct Strikes {
  RestMeta meta;
  std::string symbol;
  std::string expiration;
  std::vector<double> strikes;
  std::string raw;
  std::string_view raw_json() const noexcept { return raw; }
};

// ---------------------------------------------------------------------------
// Query types
// ---------------------------------------------------------------------------

/// Row-returning /v1/options/<type> requests (`chain` has its own method).
enum class OptionRequest {
  Greeks,
  Eod,
  Ohlc,
  Oi,
  Quote,
  Trade,
  TradeQuote,
  GreeksHistory,
  TradeGreeks,
  AtTime,
  Root,
  GreeksFirstOrder,
  GreeksSecondOrder,
  GreeksThirdOrder,
};

const char* option_request_wire_name(OptionRequest type) noexcept;

struct TickQuery {
  std::string symbol;
  std::optional<std::string> start;  // Unix seconds or ISO-8601 UTC
  std::optional<std::string> end;
  std::optional<std::int64_t> limit;
  std::optional<std::string> order;  // "asc" or "desc"
};

struct L3Query {
  std::string symbol;
  std::optional<std::string> start;
  std::optional<std::string> end;
  std::optional<std::int64_t> limit;
};

struct HistoryQuery {
  std::string symbol;
  std::optional<std::string> start;
  std::optional<std::string> end;
  std::optional<std::int64_t> limit;
};

struct BookHistoryQuery {
  std::string symbol;
  std::optional<std::string> start;
  std::optional<std::string> end;
  std::optional<std::int64_t> levels;
  std::optional<std::int64_t> limit;
};

struct OptionQuery {
  std::optional<std::string> symbol;
  std::optional<std::string> exp;
  std::optional<std::string> strike;
  std::optional<std::string> right;
  std::optional<std::string> date;
  std::optional<std::string> start_date;
  std::optional<std::string> end_date;
  std::optional<std::int64_t> max_dte;
  std::optional<std::int64_t> strike_range;
  std::optional<std::int64_t> interval_ms;
  std::optional<std::string> at;
};

struct RawResponse {
  RestMeta meta;
  std::string body;
};

/// Synchronous, thread-safe REST client for the Tickstream market-data API.
class RestClient {
 public:
  explicit RestClient(RestConfig config);
  /// Test/advanced seam: inject a custom HTTP transport.
  RestClient(RestConfig config, std::shared_ptr<detail::HttpTransport> transport);
  ~RestClient();
  RestClient(const RestClient&) = delete;
  RestClient& operator=(const RestClient&) = delete;
  RestClient(RestClient&&) noexcept;
  RestClient& operator=(RestClient&&) noexcept;

  Result<Symbols> get_symbols() const;
  Result<Metrics> get_metrics() const;
  Result<Quote> get_quote(std::string_view symbol) const;
  Result<TickPage> get_ticks(const TickQuery& query) const;
  Result<L3Page> get_l3(const L3Query& query) const;
  Result<TickHistory> get_history_ticks(const HistoryQuery& query) const;
  Result<BookHistory> get_history_book(const BookHistoryQuery& query) const;
  /// Options request family: /v1/options/chain?symbol=...
  Result<OptionChainResult> get_option_chain(std::string_view underlying) const;
  /// Live full-chain snapshot: /v1/options?underlying=...
  Result<OptionChainResult> get_live_option_chain(std::string_view underlying) const;
  Result<OptionRows> get_option_rows(OptionRequest type, const OptionQuery& query) const;
  Result<Expirations> get_option_expirations(std::string_view symbol) const;
  Result<Strikes> get_option_strikes(std::string_view symbol, std::string_view expiration) const;

  /// Generic escape hatch for endpoints not yet wrapped by typed methods.
  Result<RawResponse> get_raw(
      std::string_view path,
      std::span<const std::pair<std::string_view, std::string_view>> params = {},
      bool with_auth = true) const;
  /// Generic POST escape hatch. POST requests are NEVER auto-retried.
  Result<RawResponse> post_raw(std::string_view path, std::string_view json_body,
                               bool with_auth = true) const;

 private:
  std::unique_ptr<detail::RestClientImpl> impl_;
};

}  // namespace tickstream
