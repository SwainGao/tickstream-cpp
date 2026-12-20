#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

namespace tickstream {

// ---------------------------------------------------------------------------
// Channels
// ---------------------------------------------------------------------------

enum class Channel : std::uint8_t {
  Ticks,
  Book,
  L3,
  Options,
  OptionTrades,
  Flash,
};

/// Wire name of a channel ("ticks", "book", "l3", "options", "option_trades", "flash").
constexpr std::string_view channel_wire_name(Channel c) noexcept {
  switch (c) {
    case Channel::Ticks: return "ticks";
    case Channel::Book: return "book";
    case Channel::L3: return "l3";
    case Channel::Options: return "options";
    case Channel::OptionTrades: return "option_trades";
    case Channel::Flash: return "flash";
  }
  return {};
}

inline std::optional<Channel> channel_from_wire(std::string_view s) noexcept {
  if (s == "ticks") return Channel::Ticks;
  if (s == "book") return Channel::Book;
  if (s == "l3") return Channel::L3;
  if (s == "options") return Channel::Options;
  if (s == "option_trades") return Channel::OptionTrades;
  if (s == "flash") return Channel::Flash;
  return std::nullopt;
}

// ---------------------------------------------------------------------------
// Shared enums
// ---------------------------------------------------------------------------

enum class Side : std::uint8_t { Buy, Sell, Unknown };
enum class BookSide : std::uint8_t { Bid, Ask, Unknown };
enum class L3Action : std::uint8_t { New, Change, Delete, Unknown };
enum class TradeAt : std::uint8_t { Ask, Bid, Mid, None };

// ---------------------------------------------------------------------------
// Streaming value types
//
// Every string_view and span below points into the library's per-connection
// receive/parse storage and is valid only until the handler returns.
// ---------------------------------------------------------------------------

/// `ticks` channel: one trade print.
struct Tick {
  std::string_view symbol;
  double price = 0.0;
  std::int64_t size = 0;
  Side side = Side::Unknown;
  std::string_view exch;
  std::int64_t ts = 0;          // Unix seconds (exchange)
  std::int64_t tsu = 0;         // Unix microseconds (exchange)
  /// Local receive timestamp in nanoseconds from CLOCK_MONOTONIC
  /// (std::chrono::steady_clock, NOT Unix epoch wall clock), captured before parsing.
  std::int64_t recv_ts_ns = 0;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// `book` channel: live best bid/offer change.
struct Bbo {
  std::string_view symbol;
  double bid = 0.0;
  double ask = 0.0;
  std::int64_t bid_size = 0;
  std::int64_t ask_size = 0;
  std::int64_t ts = 0;
  std::int64_t tsu = 0;
  /// Local receive timestamp (CLOCK_MONOTONIC / steady_clock ns, NOT Unix epoch).
  std::int64_t recv_ts_ns = 0;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

struct Level {
  double price = 0.0;
  std::int64_t size = 0;
};

/// `book` channel: full aggregated Level 2 snapshot (bids descending, asks ascending).
struct BookFrame {
  std::string_view symbol;
  std::span<const Level> bids;
  std::span<const Level> asks;
  double imbalance = 0.0;
  std::int64_t ts = 0;
  std::int64_t tsu = 0;
  /// Local receive timestamp (CLOCK_MONOTONIC / steady_clock ns, NOT Unix epoch).
  std::int64_t recv_ts_ns = 0;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// `l3` channel: one market-by-order event (or one row of an opening image).
struct L3Event {
  std::string_view symbol;
  std::string_view contract;
  std::string_view order_id;
  L3Action action = L3Action::New;
  BookSide side = BookSide::Bid;
  bool snap = false;
  bool inferred = false;
  std::int32_t snap_i = 0;
  std::int32_t snap_rows = 0;
  double price = 0.0;
  std::int64_t size = 0;
  std::int64_t priority = 0;
  std::int64_t seq = 0;
  std::int64_t ord = 0;
  std::int64_t ts = 0;          // Unix seconds
  std::int64_t ns = 0;          // nanoseconds within `ts`
  /// Local receive timestamp (CLOCK_MONOTONIC / steady_clock ns, NOT Unix epoch).
  std::int64_t recv_ts_ns = 0;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// One strike row of an `options` chain snapshot (same shape as the REST chain row).
struct OptionChainRow {
  double strike = 0.0;
  std::string_view right;
  std::string_view expiry;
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
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// `options` channel: live chain snapshot (refreshed roughly every 30s per underlying).
struct OptionChainSnapshot {
  std::string_view symbol;
  std::uint32_t count = 0;
  std::span<const OptionChainRow> rows;
  /// Local receive timestamp (CLOCK_MONOTONIC / steady_clock ns, NOT Unix epoch).
  std::int64_t recv_ts_ns = 0;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// `option_trades` channel: one OPRA print with the NBBO standing at it.
struct OptionTrade {
  std::string_view symbol;
  std::string_view expiry;
  double strike = 0.0;
  std::string_view right;
  std::string_view occ;
  std::int64_t ts = 0;        // exchange milliseconds
  double price = 0.0;
  std::int64_t size = 0;
  double bid = 0.0;
  std::int64_t bid_size = 0;
  double ask = 0.0;
  std::int64_t ask_size = 0;
  std::int64_t quote_ts = 0;  // exchange milliseconds
  TradeAt at = TradeAt::None;
  std::int32_t exchange = 0;
  std::int32_t condition = 0;
  std::int64_t seq = 0;
  /// Local receive timestamp (CLOCK_MONOTONIC / steady_clock ns, NOT Unix epoch).
  std::int64_t recv_ts_ns = 0;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// `flash` channel: flagged flash liquidity.
struct FlashEvent {
  std::string_view symbol;
  double price = 0.0;
  std::int64_t size = 0;
  /// Local receive timestamp (CLOCK_MONOTONIC / steady_clock ns, NOT Unix epoch).
  std::int64_t recv_ts_ns = 0;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

struct WelcomeCaps {
  bool ticks = false;
  bool book = false;
  bool l3 = false;
  bool delayed = false;
  double history_years = 0.0;
};

struct WelcomeFutures {
  std::string_view plan;
  bool delayed = false;
};

struct WelcomeOptions {
  std::string_view plan;
  std::int32_t level = 0;
  bool chain = false;
  bool trades = false;
  double history_years = 0.0;
  bool delayed = false;
};

/// First frame after connecting: plan, package capabilities and already-subscribed symbols.
struct Welcome {
  std::string_view plan;
  bool has_caps = false;
  WelcomeCaps caps;
  bool has_futures = false;
  WelcomeFutures futures;
  bool has_options = false;
  WelcomeOptions options;
  std::span<const std::string_view> capabilities;
  std::span<const std::string_view> subscribed;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// Acknowledgement of a subscribe/unsubscribe frame.
struct Subscribed {
  std::string_view channel;
  std::span<const std::string_view> symbols;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// Upstream feed state change (e.g. restarting).
struct FeedEvent {
  std::string_view state;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// Loss warning: ticks_lagged, l3_lagged or option_tape_lagged.
struct Warning {
  std::string_view code;
  std::int64_t dropped = 0;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// Server-side error frame; the socket stays open.
struct StreamError {
  std::string_view code;
  std::string_view message;
  std::string_view symbol;
  std::string_view requires_plan;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// Reply to {"op":"ping","id":N}; id is 0 for replies we did not probe.
struct Pong {
  std::uint64_t id = 0;
  std::int64_t rtt_ns = 0;
  std::string_view raw;
  std::string_view raw_json() const noexcept { return raw; }
};

/// Connection lifecycle notification delivered on the I/O thread.
struct ConnectionEvent {
  enum class Phase : std::uint8_t { Connecting, Connected, Disconnected };
  Phase phase = Phase::Connecting;
  bool resumed = false;       // true when this Connected follows a reconnect
  std::uint32_t attempt = 0;  // connection attempt counter (1-based)
  /// Set on Disconnected from the WebSocket close frame (`ws.reason().code` and
  /// `ws.reason().reason` when present; `0` on abnormal close or `close_code::none`).
  /// `reason` is valid only during the callback.
  int close_code = 0;
  std::string_view reason;
};

/// Counters maintained by the stream client.
struct StreamStats {
  std::uint64_t frames_received = 0;
  std::uint64_t bytes_received = 0;
  std::uint64_t parse_errors = 0;
  std::uint64_t handler_exceptions = 0;
  std::uint64_t reconnects = 0;
  std::uint64_t lag_warnings = 0;
  std::uint64_t unknown_frames = 0;
  std::uint64_t write_queue_overflows = 0;
  std::uint64_t liveness_timeouts = 0;
  std::int64_t last_rtt_ns = 0;
  std::uint64_t max_frame_bytes = 0;
  /// Frames per Channel enum value (0..5: ticks, book, l3, options, option_trades, flash).
  std::uint64_t channel_frames[6] = {};
};

}  // namespace tickstream
