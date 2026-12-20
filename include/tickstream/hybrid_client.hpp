#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>

#include "tickstream/rest_client.hpp"
#include "tickstream/stream_client.hpp"

namespace tickstream {

/// One futures root. Set the key on either config, or use TICKSTREAM_API_KEY.
/// stream.path must be a plain path; the client adds the ticks subscription.
struct HybridConfig {
  std::string symbol;
  StreamConfig stream;
  RestConfig rest;
  std::chrono::milliseconds quote_interval{1000};  // minimum wait after completion
  std::chrono::milliseconds max_age{3000};         // both exchange and receive clocks
  std::size_t max_quotes = 0;                      // per session; 0 = continuous
  bool stop_on_quote_error = false;               // otherwise back off on transient errors
  /// Maximum wait for subscription confirmation after a WS upgrade; zero disables.
  std::chrono::milliseconds subscription_timeout{10000};
  /// Optional WebSocket connection diagnostics, delivered on the WS thread.
  std::function<void(const ConnectTiming&)> on_connect_timing;
};

enum class HybridFailure { None, Config, Stream, Quote, Handler, SubscriptionTimeout, Preparation };

/// An owned snapshot, not an atomic exchange event. No order sizes are inferred.
/// ts_us is exchange UTC microseconds; quote_ts and price_ts are Unix seconds.
/// recv_ns uses the local monotonic clock. Zero timestamps mean unavailable.
struct MarketState {
  struct Trade {
    double price = 0;
    std::int64_t size = 0;
    Side side = Side::Unknown;
    std::int64_t ts_us = 0, recv_ns = 0;
  } trade;
  struct Top {
    double bid = 0, ask = 0, mid = 0, spread = 0, last_price = 0;
    std::int64_t quote_ts = 0, price_ts = 0, recv_ns = 0;
    bool delayed = false;
  } quote;
  /// Last 1,000 local receive milliseconds, including the current millisecond.
  struct Volume {
    std::uint64_t buy = 0, sell = 0, unknown = 0, trades = 0;
    bool overflow = false;
  } volume;
  bool connected = false, subscribed = false, stream_delayed = false;
  bool trade_fresh = false, quote_fresh = false, gap_detected = false;
  bool polling_done = false, stopped = false;
  std::uint64_t tick_count = 0, quote_attempts = 0, quote_successes = 0, quote_changes = 0;
  std::int64_t last_quote_us = 0;  // elapsed time of the last completed GET, including decode
  int last_http = 0;
  HybridFailure failure = HybridFailure::None;

  /// Conservative session gate. A data gap stays latched until a new session.
  bool ready() const noexcept {
    return subscribed && !stopped && failure == HybridFailure::None && !gap_detected &&
           !volume.overflow && trade_fresh && quote_fresh;
  }
};

namespace detail { class HybridImpl; }

/// Single-session, one WS I/O thread and one serial quote worker. Start and stop
/// from the owning thread. snapshot() is safe while running; freshness is as of
/// the read, not a lease. The two handlers can overlap (WS thread vs quote
/// worker); they run without the state lock. Never block or destroy the client
/// inside them. Copy borrowed Tick fields and state before returning.
class HybridClient {
 public:
  using TickHandler = std::function<void(const Tick&, const MarketState&)>;
  /// Called for each accepted snapshot, even if unchanged or stale.
  using QuoteHandler = std::function<void(const MarketState&)>;
  explicit HybridClient(HybridConfig config, TickHandler on_tick = {}, QuoteHandler on_quote = {});
  ~HybridClient();
  HybridClient(const HybridClient&) = delete;
  HybridClient& operator=(const HybridClient&) = delete;
  /// Optional, synchronous owner-thread operation before start(). Uses one
  /// authenticated GET /symbols (no SDK retry), returns the unique futures
  /// mapping and keeps that REST client for quotes. No WS or quote is sent.
  /// A failed lookup prevents start(); use a new session after resolving it.
  /// A mapping is neither a subscription nor proof of quote freshness.
  [[nodiscard]] Result<SymbolInfo> prepare();
  /// Starts asynchronously. False on configuration error or a repeated start.
  bool start();
  /// A handler may request shutdown here; call again outside to join both threads.
  /// An in-flight REST call can take up to rest.timeout.
  void stop();
  [[nodiscard]] MarketState snapshot() const;
  /// Try the state lock once and return an owned, ready snapshot as of this
  /// read. Busy, stale or unready state returns nullopt; this never waits
  /// for REST or for the state lock.
  [[nodiscard]] std::optional<MarketState> try_ready_snapshot() const;

 private:
  std::unique_ptr<detail::HybridImpl> impl_;
};

}  // namespace tickstream
