#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tickstream/types.hpp"

namespace tickstream {

/// Configuration for StreamClient.
struct StreamConfig {
  /// API key. Empty means read the TICKSTREAM_API_KEY environment variable.
  std::string api_key;
  std::string host = "stream.tick-stream.xyz";
  std::uint16_t port = 443;
  bool tls = true;
  std::string path = "/v1/stream";

  bool auto_reconnect = true;
  /// Bounds for ordinary retries. Provider connection-limit retries wait at
  /// least 45 seconds; reconnecting_too_fast waits at least one minute.
  std::chrono::milliseconds reconnect_min_backoff{1000};
  std::chrono::milliseconds reconnect_max_backoff{30000};
  /// Fraction (0..1) of random jitter subtracted from a reconnect delay.
  double reconnect_jitter = 0.0;
  /// Period of the client-initiated RTT probe ({"op":"ping","id":N}). 0 disables.
  std::chrono::milliseconds ping_interval{5000};
  bool auto_pong = true;
  /// Maximum time without any received frame before the connection is treated
  /// as dead and reconnected. 0 disables the check.
  std::chrono::milliseconds liveness_timeout{45000};
  /// Timeout covering DNS resolve, TCP connect, TLS handshake and WS upgrade. 0 disables.
  std::chrono::milliseconds connect_timeout{10000};
  /// Enable TCP_NODELAY on the streaming socket.
  bool tcp_nodelay = true;
  /// Optional SO_RCVBUF size in bytes (0 leaves the OS default).
  int recv_buffer_bytes = 0;
  /// Optional Linux CPU core to pin the I/O thread to (-1 leaves unpinned).
  int io_cpu_core = -1;
  /// Optional Linux thread name for the I/O thread (truncated to 15 chars).
  std::string io_thread_name;
  /// Capture local CLOCK_MONOTONIC receive timestamp (steady_clock ns) before parsing.
  bool capture_recv_ts = true;
  /// Upper bound on queued outbound control frames; exceeding it drops the
  /// connection (the reconnect re-subscribes desired state).
  std::uint32_t max_pending_writes = 1024;
  /// Optional custom CA bundle path (empty -> system trust store).
  std::string ca_file;
  /// Extra HTTP headers sent with the WebSocket upgrade request.
  std::vector<std::pair<std::string, std::string>> extra_headers;
  std::string user_agent;
  /// Poll instead of sleeping for I/O while connecting or connected. Can use
  /// one full CPU core per client even on a quiet stream. Sleeps during backoff.
  bool busy_poll = false;
};

/// Time spent in one connection stage, including its completion on the I/O thread.
struct ConnectStageTiming {
  enum class Status : std::uint8_t { NotReached, NotApplicable, Succeeded, Failed };
  Status status = Status::NotReached;
  std::chrono::nanoseconds elapsed{};  // zero when not reached or not applicable
};

/// Monotonic durations for one WebSocket connection attempt. Total includes local
/// setup between stages but excludes reconnect backoff and user callbacks.
struct ConnectTiming {
  enum class Outcome : std::uint8_t { Connected, Failed, TimedOut };
  std::uint32_t attempt = 0;  // same 1-based counter as ConnectionEvent
  bool reconnect = false;    // attempt > 1, including retries after an initial failure
  Outcome outcome = Outcome::Failed;
  ConnectStageTiming dns;  // async resolver, including cached or numeric results
  ConnectStageTiming tcp;
  ConnectStageTiming tls;  // NotApplicable for ws://
  ConnectStageTiming ws_upgrade;
  std::chrono::nanoseconds total{};
  /// OpenSSL accepted a cached session for this attempt; the peer can decline it.
  bool tls_resumption_attempted = false;
  /// True only when SSL_session_reused reports reuse after a successful TLS handshake.
  bool tls_session_reused = false;
};

/// Callbacks invoked on the client's single I/O thread, in frame order.
/// Handler strings/spans are valid only until the handler returns.
///
/// Threading and lifetime contract:
///  - Except for synchronous configuration errors, callbacks run on the
///    client's I/O thread. Never block in a handler.
///  - Objects referenced by callback arguments (string_view / span / raw_json)
///    are valid only until the handler returns.
///  - subscribe()/unsubscribe() are thread-safe and non-blocking; the frame is
///    sent asynchronously. After unsubscribe() returns, data frames already in
///    flight for that subscription may still be delivered.
///  - subscribe() before start() returns an invalid SubscriptionId.
///  - stop() may be called from any thread. When called from inside a handler
///    it requests shutdown without joining (the thread exits after the handler
///    returns); a later stop()/destructor from another thread joins it.
///  - Restart or destroy the client outside its I/O thread. start() on that
///    thread is a no-op; subscriptions do not survive a stop/start cycle.
///  - start() reports configuration errors (missing API key) synchronously via
///    on_error with code "config_error".
struct StreamHandlers {
  std::function<void(const Tick&)> on_tick;
  std::function<void(const Bbo&)> on_bbo;
  std::function<void(const BookFrame&)> on_book;
  std::function<void(const L3Event&)> on_l3;
  std::function<void(const OptionChainSnapshot&)> on_option_chain;
  std::function<void(const OptionTrade&)> on_option_trade;
  std::function<void(const FlashEvent&)> on_flash;
  std::function<void(const Welcome&)> on_welcome;
  std::function<void(const Subscribed&)> on_subscribed;
  std::function<void(const FeedEvent&)> on_feed;
  /// ticks_lagged signals missing prints on this connection.
  std::function<void(const Warning&)> on_warning;
  std::function<void(const StreamError&)> on_error;
  std::function<void(const Pong&)> on_pong;
  std::function<void(const ConnectionEvent&)> on_connection;
  /// Invoked for valid JSON frames whose `type` is not recognized.
  std::function<void(std::string_view raw)> on_unknown;
  /// Optional, once per completed upgrade or connection failure, after on_connection.
  /// No callback for configuration errors or when the caller stops the client
  /// before the timing callback is dispatched.
  std::function<void(const ConnectTiming&)> on_connect_timing;
};

/// Handle to one subscription; invalid when its `valid()` is false.
class SubscriptionId {
 public:
  SubscriptionId() = default;
  explicit SubscriptionId(std::uint64_t id) : id_(id) {}
  bool valid() const noexcept { return id_ != 0; }
  std::uint64_t value() const noexcept { return id_; }
  friend bool operator==(SubscriptionId, SubscriptionId) = default;

 private:
  std::uint64_t id_ = 0;
};

namespace detail {
class StreamClientImpl;
}

/// WebSocket streaming client for the six Tickstream channels.
///
/// One I/O thread; see StreamHandlers for callback rules. subscribe()/unsubscribe()
/// are thread-safe and non-blocking. Subscriptions are desired state: after a
/// reconnect the client re-sends every active subscription.
/// The stream does not replay missed ticks. Use on_warning (ticks_lagged) and
/// on_connection (Disconnected) to mark gaps and queue application backfill
/// outside the I/O thread.
class StreamClient {
 public:
  StreamClient(StreamConfig config, StreamHandlers handlers);
  ~StreamClient();
  StreamClient(const StreamClient&) = delete;
  StreamClient& operator=(const StreamClient&) = delete;
  StreamClient(StreamClient&&) noexcept;
  StreamClient& operator=(StreamClient&&) noexcept;

  /// Begins connecting asynchronously. After a callback requested stop,
  /// joins the previous I/O thread before restarting. No-op on that thread.
  void start();

  /// Adds a subscription. Empty symbols or an invalid channel produce an
  /// invalid handle and no network traffic. Symbols are upper-cased.
  SubscriptionId subscribe(Channel channel, std::span<const std::string_view> symbols);

  /// Convenience overloads.
  SubscriptionId subscribe(Channel channel, std::initializer_list<std::string_view> symbols) {
    return subscribe(channel, std::span<const std::string_view>(symbols.begin(), symbols.size()));
  }
  SubscriptionId subscribe(Channel channel, std::string_view single_symbol) {
    return subscribe(channel, std::span<const std::string_view>(&single_symbol, 1));
  }

  /// Removes a subscription. No-op for an invalid/unknown handle.
  void unsubscribe(SubscriptionId id);

  /// Requests shutdown. Outside the I/O thread, also joins it before returning.
  /// From a handler, this stops dispatch without joining the current thread.
  void stop();

  StreamStats stats() const;

 private:
  std::unique_ptr<detail::StreamClientImpl> impl_;
};

}  // namespace tickstream
