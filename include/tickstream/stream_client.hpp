#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>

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
  std::chrono::milliseconds reconnect_min_backoff{1000};
  std::chrono::milliseconds reconnect_max_backoff{30000};
  /// Period of the client-initiated RTT probe ({"op":"ping","id":N}).
  std::chrono::milliseconds ping_interval{5000};
  bool auto_pong = true;
  std::string user_agent;
};

/// Callbacks invoked on the client's single I/O thread, in frame order.
/// Handler strings/spans are valid only until the handler returns.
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
  std::function<void(const Warning&)> on_warning;
  std::function<void(const StreamError&)> on_error;
  std::function<void(const Pong&)> on_pong;
  std::function<void(const ConnectionEvent&)> on_connection;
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
/// One I/O thread; callbacks run on that thread only. subscribe()/unsubscribe()
/// are thread-safe and non-blocking. Subscriptions are desired state: after a
/// reconnect the client re-sends every active subscription.
class StreamClient {
 public:
  StreamClient(StreamConfig config, StreamHandlers handlers);
  ~StreamClient();
  StreamClient(const StreamClient&) = delete;
  StreamClient& operator=(const StreamClient&) = delete;

  /// Starts the I/O thread and begins connecting. Non-blocking.
  void start();

  /// Adds a subscription. Empty symbols or invalid channel/symbols produce an
  /// invalid handle and no network traffic. Symbols are upper-cased.
  SubscriptionId subscribe(Channel channel, std::span<const std::string_view> symbols);

  /// Removes a subscription. No-op for an invalid/unknown handle.
  void unsubscribe(SubscriptionId id);

  /// Stops the client, closes the connection and joins the I/O thread. No
  /// callback runs after stop() returns.
  void stop();

  StreamStats stats() const;

 private:
  std::unique_ptr<detail::StreamClientImpl> impl_;
};

}  // namespace tickstream
