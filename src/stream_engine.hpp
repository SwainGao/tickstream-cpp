#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

#include "frame_parser.hpp"
#include "tickstream/stream_client.hpp"

namespace tickstream::detail {

/// Deterministic protocol engine: no sockets, no threads, no clocks of its own.
/// The transport glue (StreamClient) feeds it events and implements its hooks.
struct EngineHooks {
  std::function<void(std::string_view frame)> send;
  std::function<void()> connect;
  std::function<void(std::chrono::milliseconds delay)> schedule_connect;
  std::function<void(std::chrono::milliseconds delay)> schedule_ping;
  std::function<void(std::chrono::milliseconds delay)> schedule_liveness;
  std::function<void()> close_transport;
  std::function<std::chrono::steady_clock::time_point()> now;
  std::function<void(const ConnectionEvent&)> on_connection;
  std::function<void(ParsedFrame&)> on_frame;
  std::function<void(const StreamError&)> on_error;
};

class StreamEngine {
 public:
  StreamEngine(StreamConfig config, EngineHooks hooks);
  ~StreamEngine();
  StreamEngine(const StreamEngine&) = delete;
  StreamEngine& operator=(const StreamEngine&) = delete;

  void start();
  void stop();

  SubscriptionId subscribe(Channel channel, std::span<const std::string_view> symbols);
  void add_subscription(SubscriptionId id, Channel channel, std::span<const std::string_view> symbols);
  void unsubscribe(SubscriptionId id);

  void on_opened();
  void on_open_failed(std::string_view reason);
  void on_closed(int close_code, std::string_view reason);
  void on_text(std::string_view message);

  void on_ping_due();
  void on_connect_due();
  void on_liveness_due();

  void note_handler_exception();
  const StreamStats& stats() const noexcept { return stats_; }
  const StreamConfig& config() const noexcept { return config_; }
  std::string build_url() const;

 private:
  struct Sub {
    std::uint64_t id = 0;
    Channel channel = Channel::Ticks;
    std::vector<std::string> symbols;
  };

  void send_subscribe(const Sub& sub);
  void send_unsubscribe(const Sub& sub);
  void schedule_reconnect();
  void handle_disconnect(int close_code, std::string_view reason);
  void dispatch_frame(ParsedFrame& frame);

  StreamConfig config_;
  EngineHooks hooks_;
  FrameParser parser_;
  std::vector<char> buffer_;
  std::vector<Sub> subs_;
  std::uint64_t next_id_ = 0;
  std::uint64_t next_ping_id_ = 0;
  std::uint64_t pending_ping_id_ = 0;
  std::chrono::steady_clock::time_point ping_sent_at_{};
  std::uint32_t attempt_ = 0;
  std::uint32_t failures_ = 0;
  std::uint64_t rng_state_ = 0x9e3779b97f4a7c15ULL;
  std::string reason_buf_;
  bool activity_since_liveness_check_ = false;
  bool started_ = false;
  bool stopped_ = false;
  bool connected_ = false;
  StreamStats stats_;
};

}  // namespace tickstream::detail
