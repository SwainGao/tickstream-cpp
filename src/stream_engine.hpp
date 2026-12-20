#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "frame_parser.hpp"
#include "tickstream/stream_client.hpp"

namespace tickstream::detail {

/// Single-writer lock-free stats container. The I/O thread updates counters via
/// plain relaxed load+add+store (no LOCK XADD overhead on x86-64); any thread
/// may read a relaxed snapshot concurrently without mutex contention.
struct AtomicStreamStats {
  std::atomic<std::uint64_t> frames_received{0};
  std::atomic<std::uint64_t> bytes_received{0};
  std::atomic<std::uint64_t> parse_errors{0};
  std::atomic<std::uint64_t> handler_exceptions{0};
  std::atomic<std::uint64_t> reconnects{0};
  std::atomic<std::uint64_t> lag_warnings{0};
  std::atomic<std::uint64_t> unknown_frames{0};
  std::atomic<std::uint64_t> write_queue_overflows{0};
  std::atomic<std::uint64_t> liveness_timeouts{0};
  std::atomic<std::int64_t> last_rtt_ns{0};
  std::atomic<std::uint64_t> max_frame_bytes{0};
  std::atomic<std::uint64_t> channel_frames[6] = {};

  static void inc(std::atomic<std::uint64_t>& a, std::uint64_t n = 1) noexcept {
    a.store(a.load(std::memory_order_relaxed) + n, std::memory_order_relaxed);
  }

  void reset() noexcept {
    frames_received.store(0, std::memory_order_relaxed);
    bytes_received.store(0, std::memory_order_relaxed);
    parse_errors.store(0, std::memory_order_relaxed);
    handler_exceptions.store(0, std::memory_order_relaxed);
    reconnects.store(0, std::memory_order_relaxed);
    lag_warnings.store(0, std::memory_order_relaxed);
    unknown_frames.store(0, std::memory_order_relaxed);
    write_queue_overflows.store(0, std::memory_order_relaxed);
    liveness_timeouts.store(0, std::memory_order_relaxed);
    last_rtt_ns.store(0, std::memory_order_relaxed);
    max_frame_bytes.store(0, std::memory_order_relaxed);
    for (auto& cf : channel_frames) cf.store(0, std::memory_order_relaxed);
  }

  StreamStats snapshot() const noexcept {
    StreamStats s;
    s.frames_received = frames_received.load(std::memory_order_relaxed);
    s.bytes_received = bytes_received.load(std::memory_order_relaxed);
    s.parse_errors = parse_errors.load(std::memory_order_relaxed);
    s.handler_exceptions = handler_exceptions.load(std::memory_order_relaxed);
    s.reconnects = reconnects.load(std::memory_order_relaxed);
    s.lag_warnings = lag_warnings.load(std::memory_order_relaxed);
    s.unknown_frames = unknown_frames.load(std::memory_order_relaxed);
    s.write_queue_overflows = write_queue_overflows.load(std::memory_order_relaxed);
    s.liveness_timeouts = liveness_timeouts.load(std::memory_order_relaxed);
    s.last_rtt_ns = last_rtt_ns.load(std::memory_order_relaxed);
    s.max_frame_bytes = max_frame_bytes.load(std::memory_order_relaxed);
    for (int i = 0; i < 6; ++i) {
      s.channel_frames[i] = channel_frames[i].load(std::memory_order_relaxed);
    }
    return s;
  }
};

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
  StreamEngine(StreamConfig config, EngineHooks hooks,
               AtomicStreamStats* external_stats = nullptr);
  ~StreamEngine();
  StreamEngine(const StreamEngine&) = delete;
  StreamEngine& operator=(const StreamEngine&) = delete;

  void start();
  void stop();
  void set_rng_seed(std::uint64_t seed) noexcept { rng_state_ = seed ? seed : 0x9e3779b97f4a7c15ULL; }

  SubscriptionId subscribe(Channel channel, std::span<const std::string_view> symbols);
  void add_subscription(SubscriptionId id, Channel channel,
                        std::span<const std::string_view> symbols);
  void unsubscribe(SubscriptionId id);

  void on_opened();
  void on_open_failed(std::string_view reason);
  void on_closed(int close_code, std::string_view reason);
  void on_activity();
  void on_text(std::string_view message);
  void on_text_padded(char* data, std::size_t len, std::size_t capacity,
                      std::int64_t recv_ts_ns = 0);

  void on_ping_due();
  void on_connect_due();
  void on_liveness_due();

  void note_handler_exception();
  void note_write_queue_overflow();
  StreamStats stats() const noexcept { return stats_ptr_->snapshot(); }
  const StreamConfig& config() const noexcept { return config_; }
  std::string build_target() const;
  std::string build_url() const;

 private:
  enum class State : std::uint8_t { Disconnected, Connecting, Connected };

  struct Sub {
    std::uint64_t id = 0;
    Channel channel = Channel::Ticks;
    std::vector<std::string> symbols;
  };

  void send_channel_op(std::string_view op, Channel channel,
                       const std::vector<std::string>& symbols);
  void schedule_reconnect(std::chrono::milliseconds cooldown);
  void handle_disconnect(int close_code, std::string_view reason);
  bool dispatch_frame(ParsedFrame& frame);
  std::chrono::steady_clock::time_point current_time() const;

  StreamConfig config_;
  EngineHooks hooks_;
  FrameParser parser_;
  std::vector<char> buffer_;
  std::string parse_error_buf_;
  std::vector<Sub> subs_;
  // Per-channel reference counts for active subscribed symbols.
  std::unordered_map<std::string, std::size_t> ref_counts_[6];
  std::uint64_t next_id_ = 0;
  std::uint64_t next_ping_id_ = 0;
  std::uint64_t pending_ping_id_ = 0;
  std::chrono::steady_clock::time_point ping_sent_at_{};
  std::chrono::steady_clock::time_point last_rx_time_{};
  std::int64_t current_recv_ts_ns_ = 0;
  std::uint32_t attempt_ = 0;
  std::uint32_t failures_ = 0;
  std::chrono::milliseconds reconnect_cooldown_{0};
  std::uint64_t rng_state_ = 0x9e3779b97f4a7c15ULL;
  std::string reason_buf_;
  State state_ = State::Disconnected;
  bool started_ = false;
  bool stopped_ = false;
  AtomicStreamStats owned_stats_;
  AtomicStreamStats* stats_ptr_ = &owned_stats_;
};

}  // namespace tickstream::detail
