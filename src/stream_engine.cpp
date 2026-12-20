#include "stream_engine.hpp"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unordered_set>
#include <utility>

#include "util.hpp"

namespace tickstream::detail {
namespace {

void append_json_string(std::string& out, std::string_view s) {
  out.push_back('"');
  for (unsigned char c : s) {
    switch (c) {
      case '"': out += "\\\""; break;
      case '\\': out += "\\\\"; break;
      case '\b': out += "\\b"; break;
      case '\f': out += "\\f"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default:
        if (c < 0x20) {
          char buf[8];
          std::snprintf(buf, sizeof(buf), "\\u%04x", c);
          out += buf;
        } else {
          out.push_back(static_cast<char>(c));
        }
    }
  }
  out.push_back('"');
}

std::string resolve_api_key(const std::string& configured) {
  if (!configured.empty()) return configured;
  const char* env = std::getenv("TICKSTREAM_API_KEY");
  return env ? std::string(env) : std::string();
}

bool valid_channel(Channel c) noexcept { return !channel_wire_name(c).empty(); }

int channel_index(Channel c) noexcept { return static_cast<int>(c); }

std::chrono::milliseconds reconnect_cooldown(int close_code, std::string_view code) noexcept {
  // The attempt throttle needs a full minute of silence. A dead connection
  // can retain its slot until the server's 45-second heartbeat timeout.
  if (code == "reconnecting_too_fast" || code == "websocket_http_429") {
    return std::chrono::minutes(1);
  }
  if (close_code == 4029 || code == "too_many_connections") return std::chrono::seconds(45);
  return std::chrono::milliseconds::zero();
}

}  // namespace

StreamEngine::StreamEngine(StreamConfig config, EngineHooks hooks,
                           AtomicStreamStats* external_stats)
    : config_(std::move(config)),
      hooks_(std::move(hooks)),
      stats_ptr_(external_stats ? external_stats : &owned_stats_) {
  config_.api_key = resolve_api_key(config_.api_key);
  if (config_.reconnect_min_backoff.count() <= 0) {
    config_.reconnect_min_backoff = std::chrono::milliseconds(1000);
  }
  if (config_.reconnect_max_backoff < config_.reconnect_min_backoff) {
    config_.reconnect_max_backoff = config_.reconnect_min_backoff;
  }
  // Asio converts the millisecond delay to steady_clock ticks before arming.
  constexpr auto timer_limit = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::duration::max());
  config_.reconnect_max_backoff = std::min(config_.reconnect_max_backoff, timer_limit);
  config_.reconnect_min_backoff = std::min(config_.reconnect_min_backoff, timer_limit);
}

StreamEngine::~StreamEngine() = default;

std::chrono::steady_clock::time_point StreamEngine::current_time() const {
  return hooks_.now ? hooks_.now() : std::chrono::steady_clock::now();
}

void StreamEngine::start() {
  if (started_) return;
  started_ = true;
  stopped_ = false;
  state_ = State::Connecting;
  attempt_ = 1;
  failures_ = 0;
  if (hooks_.on_connection) {
    ConnectionEvent ev;
    ev.phase = ConnectionEvent::Phase::Connecting;
    ev.resumed = false;
    ev.attempt = attempt_;
    hooks_.on_connection(ev);
  }
  if (stopped_ || state_ != State::Connecting) return;
  if (hooks_.connect) hooks_.connect();
}

void StreamEngine::stop() {
  stopped_ = true;
  state_ = State::Disconnected;
}

SubscriptionId StreamEngine::subscribe(Channel channel,
                                       std::span<const std::string_view> symbols) {
  if (!valid_channel(channel)) return SubscriptionId();
  bool any = false;
  for (std::string_view s : symbols) {
    if (!s.empty()) {
      any = true;
      break;
    }
  }
  if (!any) return SubscriptionId();
  const std::uint64_t id = ++next_id_;
  add_subscription(SubscriptionId(id), channel, symbols);
  return SubscriptionId(id);
}

void StreamEngine::add_subscription(SubscriptionId id, Channel channel,
                                    std::span<const std::string_view> symbols) {
  if (!id.valid() || !valid_channel(channel)) return;
  Sub sub;
  sub.id = id.value();
  sub.channel = channel;
  sub.symbols.reserve(symbols.size());
  std::unordered_set<std::string> seen;
  seen.reserve(symbols.size());
  for (std::string_view s : symbols) {
    if (s.empty()) continue;
    std::string up = to_upper_ascii(s);
    if (seen.insert(up).second) {
      sub.symbols.push_back(std::move(up));
    }
  }
  if (sub.symbols.empty()) return;

  auto& counts = ref_counts_[channel_index(channel)];
  std::vector<std::string> newly_added;
  for (const auto& sym : sub.symbols) {
    auto& ref = counts[sym];
    if (ref == 0) newly_added.push_back(sym);
    ++ref;
  }
  subs_.push_back(std::move(sub));
  if (state_ == State::Connected && !newly_added.empty()) {
    send_channel_op("subscribe", channel, newly_added);
  }
}

void StreamEngine::unsubscribe(SubscriptionId id) {
  if (!id.valid()) return;
  for (auto it = subs_.begin(); it != subs_.end(); ++it) {
    if (it->id == id.value()) {
      const Channel ch = it->channel;
      auto& counts = ref_counts_[channel_index(ch)];
      std::vector<std::string> to_remove;
      for (const auto& sym : it->symbols) {
        auto cit = counts.find(sym);
        if (cit != counts.end()) {
          if (cit->second <= 1) {
            to_remove.push_back(sym);
            counts.erase(cit);
          } else {
            --cit->second;
          }
        }
      }
      subs_.erase(it);
      if (state_ == State::Connected && !to_remove.empty()) {
        send_channel_op("unsubscribe", ch, to_remove);
      }
      return;
    }
  }
}

void StreamEngine::send_channel_op(std::string_view op, Channel channel,
                                   const std::vector<std::string>& symbols) {
  std::string frame;
  frame.reserve(48 + symbols.size() * 8);
  frame += "{\"op\":\"";
  frame += op;
  frame += "\",\"channel\":\"";
  frame += channel_wire_name(channel);
  frame += "\",\"symbols\":[";
  for (std::size_t i = 0; i < symbols.size(); ++i) {
    if (i) frame.push_back(',');
    append_json_string(frame, symbols[i]);
  }
  frame += "]}";
  if (hooks_.send) hooks_.send(frame);
}

void StreamEngine::on_opened() {
  if (stopped_) return;
  state_ = State::Connected;
  reconnect_cooldown_ = std::chrono::milliseconds::zero();
  pending_ping_id_ = 0;
  last_rx_time_ = current_time();
  const bool resumed = attempt_ > 1;
  if (resumed) AtomicStreamStats::inc(stats_ptr_->reconnects);
  if (hooks_.on_connection) {
    ConnectionEvent ev;
    ev.phase = ConnectionEvent::Phase::Connected;
    ev.resumed = resumed;
    ev.attempt = attempt_;
    hooks_.on_connection(ev);
  }
  if (stopped_ || state_ != State::Connected) return;

  // Send one deduplicated subscribe frame per channel for all active symbols.
  for (int ch_idx = 0; ch_idx < 6; ++ch_idx) {
    if (stopped_ || state_ != State::Connected) return;
    const auto& counts = ref_counts_[ch_idx];
    if (counts.empty()) continue;
    std::vector<std::string> syms;
    syms.reserve(counts.size());
    for (const auto& [sym, cnt] : counts) {
      if (cnt > 0) syms.push_back(sym);
    }
    if (!syms.empty()) {
      std::sort(syms.begin(), syms.end());
      send_channel_op("subscribe", static_cast<Channel>(ch_idx), syms);
    }
  }
  if (stopped_ || state_ != State::Connected) return;
  if (config_.ping_interval.count() > 0 && hooks_.schedule_ping) {
    hooks_.schedule_ping(config_.ping_interval);
  }
  if (config_.liveness_timeout.count() > 0 && hooks_.schedule_liveness) {
    hooks_.schedule_liveness(config_.liveness_timeout);
  }
}

void StreamEngine::on_open_failed(std::string_view reason) { handle_disconnect(0, reason); }

void StreamEngine::on_closed(int close_code, std::string_view reason) {
  handle_disconnect(close_code, reason);
}

void StreamEngine::handle_disconnect(int close_code, std::string_view reason) {
  if (stopped_ || state_ == State::Disconnected) return;
  const auto cooldown = std::max(reconnect_cooldown_, reconnect_cooldown(close_code, reason));
  // An upgrade alone does not end a rejection streak: Tickstream can send
  // 4029 after opening. Ordinary disconnects from an open socket still
  // start a fresh backoff.
  if (state_ == State::Connected && cooldown.count() == 0) failures_ = 0;
  state_ = State::Disconnected;
  reason_buf_.assign(reason.data(), reason.size());
  if (hooks_.on_connection) {
    ConnectionEvent ev;
    ev.phase = ConnectionEvent::Phase::Disconnected;
    ev.resumed = false;
    ev.attempt = attempt_;
    ev.close_code = close_code;
    ev.reason = reason_buf_;
    hooks_.on_connection(ev);
  }
  if (stopped_ || state_ != State::Disconnected) return;
  if (!config_.auto_reconnect) {
    stopped_ = true;
    return;
  }
  schedule_reconnect(cooldown);
}

void StreamEngine::schedule_reconnect(std::chrono::milliseconds cooldown) {
  auto delay = std::max(config_.reconnect_min_backoff, cooldown);
  const auto max_delay = std::max(config_.reconnect_max_backoff, cooldown);
  const std::uint32_t shift = std::min<std::uint32_t>(failures_, 30);
  for (std::uint32_t i = 0; i < shift && delay < max_delay; ++i) {
    delay += std::min(delay, max_delay - delay);
  }
  if (config_.reconnect_jitter > 0.0 && delay.count() > 0) {
    // xorshift64* PRNG: jitter only, not security sensitive.
    rng_state_ ^= rng_state_ >> 12;
    rng_state_ ^= rng_state_ << 25;
    rng_state_ ^= rng_state_ >> 27;
    const std::uint64_t r = rng_state_ * 0x2545F4914F6CDD1DULL;
    const double unit = static_cast<double>(r >> 11) / 9007199254740992.0;  // [0,1)
    double jitter = std::min(1.0, std::max(0.0, config_.reconnect_jitter));
    double factor = 1.0 - jitter * (1.0 - unit);
    auto adjusted = std::chrono::milliseconds(
        static_cast<std::int64_t>(static_cast<double>(delay.count()) * factor));
    if (adjusted.count() < 1) adjusted = std::chrono::milliseconds(1);
    delay = adjusted;
  }
  ++failures_;
  ++attempt_;
  if (hooks_.schedule_connect) hooks_.schedule_connect(std::max(delay, cooldown));
}

void StreamEngine::on_activity() {
  if (stopped_ || config_.liveness_timeout.count() <= 0) return;
  last_rx_time_ = current_time();
}

void StreamEngine::on_liveness_due() {
  if (stopped_ || state_ != State::Connected) return;
  if (config_.liveness_timeout.count() <= 0) return;
  const auto elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds>(current_time() - last_rx_time_);
  if (elapsed < config_.liveness_timeout) {
    auto remaining = config_.liveness_timeout - elapsed;
    if (remaining.count() < 1) remaining = std::chrono::milliseconds(1);
    if (hooks_.schedule_liveness) hooks_.schedule_liveness(remaining);
    return;
  }
  AtomicStreamStats::inc(stats_ptr_->liveness_timeouts);
  if (hooks_.close_transport) hooks_.close_transport();
  handle_disconnect(0, "liveness_timeout");
}

void StreamEngine::on_connect_due() {
  if (stopped_) return;
  state_ = State::Connecting;
  if (hooks_.on_connection) {
    ConnectionEvent ev;
    ev.phase = ConnectionEvent::Phase::Connecting;
    ev.resumed = false;
    ev.attempt = attempt_;
    hooks_.on_connection(ev);
  }
  if (stopped_ || state_ != State::Connecting) return;
  if (hooks_.connect) hooks_.connect();
}

void StreamEngine::on_ping_due() {
  if (stopped_ || state_ != State::Connected) return;
  if (config_.ping_interval.count() <= 0) return;
  const std::uint64_t id = ++next_ping_id_;
  pending_ping_id_ = id;
  ping_sent_at_ = current_time();
  char buf[64];
  const int n = std::snprintf(buf, sizeof(buf), "{\"op\":\"ping\",\"id\":%llu}",
                              static_cast<unsigned long long>(id));
  if (n > 0 && hooks_.send) {
    hooks_.send(std::string_view(buf, static_cast<std::size_t>(n)));
  }
  if (stopped_ || state_ != State::Connected) return;
  if (hooks_.schedule_ping) hooks_.schedule_ping(config_.ping_interval);
}

void StreamEngine::on_text(std::string_view message) {
  if (stopped_) return;
  // Allocate scratch only for unpadded input. WebSocket reads use Beast storage.
  const std::size_t needed = message.size() + simdjson::SIMDJSON_PADDING;
  if (buffer_.size() < needed) buffer_.resize(needed);
  if (!message.empty()) std::memcpy(buffer_.data(), message.data(), message.size());
  std::memset(buffer_.data() + message.size(), 0, simdjson::SIMDJSON_PADDING);
  on_text_padded(buffer_.data(), message.size(), buffer_.size(), 0);
}

void StreamEngine::on_text_padded(char* data, std::size_t len, std::size_t capacity,
                                  std::int64_t recv_ts_ns) {
  if (state_ != State::Connected) return;
  if (config_.liveness_timeout.count() > 0) {
    last_rx_time_ = (recv_ts_ns > 0 && !hooks_.now)
                        ? std::chrono::steady_clock::time_point(std::chrono::nanoseconds(recv_ts_ns))
                        : current_time();
  }
  current_recv_ts_ns_ = recv_ts_ns;
  AtomicStreamStats::inc(stats_ptr_->bytes_received, len);
  const std::uint64_t prev_max = stats_ptr_->max_frame_bytes.load(std::memory_order_relaxed);
  if (len > prev_max) {
    stats_ptr_->max_frame_bytes.store(len, std::memory_order_relaxed);
  }

  parse_error_buf_.clear();
  auto sink = [this](ParsedFrame& frame) -> bool { return dispatch_frame(frame); };
  if (!parser_.parse_message(data, len, capacity, sink, parse_error_buf_)) {
    AtomicStreamStats::inc(stats_ptr_->parse_errors);
    std::string detail = parse_error_buf_;
    detail += ": ";
    const std::size_t snippet = std::min<std::size_t>(len, 300);
    detail.append(data, snippet);
    StreamError err;
    err.code = "parse_error";
    err.message = detail;
    err.raw = std::string_view(data, len);
    if (hooks_.on_error) hooks_.on_error(err);
  }
}

bool StreamEngine::dispatch_frame(ParsedFrame& frame) {
  AtomicStreamStats::inc(stats_ptr_->frames_received);
  switch (frame.kind) {
    case FrameKind::Tick:
      frame.tick.recv_ts_ns = current_recv_ts_ns_;
      AtomicStreamStats::inc(stats_ptr_->channel_frames[channel_index(Channel::Ticks)]);
      break;
    case FrameKind::Bbo:
      frame.bbo.recv_ts_ns = current_recv_ts_ns_;
      AtomicStreamStats::inc(stats_ptr_->channel_frames[channel_index(Channel::Book)]);
      break;
    case FrameKind::Book:
      frame.book.recv_ts_ns = current_recv_ts_ns_;
      AtomicStreamStats::inc(stats_ptr_->channel_frames[channel_index(Channel::Book)]);
      break;
    case FrameKind::L3:
      frame.l3.recv_ts_ns = current_recv_ts_ns_;
      AtomicStreamStats::inc(stats_ptr_->channel_frames[channel_index(Channel::L3)]);
      break;
    case FrameKind::OptionChain:
      frame.chain.recv_ts_ns = current_recv_ts_ns_;
      AtomicStreamStats::inc(stats_ptr_->channel_frames[channel_index(Channel::Options)]);
      break;
    case FrameKind::OptionTrade:
      frame.option_trade.recv_ts_ns = current_recv_ts_ns_;
      AtomicStreamStats::inc(stats_ptr_->channel_frames[channel_index(Channel::OptionTrades)]);
      break;
    case FrameKind::Flash:
      frame.flash.recv_ts_ns = current_recv_ts_ns_;
      AtomicStreamStats::inc(stats_ptr_->channel_frames[channel_index(Channel::Flash)]);
      break;
    default:
      break;
  }
  switch (frame.kind) {
    case FrameKind::Ping:
      if (config_.auto_pong && hooks_.send) {
        if (frame.has_ping_id) {
          char buf[64];
          const int n = std::snprintf(buf, sizeof(buf), "{\"op\":\"pong\",\"id\":%llu}",
                                      static_cast<unsigned long long>(frame.ping_id));
          if (n > 0) hooks_.send(std::string_view(buf, static_cast<std::size_t>(n)));
        } else {
          hooks_.send("{\"op\":\"pong\"}");
        }
      }
      // Sending the pong can synchronously disconnect a full write queue.
      return state_ == State::Connected;
    case FrameKind::Pong:
      if (pending_ping_id_ != 0 && frame.pong.id == pending_ping_id_) {
        const auto rtt =
            std::chrono::duration_cast<std::chrono::nanoseconds>(current_time() - ping_sent_at_)
                .count();
        frame.pong.rtt_ns = rtt;
        stats_ptr_->last_rtt_ns.store(rtt, std::memory_order_relaxed);
        pending_ping_id_ = 0;
      }
      break;
    case FrameKind::Warning:
      if (frame.warning.code.size() >= 7 &&
          frame.warning.code.substr(frame.warning.code.size() - 7) == "_lagged") {
        AtomicStreamStats::inc(stats_ptr_->lag_warnings);
      }
      break;
    case FrameKind::Error:
      // Some servers send the stable code before a close with no reason.
      reconnect_cooldown_ = std::max(reconnect_cooldown_, reconnect_cooldown(0, frame.error.code));
      break;
    case FrameKind::Unknown:
      AtomicStreamStats::inc(stats_ptr_->unknown_frames);
      break;
    default:
      break;
  }
  if (hooks_.on_frame) hooks_.on_frame(frame);
  return state_ == State::Connected;
}

void StreamEngine::note_handler_exception() {
  AtomicStreamStats::inc(stats_ptr_->handler_exceptions);
}

void StreamEngine::note_write_queue_overflow() {
  AtomicStreamStats::inc(stats_ptr_->write_queue_overflows);
}

std::string StreamEngine::build_target() const {
  std::string target = config_.path;
  const char sep = (target.find('?') == std::string::npos) ? '?' : '&';
  target.push_back(sep);
  target += "key=";
  url_encode_to(target, config_.api_key);
  return target;
}

std::string StreamEngine::build_url() const {
  std::string url;
  url.reserve(96);
  url += config_.tls ? "wss://" : "ws://";
  url += config_.host;
  if ((config_.tls && config_.port != 443) || (!config_.tls && config_.port != 80)) {
    url += ':';
    url += std::to_string(config_.port);
  }
  url += build_target();
  return url;
}

}  // namespace tickstream::detail
