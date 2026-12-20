#include "stream_engine.hpp"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <cstring>
#include <utility>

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

std::string upper_ascii(std::string_view s) {
  std::string out(s);
  for (char& c : out) {
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  return out;
}

std::string url_encode(std::string_view s) {
  static const char* kHex = "0123456789ABCDEF";
  std::string out;
  out.reserve(s.size());
  for (unsigned char c : s) {
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
      out.push_back(static_cast<char>(c));
    } else {
      out.push_back('%');
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 0x0f]);
    }
  }
  return out;
}

std::string resolve_api_key(const std::string& configured) {
  if (!configured.empty()) return configured;
  const char* env = std::getenv("TICKSTREAM_API_KEY");
  return env ? std::string(env) : std::string();
}

}  // namespace

StreamEngine::StreamEngine(StreamConfig config, EngineHooks hooks)
    : config_(std::move(config)), hooks_(std::move(hooks)) {
  config_.api_key = resolve_api_key(config_.api_key);
  if (config_.reconnect_min_backoff.count() <= 0) {
    config_.reconnect_min_backoff = std::chrono::milliseconds(1000);
  }
  if (config_.reconnect_max_backoff < config_.reconnect_min_backoff) {
    config_.reconnect_max_backoff = config_.reconnect_min_backoff;
  }
  buffer_.reserve(1 << 16);
}

StreamEngine::~StreamEngine() = default;

void StreamEngine::start() {
  if (started_) return;
  started_ = true;
  stopped_ = false;
  attempt_ = 1;
  failures_ = 0;
  if (hooks_.on_connection) {
    hooks_.on_connection(ConnectionEvent{ConnectionEvent::Phase::Connecting, false, attempt_});
  }
  if (hooks_.connect) hooks_.connect();
}

void StreamEngine::stop() {
  stopped_ = true;
  connected_ = false;
}

SubscriptionId StreamEngine::subscribe(Channel channel, std::span<const std::string_view> symbols) {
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
  if (!id.valid()) return;
  Sub sub;
  sub.id = id.value();
  sub.channel = channel;
  sub.symbols.reserve(symbols.size());
  for (std::string_view s : symbols) {
    if (s.empty()) continue;
    sub.symbols.push_back(upper_ascii(s));
  }
  if (sub.symbols.empty()) return;
  subs_.push_back(sub);
  if (connected_) send_subscribe(subs_.back());
}

void StreamEngine::unsubscribe(SubscriptionId id) {
  if (!id.valid()) return;
  for (auto it = subs_.begin(); it != subs_.end(); ++it) {
    if (it->id == id.value()) {
      if (connected_) send_unsubscribe(*it);
      subs_.erase(it);
      return;
    }
  }
}

void StreamEngine::send_subscribe(const Sub& sub) {
  std::string frame = "{\"op\":\"subscribe\",\"channel\":\"";
  frame += channel_wire_name(sub.channel);
  frame += "\",\"symbols\":[";
  for (std::size_t i = 0; i < sub.symbols.size(); ++i) {
    if (i) frame.push_back(',');
    append_json_string(frame, sub.symbols[i]);
  }
  frame += "]}";
  if (hooks_.send) hooks_.send(frame);
}

void StreamEngine::send_unsubscribe(const Sub& sub) {
  std::string frame = "{\"op\":\"unsubscribe\",\"channel\":\"";
  frame += channel_wire_name(sub.channel);
  frame += "\",\"symbols\":[";
  for (std::size_t i = 0; i < sub.symbols.size(); ++i) {
    if (i) frame.push_back(',');
    append_json_string(frame, sub.symbols[i]);
  }
  frame += "]}";
  if (hooks_.send) hooks_.send(frame);
}

void StreamEngine::on_opened() {
  if (stopped_) return;
  connected_ = true;
  failures_ = 0;
  const bool resumed = attempt_ > 1;
  if (resumed) ++stats_.reconnects;
  if (hooks_.on_connection) {
    hooks_.on_connection(ConnectionEvent{ConnectionEvent::Phase::Connected, resumed, attempt_});
  }
  for (const Sub& sub : subs_) send_subscribe(sub);
  if (hooks_.schedule_ping) hooks_.schedule_ping(config_.ping_interval);
}

void StreamEngine::on_open_failed() {
  if (stopped_) return;
  connected_ = false;
  if (hooks_.on_connection) {
    hooks_.on_connection(ConnectionEvent{ConnectionEvent::Phase::Disconnected, false, attempt_});
  }
  if (!config_.auto_reconnect) {
    stopped_ = true;
    return;
  }
  schedule_reconnect();
}

void StreamEngine::on_closed() { on_open_failed(); }

void StreamEngine::schedule_reconnect() {
  auto delay = config_.reconnect_min_backoff;
  const std::uint32_t shift = std::min<std::uint32_t>(failures_, 30);
  for (std::uint32_t i = 0; i < shift && delay < config_.reconnect_max_backoff; ++i) {
    delay *= 2;
  }
  if (delay > config_.reconnect_max_backoff) delay = config_.reconnect_max_backoff;
  ++failures_;
  ++attempt_;
  if (hooks_.schedule_connect) hooks_.schedule_connect(delay);
}

void StreamEngine::on_connect_due() {
  if (stopped_) return;
  if (hooks_.on_connection) {
    hooks_.on_connection(ConnectionEvent{ConnectionEvent::Phase::Connecting, false, attempt_});
  }
  if (hooks_.connect) hooks_.connect();
}

void StreamEngine::on_ping_due() {
  if (stopped_ || !connected_) return;
  const std::uint64_t id = ++next_ping_id_;
  pending_ping_id_ = id;
  ping_sent_at_ = hooks_.now ? hooks_.now() : std::chrono::steady_clock::time_point{};
  char buf[64];
  const int n = std::snprintf(buf, sizeof(buf), "{\"op\":\"ping\",\"id\":%llu}",
                              static_cast<unsigned long long>(id));
  if (n > 0 && hooks_.send) {
    hooks_.send(std::string_view(buf, static_cast<std::size_t>(n)));
  }
  if (hooks_.schedule_ping) hooks_.schedule_ping(config_.ping_interval);
}

void StreamEngine::on_text(std::string_view message) {
  if (stopped_) return;
  stats_.bytes_received += message.size();
  const std::size_t needed = message.size() + simdjson::SIMDJSON_PADDING;
  if (buffer_.size() < needed) buffer_.resize(needed);
  if (!message.empty()) std::memcpy(buffer_.data(), message.data(), message.size());
  std::memset(buffer_.data() + message.size(), 0, simdjson::SIMDJSON_PADDING);

  std::string error;
  FrameParser::Sink sink = [this](ParsedFrame& frame) { dispatch_frame(frame); };
  if (!parser_.parse_message(buffer_.data(), message.size(), buffer_.size(), sink, error)) {
    ++stats_.parse_errors;
    std::string detail = error;
    detail += ": ";
    const std::size_t snippet = std::min<std::size_t>(message.size(), 300);
    detail.append(message.data(), snippet);
    StreamError err;
    err.code = "parse_error";
    err.message = std::move(detail);
    if (hooks_.on_error) hooks_.on_error(err);
  }
}

void StreamEngine::dispatch_frame(ParsedFrame& frame) {
  ++stats_.frames_received;
  switch (frame.kind) {
    case FrameKind::Ping:
      if (config_.auto_pong && hooks_.send) hooks_.send("{\"op\":\"pong\"}");
      return;
    case FrameKind::Pong:
      if (pending_ping_id_ != 0 && frame.pong.id == pending_ping_id_) {
        const auto now = hooks_.now ? hooks_.now() : std::chrono::steady_clock::time_point{};
        frame.pong.rtt_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(now - ping_sent_at_).count();
        pending_ping_id_ = 0;
      }
      break;
    case FrameKind::Warning:
      if (frame.warning.code.size() >= 7 &&
          frame.warning.code.substr(frame.warning.code.size() - 7) == "_lagged") {
        ++stats_.lag_warnings;
      }
      break;
    default:
      break;
  }
  if (hooks_.on_frame) hooks_.on_frame(frame);
}

void StreamEngine::note_handler_exception() { ++stats_.handler_exceptions; }

std::string StreamEngine::build_url() const {
  std::string url;
  url.reserve(96);
  url += config_.tls ? "wss://" : "ws://";
  url += config_.host;
  if ((config_.tls && config_.port != 443) || (!config_.tls && config_.port != 80)) {
    url += ':';
    url += std::to_string(config_.port);
  }
  url += config_.path;
  url += "?key=";
  url += url_encode(config_.api_key);
  return url;
}

}  // namespace tickstream::detail
