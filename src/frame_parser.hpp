#pragma once

#include <simdjson.h>

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "tickstream/types.hpp"

namespace tickstream::detail {

enum class FrameKind : std::uint8_t {
  Tick,
  Bbo,
  Book,
  L3,
  OptionChain,
  OptionTrade,
  Flash,
  Welcome,
  Subscribed,
  Feed,
  Warning,
  Error,
  Pong,
  Ping,
  Unknown,
};

/// A parsed frame. Reused across frames by the stream client: strings and spans
/// point into the message buffer passed to FrameParser::parse_message and into
/// this frame's own backing storage, both valid until the next parse call.
struct ParsedFrame {
  FrameKind kind = FrameKind::Unknown;
  std::string_view raw;
  std::uint64_t ping_id = 0;
  bool has_ping_id = false;

  Tick tick;
  Bbo bbo;
  BookFrame book;
  L3Event l3;
  OptionChainSnapshot chain;
  OptionTrade option_trade;
  FlashEvent flash;
  Welcome welcome;
  Subscribed subscribed;
  FeedEvent feed;
  Warning warning;
  StreamError error;
  Pong pong;

  // Backing storage for spans (capacity is retained across frames).
  std::vector<Level> levels;
  std::vector<OptionChainRow> chain_rows;
  std::vector<std::string_view> views;

  std::string_view raw_json() const noexcept { return raw; }

  /// Selectively resets only the previously active payload struct.
  /// Callers MUST stage parsed data into locals and commit `kind` + payload
  /// together on success so a failed fast path cannot leave dirty fields.
  void clear() noexcept {
    switch (kind) {
      case FrameKind::Tick: tick = {}; break;
      case FrameKind::Bbo: bbo = {}; break;
      case FrameKind::Book: book = {}; break;
      case FrameKind::L3: l3 = {}; break;
      case FrameKind::OptionChain: chain = {}; break;
      case FrameKind::OptionTrade: option_trade = {}; break;
      case FrameKind::Flash: flash = {}; break;
      case FrameKind::Welcome: welcome = {}; break;
      case FrameKind::Subscribed: subscribed = {}; break;
      case FrameKind::Feed: feed = {}; break;
      case FrameKind::Warning: warning = {}; break;
      case FrameKind::Error: error = {}; break;
      case FrameKind::Pong: pong = {}; break;
      case FrameKind::Ping:
      case FrameKind::Unknown: break;
    }
    kind = FrameKind::Unknown;
    raw = {};
    ping_id = 0;
    has_ping_id = false;
    if (!levels.empty()) levels.clear();
    if (!chain_rows.empty()) chain_rows.clear();
    if (!views.empty()) views.clear();
  }
};

/// Parses WebSocket text messages (a JSON object, or a JSON array of objects)
/// into ParsedFrame values using fast direct scanners for compact tick/bbo/l3/book
/// frames and simdjson on-demand as the full-RFC-8259 fallback. No heap allocation
/// per frame once internal storage has reached its high-water mark.
class FrameParser {
 public:
  using Sink = std::function<void(ParsedFrame&)>;

  FrameParser();
  ~FrameParser();
  FrameParser(const FrameParser&) = delete;
  FrameParser& operator=(const FrameParser&) = delete;

  /// Non-allocating callback entry point. If `cb` returns `false`, iteration of
  /// a batch array stops immediately and this function still returns `true`
  /// (caller requested early stop, not a parse error).
  bool parse_message_cb(char* data, std::size_t len, std::size_t capacity,
                        bool (*cb)(void*, ParsedFrame&), void* ctx, std::string& error);

  /// Zero-overhead template wrapper accepting either `void(ParsedFrame&)` or
  /// `bool(ParsedFrame&)` callables.
  /// `data` must have at least simdjson::SIMDJSON_PADDING readable bytes past
  /// `data + len` (capacity >= len + SIMDJSON_PADDING).
  template <typename Fn>
  bool parse_message(char* data, std::size_t len, std::size_t capacity, Fn&& fn,
                     std::string& error) {
    using Decayed = std::remove_reference_t<Fn>;
    auto trampoline = [](void* ctx, ParsedFrame& frame) -> bool {
      auto& f = *static_cast<Decayed*>(ctx);
      if constexpr (std::is_same_v<std::invoke_result_t<Decayed&, ParsedFrame&>, bool>) {
        return f(frame);
      } else {
        f(frame);
        return true;
      }
    };
    return parse_message_cb(data, len, capacity, trampoline, static_cast<void*>(&fn), error);
  }

 private:
  simdjson::ondemand::parser parser_;
  ParsedFrame frame_;
};

}  // namespace tickstream::detail
