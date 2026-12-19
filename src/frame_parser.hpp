#pragma once

#include <simdjson.h>

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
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

  void clear() noexcept {
    kind = FrameKind::Unknown;
    raw = {};
    tick = {};
    bbo = {};
    book = {};
    l3 = {};
    chain = {};
    option_trade = {};
    flash = {};
    welcome = {};
    subscribed = {};
    feed = {};
    warning = {};
    error = {};
    pong = {};
    levels.clear();
    chain_rows.clear();
    views.clear();
  }
};

/// Parses WebSocket text messages (a JSON object, or a JSON array of objects)
/// into ParsedFrame values using simdjson on-demand: no heap allocation per frame
/// once the internal storage has reached its high-water mark.
class FrameParser {
 public:
  using Sink = std::function<void(const ParsedFrame&)>;

  FrameParser();
  ~FrameParser();
  FrameParser(const FrameParser&) = delete;
  FrameParser& operator=(const FrameParser&) = delete;

  /// `data` must have at least simdjson::SIMDJSON_PADDING readable bytes past
  /// `data + len` (capacity >= len + SIMDJSON_PADDING).
  /// For a top-level array the sink is called once per element, in order.
  /// Returns false and fills `error` on malformed JSON.
  bool parse_message(char* data, std::size_t len, std::size_t capacity,
                     const Sink& sink, std::string& error);

 private:
  simdjson::ondemand::parser parser_;
  ParsedFrame frame_;
};

}  // namespace tickstream::detail
