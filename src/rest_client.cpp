#include "tickstream/rest_client.hpp"

#include <simdjson.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "tickstream/version.hpp"
#include "util.hpp"

namespace tickstream {

struct RestConnectionPool::Impl {
  struct Binding {
    std::string api_key;
    std::string base_url;
    detail::CurlTransportOptions options;
    std::shared_ptr<detail::CurlHttpTransport> transport;
  };

  std::shared_ptr<detail::CurlHttpTransport> transport_for(
      const RestConfig& config, const detail::CurlTransportOptions& opts) {
    {
      std::lock_guard lock(mu);
      if (!binding) {
        binding.emplace(Binding{config.api_key, config.base_url, opts,
                                detail::make_rest_curl_transport(opts)});
        return binding->transport;
      }
      if (binding->api_key == config.api_key && binding->base_url == config.base_url &&
          binding->options == opts) {
        return binding->transport;
      }
    }
    return detail::make_rest_curl_transport(opts);
  }

  std::mutex mu;
  std::optional<Binding> binding;
};

RestConnectionPool::RestConnectionPool() : impl_(std::make_unique<Impl>()) {}
RestConnectionPool::~RestConnectionPool() = default;

const char* option_request_wire_name(OptionRequest type) noexcept {
  switch (type) {
    case OptionRequest::Greeks: return "greeks";
    case OptionRequest::Eod: return "eod";
    case OptionRequest::Ohlc: return "ohlc";
    case OptionRequest::Oi: return "oi";
    case OptionRequest::Quote: return "quote";
    case OptionRequest::Trade: return "trade";
    case OptionRequest::TradeQuote: return "trade_quote";
    case OptionRequest::GreeksHistory: return "greeks_history";
    case OptionRequest::TradeGreeks: return "trade_greeks";
    case OptionRequest::AtTime: return "at_time";
    case OptionRequest::Root: return "root";
    case OptionRequest::GreeksFirstOrder: return "greeks_first_order";
    case OptionRequest::GreeksSecondOrder: return "greeks_second_order";
    case OptionRequest::GreeksThirdOrder: return "greeks_third_order";
  }
  return "";
}

bool Row::has(std::string_view name) const noexcept {
  for (const auto& f : fields) {
    if (f.name == name) return true;
  }
  return false;
}

std::optional<double> Row::number(std::string_view name) const noexcept {
  for (const auto& f : fields) {
    if (f.name == name) {
      if (f.kind == RowField::Kind::Number) return f.number;
      if (f.kind == RowField::Kind::Integer) return static_cast<double>(f.integer);
      if (f.kind == RowField::Kind::Boolean) return f.boolean ? 1.0 : 0.0;
      return std::nullopt;
    }
  }
  return std::nullopt;
}

std::optional<std::int64_t> Row::integer(std::string_view name) const noexcept {
  for (const auto& f : fields) {
    if (f.name == name) {
      if (f.kind == RowField::Kind::Integer) return f.integer;
      if (f.kind == RowField::Kind::Number && std::isfinite(f.number) &&
          std::trunc(f.number) == f.number && f.number >= -9223372036854775808.0 &&
          f.number < 9223372036854775808.0) {
        return static_cast<std::int64_t>(f.number);
      }
      if (f.kind == RowField::Kind::Boolean) return f.boolean ? 1 : 0;
      return std::nullopt;
    }
  }
  return std::nullopt;
}

std::optional<std::string_view> Row::string(std::string_view name) const noexcept {
  for (const auto& f : fields) {
    if (f.name == name) {
      if (f.kind == RowField::Kind::String) return std::string_view(f.text);
      return std::nullopt;
    }
  }
  return std::nullopt;
}

bool Row::boolean(std::string_view name, bool default_value) const noexcept {
  for (const auto& f : fields) {
    if (f.name == name) {
      if (f.kind == RowField::Kind::Boolean) return f.boolean;
      if (f.kind == RowField::Kind::Integer) return f.integer != 0;
      if (f.kind == RowField::Kind::Number) return f.number != 0.0;
      return default_value;
    }
  }
  return default_value;
}

namespace detail {
namespace {

using simdjson::dom::element;
using simdjson::dom::parser;

struct QueryBuilder {
  std::string out;

  void add(std::string_view key, std::string_view value) {
    if (value.empty()) return;
    if (!out.empty()) out.push_back('&');
    url_encode_to(out, key);
    out.push_back('=');
    url_encode_to(out, value);
  }
  void add_int(std::string_view key, std::int64_t value) { add(key, std::to_string(value)); }
  void add_opt(std::string_view key, const std::optional<std::string>& v) {
    if (v) add(key, *v);
  }
  void add_opt(std::string_view key, const std::optional<std::int64_t>& v) {
    if (v) add_int(key, *v);
  }
};

template <typename Int>
std::optional<Int> parse_strict_unsigned(std::string_view sv) noexcept {
  if (sv.empty() || sv.front() < '0' || sv.front() > '9') return std::nullopt;
  Int val = 0;
  const char* begin = sv.data();
  const char* end = begin + sv.size();
  auto res = std::from_chars(begin, end, val);
  if (res.ec != std::errc() || res.ptr != end) return std::nullopt;
  return val;
}

std::chrono::milliseconds retry_backoff(std::chrono::milliseconds base, std::uint32_t attempt) {
  using Milliseconds = std::chrono::milliseconds;
  const auto multiplier = 1 << std::min(attempt, 10u);
  if (base.count() <= 0) return Milliseconds::zero();
  if (base.count() > Milliseconds::max().count() / multiplier) return Milliseconds::max();
  return base * multiplier;
}

std::chrono::milliseconds retry_after_delay(std::chrono::seconds delay,
                                            std::chrono::seconds cap) {
  using Milliseconds = std::chrono::milliseconds;
  const auto capped = std::min(delay, cap);
  if (capped.count() <= 0) return Milliseconds::zero();
  if (capped > std::chrono::duration_cast<std::chrono::seconds>(Milliseconds::max())) {
    return Milliseconds::max();
  }
  return std::chrono::duration_cast<Milliseconds>(capped);
}

Error config_error(std::string msg) {
  return Error{ErrorCategory::Config, 0, "config_error", std::move(msg), "", std::nullopt, {}};
}

Error parse_failure(const std::string& why) {
  return Error{ErrorCategory::Parse, 0, "parse_error", why, "", std::nullopt, {}};
}

// ------------------------------- DOM helpers -------------------------------

bool lookup(const element& obj, std::string_view key, element& out) {
  if (!obj.is_object()) return false;
  auto res = obj[key];
  if (res.error()) return false;
  out = res.value();
  return true;
}

std::optional<std::string> dom_string(const element& e) {
  if (!e.is_string()) return std::nullopt;
  std::string_view sv;
  if (e.get_string().get(sv) != simdjson::SUCCESS) return std::nullopt;
  return std::string(sv);
}

std::optional<double> dom_double(const element& e) {
  double d;
  if (e.get_double().get(d) == simdjson::SUCCESS) return d;
  return std::nullopt;
}

std::optional<std::int64_t> dom_int(const element& e) {
  std::int64_t i;
  if (e.get_int64().get(i) == simdjson::SUCCESS) return i;
  if (e.type() == simdjson::dom::element_type::DOUBLE) {
    double d;
    if (e.get_double().get(d) == simdjson::SUCCESS && std::trunc(d) == d &&
        d >= -9223372036854775808.0 && d < 9223372036854775808.0) {
      return static_cast<std::int64_t>(d);
    }
  }
  return std::nullopt;
}

std::optional<bool> dom_bool(const element& e) {
  if (!e.is_bool()) return std::nullopt;
  bool b = false;
  if (e.get_bool().get(b) != simdjson::SUCCESS) return std::nullopt;
  return b;
}

std::optional<std::string> get_string_field(const element& obj, std::string_view key) {
  element sub;
  if (!lookup(obj, key, sub)) return std::nullopt;
  return dom_string(sub);
}
std::optional<double> get_double_field(const element& obj, std::string_view key) {
  element sub;
  if (!lookup(obj, key, sub)) return std::nullopt;
  return dom_double(sub);
}
std::optional<std::int64_t> get_int_field(const element& obj, std::string_view key) {
  element sub;
  if (!lookup(obj, key, sub)) return std::nullopt;
  return dom_int(sub);
}
std::optional<std::int32_t> get_int32_field(const element& obj, std::string_view key) {
  if (auto v = get_int_field(obj, key); v && std::in_range<std::int32_t>(*v)) {
    return static_cast<std::int32_t>(*v);
  }
  return std::nullopt;
}
std::optional<bool> get_bool_field(const element& obj, std::string_view key) {
  element sub;
  if (!lookup(obj, key, sub)) return std::nullopt;
  return dom_bool(sub);
}

std::optional<std::uint64_t> get_nonneg_u64_field(const element& obj, std::string_view key) {
  element sub;
  if (!lookup(obj, key, sub)) return std::nullopt;
  std::uint64_t u;
  if (sub.get_uint64().get(u) == simdjson::SUCCESS) return u;
  if (sub.type() == simdjson::dom::element_type::DOUBLE) {
    double d;
    if (sub.get_double().get(d) == simdjson::SUCCESS && std::trunc(d) == d &&
        d >= 0.0 && d < 18446744073709551616.0) {
      return static_cast<std::uint64_t>(d);
    }
  }
  return std::nullopt;
}

template <typename Fn>
void for_each_array(const element& e, Fn&& fn) {
  if (!e.is_array()) return;
  for (element el : e.get_array()) fn(el);
}

template <typename T, typename Fn>
void parse_rows(const element& e, std::vector<T>& rows, Fn&& parse) {
  simdjson::dom::array arr;
  if (e.get_array().get(arr) != simdjson::SUCCESS) return;
  rows.reserve(arr.size());
  for (element row : arr) parse(row, rows.emplace_back());
}

template <typename T, typename Fn>
void parse_array_field(const element& obj, std::string_view key, std::vector<T>& rows, Fn&& parse) {
  element array;
  if (lookup(obj, key, array)) parse_rows(array, rows, std::forward<Fn>(parse));
}

BookSide parse_book_side(std::string_view s) noexcept {
  if (s == "bid") return BookSide::Bid;
  if (s == "ask") return BookSide::Ask;
  return BookSide::Unknown;
}

L3Action parse_l3_action(std::string_view s) noexcept {
  if (s == "new") return L3Action::New;
  if (s == "change") return L3Action::Change;
  if (s == "delete") return L3Action::Delete;
  return L3Action::Unknown;
}

// ------------------------------- parse helpers -----------------------------

void parse_quote(const element& root, Quote& out) {
  if (auto v = get_string_field(root, "symbol")) out.symbol = *v;
  if (auto v = get_double_field(root, "price")) out.price = *v;
  if (auto v = get_double_field(root, "bid")) out.bid = *v;
  if (auto v = get_double_field(root, "ask")) out.ask = *v;
  if (auto v = get_int_field(root, "ts")) out.ts = *v;
  if (auto v = get_int_field(root, "price_ts")) out.price_ts = *v;
  if (auto v = get_int_field(root, "quote_ts")) out.quote_ts = *v;
  if (auto v = get_bool_field(root, "delayed")) {
    out.delayed = *v;
    out.has_delayed = true;
  }
  if (auto v = get_int_field(root, "delay_secs")) {
    out.delay_secs = *v;
    out.has_delay_secs = true;
  }
}

bool matches_symbol(std::string_view actual, std::string_view requested) {
  return !actual.empty() && std::equal(actual.begin(), actual.end(), requested.begin(), requested.end(),
      [](unsigned char a, unsigned char b) { return ascii_to_upper(a) == ascii_to_upper(b); });
}

std::string_view parse_strict_quote(const element& root, std::string_view requested, Quote& out) {
  enum : unsigned {
    symbol_field = 1u << 0, price = 1u << 1, bid = 1u << 2, ask = 1u << 3,
    ts = 1u << 4, price_ts = 1u << 5, quote_ts = 1u << 6,
    delayed = 1u << 7, delay_secs = 1u << 8,
  };
  constexpr unsigned required = symbol_field | price | bid | ask | ts | price_ts | quote_ts;
  unsigned seen = 0;
  std::string_view symbol;

  // Visit every key so a later duplicate cannot hide behind a valid first value.
  for (const auto& [key, value] : root.get_object()) {
    const auto read = [&](unsigned bit, auto& dest) {
      if ((seen & bit) || value.get(dest) != simdjson::SUCCESS) return false;
      seen |= bit;
      return true;
    };
    if (key == "symbol") {
      if (!read(symbol_field, symbol) || !matches_symbol(symbol, requested)) return key;
    } else if (key == "price") {
      if (!read(price, out.price)) return key;
    } else if (key == "bid") {
      if (!read(bid, out.bid)) return key;
    } else if (key == "ask") {
      if (!read(ask, out.ask)) return key;
    } else if (key == "ts") {
      if (!read(ts, out.ts)) return key;
    } else if (key == "price_ts") {
      if (!read(price_ts, out.price_ts)) return key;
    } else if (key == "quote_ts") {
      if (!read(quote_ts, out.quote_ts)) return key;
    } else if (key == "delayed") {
      if (!read(delayed, out.delayed)) return key;
    } else if (key == "delay_secs") {
      if (!read(delay_secs, out.delay_secs)) return key;
    }
  }
  if ((seen & required) != required) {
    if (!(seen & symbol_field)) return "symbol";
    if (!(seen & price)) return "price";
    if (!(seen & bid)) return "bid";
    if (!(seen & ask)) return "ask";
    if (!(seen & ts)) return "ts";
    if (!(seen & price_ts)) return "price_ts";
    return "quote_ts";
  }
  out.symbol = symbol;
  out.has_delayed = (seen & delayed) != 0;
  out.has_delay_secs = (seen & delay_secs) != 0;
  return {};
}

void parse_recent_tick(const element& row, RecentTick& out) {
  if (auto v = get_int_field(row, "ts")) out.ts_us = *v;
  if (auto v = get_double_field(row, "price")) out.price = *v;
  if (auto v = get_int_field(row, "size")) out.size = *v;
  if (auto v = get_string_field(row, "side")) out.side = *v;
}

const char* parse_strict_tick(const element& row, RecentTick& out) {
  simdjson::dom::object obj;
  if (row.get_object().get(obj) != simdjson::SUCCESS) return "expected object";

  // Walk the row once, independent of key order. Copy the side only after validation.
  enum : unsigned { ts = 1u, price = 2u, size = 4u, side = 8u };
  unsigned seen = 0;
  std::string_view side_text;
  for (const auto& [key, value] : obj) {
    if (key == "ts") {
      if ((seen & ts) || value.get(out.ts_us) != simdjson::SUCCESS) return "invalid ts";
      seen |= ts;
    } else if (key == "price") {
      if ((seen & price) || value.get(out.price) != simdjson::SUCCESS) return "invalid price";
      seen |= price;
    } else if (key == "size") {
      if ((seen & size) || value.get(out.size) != simdjson::SUCCESS) return "invalid size";
      seen |= size;
    } else if (key == "side") {
      if ((seen & side) || value.get(side_text) != simdjson::SUCCESS || side_text.empty()) {
        return "invalid side";
      }
      seen |= side;
    }
  }
  if (seen != (ts | price | size | side)) {
    if (!(seen & ts)) return "missing ts";
    if (!(seen & price)) return "missing price";
    if (!(seen & size)) return "missing size";
    return "missing side";
  }
  out.side = side_text;
  return nullptr;
}

template <typename Page>
void parse_permissive_tick_rows(const element& root, Page& out) {
  if (auto v = get_nonneg_u64_field(root, "count")) out.count = *v;
  if (auto v = get_bool_field(root, "truncated")) out.truncated = *v;
  parse_array_field(root, "ticks", out.rows, parse_recent_tick);
}

struct TickWindow {
  std::int64_t start;
  std::int64_t end;
  bool operator==(const TickWindow&) const = default;
};

std::optional<TickWindow> parse_strict_tick_window(const element& value) {
  simdjson::dom::object obj;
  if (value.get(obj) != simdjson::SUCCESS) return std::nullopt;
  std::optional<std::int64_t> start, end;
  for (const auto& [key, bound] : obj) {
    auto* slot = key == "start" ? &start : key == "end" ? &end : nullptr;
    if (!slot) continue;
    std::int64_t time;
    if (*slot || bound.get(time) != simdjson::SUCCESS) return std::nullopt;
    *slot = time;
  }
  if (!start || !end || *start > *end) return std::nullopt;
  return TickWindow{*start, *end};
}

struct StrictTickMetadata {
  std::string_view symbol;
  std::string_view order;
  std::optional<TickWindow> window;
  std::optional<std::int64_t> snapshot_until;
};

template <typename Page>
std::optional<Error> parse_strict_tick_page(const element& root, const HttpResponse& response,
                                           std::string_view requested, Page& out,
                                           StrictTickMetadata& metadata) {
  // The transport normalizes header names. Reject ambiguity before a later
  // header value could hide evidence that the requested range was clamped.
  bool saw_history_clamp = false, saw_end_clamp = false;
  for (const auto& [name, value] : response.headers) {
    if (name == "x-history-clamped") {
      if (saw_history_clamp ||
          (value != "true" && value != "false" && value != "1" && value != "0")) {
        return parse_failure("invalid or duplicate x-history-clamped header");
      }
      saw_history_clamp = true;
    } else if (name == "x-end-clamped") {
      if (saw_end_clamp || value.empty()) {
        return parse_failure("invalid or duplicate x-end-clamped header");
      }
      saw_end_clamp = true;
    }
  }

  enum : unsigned {
    count = 1u << 0, truncated = 1u << 1, ticks_field = 1u << 2,
    symbol = 1u << 3, order = 1u << 4, history_clamped = 1u << 5,
    window = 1u << 6, start = 1u << 7, end = 1u << 8, snapshot_until = 1u << 9,
  };
  unsigned seen = 0;
  simdjson::dom::array ticks;
  TickWindow flat{};
  bool clamped = false;
  for (const auto& [key, value] : root.get_object()) {
    const auto mark = [&](unsigned bit) {
      if (seen & bit) return false;
      seen |= bit;
      return true;
    };
    const auto read = [&](unsigned bit, auto& dest) {
      return mark(bit) && value.get(dest) == simdjson::SUCCESS;
    };
    bool valid = true;
    if (key == "count") {
      valid = read(count, out.count);
    } else if (key == "truncated") {
      valid = read(truncated, out.truncated);
    } else if (key == "ticks") {
      valid = read(ticks_field, ticks);
    } else if (key == "symbol") {
      valid = read(symbol, metadata.symbol) && matches_symbol(metadata.symbol, requested);
    } else if (key == "order") {
      valid = read(order, metadata.order) && (metadata.order == "asc" || metadata.order == "desc");
    } else if (key == "history_clamped") {
      valid = read(history_clamped, clamped);
    } else if (key == "window") {
      valid = mark(window) && (metadata.window = parse_strict_tick_window(value)).has_value();
    } else if (key == "start") {
      valid = read(start, flat.start);
    } else if (key == "end") {
      valid = read(end, flat.end);
    } else if (key == "snapshot_until") {
      valid = mark(snapshot_until);
      if (valid && !value.is_null()) {
        std::int64_t time;
        valid = value.get(time) == simdjson::SUCCESS;
        if (valid) metadata.snapshot_until = time;
      }
    }
    if (!valid) {
      return parse_failure(std::string("invalid or duplicate tick page field: ").append(key));
    }
  }
  if (!(seen & count)) return parse_failure("missing tick count");
  if (out.count != 0) {
    if (!(seen & truncated)) return parse_failure("missing truncated field");
    if (!(seen & ticks_field)) return parse_failure("missing ticks array");
  }
  if (seen & (start | end)) {
    if ((seen & (start | end)) != (start | end) || flat.start > flat.end) {
      return parse_failure("invalid tick window bounds");
    }
    if (metadata.window && *metadata.window != flat) {
      return parse_failure("conflicting tick window bounds");
    }
    metadata.window = flat;
  }
  out.meta.history_clamped = out.meta.history_clamped || clamped;
  if (!(seen & ticks_field)) return std::nullopt;
  const auto size = ticks.size();
  if (out.count != size) return parse_failure("tick count does not match ticks array length");
  out.rows.reserve(size);
  for (const auto row : ticks) {
    if (const auto why = parse_strict_tick(row, out.rows.emplace_back())) {
      return parse_failure("ticks[" + std::to_string(out.rows.size() - 1) + "]: " + why);
    }
  }
  return std::nullopt;
}

std::string element_raw(const element& e) { return simdjson::to_string(e); }

void parse_l3_row(const element& row, L3Row& out) {
  if (auto v = get_string_field(row, "symbol")) out.symbol = *v;
  if (auto v = get_string_field(row, "contract")) out.contract = *v;
  if (auto v = get_string_field(row, "order_id")) out.order_id = *v;
  if (auto v = get_string_field(row, "action")) out.action = parse_l3_action(*v);
  if (auto v = get_string_field(row, "side")) out.side = parse_book_side(*v);
  if (auto v = get_double_field(row, "price")) out.price = *v;
  if (auto v = get_int_field(row, "size")) out.size = *v;
  if (auto v = get_int_field(row, "priority")) out.priority = *v;
  if (auto v = get_int_field(row, "seq")) out.seq = *v;
  if (auto v = get_int_field(row, "ord")) out.ord = *v;
  if (auto v = get_bool_field(row, "snap")) out.snap = *v;
  if (auto v = get_int32_field(row, "snap_i")) out.snap_i = *v;
  if (auto v = get_int32_field(row, "snap_rows")) out.snap_rows = *v;
  if (auto v = get_bool_field(row, "inferred")) out.inferred = *v;
  if (auto v = get_int_field(row, "ts")) out.ts = *v;
  if (auto v = get_int_field(row, "ns")) out.ns = *v;
}

void parse_chain_row(const element& row, OptionChainDataRow& out) {
  auto opt_double = [&](std::string_view key, std::optional<double>& slot) {
    element sub;
    if (lookup(row, key, sub)) {
      if (auto v = dom_double(sub)) slot = *v;
    }
  };
  auto opt_double_alias = [&](std::initializer_list<std::string_view> keys,
                              std::optional<double>& slot) {
    for (std::string_view k : keys) {
      element sub;
      if (lookup(row, k, sub)) {
        if (auto v = dom_double(sub)) {
          slot = *v;
          return;
        }
      }
    }
  };
  element sub;
  if (lookup(row, "strike", sub)) {
    if (auto v = dom_double(sub)) out.strike = *v;
  }
  if (lookup(row, "right", sub)) {
    if (auto v = dom_string(sub)) out.right = *v;
  }
  if (lookup(row, "expiry", sub)) {
    if (auto v = dom_string(sub)) out.expiry = *v;
  } else if (lookup(row, "expiration", sub)) {
    if (auto v = dom_string(sub)) out.expiry = *v;
  }
  opt_double("bid", out.bid);
  opt_double("ask", out.ask);
  opt_double("last", out.last);
  opt_double("volume", out.volume);
  opt_double_alias({"openInterest", "open_interest"}, out.open_interest);
  opt_double_alias({"iv", "bidIv", "midIv", "implied_vol"}, out.iv);
  opt_double_alias({"ivError", "iv_error"}, out.iv_error);
  opt_double("delta", out.delta);
  opt_double("gamma", out.gamma);
  opt_double("theta", out.theta);
  opt_double("vega", out.vega);
  opt_double("rho", out.rho);
  opt_double("vanna", out.vanna);
  opt_double("charm", out.charm);
  opt_double("vomma", out.vomma);
  opt_double("veta", out.veta);
  out.raw = element_raw(row);
}

void parse_row(const element& row, Row& out) {
  if (!row.is_object()) return;
  for (auto field : row.get_object()) {
    RowField f;
    f.name = std::string(field.key);
    const element& val = field.value;
    if (val.is_string()) {
      if (auto s = dom_string(val)) {
        f.kind = RowField::Kind::String;
        f.text = std::move(*s);
      }
    } else if (val.is_bool()) {
      if (auto b = dom_bool(val)) {
        f.kind = RowField::Kind::Boolean;
        f.boolean = *b;
      }
    } else if (val.is_int64()) {
      std::int64_t i = 0;
      if (val.get_int64().get(i) == simdjson::SUCCESS) {
        f.kind = RowField::Kind::Integer;
        f.integer = i;
        f.number = static_cast<double>(i);
      }
    } else if (val.is_uint64()) {
      std::uint64_t u = 0;
      if (val.get_uint64().get(u) == simdjson::SUCCESS) {
        if (u <= static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
          f.kind = RowField::Kind::Integer;
          f.integer = static_cast<std::int64_t>(u);
          f.number = static_cast<double>(u);
        } else {
          f.kind = RowField::Kind::Number;
          f.number = static_cast<double>(u);
        }
      }
    } else if (auto n = dom_double(val)) {
      f.kind = RowField::Kind::Number;
      f.number = *n;
    } else {
      f.kind = RowField::Kind::Other;
    }
    out.fields.push_back(std::move(f));
  }
  out.raw = element_raw(row);
}

}  // namespace

// ---------------------------------------------------------------------------

class RestClientImpl {
 public:
  RestClientImpl(RestConfig config, std::shared_ptr<HttpTransport> transport)
      : config_(std::move(config)), transport_(std::move(transport)) {
    if (config_.api_key.empty()) {
      const char* env = std::getenv("TICKSTREAM_API_KEY");
      if (env) config_.api_key = env;
    }
    if (config_.api_key.empty()) {
      auth_error_ = "missing api_key (and TICKSTREAM_API_KEY is not set)";
    } else if (has_crlf(config_.api_key)) {
      auth_error_ = "invalid api_key: contains CR/LF";
    }
    while (!config_.base_url.empty() && config_.base_url.back() == '/') config_.base_url.pop_back();
    if (!transport_) {
      CurlTransportOptions opts;
      opts.timeout = config_.timeout;
      opts.connect_timeout = config_.connect_timeout;
      opts.ca_file = config_.ca_file;
      opts.max_response_bytes = config_.max_response_bytes;
      opts.max_idle_age = config_.max_idle_age;
      opts.tcp_keepalive = config_.tcp_keepalive;
      opts.protocol = config_.protocol;
      auto curl = config_.connection_pool
                      ? config_.connection_pool->impl_->transport_for(config_, opts)
                      : make_rest_curl_transport(opts);
      if (config_.on_transfer) timing_transport_ = curl.get();
      transport_ = std::move(curl);
    }
    // The bound transport now owns the sockets the client needs; don't pin an
    // unrelated pool through a mismatched configuration or custom transport.
    config_.connection_pool.reset();
  }

  const RestConfig& config() const noexcept { return config_; }

  Result<HttpResponse> perform(std::string_view method, std::string_view path,
                               const QueryBuilder& query, std::string_view body, bool with_auth,
                               RestMeta& meta) const {
    if (with_auth && auth_error_) return config_error(auth_error_);

    HttpRequest req;
    req.method.assign(method);
    const bool needs_slash = !path.empty() && path.front() != '/';
    req.url.reserve(config_.base_url.size() + needs_slash + path.size() +
                    (query.out.empty() ? 0 : 1 + query.out.size()));
    req.url.assign(config_.base_url);
    if (needs_slash) req.url.push_back('/');
    req.url.append(path);
    if (!query.out.empty()) {
      req.url.push_back('?');
      req.url += query.out;
    }
    req.body.assign(body);
    req.headers.reserve(2 + with_auth + !body.empty());
    if (with_auth) {
      req.headers.emplace_back("Authorization", "Bearer " + config_.api_key);
    }
    req.headers.emplace_back("Accept", "application/json");
    if (!body.empty()) {
      req.headers.emplace_back("Content-Type", "application/json");
    }
    static const auto user_agent = std::string("tickstream-cpp/") + version();
    req.headers.emplace_back("User-Agent", user_agent);

    // Only retry idempotent GET requests; never auto-retry POST (e.g. order execution).
    const bool can_retry = (req.method == "GET");

    std::chrono::milliseconds retry_delay{0};
    for (std::uint32_t attempt = 0;; ++attempt) {
      // The previous response has been destroyed before waiting.
      if (attempt != 0) std::this_thread::sleep_for(retry_delay);
      auto result = perform_attempt(req, attempt);
      if (!result.ok()) {
        const auto cat = result.error().category;
        if (can_retry && attempt < config_.max_retries &&
            (cat == ErrorCategory::Transport || cat == ErrorCategory::Timeout)) {
          retry_delay = retry_backoff(config_.retry_delay, attempt);
          continue;
        }
        return result.error();
      }
      HttpResponse& resp = result.value();
      meta = RestMeta{};
      meta.status = static_cast<int>(resp.status);
      for (const auto& [name, value] : resp.headers) {
        if (name == "retry-after") {
          if (auto v = parse_strict_unsigned<std::int64_t>(value)) {
            meta.retry_after_seconds = *v;
          }
        } else if (name == "x-history-clamped") {
          meta.history_clamped = (value == "true" || value == "1");
        } else if (name == "x-history-years") {
          if (auto v = parse_strict_unsigned<std::uint32_t>(value)) {
            meta.history_years = *v;
          }
        } else if (name == "x-end-clamped") {
          meta.end_clamped = value;
        }
      }
      if (can_retry && resp.status >= 500 && attempt < config_.max_retries) {
        retry_delay = meta.retry_after_seconds
                          ? retry_after_delay(std::chrono::seconds(*meta.retry_after_seconds),
                                              config_.max_retry_after)
                          : retry_backoff(config_.retry_delay, attempt);
        continue;
      }
      if (resp.status < 200 || resp.status >= 300) {
        Error err;
        err.category = ErrorCategory::Api;
        err.http_status = static_cast<int>(resp.status);
        err.retry_after_seconds = meta.retry_after_seconds;
        err.code = "http_" + std::to_string(resp.status);
        std::string_view body_view = resp.body;
        if (body_view.size() > 300) body_view = body_view.substr(0, 300);
        err.message.assign(body_view);
        try {
          parser p;
          auto parsed = p.parse(resp.body);
          if (!parsed.error()) {
            element root = parsed.value();
            element err_obj;
            if (lookup(root, "error", err_obj) && err_obj.is_object()) {
              element sub;
              if (lookup(err_obj, "code", sub)) {
                if (auto s = dom_string(sub)) err.code = *s;
              }
              if (lookup(err_obj, "message", sub)) {
                if (auto s = dom_string(sub)) err.message = *s;
              }
              if (lookup(err_obj, "requires", sub)) {
                if (auto s = dom_string(sub)) err.requires_plan = *s;
              }
              if (lookup(err_obj, "your_request_types", sub)) {
                for_each_array(sub, [&](const element& item) {
                  if (auto s = dom_string(item)) err.your_request_types.push_back(*s);
                });
              }
            }
          }
        } catch (...) {
        }
        return err;
      }
      return std::move(resp);
    }
  }

  Result<HttpResponse> get(std::string_view path, const QueryBuilder& query, bool with_auth,
                           RestMeta& meta) const {
    return perform("GET", path, query, {}, with_auth, meta);
  }

 private:
  Result<HttpResponse> perform_attempt(const HttpRequest& request, std::uint32_t attempt) const {
    if (!timing_transport_) return transport_->perform(request);
    std::optional<RestTransfer> transfer;
    auto result = timing_transport_->perform_timed(request, transfer);
    // The easy handle has been reset and returned to its pool before calling
    // application code. A hook cannot make a transfer fail or change retries.
    if (transfer) {
      transfer->attempt = std::uint64_t{attempt} + 1;
      try {
        config_.on_transfer(*transfer);
      } catch (...) {
      }
    }
    return result;
  }

  RestConfig config_;
  std::shared_ptr<HttpTransport> transport_;
  CurlHttpTransport* timing_transport_ = nullptr;  // Borrowed from transport_.
  const char* auth_error_ = nullptr;
};

}  // namespace detail

// ---------------------------------------------------------------------------
// RestClient public facade
// ---------------------------------------------------------------------------

namespace {

using detail::lookup;
using detail::QueryBuilder;
using simdjson::dom::element;
using simdjson::dom::parser;

bool parse_body(const std::string& body, parser& p, element& root) {
  // simdjson uses the existing allocation when it has room for SIMD padding.
  return p.parse(body).get(root) == simdjson::SUCCESS;
}

Result<OptionChainResult> parse_option_chain(
    std::string& body, OptionChainResult out,
    std::optional<std::string_view> live_underlying = std::nullopt) {
  parser p;
  element root;
  if (!parse_body(body, p, root)) return detail::parse_failure("invalid option chain JSON");
  try {
    simdjson::dom::array rows;
    bool has_rows = false;
    if (live_underlying && root.is_array()) {
      has_rows = root.get_array().get(rows) == simdjson::SUCCESS;
    } else if (root.is_object()) {
      if (auto v = detail::get_string_field(root, "symbol")) out.symbol = std::move(*v);
      if (auto v = detail::get_nonneg_u64_field(root, "count");
          v && std::in_range<std::uint32_t>(*v)) {
        out.count = static_cast<std::uint32_t>(*v);
      }
      element options;
      has_rows = lookup(root, "options", options) &&
                 options.get_array().get(rows) == simdjson::SUCCESS;
      if (!has_rows && live_underlying) {
        return detail::parse_failure("expected an options array in live chain response");
      }
    } else {
      return detail::parse_failure(live_underlying ? "expected a live option chain array or object"
                                                   : "expected JSON object");
    }
    if (has_rows) {
      out.rows.reserve(rows.size());
      for (element row : rows) {
        if (live_underlying && !row.is_object()) {
          return detail::parse_failure("expected object rows in live option chain");
        }
        detail::parse_chain_row(row, out.rows.emplace_back());
      }
    }
    if (out.count == 0 && std::in_range<std::uint32_t>(out.rows.size())) {
      out.count = static_cast<std::uint32_t>(out.rows.size());
    }
    if (out.symbol.empty() && live_underlying) out.symbol = *live_underlying;
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(body);
  return out;
}

}  // namespace

RestClient::RestClient(RestConfig config)
    : impl_(std::make_unique<detail::RestClientImpl>(std::move(config), nullptr)) {}

RestClient::RestClient(RestConfig config, std::shared_ptr<detail::HttpTransport> transport)
    : impl_(std::make_unique<detail::RestClientImpl>(std::move(config), std::move(transport))) {}

RestClient::~RestClient() = default;
RestClient::RestClient(RestClient&&) noexcept = default;
RestClient& RestClient::operator=(RestClient&&) noexcept = default;

Result<RawResponse> RestClient::get_raw(
    std::string_view path, std::span<const std::pair<std::string_view, std::string_view>> params,
    bool with_auth) const {
  RawResponse out;
  QueryBuilder q;
  for (const auto& [k, v] : params) q.add(k, v);
  auto resp = impl_->perform("GET", path, q, {}, with_auth, out.meta);
  if (!resp.ok()) return resp.error();
  out.body = std::move(resp.value().body);
  return out;
}

Result<RawResponse> RestClient::post_raw(std::string_view path, std::string_view json_body,
                                         bool with_auth) const {
  RawResponse out;
  QueryBuilder q;
  auto resp = impl_->perform("POST", path, q, json_body, with_auth, out.meta);
  if (!resp.ok()) return resp.error();
  out.body = std::move(resp.value().body);
  return out;
}

Result<Symbols> RestClient::get_symbols() const {
  Symbols out;
  QueryBuilder q;
  auto resp = impl_->get("/symbols", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  element root;
  if (!parse_body(resp.value().body, p, root) || !root.is_object()) {
    return detail::parse_failure("expected JSON object");
  }
  try {
    auto parse_symbol = [](const element& row, SymbolInfo& info) {
      if (auto v = detail::get_string_field(row, "symbol")) info.symbol = std::move(*v);
      if (auto v = detail::get_string_field(row, "name")) info.name = std::move(*v);
      if (auto v = detail::get_string_field(row, "exchange")) info.exchange = std::move(*v);
      if (auto v = detail::get_string_field(row, "contract")) info.contract = std::move(*v);
      if (auto v = detail::get_string_field(row, "contractSince")) info.contract_since = std::move(*v);
      if (auto v = detail::get_bool_field(row, "subscribed")) info.subscribed = *v;
      if (auto v = detail::get_bool_field(row, "streaming")) info.streaming = *v;
    };
    if (auto v = detail::get_string_field(root, "note")) out.note = *v;
    detail::parse_array_field(root, "futures", out.futures, parse_symbol);
    detail::parse_array_field(root, "options", out.options, parse_symbol);
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(resp.value().body);
  return out;
}

Result<Metrics> RestClient::get_metrics() const {
  Metrics out;
  QueryBuilder q;
  auto resp = impl_->get("/public/metrics", q, false, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  element root;
  if (!parse_body(resp.value().body, p, root) || !root.is_object()) {
    return detail::parse_failure("expected JSON object");
  }
  try {
    if (auto v = detail::get_int_field(root, "asOf")) out.as_of = *v;
    element sub;
    if (lookup(root, "pipeline", sub)) {
      if (auto v = detail::get_int_field(sub, "feedAgeSecs")) out.feed_age_secs = *v;
    }
    if (lookup(root, "coverage", sub)) {
      if (auto v = detail::get_int_field(sub, "symbolsWarm")) out.symbols_warm = *v;
      if (auto v = detail::get_int_field(sub, "optionRootsWarm")) out.option_roots_warm = *v;
    }
    if (lookup(root, "streams", sub)) {
      if (auto v = detail::get_int_field(sub, "active")) out.streams_active = *v;
      if (auto v = detail::get_int_field(sub, "roundedTo")) out.streams_rounded_to = *v;
    }
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(resp.value().body);
  return out;
}

Result<Quote> RestClient::get_quote(std::string_view symbol) const {
  Quote out;
  QueryBuilder q;
  q.add("symbol", symbol);
  auto resp = impl_->get("/quote", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  element root;
  if (!parse_body(resp.value().body, p, root) || !root.is_object()) {
    return detail::parse_failure("expected JSON object");
  }
  try {
    if (impl_->config().strict_l1_parsing) {
      if (const auto field = detail::parse_strict_quote(root, symbol, out); !field.empty()) {
        return detail::parse_failure(std::string("invalid or missing quote field: ").append(field));
      }
    } else {
      detail::parse_quote(root, out);
    }
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(resp.value().body);
  return out;
}

Result<TickPage> RestClient::get_ticks(const TickQuery& query) const {
  TickPage out;
  QueryBuilder q;
  q.add("symbol", query.symbol);
  q.add_opt("start", query.start);
  q.add_opt("end", query.end);
  q.add_opt("limit", query.limit);
  q.add_opt("order", query.order);
  auto resp = impl_->get("/ticks", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  element root;
  if (!parse_body(resp.value().body, p, root) || !root.is_object()) {
    return detail::parse_failure("expected JSON object");
  }
  try {
    if (auto v = detail::get_string_field(root, "note")) out.note = *v;
    if (impl_->config().strict_l1_parsing) {
      detail::StrictTickMetadata metadata;
      if (auto err = detail::parse_strict_tick_page(root, resp.value(), query.symbol, out, metadata)) {
        return std::move(*err);
      }
      out.order = metadata.order;
      if (metadata.window) {
        out.has_window = true;
        out.window_start = metadata.window->start;
        out.window_end = metadata.window->end;
      }
    } else {
      if (auto v = detail::get_string_field(root, "order")) out.order = *v;
      if (auto v = detail::get_bool_field(root, "history_clamped")) {
        out.meta.history_clamped = out.meta.history_clamped || *v;
      }
      element win;
      if (lookup(root, "window", win) && win.is_object()) {
        out.has_window = true;
        if (auto v = detail::get_int_field(win, "start")) out.window_start = *v;
        if (auto v = detail::get_int_field(win, "end")) out.window_end = *v;
      } else if (auto vs = detail::get_int_field(root, "start")) {
        out.has_window = true;
        out.window_start = *vs;
        if (auto ve = detail::get_int_field(root, "end")) out.window_end = *ve;
      }
      detail::parse_permissive_tick_rows(root, out);
    }
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(resp.value().body);
  return out;
}

Result<L3Page> RestClient::get_l3(const L3Query& query) const {
  L3Page out;
  QueryBuilder q;
  q.add("symbol", query.symbol);
  q.add_opt("start", query.start);
  q.add_opt("end", query.end);
  q.add_opt("limit", query.limit);
  auto resp = impl_->get("/l3", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  element root;
  if (!parse_body(resp.value().body, p, root) || !root.is_object()) {
    return detail::parse_failure("expected JSON object");
  }
  try {
    if (auto v = detail::get_nonneg_u64_field(root, "count")) out.count = *v;
    if (auto v = detail::get_bool_field(root, "truncated")) out.truncated = *v;
    const char* keys[] = {"l3", "rows", "events", "data"};
    for (const char* key : keys) {
      element arr;
      if (lookup(root, key, arr) && arr.is_array()) {
        detail::parse_rows(arr, out.rows, detail::parse_l3_row);
        break;
      }
    }
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(resp.value().body);
  return out;
}

Result<TickHistory> RestClient::get_history_ticks(const HistoryQuery& query) const {
  TickHistory out;
  QueryBuilder q;
  q.add("symbol", query.symbol);
  q.add_opt("start", query.start);
  q.add_opt("end", query.end);
  q.add_opt("limit", query.limit);
  auto resp = impl_->get("/history/ticks", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  element root;
  if (!parse_body(resp.value().body, p, root) || !root.is_object()) {
    return detail::parse_failure("expected JSON object");
  }
  try {
    if (impl_->config().strict_l1_parsing) {
      detail::StrictTickMetadata metadata;
      if (auto err = detail::parse_strict_tick_page(root, resp.value(), query.symbol, out, metadata)) {
        return std::move(*err);
      }
      out.symbol = metadata.symbol;
      if (metadata.window) {
        out.start = metadata.window->start;
        out.end = metadata.window->end;
      }
      out.history_clamped = out.meta.history_clamped;
      out.snapshot_until = metadata.snapshot_until;
    } else {
      if (auto v = detail::get_string_field(root, "symbol")) out.symbol = *v;
      if (auto v = detail::get_int_field(root, "start")) out.start = *v;
      if (auto v = detail::get_int_field(root, "end")) out.end = *v;
      if (auto v = detail::get_bool_field(root, "history_clamped")) out.history_clamped = *v;
      out.history_clamped = out.history_clamped || out.meta.history_clamped;
      out.meta.history_clamped = out.history_clamped;
      element sub;
      if (lookup(root, "snapshot_until", sub) && !sub.is_null()) {
        if (auto v = detail::dom_int(sub)) out.snapshot_until = *v;
      }
      detail::parse_permissive_tick_rows(root, out);
    }
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(resp.value().body);
  return out;
}

Result<BookHistory> RestClient::get_history_book(const BookHistoryQuery& query) const {
  BookHistory out;
  QueryBuilder q;
  q.add("symbol", query.symbol);
  q.add_opt("start", query.start);
  q.add_opt("end", query.end);
  q.add_opt("levels", query.levels);
  q.add_opt("limit", query.limit);
  auto resp = impl_->get("/history/book", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  element root;
  if (!parse_body(resp.value().body, p, root) || !root.is_object()) {
    return detail::parse_failure("expected JSON object");
  }
  try {
    if (auto v = detail::get_string_field(root, "symbol")) out.symbol = *v;
    if (auto v = detail::get_nonneg_u64_field(root, "count")) out.count = *v;
    if (auto v = detail::get_bool_field(root, "truncated")) out.truncated = *v;
    if (auto v = detail::get_bool_field(root, "history_clamped")) out.history_clamped = *v;
    out.history_clamped = out.history_clamped || out.meta.history_clamped;
    out.meta.history_clamped = out.history_clamped;
    detail::parse_array_field(root, "book", out.rows, [](const element& row, BookHistoryRow& r) {
      if (auto v = detail::get_int_field(row, "ts")) r.ts_us = *v;
      if (auto v = detail::get_string_field(row, "side")) r.side = detail::parse_book_side(*v);
      if (auto v = detail::get_int32_field(row, "level")) r.level = *v;
      if (auto v = detail::get_double_field(row, "price")) r.price = *v;
      if (auto v = detail::get_int_field(row, "size")) r.size = *v;
      if (auto v = detail::get_int32_field(row, "flag")) r.flag = *v;
    });
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(resp.value().body);
  return out;
}

Result<OptionChainResult> RestClient::get_option_chain(std::string_view underlying) const {
  OptionChainResult out;
  QueryBuilder q;
  q.add("symbol", underlying);
  auto resp = impl_->get("/options/chain", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  return parse_option_chain(resp->body, std::move(out));
}

Result<OptionChainResult> RestClient::get_live_option_chain(std::string_view underlying) const {
  OptionChainResult out;
  QueryBuilder q;
  q.add("underlying", underlying);
  auto resp = impl_->get("/options", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  return parse_option_chain(resp->body, std::move(out), underlying);
}

Result<OptionRows> RestClient::get_option_rows(OptionRequest type, const OptionQuery& query) const {
  const char* wire = option_request_wire_name(type);
  if (!wire || !*wire) return detail::config_error("invalid OptionRequest enum value");
  OptionRows out;
  QueryBuilder q;
  q.add_opt("symbol", query.symbol);
  q.add_opt("exp", query.exp);
  q.add_opt("strike", query.strike);
  q.add_opt("right", query.right);
  q.add_opt("date", query.date);
  q.add_opt("start_date", query.start_date);
  q.add_opt("end_date", query.end_date);
  q.add_opt("max_dte", query.max_dte);
  q.add_opt("strike_range", query.strike_range);
  if (query.interval_ms) q.add_int("interval", *query.interval_ms);
  q.add_opt("at", query.at);
  const std::string path = std::string("/options/") + wire;
  auto resp = impl_->get(path, q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  element root;
  if (!parse_body(resp.value().body, p, root) || !root.is_object()) {
    return detail::parse_failure("expected JSON object");
  }
  try {
    detail::parse_array_field(root, "response", out.contracts, [](const element& item, ContractRows& cr) {
      element contract;
      if (lookup(item, "contract", contract) && contract.is_object()) {
        if (auto v = detail::get_string_field(contract, "symbol")) cr.key.symbol = *v;
        if (auto v = detail::get_string_field(contract, "expiration")) cr.key.expiration = *v;
        if (auto v = detail::get_double_field(contract, "strike")) cr.key.strike = *v;
        if (auto v = detail::get_string_field(contract, "right")) cr.key.right = *v;
      }
      detail::parse_array_field(item, "data", cr.data, detail::parse_row);
    });
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(resp.value().body);
  return out;
}

Result<Expirations> RestClient::get_option_expirations(std::string_view symbol) const {
  Expirations out;
  QueryBuilder q;
  q.add("symbol", symbol);
  auto resp = impl_->get("/options/expirations", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  element root;
  if (!parse_body(resp.value().body, p, root) ||
      (!root.is_object() && !root.is_array())) {
    return detail::parse_failure("expected JSON object or array");
  }
  try {
    if (root.is_object()) {
      if (auto v = detail::get_string_field(root, "symbol")) out.symbol = *v;
    }
    auto collect = [&](const element& arr) {
      detail::for_each_array(arr, [&](const element& item) {
        if (auto s = detail::dom_string(item)) {
          out.expirations.push_back(*s);
        } else if (item.is_object()) {
          const char* keys[] = {"expiration", "date", "exp"};
          for (const char* k : keys) {
            element sub;
            if (lookup(item, k, sub)) {
              if (auto s = detail::dom_string(sub)) {
                out.expirations.push_back(*s);
                break;
              }
            }
          }
        }
      });
    };
    if (root.is_array()) {
      collect(root);
    } else {
      element arr;
      if (lookup(root, "expirations", arr)) collect(arr);
    }
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(resp.value().body);
  return out;
}

Result<Strikes> RestClient::get_option_strikes(std::string_view symbol,
                                               std::string_view expiration) const {
  Strikes out;
  QueryBuilder q;
  q.add("symbol", symbol);
  q.add("expiration", expiration);
  auto resp = impl_->get("/options/strikes", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  element root;
  if (!parse_body(resp.value().body, p, root) ||
      (!root.is_object() && !root.is_array())) {
    return detail::parse_failure("expected JSON object or array");
  }
  try {
    if (root.is_object()) {
      if (auto v = detail::get_string_field(root, "symbol")) out.symbol = *v;
      if (auto v = detail::get_string_field(root, "expiration")) out.expiration = *v;
    }
    auto collect = [&](const element& arr) {
      detail::for_each_array(arr, [&](const element& item) {
        if (auto n = detail::dom_double(item)) out.strikes.push_back(*n);
      });
    };
    if (root.is_array()) {
      collect(root);
    } else {
      element arr;
      if (lookup(root, "strikes", arr)) collect(arr);
    }
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = std::move(resp.value().body);
  return out;
}

}  // namespace tickstream
