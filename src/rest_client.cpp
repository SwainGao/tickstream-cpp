#include "tickstream/rest_client.hpp"

#include <simdjson.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <thread>
#include <cstdlib>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tickstream/version.hpp"

namespace tickstream {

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
      if (f.kind == RowField::Kind::Boolean) return f.boolean ? 1.0 : 0.0;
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

void url_encode_to(std::string& out, std::string_view s) {
  static const char* kHex = "0123456789ABCDEF";
  for (unsigned char c : s) {
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
      out.push_back(static_cast<char>(c));
    } else {
      out.push_back('%');
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 0x0f]);
    }
  }
}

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

// ------------------------------- DOM helpers -------------------------------

bool lookup(const element& obj, std::string_view key, element& out) {
  if (!obj.is_object()) return false;
  auto res = obj[key];
  if (res.error()) return false;
  out = res.value();
  return true;
}

element field_or(const element& obj, std::string_view key) {
  element sub;
  if (lookup(obj, key, sub)) return sub;
  return element{};
}

std::optional<std::string> dom_string(const element& e) {
  if (!e.is_string()) return std::nullopt;
  std::string_view sv;
  if (e.get_string().get(sv) != simdjson::SUCCESS) return std::nullopt;
  return std::string(sv);
}

std::optional<double> dom_double(const element& e) {
  if (e.is_double()) {
    double d = 0;
    if (e.get_double().get(d) == simdjson::SUCCESS) return d;
  }
  if (e.is_int64()) {
    std::int64_t i = 0;
    if (e.get_int64().get(i) == simdjson::SUCCESS) return static_cast<double>(i);
  }
  if (e.is_uint64()) {
    std::uint64_t u = 0;
    if (e.get_uint64().get(u) == simdjson::SUCCESS) return static_cast<double>(u);
  }
  return std::nullopt;
}

std::optional<std::int64_t> dom_int(const element& e) {
  if (e.is_int64()) {
    std::int64_t i = 0;
    if (e.get_int64().get(i) == simdjson::SUCCESS) return i;
  }
  if (e.is_uint64()) {
    std::uint64_t u = 0;
    if (e.get_uint64().get(u) == simdjson::SUCCESS) return static_cast<std::int64_t>(u);
  }
  if (e.is_double()) {
    double d = 0;
    if (e.get_double().get(d) == simdjson::SUCCESS) return static_cast<std::int64_t>(d);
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
std::optional<bool> get_bool_field(const element& obj, std::string_view key) {
  element sub;
  if (!lookup(obj, key, sub)) return std::nullopt;
  return dom_bool(sub);
}

template <typename Fn>
void for_each_array(const element& e, Fn&& fn) {
  if (!e.is_array()) return;
  for (element el : e.get_array()) fn(el);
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
  if (auto v = get_bool_field(root, "delayed")) out.delayed = *v;
  if (auto v = get_int_field(root, "delay_secs")) out.delay_secs = *v;
}

void parse_recent_tick(const element& row, RecentTick& out) {
  if (auto v = get_int_field(row, "ts")) out.ts_us = *v;
  if (auto v = get_double_field(row, "price")) out.price = *v;
  if (auto v = get_int_field(row, "size")) out.size = *v;
  if (auto v = get_string_field(row, "side")) out.side = *v;
}

void parse_recent_ticks(const element& arr, std::vector<RecentTick>& out) {
  for_each_array(arr, [&](const element& row) {
    RecentTick t;
    parse_recent_tick(row, t);
    out.push_back(std::move(t));
  });
}

std::string element_raw(const element& e) { return simdjson::to_string(e); }

void parse_l3_row(const element& row, L3Row& out) {
  if (auto v = get_string_field(row, "symbol")) out.symbol = *v;
  if (auto v = get_string_field(row, "contract")) out.contract = *v;
  if (auto v = get_string_field(row, "order_id")) out.order_id = *v;
  if (auto v = get_string_field(row, "action")) {
    if (*v == "change") out.action = L3Action::Change;
    else if (*v == "delete") out.action = L3Action::Delete;
    else out.action = L3Action::New;
  }
  if (auto v = get_string_field(row, "side")) {
    out.side = (*v == "ask") ? BookSide::Ask : BookSide::Bid;
  }
  if (auto v = get_double_field(row, "price")) out.price = *v;
  if (auto v = get_int_field(row, "size")) out.size = *v;
  if (auto v = get_int_field(row, "priority")) out.priority = *v;
  if (auto v = get_int_field(row, "seq")) out.seq = *v;
  if (auto v = get_int_field(row, "ord")) out.ord = *v;
  if (auto v = get_bool_field(row, "snap")) out.snap = *v;
  if (auto v = get_int_field(row, "snap_i")) out.snap_i = static_cast<std::int32_t>(*v);
  if (auto v = get_int_field(row, "snap_rows")) out.snap_rows = static_cast<std::int32_t>(*v);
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
  auto opt_double_alias = [&](std::string_view a, std::string_view b, std::optional<double>& slot) {
    element sub;
    if (lookup(row, a, sub)) {
      if (auto v = dom_double(sub)) {
        slot = *v;
        return;
      }
    }
    if (lookup(row, b, sub)) {
      if (auto v = dom_double(sub)) slot = *v;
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
  opt_double_alias("openInterest", "open_interest", out.open_interest);
  opt_double_alias("iv", "bidIv", out.iv);
  opt_double_alias("ivError", "iv_error", out.iv_error);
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
    if (!transport_) transport_ = make_curl_transport(config_.timeout);
    while (!config_.base_url.empty() && config_.base_url.back() == '/') config_.base_url.pop_back();
  }

  const RestConfig& config() const noexcept { return config_; }

  Result<HttpResponse> get(const std::string& path, const QueryBuilder& query, bool with_auth,
                           RestMeta& meta) const {
    HttpRequest req;
    req.method = "GET";
    req.url = config_.base_url + path;
    if (!query.out.empty()) {
      req.url.push_back('?');
      req.url += query.out;
    }
    if (with_auth && !config_.api_key.empty()) {
      req.headers.emplace_back("Authorization", "Bearer " + config_.api_key);
    }
    req.headers.emplace_back("Accept", "application/json");
    req.headers.emplace_back("User-Agent", std::string("tickstream-cpp/") + version());

    for (std::uint32_t attempt = 0;; ++attempt) {
      auto result = transport_->perform(req);
      if (!result.ok()) {
        if (attempt < config_.max_retries && result.error().category == ErrorCategory::Transport) {
          std::this_thread::sleep_for(config_.retry_delay * static_cast<int>(attempt + 1));
          continue;
        }
        return result.error();
      }
      HttpResponse& resp = result.value();
      meta = RestMeta{};
      meta.status = static_cast<int>(resp.status);
      for (const auto& [name, value] : resp.headers) {
        if (name == "retry-after") {
          char* end = nullptr;
          const long long v = std::strtoll(value.c_str(), &end, 10);
          if (end != value.c_str()) meta.retry_after_seconds = v;
        } else if (name == "x-history-clamped") {
          meta.history_clamped = (value == "true" || value == "1");
        } else if (name == "x-history-years") {
          char* end = nullptr;
          const unsigned long v = std::strtoul(value.c_str(), &end, 10);
          if (end != value.c_str()) meta.history_years = static_cast<std::uint32_t>(v);
        } else if (name == "x-end-clamped") {
          meta.end_clamped = value;
        }
      }
      if (resp.status >= 500 && attempt < config_.max_retries) {
        auto delay = config_.retry_delay * static_cast<int>(attempt + 1);
        if (meta.retry_after_seconds && *meta.retry_after_seconds > 0) {
          delay = std::chrono::seconds(*meta.retry_after_seconds);
        }
        std::this_thread::sleep_for(delay);
        continue;
      }
      if (resp.status >= 400) {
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
          simdjson::padded_string padded(resp.body);
          auto parsed = p.parse(padded);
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
      return resp;
    }
  }

 private:
  RestConfig config_;
  std::shared_ptr<HttpTransport> transport_;
};

namespace {

Error parse_failure(const std::string& why) {
  return Error{ErrorCategory::Parse, 0, "parse_error", why, "", std::nullopt, {}};
}

}  // namespace

}  // namespace detail

// ---------------------------------------------------------------------------
// RestClient public facade
// ---------------------------------------------------------------------------

namespace {

using detail::lookup;
using detail::QueryBuilder;
using simdjson::dom::element;
using simdjson::dom::parser;

struct ParsedDoc {
  parser p;
  simdjson::padded_string padded;
  element root;
};

bool parse_body(const std::string& body, parser& p, simdjson::padded_string& padded, element& root) {
  padded = simdjson::padded_string(body);
  auto parsed = p.parse(padded);
  if (parsed.error()) return false;
  root = parsed.value();
  return true;
}

}  // namespace

RestClient::RestClient(RestConfig config)
    : impl_(std::make_unique<detail::RestClientImpl>(std::move(config), nullptr)) {}

RestClient::RestClient(RestConfig config, std::shared_ptr<detail::HttpTransport> transport)
    : impl_(std::make_unique<detail::RestClientImpl>(std::move(config), std::move(transport))) {}

RestClient::~RestClient() = default;

Result<Symbols> RestClient::get_symbols() const {
  Symbols out;
  QueryBuilder q;
  auto resp = impl_->get("/symbols", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
  try {
    auto parse_list = [&](const element& arr, std::vector<SymbolInfo>& dst) {
      detail::for_each_array(arr, [&](const element& row) {
        SymbolInfo info;
        if (auto v = detail::get_string_field(row, "symbol")) info.symbol = *v;
        if (auto v = detail::get_string_field(row, "name")) info.name = *v;
        if (auto v = detail::get_string_field(row, "exchange")) info.exchange = *v;
        if (auto v = detail::get_string_field(row, "contract")) info.contract = *v;
        if (auto v = detail::get_string_field(row, "contractSince")) info.contract_since = *v;
        if (auto v = detail::get_bool_field(row, "subscribed")) info.subscribed = *v;
        if (auto v = detail::get_bool_field(row, "streaming")) info.streaming = *v;
        dst.push_back(std::move(info));
      });
    };
    if (auto v = detail::get_string_field(root, "note")) out.note = *v;
    parse_list(detail::field_or(root, "futures"), out.futures);
    parse_list(detail::field_or(root, "options"), out.options);
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = resp.value().body;
  return out;
}

Result<Metrics> RestClient::get_metrics() const {
  Metrics out;
  QueryBuilder q;
  auto resp = impl_->get("/public/metrics", q, false, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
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
  out.raw = resp.value().body;
  return out;
}

Result<Quote> RestClient::get_quote(std::string_view symbol) const {
  Quote out;
  QueryBuilder q;
  q.add("symbol", symbol);
  auto resp = impl_->get("/quote", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
  try {
    detail::parse_quote(root, out);
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = resp.value().body;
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
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
  try {
    if (auto v = detail::get_int_field(root, "count")) out.count = static_cast<std::uint64_t>(*v);
    if (auto v = detail::get_bool_field(root, "truncated")) out.truncated = *v;
    if (auto v = detail::get_string_field(root, "order")) out.order = *v;
    if (auto v = detail::get_string_field(root, "note")) out.note = *v;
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
    detail::parse_recent_ticks(detail::field_or(root, "ticks"), out.rows);
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = resp.value().body;
  return out;
}

Result<L3Page> RestClient::get_l3(const L3Query& query) const {
  L3Page out;
  QueryBuilder q;
  q.add("symbol", query.symbol);
  q.add_opt("start", query.start);
  q.add_opt("end", query.end);
  auto resp = impl_->get("/l3", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
  try {
    if (auto v = detail::get_int_field(root, "count")) out.count = static_cast<std::uint64_t>(*v);
    if (auto v = detail::get_bool_field(root, "truncated")) out.truncated = *v;
    const char* keys[] = {"l3", "rows", "events", "data"};
    for (const char* key : keys) {
      element arr;
      if (lookup(root, key, arr) && arr.is_array()) {
        detail::for_each_array(arr, [&](const element& row) {
          L3Row r;
          detail::parse_l3_row(row, r);
          out.rows.push_back(std::move(r));
        });
        break;
      }
    }
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = resp.value().body;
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
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
  try {
    if (auto v = detail::get_string_field(root, "symbol")) out.symbol = *v;
    if (auto v = detail::get_int_field(root, "start")) out.start = *v;
    if (auto v = detail::get_int_field(root, "end")) out.end = *v;
    if (auto v = detail::get_int_field(root, "count")) out.count = static_cast<std::uint64_t>(*v);
    if (auto v = detail::get_bool_field(root, "truncated")) out.truncated = *v;
    if (auto v = detail::get_bool_field(root, "history_clamped")) out.history_clamped = *v;
    element sub;
    if (lookup(root, "snapshot_until", sub) && !sub.is_null()) {
      if (auto v = detail::dom_int(sub)) out.snapshot_until = *v;
    }
    detail::parse_recent_ticks(detail::field_or(root, "ticks"), out.rows);
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = resp.value().body;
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
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
  try {
    if (auto v = detail::get_string_field(root, "symbol")) out.symbol = *v;
    if (auto v = detail::get_int_field(root, "count")) out.count = static_cast<std::uint64_t>(*v);
    if (auto v = detail::get_bool_field(root, "truncated")) out.truncated = *v;
    detail::for_each_array(detail::field_or(root, "book"), [&](const element& row) {
      BookHistoryRow r;
      if (auto v = detail::get_int_field(row, "ts")) r.ts_us = *v;
      if (auto v = detail::get_string_field(row, "side")) r.side = (*v == "ask") ? BookSide::Ask : BookSide::Bid;
      if (auto v = detail::get_int_field(row, "level")) r.level = static_cast<std::int32_t>(*v);
      if (auto v = detail::get_double_field(row, "price")) r.price = *v;
      if (auto v = detail::get_int_field(row, "size")) r.size = *v;
      if (auto v = detail::get_int_field(row, "flag")) r.flag = static_cast<std::int32_t>(*v);
      out.rows.push_back(r);
    });
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = resp.value().body;
  return out;
}

Result<OptionChainResult> RestClient::get_option_chain(std::string_view underlying) const {
  OptionChainResult out;
  QueryBuilder q;
  q.add("symbol", underlying);
  auto resp = impl_->get("/options/chain", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
  try {
    if (auto v = detail::get_string_field(root, "symbol")) out.symbol = *v;
    if (auto v = detail::get_int_field(root, "count")) out.count = static_cast<std::uint32_t>(*v);
    element arr;
    if (lookup(root, "options", arr) && arr.is_array()) {
      detail::for_each_array(arr, [&](const element& row) {
        OptionChainDataRow r;
        detail::parse_chain_row(row, r);
        out.rows.push_back(std::move(r));
      });
    }
    if (out.count == 0 && !out.rows.empty()) out.count = static_cast<std::uint32_t>(out.rows.size());
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = resp.value().body;
  return out;
}

Result<OptionRows> RestClient::get_option_rows(OptionRequest type, const OptionQuery& query) const {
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
  const std::string path = std::string("/options/") + option_request_wire_name(type);
  auto resp = impl_->get(path, q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
  try {
    detail::for_each_array(detail::field_or(root, "response"), [&](const element& item) {
      ContractRows cr;
      element contract;
      if (lookup(item, "contract", contract) && contract.is_object()) {
        if (auto v = detail::get_string_field(contract, "symbol")) cr.key.symbol = *v;
        if (auto v = detail::get_string_field(contract, "expiration")) cr.key.expiration = *v;
        if (auto v = detail::get_double_field(contract, "strike")) cr.key.strike = *v;
        if (auto v = detail::get_string_field(contract, "right")) cr.key.right = *v;
      }
      detail::for_each_array(detail::field_or(item, "data"), [&](const element& row) {
        Row r;
        detail::parse_row(row, r);
        cr.data.push_back(std::move(r));
      });
      out.contracts.push_back(std::move(cr));
    });
  } catch (const simdjson::simdjson_error& e) {
    return detail::parse_failure(e.what());
  }
  out.raw = resp.value().body;
  return out;
}

Result<Expirations> RestClient::get_option_expirations(std::string_view symbol) const {
  Expirations out;
  QueryBuilder q;
  q.add("symbol", symbol);
  auto resp = impl_->get("/options/expirations", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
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
  out.raw = resp.value().body;
  return out;
}

Result<Strikes> RestClient::get_option_strikes(std::string_view symbol, std::string_view expiration) const {
  Strikes out;
  QueryBuilder q;
  q.add("symbol", symbol);
  q.add("expiration", expiration);
  auto resp = impl_->get("/options/strikes", q, true, out.meta);
  if (!resp.ok()) return resp.error();
  parser p;
  simdjson::padded_string padded;
  element root;
  if (!parse_body(resp.value().body, p, padded, root)) return detail::parse_failure("invalid JSON");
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
  out.raw = resp.value().body;
  return out;
}

}  // namespace tickstream
