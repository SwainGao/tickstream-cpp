#include "frame_parser.hpp"

#include <span>
#include <string>
#include <utility>

namespace tickstream::detail {
namespace {

using simdjson::ondemand::array;
using simdjson::ondemand::document;
using simdjson::ondemand::field;
using simdjson::ondemand::json_type;
using simdjson::ondemand::object;
using simdjson::ondemand::value;

inline bool get_double(value v, double& out) {
  double d = 0;
  if (v.get_double().get(d) != simdjson::SUCCESS) return false;
  out = d;
  return true;
}

inline bool get_i64(value v, std::int64_t& out) {
  std::int64_t x = 0;
  if (v.get_int64().get(x) != simdjson::SUCCESS) return false;
  out = x;
  return true;
}

inline bool get_u64(value v, std::uint64_t& out) {
  std::uint64_t x = 0;
  if (v.get_uint64().get(x) != simdjson::SUCCESS) return false;
  out = x;
  return true;
}

inline bool get_bool(value v, bool& out) {
  bool b = false;
  if (v.get_bool().get(b) != simdjson::SUCCESS) return false;
  out = b;
  return true;
}

inline bool get_sv(value v, std::string_view& out) {
  std::string_view s;
  if (v.get_string().get(s) != simdjson::SUCCESS) return false;
  out = s;
  return true;
}

template <typename Fn>
bool for_each_element(value v, Fn&& fn) {
  array arr;
  if (v.get_array().get(arr) != simdjson::SUCCESS) return false;
  for (auto res : arr) {
    value ev;
    if (std::move(res).get(ev) != simdjson::SUCCESS) return false;
    if (!fn(ev)) return false;
  }
  return true;
}

template <typename Fn>
bool for_each_field(object& obj, Fn&& fn) {
  for (auto res : obj) {
    field fld;
    if (std::move(res).get(fld) != simdjson::SUCCESS) return false;
    std::string_view key = fld.escaped_key();
    if (!fn(key, fld.value())) return false;
  }
  return true;
}

bool parse_levels(value v, std::vector<Level>& out, std::size_t& count) {
  count = 0;
  return for_each_element(v, [&](value ev) -> bool {
    double price = 0;
    std::int64_t size = 0;
    int idx = 0;
    bool ok = true;
    for_each_element(ev, [&](value x) -> bool {
      if (idx == 0) {
        ok = get_double(x, price);
      } else if (idx == 1) {
        ok = get_i64(x, size);
      }
      ++idx;
      return ok;
    });
    if (!ok || idx != 2) return false;
    out.push_back(Level{price, size});
    ++count;
    return true;
  });
}

bool parse_string_array(value v, std::vector<std::string_view>& out, std::size_t& count) {
  count = 0;
  return for_each_element(v, [&](value ev) -> bool {
    std::string_view s;
    if (!get_sv(ev, s)) return false;
    out.push_back(s);
    ++count;
    return true;
  });
}

bool parse_chain_row(value v, OptionChainRow& row) {
  object robj;
  if (v.get_object().get(robj) != simdjson::SUCCESS) return false;
  const bool ok = for_each_field(robj, [&](std::string_view k, value& fv) -> bool {
    auto opt_double = [&](std::optional<double>& slot) -> bool {
      double d = 0;
      if (!get_double(fv, d)) return false;
      slot = d;
      return true;
    };
    if (k == "strike") return get_double(fv, row.strike);
    if (k == "right") return get_sv(fv, row.right);
    if (k == "expiry" || k == "expiration") return get_sv(fv, row.expiry);
    if (k == "bid") return opt_double(row.bid);
    if (k == "ask") return opt_double(row.ask);
    if (k == "last") return opt_double(row.last);
    if (k == "volume") return opt_double(row.volume);
    if (k == "openInterest" || k == "open_interest") return opt_double(row.open_interest);
    if (k == "iv" || k == "bidIv" || k == "midIv") return opt_double(row.iv);
    if (k == "ivError" || k == "iv_error") return opt_double(row.iv_error);
    if (k == "delta") return opt_double(row.delta);
    if (k == "gamma") return opt_double(row.gamma);
    if (k == "theta") return opt_double(row.theta);
    if (k == "vega") return opt_double(row.vega);
    if (k == "rho") return opt_double(row.rho);
    if (k == "vanna") return opt_double(row.vanna);
    if (k == "charm") return opt_double(row.charm);
    if (k == "vomma") return opt_double(row.vomma);
    if (k == "veta") return opt_double(row.veta);
    return true;  // unknown keys stay reachable through raw_json()
  });
  if (!ok) return false;
  std::string_view raw;
  if (robj.raw_json().get(raw) == simdjson::SUCCESS) row.raw = raw;
  return true;
}

bool parse_chain_rows(value v, std::vector<OptionChainRow>& out, std::size_t& count) {
  count = 0;
  return for_each_element(v, [&](value ev) -> bool {
    OptionChainRow row;
    if (!parse_chain_row(ev, row)) return false;
    out.push_back(row);
    ++count;
    return true;
  });
}

Side side_from(std::string_view s) {
  if (s == "buy") return Side::Buy;
  if (s == "sell") return Side::Sell;
  return Side::Unknown;
}

BookSide book_side_from(std::string_view s) {
  return s == "ask" ? BookSide::Ask : BookSide::Bid;
}

L3Action l3_action_from(std::string_view s) {
  if (s == "change") return L3Action::Change;
  if (s == "delete") return L3Action::Delete;
  return L3Action::New;
}

TradeAt trade_at_from(std::string_view s) {
  if (s == "ask") return TradeAt::Ask;
  if (s == "bid") return TradeAt::Bid;
  if (s == "mid") return TradeAt::Mid;
  return TradeAt::None;
}

bool parse_object(object& obj, ParsedFrame& out) {
  out.clear();

  std::string_view type, symbol, side_s, exch, contract, order_id, action_s, right, expiry, occ, at_s,
      plan_s, state_s, code_s, message_s;
  double price = 0, bid = 0, ask = 0, imbalance = 0, strike = 0;
  std::int64_t size = 0, ts = 0, tsu = 0, priority = 0, seq = 0, ord = 0, ns = 0, bid_size = 0,
                ask_size = 0, quote_ts = 0, dropped = 0, snap_i = 0, snap_rows = 0, exchange = 0,
                condition = 0;
  bool snap = false, inferred = false;
  std::uint64_t id = 0;
  std::uint32_t count = 0;
  bool has_bids = false, has_asks = false, has_caps = false, has_subs = false;
  std::size_t bids_start = 0, bids_len = 0, asks_start = 0, asks_len = 0;
  std::size_t caps_start = 0, caps_len = 0, subs_start = 0, subs_len = 0;

  bool ok = for_each_field(obj, [&](std::string_view k, value& fv) -> bool {
    if (k == "type") return get_sv(fv, type);
    if (k == "symbol") return get_sv(fv, symbol);
    if (k == "price") return get_double(fv, price);
    if (k == "size") return get_i64(fv, size);
    if (k == "side") return get_sv(fv, side_s);
    if (k == "exch") return get_sv(fv, exch);
    if (k == "ts") return get_i64(fv, ts);
    if (k == "tsu") return get_i64(fv, tsu);
    if (k == "bid") return get_double(fv, bid);
    if (k == "ask") return get_double(fv, ask);
    if (k == "bid_size" || k == "bidSize") return get_i64(fv, bid_size);
    if (k == "ask_size" || k == "askSize") return get_i64(fv, ask_size);
    if (k == "imbalance") return get_double(fv, imbalance);
    if (k == "bids") {
      has_bids = true;
      bids_start = out.levels.size();
      return parse_levels(fv, out.levels, bids_len);
    }
    if (k == "asks") {
      has_asks = true;
      asks_start = out.levels.size();
      return parse_levels(fv, out.levels, asks_len);
    }
    if (k == "contract") return get_sv(fv, contract);
    if (k == "order_id") return get_sv(fv, order_id);
    if (k == "action") return get_sv(fv, action_s);
    if (k == "priority") return get_i64(fv, priority);
    if (k == "seq") return get_i64(fv, seq);
    if (k == "ord") return get_i64(fv, ord);
    if (k == "snap") return get_bool(fv, snap);
    if (k == "snap_i") return get_i64(fv, snap_i);
    if (k == "snap_rows") return get_i64(fv, snap_rows);
    if (k == "inferred") return get_bool(fv, inferred);
    if (k == "ns") return get_i64(fv, ns);
    if (k == "expiry") return get_sv(fv, expiry);
    if (k == "right") return get_sv(fv, right);
    if (k == "occ") return get_sv(fv, occ);
    if (k == "strike") return get_double(fv, strike);
    if (k == "quoteTs" || k == "quote_ts") return get_i64(fv, quote_ts);
    if (k == "at") return get_sv(fv, at_s);
    if (k == "exchange") {
      std::int64_t v = 0;
      if (!get_i64(fv, v)) return false;
      exchange = v;
      return true;
    }
    if (k == "condition") {
      std::int64_t v = 0;
      if (!get_i64(fv, v)) return false;
      condition = v;
      return true;
    }
    if (k == "plan") return get_sv(fv, plan_s);
    if (k == "capabilities") {
      has_caps = true;
      caps_start = out.views.size();
      return parse_string_array(fv, out.views, caps_len);
    }
    if (k == "subscribed") {
      has_subs = true;
      subs_start = out.views.size();
      return parse_string_array(fv, out.views, subs_len);
    }
    if (k == "state") return get_sv(fv, state_s);
    if (k == "code") return get_sv(fv, code_s);
    if (k == "message") return get_sv(fv, message_s);
    if (k == "id") return get_u64(fv, id);
    if (k == "count") {
      std::uint64_t c = 0;
      if (!get_u64(fv, c)) return false;
      count = static_cast<std::uint32_t>(c);
      return true;
    }
    if (k == "warning") {
      object wobj;
      if (fv.get_object().get(wobj) != simdjson::SUCCESS) return false;
      return for_each_field(wobj, [&](std::string_view wk, value& wv) -> bool {
        if (wk == "code") return get_sv(wv, code_s);
        if (wk == "dropped") return get_i64(wv, dropped);
        return true;
      });
    }
    if (k == "error") {
      object eobj;
      if (fv.get_object().get(eobj) != simdjson::SUCCESS) return false;
      return for_each_field(eobj, [&](std::string_view ek, value& ev) -> bool {
        if (ek == "code") return get_sv(ev, code_s);
        if (ek == "message") return get_sv(ev, message_s);
        return true;
      });
    }
    if (k == "options" || k == "rows") {
      std::size_t n = 0;
      if (!parse_chain_rows(fv, out.chain_rows, n)) return false;
      if (count == 0) count = static_cast<std::uint32_t>(n);
      return true;
    }
    return true;  // unknown fields are ignored (raw_json() stays available)
  });
  if (!ok) return false;

  std::string_view raw;
  if (obj.raw_json().get(raw) == simdjson::SUCCESS) out.raw = raw;

  if (type == "tick") {
    out.kind = FrameKind::Tick;
    out.tick.symbol = symbol;
    out.tick.price = price;
    out.tick.size = size;
    out.tick.side = side_from(side_s);
    out.tick.exch = exch;
    out.tick.ts = ts;
    out.tick.tsu = tsu;
    out.tick.raw = out.raw;
  } else if (type == "bbo") {
    out.kind = FrameKind::Bbo;
    out.bbo.symbol = symbol;
    out.bbo.bid = bid;
    out.bbo.ask = ask;
    out.bbo.bid_size = bid_size;
    out.bbo.ask_size = ask_size;
    out.bbo.ts = ts;
    out.bbo.tsu = tsu;
    out.bbo.raw = out.raw;
  } else if (type == "book") {
    out.kind = FrameKind::Book;
    out.book.symbol = symbol;
    if (has_bids && bids_len > 0) out.book.bids = std::span<const Level>(out.levels.data() + bids_start, bids_len);
    if (has_asks && asks_len > 0) out.book.asks = std::span<const Level>(out.levels.data() + asks_start, asks_len);
    out.book.imbalance = imbalance;
    out.book.ts = ts;
    out.book.raw = out.raw;
  } else if (type == "l3") {
    out.kind = FrameKind::L3;
    out.l3.symbol = symbol;
    out.l3.contract = contract;
    out.l3.order_id = order_id;
    out.l3.action = l3_action_from(action_s);
    out.l3.side = book_side_from(side_s);
    out.l3.price = price;
    out.l3.size = size;
    out.l3.priority = priority;
    out.l3.seq = seq;
    out.l3.ord = ord;
    out.l3.snap = snap;
    out.l3.snap_i = static_cast<std::int32_t>(snap_i);
    out.l3.snap_rows = static_cast<std::int32_t>(snap_rows);
    out.l3.inferred = inferred;
    out.l3.ts = ts;
    out.l3.ns = ns;
    out.l3.raw = out.raw;
  } else if (type == "option_trade") {
    out.kind = FrameKind::OptionTrade;
    out.option_trade.symbol = symbol;
    out.option_trade.expiry = expiry;
    out.option_trade.strike = strike;
    out.option_trade.right = right;
    out.option_trade.occ = occ;
    out.option_trade.ts = ts;
    out.option_trade.price = price;
    out.option_trade.size = size;
    out.option_trade.bid = bid;
    out.option_trade.bid_size = bid_size;
    out.option_trade.ask = ask;
    out.option_trade.ask_size = ask_size;
    out.option_trade.quote_ts = quote_ts;
    out.option_trade.at = trade_at_from(at_s);
    out.option_trade.exchange = static_cast<std::int32_t>(exchange);
    out.option_trade.condition = static_cast<std::int32_t>(condition);
    out.option_trade.seq = seq;
    out.option_trade.raw = out.raw;
  } else if (type == "flash") {
    out.kind = FrameKind::Flash;
    out.flash.symbol = symbol;
    out.flash.raw = out.raw;
  } else if (type == "chain" || type == "options" || type == "option_chain") {
    out.kind = FrameKind::OptionChain;
    out.chain.symbol = symbol;
    out.chain.count = count == 0 ? static_cast<std::uint32_t>(out.chain_rows.size()) : count;
    if (!out.chain_rows.empty()) {
      out.chain.rows = std::span<const OptionChainRow>(out.chain_rows.data(), out.chain_rows.size());
    }
    out.chain.raw = out.raw;
  } else if (type == "welcome") {
    out.kind = FrameKind::Welcome;
    out.welcome.plan = plan_s;
    if (has_caps && caps_len > 0) {
      out.welcome.capabilities = std::span<const std::string_view>(out.views.data() + caps_start, caps_len);
    }
    if (has_subs && subs_len > 0) {
      out.welcome.subscribed = std::span<const std::string_view>(out.views.data() + subs_start, subs_len);
    }
    out.welcome.raw = out.raw;
  } else if (type == "subscribed") {
    out.kind = FrameKind::Subscribed;
    out.subscribed.raw = out.raw;
  } else if (type == "feed") {
    out.kind = FrameKind::Feed;
    out.feed.state = state_s;
    out.feed.raw = out.raw;
  } else if (type == "warning") {
    out.kind = FrameKind::Warning;
    out.warning.code = code_s;
    out.warning.dropped = dropped;
    out.warning.raw = out.raw;
  } else if (type == "error") {
    out.kind = FrameKind::Error;
    out.error.code = code_s;
    out.error.message = message_s;
    out.error.raw = out.raw;
  } else if (type == "pong") {
    out.kind = FrameKind::Pong;
    out.pong.id = id;
    out.pong.raw = out.raw;
  } else if (type == "ping") {
    out.kind = FrameKind::Ping;
  } else {
    out.kind = FrameKind::Unknown;
  }
  return true;
}

}  // namespace

FrameParser::FrameParser() = default;
FrameParser::~FrameParser() = default;

bool FrameParser::parse_message(char* data, std::size_t len, std::size_t capacity,
                                const Sink& sink, std::string& error) {
  document doc;
  if (auto e = parser_.iterate(data, len, capacity).get(doc); e != simdjson::SUCCESS) {
    error = simdjson::error_message(e);
    return false;
  }
  json_type t;
  if (auto e = doc.type().get(t); e != simdjson::SUCCESS) {
    error = simdjson::error_message(e);
    return false;
  }
  if (t == json_type::object) {
    object obj;
    if (auto e = doc.get_object().get(obj); e != simdjson::SUCCESS) {
      error = simdjson::error_message(e);
      return false;
    }
    if (!parse_object(obj, frame_)) {
      error = "malformed frame object";
      return false;
    }
    sink(frame_);
    return true;
  }
  if (t == json_type::array) {
    array arr;
    if (auto e = doc.get_array().get(arr); e != simdjson::SUCCESS) {
      error = simdjson::error_message(e);
      return false;
    }
    for (auto res : arr) {
      value ev;
      if (std::move(res).get(ev) != simdjson::SUCCESS) {
        error = "malformed array element";
        return false;
      }
      object obj;
      if (auto e = ev.get_object().get(obj); e != simdjson::SUCCESS) {
        error = "array element is not an object";
        return false;
      }
      if (!parse_object(obj, frame_)) {
        error = "malformed frame object";
        return false;
      }
      sink(frame_);
    }
    return true;
  }
  error = "message is neither object nor array";
  return false;
}

}  // namespace tickstream::detail
