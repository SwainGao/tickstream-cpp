#include "frame_parser.hpp"

#include <algorithm>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstring>
#include <limits>
#include <span>
#include <string>
#include <utility>

#if defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace tickstream::detail {
namespace {

static_assert(std::endian::native == std::endian::little, "tickstream SWAR requires little-endian");

using simdjson::ondemand::array;
using simdjson::ondemand::document;
using simdjson::ondemand::field;
using simdjson::ondemand::json_type;
using simdjson::ondemand::object;
using simdjson::ondemand::value;

// ---------------------------------------------------------------------------
// simdjson on-demand helpers
// ---------------------------------------------------------------------------

inline bool consume_null(value& v) {
  bool is_null = false;
  if (v.is_null().get(is_null) == simdjson::SUCCESS && is_null) return true;
  return false;
}

inline bool get_double(value v, double& out) {
  double d = 0;
  if (v.get_double().get(d) != simdjson::SUCCESS) return false;
  out = d;
  return true;
}

inline bool get_opt_double(value v, double& out) {
  if (consume_null(v)) return true;
  return get_double(v, out);
}

inline bool is_digit(char c) noexcept { return static_cast<unsigned>(c - '0') <= 9u; }

// Cold path for integer fields written as JSON decimals/exponents. Going via
// double would silently change 9007199254740993.0 or accept rounded fractions.
// Keep at most 19 significant digits and account for trailing zeros by scale.
bool decimal_i64(const char*& p, const char* e, std::int64_t& out) noexcept {
  const bool neg = p < e && *p == '-';
  if (neg) ++p;
  if (p == e || !is_digit(*p) || (*p == '0' && e - p > 1 && is_digit(p[1]))) return false;
  char digits[20];
  char* first = digits + neg;
  if (neg) digits[0] = '-';
  std::int64_t n = 0, significant = 0;
  auto scan = [&] {
    while (p < e && is_digit(*p)) {
      if (*p != '0' || n != 0) {
        if (n < 19) first[n] = *p;
        ++n;
        if (*p != '0') significant = n;
      }
      ++p;
    }
  };
  scan();
  std::int64_t fraction = 0;
  if (p < e && *p == '.') {
    const char* start = ++p;
    scan();
    fraction = p - start;
    if (!fraction) return false;
  }
  std::int64_t exponent = 0;
  if (p < e && (*p == 'e' || *p == 'E')) {
    ++p;
    const bool minus = p < e && *p == '-';
    if (minus || (p < e && *p == '+')) ++p;
    if (p == e || !is_digit(*p)) return false;
    while (p < e && is_digit(*p)) {
      // Larger than any possible simdjson document length.
      if (exponent < (1LL << 32)) exponent = 10 * exponent + (*p - '0');
      ++p;
    }
    if (minus) exponent = -exponent;
  }
  if (!n) {
    out = 0;
    return true;
  }
  const auto width = n - fraction + exponent;
  if (width < significant || width > 19) return false;
  for (; n < width; ++n) first[n] = '0';
  return std::from_chars(digits, first + width, out).ec == std::errc{};
}

inline bool get_i64(value v, std::int64_t& out) {
  if (v.get_int64().get(out) == simdjson::SUCCESS) return true;
  auto token = v.raw_json_token();
  const char* p = token.data();
  const char* e = p + token.size();
  if (!decimal_i64(p, e, out)) return false;
  while (p < e && (*p == ' ' || *p == '\n' || *p == '\t' || *p == '\r')) ++p;
  return p == e;
}

inline bool get_opt_i64(value v, std::int64_t& out) {
  if (consume_null(v)) return true;
  return get_i64(v, out);
}

inline bool get_opt_bool(value v, bool& out) {
  if (consume_null(v)) return true;
  bool b = false;
  if (v.get_bool().get(b) != simdjson::SUCCESS) return false;
  out = b;
  return true;
}

inline bool get_opt_sv(value v, std::string_view& out) {
  if (consume_null(v)) return true;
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
    if (key.find('\\') != std::string_view::npos &&
        fld.unescaped_key().get(key) != simdjson::SUCCESS) return false;
    if (!fn(key, fld.value())) return false;
  }
  return true;
}

// ---------------------------------------------------------------------------
// SWAR exact number scanners (zero UB, 0-ULP Clinger parity with strtod)
// ---------------------------------------------------------------------------

inline std::uint64_t load_u64(const char* p) noexcept {
  std::uint64_t v;
  std::memcpy(&v, p, 8);
  return v;
}

// Exact non-ASCII-safe SWAR non-digit mask: bit 7 is set for every byte NOT in
// ['0'..'9']. Zero cross-byte carry for all 256 byte values (max lo+0x76 = 0xF5).
inline std::uint64_t nondigit_mask(std::uint64_t v) noexcept {
  const std::uint64_t hi = v & 0x8080808080808080ULL;
  const std::uint64_t lo = v & 0x7F7F7F7F7F7F7F7FULL;
  return (((lo ^ 0x3030303030303030ULL) + 0x7676767676767676ULL) | hi) & 0x8080808080808080ULL;
}

// Convert the k leading ASCII digits (1..8) to numeric bytes, shifting
// away all following input. Zero bits are already numeric left padding.
inline std::uint64_t parse_k_digits(std::uint64_t v, int k) noexcept {
  const std::uint64_t mask = 0x000000FF000000FFULL;
  const std::uint64_t mul1 = 0x000F424000000064ULL;
  const std::uint64_t mul2 = 0x0000271000000001ULL;
  v = (v ^ 0x3030303030303030ULL) << (8 * (8 - k));
  v = (v * 10) + (v >> 8);
  return (((v & mask) * mul1) + (((v >> 16) & mask) * mul2)) >> 32;
}

static constexpr std::uint64_t kIntPow10[9] = {
    1ULL,      10ULL,      100ULL,      1000ULL,      10000ULL,
    100000ULL, 1000000ULL, 10000000ULL, 100000000ULL,
};

static constexpr double kPow10[9] = {
    1.0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8,
};

inline bool parse_int_slow(const char*& p, const char* e, std::int64_t& out) noexcept {
  const char* first = p + (p < e && *p == '-');
  if (e - first > 1 && *first == '0' && is_digit(first[1])) return false;
  auto res = std::from_chars(p, e, out);
  if (res.ptr < e && (*res.ptr == '.' || *res.ptr == 'e' || *res.ptr == 'E')) {
    return decimal_i64(p, e, out);
  }
  if (res.ec != std::errc{}) return false;
  p = res.ptr;
  return true;
}

// Fast exact integer scanner handling up to 16 digits via 2x 8-digit SWAR chunks.
// Never reads past `e`. Zero lookup-table OOB, zero floating-point conversion.
inline bool parse_int_exact(const char*& p, const char* e, std::int64_t& out) noexcept {
  const char* start = p;
  if (p >= e) return false;
  bool neg = false;
  if (*p == '-') {
    neg = true;
    ++p;
    if (p >= e) return false;
  } else if (*p == '+') {
    return false;
  }
  if (e - p < 8) {
    p = start;
    return parse_int_slow(p, e, out);
  }
  const std::uint64_t v1 = load_u64(p);
  const std::uint64_t m1 = nondigit_mask(v1);
  const int k1 = m1 ? (std::countr_zero(m1) >> 3) : 8;
  if (k1 == 0) return false;
  if (k1 > 1 && *p == '0') return false;  // leading zero (e.g. 01)
  std::uint64_t value = parse_k_digits(v1, k1);
  p += k1;

  if (k1 == 8 && p < e && is_digit(*p)) {
    if (e - p >= 8) {
      const std::uint64_t v2 = load_u64(p);
      const std::uint64_t m2 = nondigit_mask(v2);
      const int k2 = m2 ? (std::countr_zero(m2) >> 3) : 8;
      value = value * kIntPow10[k2] + parse_k_digits(v2, k2);
      p += k2;
    } else {
      int k2 = 0;
      while (p < e && is_digit(*p)) {
        value = value * 10ULL + static_cast<std::uint64_t>(*p - '0');
        ++p;
        ++k2;
      }
      (void)k2;
    }
    if (p < e && is_digit(*p)) {
      p = start;
      return parse_int_slow(p, e, out);
    }
  }

  if (p < e && (*p == '.' || *p == 'e' || *p == 'E')) {
    p = start;
    return parse_int_slow(p, e, out);
  }
  out = neg ? -static_cast<std::int64_t>(value) : static_cast<std::int64_t>(value);
  return true;
}

// Bit-exact 0-ULP Clinger double scanner.
// For <=15 total digits and <=8 fractional digits, both `mant` (< 10^15 < 2^53)
// and `10^frac_digits` are exact in IEEE-754 double, so a single division yields
// the exact correctly-rounded binary64 value matching strtod/from_chars/simdjson.
// Never reads past `e`.
inline bool parse_double_exact(const char*& p, const char* e, double& out) noexcept {
  const char* start = p;
  if (p >= e) return false;
  bool neg = false;
  if (*p == '-') {
    neg = true;
    ++p;
    if (p >= e) return false;
  } else if (*p == '+') {
    return false;
  }

  std::uint64_t mant = 0;
  int int_digits = 0;
  if (e - p >= 8) {
    const std::uint64_t v = load_u64(p);
    const std::uint64_t m = nondigit_mask(v);
    const int k = m ? (std::countr_zero(m) >> 3) : 8;
    if (k == 0) return false;
    if (k > 1 && *p == '0') return false;  // leading zero
    mant = parse_k_digits(v, k);
    int_digits = k;
    p += k;
    if (k == 8 && p < e && is_digit(*p)) {
      // >8 integer digits: read remaining up to 15 total digits.
      while (p < e && is_digit(*p)) {
        if (int_digits >= 15) {
          // from_chars accepts "123...456." and "123...456.e1"; JSON does not.
          while (p < e && is_digit(*p)) ++p;
          if (p < e && *p == '.' && (e - p < 2 || !is_digit(p[1]))) return false;
          auto res = std::from_chars(start, e, out);
          if (res.ec != std::errc() || !std::isfinite(out)) return false;
          p = res.ptr;
          return true;
        }
        mant = mant * 10ULL + static_cast<std::uint64_t>(*p - '0');
        ++int_digits;
        ++p;
      }
    }
  } else {
    if (!is_digit(*p)) return false;
    if (*p == '0' && p + 1 < e && is_digit(p[1])) return false;
    while (p < e && is_digit(*p)) {
      mant = mant * 10ULL + static_cast<std::uint64_t>(*p - '0');
      ++int_digits;
      ++p;
    }
  }

  int frac_digits = 0;
  std::uint64_t frac = 0;
  if (p < e && *p == '.') {
    ++p;
    if (p >= e || !is_digit(*p)) return false;  // trailing '.' is invalid JSON
    if (e - p >= 8) {
      const std::uint64_t vf = load_u64(p);
      const std::uint64_t mf = nondigit_mask(vf);
      const int kf = mf ? (std::countr_zero(mf) >> 3) : 8;
      frac = parse_k_digits(vf, kf);
      frac_digits = kf;
      p += kf;
      if (kf == 8 && p < e && is_digit(*p)) {
        p = start;
        auto res = std::from_chars(p, e, out);
        if (res.ec != std::errc() || !std::isfinite(out)) return false;
        p = res.ptr;
        return true;
      }
    } else {
      while (p < e && is_digit(*p)) {
        frac = frac * 10ULL + static_cast<std::uint64_t>(*p - '0');
        ++frac_digits;
        ++p;
      }
    }
  }

  if (p < e && (*p == 'e' || *p == 'E')) {
    p = start;
    auto res = std::from_chars(p, e, out);
    if (res.ec != std::errc() || !std::isfinite(out)) return false;
    p = res.ptr;
    return true;
  }

  if (int_digits + frac_digits > 15 || frac_digits > 8) {
    p = start;
    auto res = std::from_chars(p, e, out);
    if (res.ec != std::errc() || !std::isfinite(out)) return false;
    p = res.ptr;
    return true;
  }

  double val;
  if (frac_digits == 0) {
    val = static_cast<double>(mant);
  } else {
    const std::uint64_t combined = mant * kIntPow10[frac_digits] + frac;
    val = static_cast<double>(combined) / kPow10[frac_digits];
  }
  out = neg ? -val : val;
  return true;
}

// ---------------------------------------------------------------------------
// Enum conversion helpers
// ---------------------------------------------------------------------------

Side side_from(std::string_view s) noexcept {
  if (s == "buy") return Side::Buy;
  if (s == "sell") return Side::Sell;
  return Side::Unknown;
}

BookSide book_side_from(std::string_view s) noexcept {
  if (s == "bid") return BookSide::Bid;
  if (s == "ask") return BookSide::Ask;
  return BookSide::Unknown;
}

L3Action l3_action_from(std::string_view s) noexcept {
  if (s == "new") return L3Action::New;
  if (s == "change") return L3Action::Change;
  if (s == "delete") return L3Action::Delete;
  return L3Action::Unknown;
}

TradeAt trade_at_from(std::string_view s) noexcept {
  if (s == "ask") return TradeAt::Ask;
  if (s == "bid") return TradeAt::Bid;
  if (s == "mid") return TradeAt::Mid;
  return TradeAt::None;
}

// ---------------------------------------------------------------------------
// simdjson on-demand array/row parsers
// ---------------------------------------------------------------------------

bool parse_levels(value v, std::vector<Level>& out, std::size_t& count) {
  count = 0;
  array arr;
  if (v.get_array().get(arr) != simdjson::SUCCESS) return false;
  std::string_view raw;
  if (arr.raw_json().get(raw) != simdjson::SUCCESS) return false;

  const char* p = raw.data();
  const char* const e = p + raw.size();
  auto skip_ws = [&] {
    while (p < e && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) ++p;
  };
  skip_ws();
  if (p >= e || *p != '[') return false;
  ++p;
  skip_ws();
  if (p < e && *p == ']') {
    ++p;
    return true;
  }
  if (!out.capacity()) out.reserve(32);
  while (true) {
    skip_ws();
    if (p >= e || *p != '[') return false;
    ++p;
    skip_ws();
    double price = 0;
    if (!parse_double_exact(p, e, price)) return false;
    skip_ws();
    if (p >= e || *p != ',') return false;
    ++p;
    skip_ws();
    std::int64_t size = 0;
    if (!parse_int_exact(p, e, size)) return false;
    skip_ws();
    if (p >= e || *p != ']') return false;
    ++p;
    out.push_back(Level{price, size});
    ++count;
    skip_ws();
    if (p >= e) return false;
    if (*p == ',') {
      ++p;
      continue;
    }
    if (*p == ']') {
      ++p;
      return true;
    }
    return false;
  }
}

bool parse_string_array(value v, std::vector<std::string_view>& out, std::size_t& count) {
  count = 0;
  return for_each_element(v, [&](value ev) -> bool {
    std::string_view s;
    if (ev.get_string().get(s) != simdjson::SUCCESS) return false;
    out.push_back(s);
    ++count;
    return true;
  });
}

bool parse_chain_row(value v, OptionChainRow& row) {
  object robj;
  if (v.get_object().get(robj) != simdjson::SUCCESS) return false;
  bool has_primary_iv = false;
  const bool ok = for_each_field(robj, [&](std::string_view k, value& fv) -> bool {
    auto opt_double = [&](std::optional<double>& slot) -> bool {
      if (consume_null(fv)) return true;
      double d = 0;
      if (!get_double(fv, d)) return false;
      slot = d;
      return true;
    };
    switch (k.size()) {
      case 2:
        if (k == "iv") {
          if (consume_null(fv)) return true;
          double d = 0;
          if (!get_double(fv, d)) return false;
          row.iv = d;
          has_primary_iv = true;
          return true;
        }
        return true;
      case 3:
        if (k == "bid") return opt_double(row.bid);
        if (k == "ask") return opt_double(row.ask);
        if (k == "rho") return opt_double(row.rho);
        return true;
      case 4:
        if (k == "last") return opt_double(row.last);
        if (k == "vega") return opt_double(row.vega);
        if (k == "veta") return opt_double(row.veta);
        return true;
      case 5:
        if (k == "right") return get_opt_sv(fv, row.right);
        if (k == "delta") return opt_double(row.delta);
        if (k == "gamma") return opt_double(row.gamma);
        if (k == "theta") return opt_double(row.theta);
        if (k == "vanna") return opt_double(row.vanna);
        if (k == "charm") return opt_double(row.charm);
        if (k == "vomma") return opt_double(row.vomma);
        if (k == "bidIv" || k == "midIv") {
          if (has_primary_iv) return true;
          if (consume_null(fv)) return true;
          double d = 0;
          if (!get_double(fv, d)) return false;
          if (!row.iv.has_value()) row.iv = d;
          return true;
        }
        return true;
      case 6:
        if (k == "strike") return get_opt_double(fv, row.strike);
        if (k == "expiry") return get_opt_sv(fv, row.expiry);
        if (k == "volume") return opt_double(row.volume);
        return true;
      case 7:
        if (k == "ivError") return opt_double(row.iv_error);
        return true;
      case 8:
        if (k == "iv_error") return opt_double(row.iv_error);
        return true;
      case 10:
        if (k == "expiration") return get_opt_sv(fv, row.expiry);
        return true;
      case 11:
        if (k == "implied_vol") {
          if (has_primary_iv) return true;
          if (consume_null(fv)) return true;
          double d = 0;
          if (!get_double(fv, d)) return false;
          if (!row.iv.has_value()) row.iv = d;
          return true;
        }
        return true;
      case 12:
        if (k == "openInterest") return opt_double(row.open_interest);
        return true;
      case 13:
        if (k == "open_interest") return opt_double(row.open_interest);
        return true;
      default:
        return true;
    }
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

// ---------------------------------------------------------------------------
// simdjson on-demand full object parser (switch-on-length key dispatch)
// ---------------------------------------------------------------------------

bool parse_object(object& obj, ParsedFrame& out) {
  out.clear();

  std::string_view type, symbol, side_s, exch, contract, order_id, action_s, right, expiry, occ,
      at_s, plan_s, state_s, code_s, message_s, channel_s, requires_s;
  double price = 0, bid = 0, ask = 0, imbalance = 0, strike = 0;
  std::int64_t size = 0, ts = 0, tsu = 0, priority = 0, seq = 0, ord = 0, ns = 0, bid_size = 0,
               ask_size = 0, quote_ts = 0, dropped = 0, snap_i = 0, snap_rows = 0, exchange = 0,
               condition = 0;
  bool snap = false, inferred = false, has_id = false;
  std::uint64_t id = 0;
  std::uint64_t count = 0;
  bool invalid_count = false;
  bool has_bids = false, has_asks = false, has_caps = false, has_subs = false;
  bool has_sym_array = false;
  std::size_t syms_start = 0, syms_len = 0;
  bool has_welcome_caps = false, has_welcome_futures = false, has_welcome_options = false;
  bool w_cap_ticks = false, w_cap_book = false, w_cap_l3 = false, w_cap_delayed = false;
  double w_cap_hist = 0.0;
  std::string_view w_futures_plan;
  bool w_futures_delayed = false;
  std::string_view w_options_plan;
  std::int64_t w_options_level = 0;
  bool w_options_chain = false, w_options_trades = false, w_options_delayed = false;
  double w_options_hist = 0.0;
  std::size_t bids_start = 0, bids_len = 0, asks_start = 0, asks_len = 0;
  std::size_t caps_start = 0, caps_len = 0, subs_start = 0, subs_len = 0;

  bool ok = for_each_field(obj, [&](std::string_view k, value& fv) -> bool {
    switch (k.size()) {
      case 2:
        if (k == "ts") return get_opt_i64(fv, ts);
        if (k == "ns") return get_opt_i64(fv, ns);
        if (k == "at") return get_opt_sv(fv, at_s);
        if (k == "id") {
          if (consume_null(fv)) return true;
          std::uint64_t tmp = 0;
          if (fv.get_uint64().get(tmp) == simdjson::SUCCESS) {
            id = tmp;
            has_id = true;
          }
          return true;
        }
        return true;
      case 3:
        if (k == "tsu") return get_opt_i64(fv, tsu);
        if (k == "bid") return get_opt_double(fv, bid);
        if (k == "ask") return get_opt_double(fv, ask);
        if (k == "seq") return get_opt_i64(fv, seq);
        if (k == "ord") return get_opt_i64(fv, ord);
        if (k == "occ") return get_opt_sv(fv, occ);
        return true;
      case 4:
        if (k == "type") return get_opt_sv(fv, type);
        if (k == "size") return get_opt_i64(fv, size);
        if (k == "side") return get_opt_sv(fv, side_s);
        if (k == "exch") return get_opt_sv(fv, exch);
        if (k == "bids") {
          if (consume_null(fv)) return true;
          has_bids = true;
          bids_start = out.levels.size();
          return parse_levels(fv, out.levels, bids_len);
        }
        if (k == "asks") {
          if (consume_null(fv)) return true;
          has_asks = true;
          asks_start = out.levels.size();
          return parse_levels(fv, out.levels, asks_len);
        }
        if (k == "snap") return get_opt_bool(fv, snap);
        if (k == "plan") return get_opt_sv(fv, plan_s);
        if (k == "code") return get_opt_sv(fv, code_s);
        if (k == "caps") {
          if (consume_null(fv)) return true;
          object cobj;
          if (fv.get_object().get(cobj) != simdjson::SUCCESS) return false;
          has_welcome_caps = true;
          return for_each_field(cobj, [&](std::string_view ck, value& cv) -> bool {
            if (ck == "ticks") return get_opt_bool(cv, w_cap_ticks);
            if (ck == "book") return get_opt_bool(cv, w_cap_book);
            if (ck == "l3") return get_opt_bool(cv, w_cap_l3);
            if (ck == "delayed") return get_opt_bool(cv, w_cap_delayed);
            if (ck == "history_years") return get_opt_double(cv, w_cap_hist);
            return true;
          });
        }
        if (k == "rows") {
          if (consume_null(fv)) return true;
          simdjson::ondemand::json_type jt;
          if (fv.type().get(jt) != simdjson::SUCCESS) return false;
          if (jt == simdjson::ondemand::json_type::array) {
            std::size_t n = 0;
            if (!parse_chain_rows(fv, out.chain_rows, n)) return false;
            if (count == 0) count = static_cast<std::uint32_t>(n);
          }
          return true;
        }
        return true;
      case 5:
        if (k == "price") return get_opt_double(fv, price);
        if (k == "right") return get_opt_sv(fv, right);
        if (k == "state") return get_opt_sv(fv, state_s);
        if (k == "count") {
          if (consume_null(fv)) return true;
          // The type may arrive later; other frame types can use their own count.
          invalid_count = fv.get_uint64().get(count) != simdjson::SUCCESS;
          return true;
        }
        if (k == "error") {
          if (consume_null(fv)) return true;
          object eobj;
          if (fv.get_object().get(eobj) != simdjson::SUCCESS) return false;
          return for_each_field(eobj, [&](std::string_view ek, value& ev) -> bool {
            if (ek == "code") return get_opt_sv(ev, code_s);
            if (ek == "message") return get_opt_sv(ev, message_s);
            if (ek == "symbol") return get_opt_sv(ev, symbol);
            if (ek == "requires") return get_opt_sv(ev, requires_s);
            return true;
          });
        }
        return true;
      case 6:
        if (k == "symbol") return get_opt_sv(fv, symbol);
        if (k == "action") return get_opt_sv(fv, action_s);
        if (k == "snap_i") return get_opt_i64(fv, snap_i);
        if (k == "expiry") return get_opt_sv(fv, expiry);
        if (k == "strike") return get_opt_double(fv, strike);
        return true;
      case 7:
        if (k == "bidSize") return get_opt_i64(fv, bid_size);
        if (k == "askSize") return get_opt_i64(fv, ask_size);
        if (k == "quoteTs") return get_opt_i64(fv, quote_ts);
        if (k == "channel") return get_opt_sv(fv, channel_s);
        if (k == "symbols") {
          if (consume_null(fv)) return true;
          simdjson::ondemand::json_type jt;
          if (fv.type().get(jt) != simdjson::SUCCESS) return false;
          if (jt != simdjson::ondemand::json_type::array) return true;
          has_sym_array = true;
          syms_start = out.views.size();
          return parse_string_array(fv, out.views, syms_len);
        }
        if (k == "message") return get_opt_sv(fv, message_s);
        if (k == "dropped") return get_opt_i64(fv, dropped);
        if (k == "warning") {
          if (consume_null(fv)) return true;
          object wobj;
          if (fv.get_object().get(wobj) != simdjson::SUCCESS) return false;
          return for_each_field(wobj, [&](std::string_view wk, value& wv) -> bool {
            if (wk == "code") return get_opt_sv(wv, code_s);
            if (wk == "dropped") return get_opt_i64(wv, dropped);
            return true;
          });
        }
        if (k == "options") {
          if (consume_null(fv)) return true;
          simdjson::ondemand::json_type jt;
          if (fv.type().get(jt) != simdjson::SUCCESS) return false;
          if (jt == simdjson::ondemand::json_type::array) {
            std::size_t n = 0;
            if (!parse_chain_rows(fv, out.chain_rows, n)) return false;
            if (count == 0) count = static_cast<std::uint32_t>(n);
          } else if (jt == simdjson::ondemand::json_type::object) {
            object oobj;
            if (fv.get_object().get(oobj) != simdjson::SUCCESS) return false;
            has_welcome_options = true;
            if (!for_each_field(oobj, [&](std::string_view ok, value& ov) -> bool {
                  if (ok == "plan") return get_opt_sv(ov, w_options_plan);
                  if (ok == "level") return get_opt_i64(ov, w_options_level);
                  if (ok == "chain") return get_opt_bool(ov, w_options_chain);
                  if (ok == "trades") return get_opt_bool(ov, w_options_trades);
                  if (ok == "history_years") return get_opt_double(ov, w_options_hist);
                  if (ok == "delayed") return get_opt_bool(ov, w_options_delayed);
                  return true;
                })) {
              return false;
            }
          }
          return true;
        }
        if (k == "futures") {
          if (consume_null(fv)) return true;
          object fobj;
          if (fv.get_object().get(fobj) != simdjson::SUCCESS) return false;
          has_welcome_futures = true;
          return for_each_field(fobj, [&](std::string_view fk, value& fvv) -> bool {
            if (fk == "plan") return get_opt_sv(fvv, w_futures_plan);
            if (fk == "delayed") return get_opt_bool(fvv, w_futures_delayed);
            return true;
          });
        }
        return true;
      case 8:
        if (k == "bid_size") return get_opt_i64(fv, bid_size);
        if (k == "ask_size") return get_opt_i64(fv, ask_size);
        if (k == "contract") return get_opt_sv(fv, contract);
        if (k == "order_id") return get_opt_sv(fv, order_id);
        if (k == "priority") return get_opt_i64(fv, priority);
        if (k == "inferred") return get_opt_bool(fv, inferred);
        if (k == "quote_ts") return get_opt_i64(fv, quote_ts);
        if (k == "exchange") {
          if (consume_null(fv)) return true;
          get_i64(fv, exchange);
          return true;
        }
        if (k == "requires") return get_opt_sv(fv, requires_s);
        return true;
      case 9:
        if (k == "imbalance") return get_opt_double(fv, imbalance);
        if (k == "snap_rows") return get_opt_i64(fv, snap_rows);
        if (k == "condition") {
          if (consume_null(fv)) return true;
          get_i64(fv, condition);
          return true;
        }
        return true;
      case 10:
        if (k == "expiration") return get_opt_sv(fv, expiry);
        if (k == "subscribed") {
          if (consume_null(fv)) return true;
          has_subs = true;
          subs_start = out.views.size();
          return parse_string_array(fv, out.views, subs_len);
        }
        return true;
      case 12:
        if (k == "capabilities") {
          if (consume_null(fv)) return true;
          has_caps = true;
          caps_start = out.views.size();
          return parse_string_array(fv, out.views, caps_len);
        }
        return true;
      default:
        return true;
    }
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
    if (has_bids && bids_len > 0) {
      out.book.bids = std::span<const Level>(out.levels.data() + bids_start, bids_len);
    }
    if (has_asks && asks_len > 0) {
      out.book.asks = std::span<const Level>(out.levels.data() + asks_start, asks_len);
    }
    out.book.imbalance = imbalance;
    out.book.ts = ts;
    out.book.tsu = tsu;
    out.book.raw = out.raw;
  } else if (type == "l3") {
    if (!std::in_range<std::int32_t>(snap_i) || !std::in_range<std::int32_t>(snap_rows)) return false;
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
    if (!std::in_range<std::int32_t>(exchange) || !std::in_range<std::int32_t>(condition)) return false;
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
    out.flash.price = price;
    out.flash.size = size;
    out.flash.raw = out.raw;
  } else if (type == "chain" || type == "options" || type == "option_chain") {
    if (invalid_count || !std::in_range<std::uint32_t>(count)) return false;
    out.kind = FrameKind::OptionChain;
    out.chain.symbol = symbol;
    out.chain.count = count == 0 ? static_cast<std::uint32_t>(out.chain_rows.size())
                                 : static_cast<std::uint32_t>(count);
    if (!out.chain_rows.empty()) {
      out.chain.rows =
          std::span<const OptionChainRow>(out.chain_rows.data(), out.chain_rows.size());
    }
    out.chain.raw = out.raw;
  } else if (type == "welcome") {
    out.kind = FrameKind::Welcome;
    out.welcome.plan = plan_s;
    if (has_caps && caps_len > 0) {
      out.welcome.capabilities =
          std::span<const std::string_view>(out.views.data() + caps_start, caps_len);
    }
    if (has_welcome_caps) {
      out.welcome.has_caps = true;
      out.welcome.caps.ticks = w_cap_ticks;
      out.welcome.caps.book = w_cap_book;
      out.welcome.caps.l3 = w_cap_l3;
      out.welcome.caps.delayed = w_cap_delayed;
      out.welcome.caps.history_years = w_cap_hist;
    }
    if (has_welcome_futures) {
      out.welcome.has_futures = true;
      out.welcome.futures.plan = w_futures_plan;
      out.welcome.futures.delayed = w_futures_delayed;
    }
    if (has_welcome_options) {
      if (!std::in_range<std::int32_t>(w_options_level)) return false;
      out.welcome.has_options = true;
      out.welcome.options.plan = w_options_plan;
      out.welcome.options.level = static_cast<std::int32_t>(w_options_level);
      out.welcome.options.chain = w_options_chain;
      out.welcome.options.trades = w_options_trades;
      out.welcome.options.history_years = w_options_hist;
      out.welcome.options.delayed = w_options_delayed;
    }
    if (has_subs && subs_len > 0) {
      out.welcome.subscribed =
          std::span<const std::string_view>(out.views.data() + subs_start, subs_len);
    }
    out.welcome.raw = out.raw;
  } else if (type == "subscribed") {
    out.kind = FrameKind::Subscribed;
    out.subscribed.channel = channel_s;
    if (has_sym_array && syms_len > 0) {
      out.subscribed.symbols =
          std::span<const std::string_view>(out.views.data() + syms_start, syms_len);
    }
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
    out.error.symbol = symbol;
    out.error.requires_plan = requires_s;
    out.error.raw = out.raw;
  } else if (type == "pong") {
    out.kind = FrameKind::Pong;
    out.pong.id = id;
    out.pong.raw = out.raw;
  } else if (type == "ping") {
    out.kind = FrameKind::Ping;
    out.ping_id = id;
    out.has_ping_id = has_id;
  } else {
    out.kind = FrameKind::Unknown;
  }
  return true;
}

// ---------------------------------------------------------------------------
// Direct compact JSON fast-path scanners (tick, bbo, l3, book)
// Any unexpected token, escape, null, or unknown key returns false and falls
// back cleanly to simdjson on-demand. All state is staged in stack locals.
// ---------------------------------------------------------------------------

struct JsonScanner {
  const char* p;
  const char* e;

  void ws() noexcept {
    while (p < e && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) ++p;
  }
  bool take(char c) noexcept {
    ws();
    if (p < e && *p == c) {
      ++p;
      return true;
    }
    return false;
  }
  // Check the entire quoted key and colon in one bounded comparison.
  // No scanning of key strings; whitespace/escaped keys use simdjson.
  template <std::size_t N>
  bool key(const char (&literal)[N]) noexcept {
    if (static_cast<std::size_t>(e - p) < N - 1 || std::memcmp(p, literal, N - 1)) return false;
    p += N - 1;
    return true;
  }
  bool compact_string(std::string_view& out) noexcept {
    if (p >= e || *p != '"') return false;
    ++p;
    const char* start = p;
    while (p < e && *p != '"') {
      const unsigned char c = static_cast<unsigned char>(*p);
      if (c == '\\' || c < 0x20 || c >= 0x80) return false;
      ++p;
    }
    if (p >= e) return false;
    out = std::string_view(start, static_cast<std::size_t>(p - start));
    ++p;
    return true;
  }
  bool string(std::string_view& out) noexcept {
    ws();
    return compact_string(out);
  }
  bool boolean(bool& out) noexcept {
    ws();
    if (e - p >= 4 && std::memcmp(p, "true", 4) == 0) {
      out = true;
      p += 4;
      return true;
    }
    if (e - p >= 5 && std::memcmp(p, "false", 5) == 0) {
      out = false;
      p += 5;
      return true;
    }
    return false;
  }
  bool number_double(double& out) noexcept {
    ws();
    return parse_double_exact(p, e, out);
  }
  bool number_int(std::int64_t& out) noexcept {
    ws();
    return parse_int_exact(p, e, out);
  }
  bool levels_array(std::vector<Level>& levels, std::size_t& count) {
    count = 0;
    if (p >= e || *p != '[') return false;
    ++p;
    if (p < e && *p == ']') {
      ++p;
      return true;
    }
    const std::size_t base = levels.size();
    // One bounded first allocation, then grow only for actual levels.
    // Trailing extension data must not inflate a per-connection high-water mark.
    if (!levels.capacity()) {
      const auto estimate = static_cast<std::size_t>(e - p) / sizeof(Level);
      levels.reserve(std::bit_ceil(std::clamp<std::size_t>(estimate, 8, 1024)));
    }

    auto fail = [&] {
      levels.resize(base);
      return false;
    };

#if defined(__SSE2__)
    // Reuse offsets while successive digit masks match. The delimiter
    // bytes and leading zeros still have to be checked for every row.
    unsigned layout = 0, used = 0;
    int dot = 0, comma = 0, end = 0;
#endif
    for (;;) {
      // Locate all three separators in parallel, instead of waiting for the
      // integer scan to start the fractional scan and then the size scan.
#if defined(__SSE2__)
      if (e - p >= 24 && *p == '[') {
        const char* digits = p + 1;
        const auto bytes = _mm_loadu_si128(reinterpret_cast<const __m128i*>(digits));
        // Wrap '0'..'9' onto [-128,-119]. Every other byte is greater.
        const auto biased = _mm_add_epi8(bytes, _mm_set1_epi8(80));
        unsigned mask = _mm_movemask_epi8(_mm_cmpgt_epi8(biased, _mm_set1_epi8(-119)));
        if (!used || (mask & used) != layout) {
          const auto original = mask;
          dot = std::countr_zero(mask);
          // Integer prices have only two separators. Represent the absent
          // fractional part by making dot and comma coincide.
          if (dot < 16 && digits[dot] == '.') mask &= mask - 1;
          comma = std::countr_zero(mask);
          mask &= mask - 1;
          end = std::countr_zero(mask);
          used = end < 16 ? (2u << end) - 1u : 0;
          layout = original & used;
        }
        const int frac = comma - dot - 1;
        const int qty = end - comma - 1;
        if (dot >= 1 && dot <= 7 && qty >= 1 && qty <= 7 && end < 16 &&
            (dot == comma || (frac >= 1 && frac <= 7 && digits[dot] == '.')) &&
            digits[comma] == ',' && digits[end] == ']' &&
            (dot == 1 || digits[0] != '0') && (qty == 1 || digits[comma + 1] != '0')) {
          const auto whole = parse_k_digits(load_u64(digits), dot);
          const auto size = parse_k_digits(load_u64(digits + comma + 1), qty);
          double price = static_cast<double>(whole);
          if (dot != comma) {
            const auto part = parse_k_digits(load_u64(digits + dot + 1), frac);
            const auto mant = whole * kIntPow10[frac] + part;  // < 10^14 < 2^53
            price = static_cast<double>(mant) / kPow10[frac];
          }
          levels.push_back({price, static_cast<std::int64_t>(size)});
          ++count;
          p = digits + end + 1;
          const char c = *p++;
          if (c == ',') continue;
          if (c == ']') return true;
          return fail();
        }
        used = 0;
      }
#endif

      if (p >= e || *p != '[') return fail();
      ++p;
      double price = 0.0;
      if (!parse_double_exact(p, e, price)) return fail();
      if (p >= e || *p != ',') return fail();
      ++p;
      std::int64_t size = 0;
      if (!parse_int_exact(p, e, size)) return fail();
      if (p >= e || *p != ']') return fail();
      ++p;
      levels.push_back(Level{price, size});
      ++count;
      if (p >= e) return fail();
      const char c = *p++;
      if (c == ',') continue;
      if (c == ']') return true;
      return fail();
    }
  }
};

bool parse_tick_fields(JsonScanner& s, Tick& t, std::string_view& side_s) noexcept {
  for (;;) {
    s.ws();
    if (s.e - s.p < 2) return false;
    switch (s.p[1]) {
      case 's':
        if (s.key("\"symbol\":")) {
          if (!s.string(t.symbol)) return false;
        } else if (s.key("\"size\":")) {
          if (!s.number_int(t.size)) return false;
        } else if (s.key("\"side\":")) {
          if (!s.string(side_s)) return false;
        } else {
          return false;
        }
        break;
      case 'p':
        if (s.key("\"price\":")) {
          if (!s.number_double(t.price)) return false;
        } else {
          return false;
        }
        break;
      case 'e':
        if (s.key("\"exch\":")) {
          if (!s.string(t.exch)) return false;
        } else {
          return false;
        }
        break;
      case 't':
        if (s.key("\"ts\":")) {
          if (!s.number_int(t.ts)) return false;
        } else if (s.key("\"tsu\":")) {
          if (!s.number_int(t.tsu)) return false;
        } else {
          return false;
        }
        break;
      default: return false;
    }
    if (s.p == s.e) return false;
    const char delimiter = *s.p++;
    if (delimiter == '}') break;
    if (delimiter != ',') return false;
  }
  return true;
}

bool parse_tick_fast(const char* data, std::size_t len, ParsedFrame& out) noexcept {
  JsonScanner s{data + 15, data + len};  // after {"type":"tick",
  Tick t;
  std::string_view side;

  // Consume the usual wire order without the per-field key dispatch. If the
  // layout changes, continue with the unordered scanner at the first mismatch.
  auto field = [&](const auto& key, auto&& read, bool last = false) {
    const char* start = s.p;
    if (s.key(key) && read() && s.p != s.e && (*s.p == ',' || (last && *s.p == '}'))) {
      ++s.p;
      return true;
    }
    s.p = start;
    return false;
  };
  const bool ordered =
      field("\"symbol\":", [&] { return s.compact_string(t.symbol); }) &&
      field("\"price\":", [&] { return parse_double_exact(s.p, s.e, t.price); }) &&
      field("\"size\":", [&] { return parse_int_exact(s.p, s.e, t.size); }) &&
      field("\"side\":", [&] { return s.compact_string(side); }) &&
      field("\"exch\":", [&] { return s.compact_string(t.exch); }) &&
      field("\"ts\":", [&] { return parse_int_exact(s.p, s.e, t.ts); }) &&
      field("\"tsu\":", [&] { return parse_int_exact(s.p, s.e, t.tsu); }, true);
  if ((!ordered || s.p[-1] != '}') && !parse_tick_fields(s, t, side)) return false;
  s.ws();
  if (s.p != s.e) return false;
  t.side = side_from(side);
  t.raw = std::string_view(data, len);
  out.clear();
  out.kind = FrameKind::Tick;
  out.raw = t.raw;
  out.tick = t;
  return true;
}

bool parse_bbo_fast(const char* data, std::size_t len, ParsedFrame& out) noexcept {
  JsonScanner s{data + 14, data + len};  // after {"type":"bbo",
  Bbo b;
  for (;;) {
    s.ws();
    if (s.e - s.p < 2) return false;
    switch (s.p[1]) {
      case 's':
        if (s.key("\"symbol\":")) {
          if (!s.string(b.symbol)) return false;
        } else {
          return false;
        }
        break;
      case 'b':
        if (s.key("\"bid\":")) {
          if (!s.number_double(b.bid)) return false;
        } else if (s.key("\"bid_size\":")) {
          if (!s.number_int(b.bid_size)) return false;
        } else if (s.key("\"bidSize\":")) {
          if (!s.number_int(b.bid_size)) return false;
        } else {
          return false;
        }
        break;
      case 'a':
        if (s.key("\"ask\":")) {
          if (!s.number_double(b.ask)) return false;
        } else if (s.key("\"ask_size\":")) {
          if (!s.number_int(b.ask_size)) return false;
        } else if (s.key("\"askSize\":")) {
          if (!s.number_int(b.ask_size)) return false;
        } else {
          return false;
        }
        break;
      case 't':
        if (s.key("\"ts\":")) {
          if (!s.number_int(b.ts)) return false;
        } else if (s.key("\"tsu\":")) {
          if (!s.number_int(b.tsu)) return false;
        } else {
          return false;
        }
        break;
      default: return false;
    }
    if (s.p == s.e) return false;
    const char delimiter = *s.p++;
    if (delimiter == '}') break;
    if (delimiter != ',') return false;
  }
  s.ws();
  if (s.p != s.e) return false;
  b.raw = std::string_view(data, len);
  out.clear();
  out.kind = FrameKind::Bbo;
  out.raw = b.raw;
  out.bbo = b;
  return true;
}

bool parse_l3_fast(const char* data, std::size_t len, ParsedFrame& out) noexcept {
  JsonScanner s{data + 13, data + len};  // after {"type":"l3",
  L3Event ev;
  std::string_view action_s, side_s;
  std::int64_t snap_i = 0, snap_rows = 0;
  for (;;) {
    s.ws();
    if (s.e - s.p < 2) return false;
    switch (s.p[1]) {
      case 's':
        if (s.key("\"symbol\":")) {
          if (!s.string(ev.symbol)) return false;
        } else if (s.key("\"side\":")) {
          if (!s.string(side_s)) return false;
        } else if (s.key("\"size\":")) {
          if (!s.number_int(ev.size)) return false;
        } else if (s.key("\"seq\":")) {
          if (!s.number_int(ev.seq)) return false;
        } else if (s.key("\"snap\":")) {
          if (!s.boolean(ev.snap)) return false;
        } else if (s.key("\"snap_i\":")) {
          if (!s.number_int(snap_i)) return false;
        } else if (s.key("\"snap_rows\":")) {
          if (!s.number_int(snap_rows)) return false;
        } else {
          return false;
        }
        break;
      case 'c':
        if (s.key("\"contract\":")) {
          if (!s.string(ev.contract)) return false;
        } else {
          return false;
        }
        break;
      case 'o':
        if (s.key("\"order_id\":")) {
          if (!s.string(ev.order_id)) return false;
        } else if (s.key("\"ord\":")) {
          if (!s.number_int(ev.ord)) return false;
        } else {
          return false;
        }
        break;
      case 'a':
        if (s.key("\"action\":")) {
          if (!s.string(action_s)) return false;
        } else {
          return false;
        }
        break;
      case 'p':
        if (s.key("\"price\":")) {
          if (!s.number_double(ev.price)) return false;
        } else if (s.key("\"priority\":")) {
          if (!s.number_int(ev.priority)) return false;
        } else {
          return false;
        }
        break;
      case 'i':
        if (s.key("\"inferred\":")) {
          if (!s.boolean(ev.inferred)) return false;
        } else {
          return false;
        }
        break;
      case 't':
        if (s.key("\"ts\":")) {
          if (!s.number_int(ev.ts)) return false;
        } else {
          return false;
        }
        break;
      case 'n':
        if (s.key("\"ns\":")) {
          if (!s.number_int(ev.ns)) return false;
        } else {
          return false;
        }
        break;
      default: return false;
    }
    if (s.p == s.e) return false;
    const char delimiter = *s.p++;
    if (delimiter == '}') break;
    if (delimiter != ',') return false;
  }
  s.ws();
  if (s.p != s.e) return false;
  if (!std::in_range<std::int32_t>(snap_i) || !std::in_range<std::int32_t>(snap_rows)) return false;
  ev.action = l3_action_from(action_s);
  ev.side = book_side_from(side_s);
  ev.snap_i = static_cast<std::int32_t>(snap_i);
  ev.snap_rows = static_cast<std::int32_t>(snap_rows);
  ev.raw = std::string_view(data, len);
  out.clear();
  out.kind = FrameKind::L3;
  out.raw = ev.raw;
  out.l3 = ev;
  return true;
}

bool parse_book_fast(const char* data, std::size_t len, ParsedFrame& out) {
  JsonScanner s{data + 15, data + len};  // after {"type":"book",
  out.clear();

  std::string_view symbol;
  double imbalance = 0;
  std::int64_t ts = 0, tsu = 0;
  bool has_bids = false, has_asks = false;
  std::size_t bids_start = 0, bids_len = 0, asks_start = 0, asks_len = 0;

  while (true) {
    std::string_view key;
    if (!s.string(key) || !s.take(':')) return false;
    switch (key.size()) {
      case 2:
        if (key == "ts") {
          if (!s.number_int(ts)) return false;
        } else {
          return false;
        }
        break;
      case 3:
        if (key == "tsu") {
          if (!s.number_int(tsu)) return false;
        } else {
          return false;
        }
        break;
      case 4:
        if (key == "bids") {
          bids_start = out.levels.size();
          if (!s.levels_array(out.levels, bids_len)) return false;
          has_bids = true;
        } else if (key == "asks") {
          asks_start = out.levels.size();
          if (!s.levels_array(out.levels, asks_len)) return false;
          has_asks = true;
        } else {
          return false;
        }
        break;
      case 6:
        if (key == "symbol") {
          if (!s.string(symbol)) return false;
        } else {
          return false;
        }
        break;
      case 9:
        if (key == "imbalance") {
          if (!s.number_double(imbalance)) return false;
        } else {
          return false;
        }
        break;
      default:
        return false;
    }
    if (s.take(',')) continue;
    if (s.take('}')) break;
    return false;
  }
  s.ws();
  if (s.p != s.e) return false;

  out.kind = FrameKind::Book;
  out.raw = std::string_view(data, len);
  out.book.symbol = symbol;
  if (has_bids && bids_len > 0) {
    out.book.bids = std::span<const Level>(out.levels.data() + bids_start, bids_len);
  }
  if (has_asks && asks_len > 0) {
    out.book.asks = std::span<const Level>(out.levels.data() + asks_start, asks_len);
  }
  out.book.imbalance = imbalance;
  out.book.ts = ts;
  out.book.tsu = tsu;
  out.book.raw = out.raw;
  return true;
}

}  // namespace

FrameParser::FrameParser() = default;
FrameParser::~FrameParser() = default;

bool FrameParser::parse_message_cb(char* data, std::size_t len, std::size_t capacity,
                                   bool (*cb)(void*, ParsedFrame&), void* ctx,
                                   std::string& error) {
  if (len >= 14 && data[0] == '{' && std::memcmp(data, "{\"type\":\"", 9) == 0) {
    const char c10 = data[10];
    if (c10 == 'i' && len >= 16 && std::memcmp(data + 9, "tick\",", 6) == 0) {
      if (parse_tick_fast(data, len, frame_)) {
        cb(ctx, frame_);
        return true;
      }
    } else if (c10 == 'b' && len >= 15 && std::memcmp(data + 9, "bbo\",", 5) == 0) {
      if (parse_bbo_fast(data, len, frame_)) {
        cb(ctx, frame_);
        return true;
      }
    } else if (c10 == '3' && len >= 14 && std::memcmp(data + 9, "l3\",", 4) == 0) {
      if (parse_l3_fast(data, len, frame_)) {
        cb(ctx, frame_);
        return true;
      }
    } else if (c10 == 'o' && len >= 16 && std::memcmp(data + 9, "book\",", 6) == 0) {
      if (parse_book_fast(data, len, frame_)) {
        cb(ctx, frame_);
        return true;
      }
      if (!frame_.levels.empty()) frame_.levels.clear();
    }
  }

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
    cb(ctx, frame_);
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
      if (!cb(ctx, frame_)) return true;  // caller requested early stop (not a parse error)
    }
    return true;
  }
  error = "message is neither object nor array";
  return false;
}

}  // namespace tickstream::detail
