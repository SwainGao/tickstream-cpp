#pragma once

#include <cmath>
#include <limits>
#include <numeric>

#include "tickstream/hybrid_client.hpp"
#include "trade_window.hpp"

namespace tickstream::detail {

// All accesses are serialized by HybridImpl. No callbacks or I/O under that lock.
struct HybridState {
  MarketState value;
  TradeWindow window;
  bool quote_ok = false;

  void gap() noexcept {
    value.gap_detected = true;
    value.trade = {};
    value.quote = {};
    quote_ok = false;
    window.reset();
  }

  bool tick(const Tick& t, std::int64_t recv_ns, std::int64_t utc_us) noexcept {
    if (t.tsu <= 0 || (t.ts && t.ts != t.tsu / 1000000) || t.size <= 0 ||
        !std::isfinite(t.price) || t.price == 0) return false;
    ++value.tick_count;
    window.add(recv_ns / 1000000, t.size, t.side);
    // Do not let an invalid future stamp lock out all subsequent timely data.
    if (t.tsu >= value.trade.ts_us || (value.trade.ts_us > utc_us && t.tsu <= utc_us))
      value.trade = {t.price, t.size, t.side, t.tsu, recv_ns};
    return true;
  }

  bool update_quote(const Quote& q, std::int64_t recv_ns, std::int64_t utc_us) noexcept {
    auto& top = value.quote;
    const auto utc_sec = utc_us / 1000000;
    const bool corrected = top.quote_ts > utc_sec && q.quote_ts <= utc_sec;
    quote_ok = q.quote_ts > 0 && (q.quote_ts >= top.quote_ts || corrected) &&
               q.quote_ts <= std::numeric_limits<std::int64_t>::max() / 1000000 &&
               std::isfinite(q.ask - q.bid) && q.bid != 0 && q.ask != 0 && q.ask > q.bid;
    if (!quote_ok) return false;
    if (top.quote_ts && (top.bid != q.bid || top.ask != q.ask)) ++value.quote_changes;
    ++value.quote_successes;
    top = {q.bid, q.ask, std::midpoint(q.bid, q.ask), q.ask - q.bid, q.price,
           q.quote_ts, q.price_ts, recv_ns, q.delayed || q.delay_secs != 0};
    return true;
  }

  MarketState snapshot(const HybridConfig& config, std::int64_t utc_us, std::int64_t now_ns) const {
    auto s = value;
    const auto vol = window.read(now_ns / 1000000);
    s.volume = {vol.buy, vol.sell, vol.unknown, vol.trades, vol.overflow};
    // Check the source time even on a successful, freshly received HTTP response.
    // Divide nonnegative ages to avoid overflowing when converting a large max_age.
    auto fresh = [&](std::int64_t stamp_us, std::int64_t recv_ns) {
      return stamp_us > 0 && utc_us >= stamp_us && recv_ns > 0 && now_ns >= recv_ns &&
             (utc_us - stamp_us) / 1000 < config.max_age.count() &&
             (now_ns - recv_ns) / 1000000 < config.max_age.count();
    };
    s.trade_fresh = !s.stream_delayed && fresh(s.trade.ts_us, s.trade.recv_ns);
    s.quote_fresh = quote_ok && !s.quote.delayed && !s.stream_delayed &&
                    fresh(s.quote.quote_ts * 1000000, s.quote.recv_ns);
    return s;
  }
};
}  // namespace tickstream::detail
