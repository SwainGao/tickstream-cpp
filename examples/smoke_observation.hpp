#pragma once

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdio>
#include <ranges>
#include <string>
#include <string_view>

#include "tickstream/stream_client.hpp"

namespace ts_smoke {

enum class Status {
  Pass, NoTicks, NoBook, Unconfirmed, ConnectFailed, MissingWelcome, Disconnected,
  RequestFailed, Rejected, StreamError, Warning, UnexpectedSymbol, StreamQuality,
};

constexpr int exit_code(Status status) {
  switch (status) {
    case Status::Pass: return 0;
    case Status::NoTicks:
    case Status::NoBook: return 3;
    default: return 1;
  }
}

constexpr int exit_code(Status a, Status b) {
  const int first = exit_code(a);
  const int second = exit_code(b);
  if (first == 1 || second == 1) return 1;
  return first == 3 || second == 3 ? 3 : 0;
}

inline const char* status_name(Status status) {
  switch (status) {
    case Status::Pass: return "PASS";
    case Status::NoTicks: return "CONFIRMED_NO_TICKS";
    case Status::NoBook: return "CONFIRMED_NO_BOOK";
    case Status::Unconfirmed: return "SUBSCRIPTION_UNCONFIRMED";
    case Status::ConnectFailed: return "CONNECTION_FAILED";
    case Status::MissingWelcome: return "WELCOME_MISSING";
    case Status::Disconnected: return "DISCONNECTED";
    case Status::RequestFailed: return "LOCAL_SUBSCRIPTION_FAILED";
    case Status::Rejected: return "SUBSCRIPTION_REJECTED";
    case Status::StreamError: return "STREAM_ERROR";
    case Status::Warning: return "STREAM_WARNING";
    case Status::UnexpectedSymbol: return "UNEXPECTED_SYMBOL";
    case Status::StreamQuality: return "STREAM_QUALITY_FAILURE";
  }
  return "FAIL";
}

struct Snapshot {
  Status status;
  bool connected;
  bool welcome;
  bool welcome_subscribed;
  bool ticks_ack;
  bool book_ack;
  bool tick;
  bool book;
  int close_code;
  const char* detail;
};

class Observation {
 public:
  explicit Observation(std::string_view symbol, bool want_book = false)
      : symbol_(symbol), want_book_(want_book) {
    for (auto& c : symbol_) {
      if (c >= 'a' && c <= 'z') c = static_cast<char>(c - ('a' - 'A'));
    }
  }

  const std::string& symbol() const { return symbol_; }

  tickstream::StreamHandlers handlers() {
    tickstream::StreamHandlers h;
    h.on_connection = [this](const tickstream::ConnectionEvent& ev) {
      using Phase = tickstream::ConnectionEvent::Phase;
      if (ev.phase == Phase::Connected) connected_ = true;
      if (ev.phase == Phase::Disconnected) {
        close_code_ = ev.close_code;
        fail(connected_ ? Status::Disconnected : Status::ConnectFailed);
      }
    };
    h.on_welcome = [this](const tickstream::Welcome& w) {
      if (contains_symbol(w.subscribed)) welcome_subscribed_ = true;
      welcome_ = true;
    };
    h.on_subscribed = [this](const tickstream::Subscribed& ack) {
      if (!contains_symbol(ack.symbols)) return;
      if (ack.channel == "ticks") ticks_ack_ = true;
      if (want_book_ && ack.channel == "book") book_ack_ = true;
    };
    h.on_tick = [this](const tickstream::Tick& tick) {
      if (tick.symbol != symbol_) {
        fail(Status::UnexpectedSymbol);
      } else if (tick.size > 0 && (tick.ts > 0 || tick.tsu > 0) && std::isfinite(tick.price)) {
        // Quote/level updates also use the ticks channel, but have no trade size.
        tick_ = true;
      }
    };
    if (want_book_) {
      h.on_book = [this](const tickstream::BookFrame& book) {
        if (book.symbol != symbol_) fail(Status::UnexpectedSymbol);
        else book_ = true;
      };
    }
    h.on_error = [this](const tickstream::StreamError& error) {
      if (error.code == "plan_required") fail(Status::Rejected, "plan_required");
      else if (error.code == "unknown_symbol") fail(Status::Rejected, "unknown_symbol");
      else if (error.code == "symbol_limit_reached") fail(Status::Rejected, "symbol_limit_reached");
      else if (error.code == "contract_not_addressable") fail(Status::Rejected, "contract_not_addressable");
      else if (error.code == "too_many_connections") fail(Status::StreamError, "too_many_connections");
      else if (error.code == "config_error") fail(Status::StreamError, "config_error");
      else fail(Status::StreamError, "unrecognized_code");
    };
    h.on_warning = [this](const tickstream::Warning& warning) {
      fail(Status::Warning, warning.code == "ticks_lagged" ? "ticks_lagged" : "other_warning");
    };
    return h;
  }

  void start(tickstream::StreamClient& client) {
    client.start();
    if (!client.subscribe(tickstream::Channel::Ticks, symbol_).valid()) {
      fail(Status::RequestFailed);
    } else if (want_book_ && !client.subscribe(tickstream::Channel::Book, symbol_).valid()) {
      fail(Status::RequestFailed);
    }
  }

  bool failed() const { return failure_ != Status::Pass; }
  bool has_data() const { return welcome_ && tick_ && (!want_book_ || book_); }

  // Read only after the client has stopped and joined its I/O thread.
  Snapshot result(const tickstream::StreamStats& stats = {}) const {
    Snapshot s{failure_, connected_, welcome_, welcome_subscribed_, ticks_ack_, book_ack_,
               tick_, book_, close_code_, detail_};
    if (s.status != Status::Pass) return s;
    if (stats.parse_errors || stats.handler_exceptions || stats.lag_warnings) {
      s.status = Status::StreamQuality;
    } else if (!s.connected) {
      s.status = Status::ConnectFailed;
    } else if (!s.welcome) {
      s.status = Status::MissingWelcome;
    } else if (!(s.welcome_subscribed || s.ticks_ack || s.tick) ||
               (want_book_ && !(s.book_ack || s.book))) {
      s.status = Status::Unconfirmed;
    } else if (!s.tick) {
      s.status = Status::NoTicks;
    } else if (want_book_ && !s.book) {
      s.status = Status::NoBook;
    }
    return s;
  }

 private:
  bool contains_symbol(std::span<const std::string_view> symbols) const {
    return std::ranges::find(symbols, symbol_) != symbols.end();
  }

  // The main thread can report a failed local request while the I/O thread runs.
  // Only the winner writes the detail, and result() reads it after stop()/join.
  void fail(Status status, const char* detail = "-") {
    auto expected = Status::Pass;
    if (failure_.compare_exchange_strong(expected, status)) detail_ = detail;
  }

  std::string symbol_;
  bool want_book_;
  std::atomic<Status> failure_{Status::Pass};
  std::atomic<bool> connected_{false};
  std::atomic<bool> welcome_{false};
  std::atomic<bool> welcome_subscribed_{false};
  std::atomic<bool> ticks_ack_{false};
  std::atomic<bool> book_ack_{false};
  std::atomic<bool> tick_{false};
  std::atomic<bool> book_{false};
  int close_code_ = 0;
  const char* detail_ = "-";
};

inline Status report(const char* label, const Observation& observation,
                     const tickstream::StreamStats& stats, bool show_book = false) {
  const auto s = observation.result(stats);
  std::printf("%s %s connected=%d welcome=%d welcome_subscribed=%d ticks_ack=%d tick=%d",
              label, status_name(s.status), s.connected, s.welcome, s.welcome_subscribed,
              s.ticks_ack, s.tick);
  if (show_book) std::printf(" book_ack=%d book=%d", s.book_ack, s.book);
  std::printf(" close=%d detail=%s frames=%llu parse_errors=%llu handler_exceptions=%llu\n",
              s.close_code, s.detail, static_cast<unsigned long long>(stats.frames_received),
              static_cast<unsigned long long>(stats.parse_errors),
              static_cast<unsigned long long>(stats.handler_exceptions));
  return s.status;
}

}  // namespace ts_smoke
