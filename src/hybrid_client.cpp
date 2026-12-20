#include "tickstream/hybrid_client.hpp"

#include <algorithm>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <utility>

#include "hybrid_state.hpp"
#include "quote_poller.hpp"
#include "util.hpp"

namespace tickstream::detail {
namespace {
using namespace std::chrono;

std::int64_t utc_us() {
  return duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
}

std::int64_t monotonic_ns() {
  return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
}

HybridConfig normalize(HybridConfig c) {
  c.symbol = to_upper_ascii(c.symbol);
  if (c.stream.api_key.empty()) c.stream.api_key = c.rest.api_key;
  if (c.rest.api_key.empty()) c.rest.api_key = c.stream.api_key;
  return c;
}

StreamConfig subscription(const HybridConfig& c) {
  auto stream = c.stream;
  stream.path += "?symbols=" + url_encode(c.symbol);
  stream.capture_recv_ts = true;
  return stream;
}
}  // namespace

class HybridImpl {
 public:
  HybridImpl(HybridConfig config, HybridClient::TickHandler on_tick, HybridClient::QuoteHandler on_quote)
      : config_(normalize(std::move(config))), on_tick_(std::move(on_tick)),
        on_quote_(std::move(on_quote)), stream_(subscription(config_), handlers()) {}

  ~HybridImpl() { stop(); }

  bool start() {
    if (started_ || cancel_.stop_requested()) return false;
    started_ = true;
    const auto& c = config_;
    if (c.symbol.empty() || !std::ranges::all_of(c.symbol, is_ascii_alnum) ||
        c.stream.api_key != c.rest.api_key || has_crlf(c.stream.api_key) ||
        c.stream.path.empty() || c.stream.path.front() != '/' ||
        c.stream.path.find_first_of("?#\r\n") != std::string::npos ||
        c.quote_interval <= 0ms || c.max_age <= 0ms ||
        c.subscription_timeout < 0ms || c.subscription_timeout > 24h) {
      fail(HybridFailure::Config);
      return false;
    }
    stream_.start();
    if (cancel_.stop_requested()) return false;
    worker_ = std::thread([this] { run_quotes(); });
    return true;
  }

  void stop() {
    cancel_.request_stop();
    {
      std::lock_guard lock(mu_);
      state_.value.stopped = true;
      state_.value.connected = state_.value.subscribed = false;
    }
    // A callback requests shutdown only. Its caller stops dispatch on return.
    if (callback_owner_ == this) return;
    stream_.stop();
    if (worker_.joinable()) worker_.join();
  }

  MarketState snapshot() const {
    std::lock_guard lock(mu_);
    return snapshot_locked();
  }

 private:
  static inline thread_local HybridImpl* callback_owner_ = nullptr;

  struct HandlerScope {
    HybridImpl* previous;
    explicit HandlerScope(HybridImpl* self) : previous(std::exchange(callback_owner_, self)) {}
    ~HandlerScope() { callback_owner_ = previous; }
  };

  MarketState snapshot_locked() const {
    return state_.snapshot(config_, utc_us(), monotonic_ns());
  }

  void fail(HybridFailure why) {
    {
      std::lock_guard lock(mu_);
      if (state_.value.failure == HybridFailure::None) state_.value.failure = why;
      state_.value.connected = state_.value.subscribed = false;
    }
    cancel_.request_stop();
    stream_.stop();
  }

  void invalidate_locked() {
    ++epoch_;
    state_.gap();
  }

  StreamHandlers handlers() {
    StreamHandlers h;
    h.on_connection = [this](const ConnectionEvent& ev) {
      if (ev.phase == ConnectionEvent::Phase::Connecting) return;
      const bool up = ev.phase == ConnectionEvent::Phase::Connected;
      {
        std::lock_guard lock(mu_);
        if (cancel_.stop_requested()) return;
        confirm_by_ = steady_clock::now() + config_.subscription_timeout;
        auto& s = state_.value;
        s.connected = up;
        s.subscribed = welcome_ = false;
        if (!up) invalidate_locked();
        gate_.notify_one();
      }
      if (!up && !config_.stream.auto_reconnect && !cancel_.stop_requested())
        fail(HybridFailure::Stream);
    };
    h.on_welcome = [this](const Welcome& w) {
      std::lock_guard lock(mu_);
      welcome_ = true;
      state_.value.stream_delayed = w.caps.delayed || w.futures.delayed;
      confirm_locked(w.subscribed);
    };
    h.on_subscribed = [this](const Subscribed& ack) {
      if (ack.channel != "ticks") return;
      std::lock_guard lock(mu_);
      if (welcome_) confirm_locked(ack.symbols);
    };
    h.on_tick = [this](const Tick& t) {
      MarketState captured;
      {
        std::lock_guard lock(mu_);
        if (cancel_.stop_requested()) return;
        const auto now = utc_us();
        if (!state_.value.subscribed || t.symbol != config_.symbol ||
            !state_.tick(t, t.recv_ts_ns, now)) {
          invalidate_locked();
          return;
        }
        if (!on_tick_) return;
        captured = state_.snapshot(config_, now, monotonic_ns());
      }
      HandlerScope scope(this);
      on_tick_(t, captured);
      if (cancel_.stop_requested()) stream_.stop();
    };
    h.on_warning = [this](const Warning& w) {
      if (w.code == "ticks_lagged") {
        std::lock_guard lock(mu_);
        invalidate_locked();
      }
    };
    h.on_feed = [this](const FeedEvent&) {
      std::lock_guard lock(mu_);
      invalidate_locked();
    };
    h.on_error = [this](const StreamError& e) {
      if (e.code == "config_error") fail(HybridFailure::Config);
      else if (e.code == "handler_exception") fail(HybridFailure::Handler);
      else fail(HybridFailure::Stream);
    };
    return h;
  }

  void confirm_locked(std::span<const std::string_view> symbols) {
    if (!state_.value.connected || std::ranges::find(symbols, config_.symbol) == symbols.end()) return;
    state_.value.subscribed = true;
    gate_.notify_one();
  }

  void run_quotes() {
    const auto token = cancel_.get_token();
    std::uint64_t request_epoch = 0;
    auto before = [&] {
      std::unique_lock lock(mu_);
      const auto& s = state_.value;
      while (!token.stop_requested() && !s.subscribed) {
        if (!s.connected || config_.subscription_timeout == 0ms) {
          gate_.wait(lock, token, [&] {
            return s.subscribed || (s.connected && config_.subscription_timeout > 0ms);
          });
        } else {
          const auto deadline = confirm_by_;
          const bool changed = gate_.wait_until(lock, token, deadline, [&] {
            return !s.connected || s.subscribed || confirm_by_ != deadline;
          });
          if (!changed && !token.stop_requested()) {
            lock.unlock();
            fail(HybridFailure::SubscriptionTimeout);
            return false;
          }
        }
      }
      if (token.stop_requested()) return false;
      request_epoch = epoch_;
      ++state_.value.quote_attempts;
      return true;
    };
    auto publish = [&](const Result<Quote>& result, microseconds elapsed) {
      std::unique_lock lock(mu_);
      if (token.stop_requested()) return false;
      auto& s = state_.value;
      const bool terminal = !result && terminal_quote_error(result.error());
      // A late response belongs to the old feed, not to the replacement session.
      // Account-level refusals and 429 still apply even across a feed gap.
      if (request_epoch != epoch_ && !terminal &&
          (result || result.error().http_status != 429)) return true;
      s.last_quote_us = elapsed.count();
      s.last_http = result ? result->meta.status : result.error().http_status;
      const bool valid = result && state_.update_quote(*result, monotonic_ns(), utc_us());
      if (!valid) {
        state_.quote_ok = false;
        if (terminal || config_.stop_on_quote_error) {
          lock.unlock();
          fail(HybridFailure::Quote);
          return false;
        }
      } else if (on_quote_) {
        const auto captured = snapshot_locked();
        lock.unlock();
        try {
          HandlerScope scope(this);
          on_quote_(captured);
          if (cancel_.stop_requested()) stream_.stop();
        } catch (...) {
          fail(HybridFailure::Handler);
          return false;
        }
      }
      return true;
    };
    try {
      poll_quotes(token, config_.rest, config_.symbol, config_.quote_interval,
                  config_.max_quotes, {}, publish, before);
    } catch (...) {
      fail(HybridFailure::Quote);
    }
    std::lock_guard lock(mu_);
    state_.value.polling_done = true;
  }

  const HybridConfig config_;
  const HybridClient::TickHandler on_tick_;
  const HybridClient::QuoteHandler on_quote_;
  mutable std::mutex mu_;
  std::condition_variable_any gate_;
  HybridState state_;
  steady_clock::time_point confirm_by_{};
  std::uint64_t epoch_ = 0;
  bool welcome_ = false, started_ = false;
  std::stop_source cancel_;
  std::thread worker_;
  StreamClient stream_;
};
}  // namespace tickstream::detail

namespace tickstream {
HybridClient::HybridClient(HybridConfig config, TickHandler on_tick, QuoteHandler on_quote)
    : impl_(std::make_unique<detail::HybridImpl>(std::move(config), std::move(on_tick),
                                                 std::move(on_quote))) {}
HybridClient::~HybridClient() = default;
bool HybridClient::start() { return impl_->start(); }
void HybridClient::stop() { impl_->stop(); }
MarketState HybridClient::snapshot() const { return impl_->snapshot(); }
}  // namespace tickstream
