#include "tickstream/stream_client.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/address.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>

#include "stream_engine.hpp"
#include "tickstream/version.hpp"
#include "util.hpp"

namespace tickstream::detail {
namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = asio::ip::tcp;
namespace ssl = boost::asio::ssl;

std::int64_t steady_clock_ns() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

std::uint64_t random_seed(const void* self) {
  std::uint64_t s =
      static_cast<std::uint64_t>(std::chrono::high_resolution_clock::now().time_since_epoch().count());
  s ^= reinterpret_cast<std::uintptr_t>(self) * 0x9e3779b97f4a7c15ULL;
  try {
    std::random_device rd;
    s ^= (static_cast<std::uint64_t>(rd()) << 32) ^ static_cast<std::uint64_t>(rd());
  } catch (...) {
  }
  return s ? s : 0x9e3779b97f4a7c15ULL;
}

void apply_thread_tuning(const StreamConfig& cfg) {
#if defined(__linux__)
  if (!cfg.io_thread_name.empty()) {
    char name[16] = {};
    const std::size_t n = std::min<std::size_t>(cfg.io_thread_name.size(), 15);
    std::memcpy(name, cfg.io_thread_name.data(), n);
    (void)pthread_setname_np(pthread_self(), name);
  }
  if (cfg.io_cpu_core >= 0 && cfg.io_cpu_core < CPU_SETSIZE) {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cfg.io_cpu_core, &set);
    (void)pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
  }
#else
  (void)cfg;
#endif
}

// Ex data slot used by OpenSSL's new-session callback for TLS 1.3 resumption.
int ssl_client_ex_index() {
  static const int idx =
      SSL_CTX_get_ex_new_index(0, nullptr, nullptr, nullptr, nullptr);
  return idx;
}

std::string upgrade_failure(const websocket::response_type& response, beast::error_code ec) {
  if (ec == websocket::error::upgrade_declined) {
    if (!response.body().empty()) {
      simdjson::dom::parser parser;
      simdjson::dom::element root;
      std::string_view code;
      if (!parser.parse(response.body()).get(root) && !root["error"]["code"].get(code) &&
          (code == "reconnecting_too_fast" || code == "too_many_connections")) {
        return std::string(code);
      }
    }
    if (response.result() == beast::http::status::too_many_requests) return "websocket_http_429";
  }
  return ec.message();
}

}  // namespace

class StreamClientImpl {
 public:
  using PlainWs = websocket::stream<beast::tcp_stream>;
  using TlsWs = websocket::stream<beast::ssl_stream<beast::tcp_stream>>;

  StreamClientImpl(StreamConfig config, StreamHandlers handlers)
      : cfg_(std::move(config)), handlers_(std::move(handlers)) {
    if (cfg_.api_key.empty()) {
      const char* env = std::getenv("TICKSTREAM_API_KEY");
      if (env) cfg_.api_key = env;
    }
    ssl_ctx_.set_default_verify_paths();
    ssl_ctx_.set_verify_mode(ssl::verify_peer);
    // Client-side TLS session cache (handles TLS 1.3 post-handshake NewSessionTicket).
    SSL_CTX* raw_ctx = ssl_ctx_.native_handle();
    SSL_CTX_set_ex_data(raw_ctx, ssl_client_ex_index(), this);
    SSL_CTX_set_session_cache_mode(
        raw_ctx, SSL_SESS_CACHE_CLIENT | SSL_SESS_CACHE_NO_INTERNAL_STORE);
    SSL_CTX_sess_set_new_cb(raw_ctx, &StreamClientImpl::on_new_ssl_session);
    ca_error_.clear();
    if (!cfg_.ca_file.empty()) {
      boost::system::error_code ec;
      ssl_ctx_.load_verify_file(cfg_.ca_file, ec);
      if (ec) ca_error_ = "cannot load ca_file: " + ec.message();
    }
  }

  ~StreamClientImpl() {
    stop();
    if (cached_session_) {
      SSL_SESSION_free(cached_session_);
      cached_session_ = nullptr;
    }
  }

  void start() {
    // A callback is already on this client's I/O thread. In particular, do
    // not acquire the lock that an external stop() may hold while joining us.
    if (current_io_client() == this) return;
    if (!ca_error_.empty()) {
      report_config_error(ca_error_);
      return;
    }
    if (cfg_.api_key.empty()) {
      report_config_error("missing api_key (and TICKSTREAM_API_KEY is not set)");
      return;
    }

    std::lock_guard<std::mutex> lock(lifecycle_mu_);
    if (thread_.joinable()) {
      if (active_session_.load(std::memory_order_acquire) != 0) return;  // already running
      // Reap an exiting thread from a prior callback-initiated stop().
      thread_.join();
    }

    if (need_restart_) {
      io_.restart();
      need_restart_ = false;
    }
    work_.emplace(asio::make_work_guard(io_));
    stopped_ = false;
    active_conn_.reset();
    stats_.reset();
    const std::uint64_t sid = ++session_gen_;
    current_session_ = sid;
    active_session_.store(sid, std::memory_order_release);

    engine_ = std::make_unique<StreamEngine>(cfg_, make_hooks(), &stats_);
    engine_->set_rng_seed(random_seed(this));
    asio::post(io_, [this, sid] {
      if (stopped_ || sid != current_session_ || !engine_) return;
      engine_->start();
    });
    thread_ = std::thread([this] {
      struct IoScopeGuard {
        StreamClientImpl* prev;
        explicit IoScopeGuard(StreamClientImpl* self) : prev(current_io_client()) {
          current_io_client() = self;
        }
        ~IoScopeGuard() { current_io_client() = prev; }
      } guard(this);

      apply_thread_tuning(cfg_);
      // If an I/O handler throws, close the connection and run again to drain
      // cancelled operations before a new session can use this context.
      for (;;) {
        try {
          if (cfg_.busy_poll) {
            // Block between attempts and drain cancelled operations on shutdown.
            // Only the I/O thread changes active_conn_; an idle poll returning
            // zero is not a disconnect.
            while (io_.run_one() != 0) {
              while (active_conn_) io_.poll();
            }
          } else {
            io_.run();
          }
          break;
        } catch (const std::exception& e) {
          if (!stopped_) {
            begin_shutdown();
            on_handler_exception(e.what());
          }
        } catch (...) {
          if (!stopped_) {
            begin_shutdown();
            on_handler_exception("unknown io_context exception");
          }
        }
      }
      engine_.reset();
    });
  }

  SubscriptionId subscribe(Channel channel, std::span<const std::string_view> symbols) {
    if (channel_wire_name(channel).empty()) return SubscriptionId();
    const std::uint64_t sid = active_session_.load(std::memory_order_acquire);
    if (sid == 0) return SubscriptionId();
    std::vector<std::string> owned;
    owned.reserve(symbols.size());
    for (std::string_view s : symbols) {
      if (!s.empty()) owned.push_back(to_upper_ascii(s));
    }
    if (owned.empty()) return SubscriptionId();
    const std::uint64_t id = ++next_sub_id_;
    asio::post(io_, [this, sid, id, channel, owned = std::move(owned)] {
      if (stopped_ || sid != current_session_ || !engine_) return;
      std::vector<std::string_view> views;
      views.reserve(owned.size());
      for (const auto& s : owned) views.push_back(s);
      engine_->add_subscription(SubscriptionId(id), channel, views);
    });
    return SubscriptionId(id);
  }

  void unsubscribe(SubscriptionId id) {
    if (!id.valid()) return;
    const std::uint64_t sid = active_session_.load(std::memory_order_acquire);
    if (sid == 0) return;
    asio::post(io_, [this, sid, id] {
      if (stopped_ || sid != current_session_ || !engine_) return;
      engine_->unsubscribe(id);
    });
  }

  void stop() {
    if (current_io_client() == this) {
      // Called from inside a handler on the I/O thread: request shutdown
      // without touching lifecycle_mu_ or joining ourselves.
      begin_shutdown();
      return;
    }
    std::lock_guard<std::mutex> lock(lifecycle_mu_);
    if (!thread_.joinable()) return;
    const std::uint64_t sid = active_session_.exchange(0, std::memory_order_acq_rel);
    if (sid != 0) {
      // A racing callback may finish shutdown before this post reaches the
      // I/O thread. Never let a queued stop affect a later start().
      asio::post(io_, [this, sid] {
        if (sid == current_session_) begin_shutdown();
      });
    }
    thread_.join();
  }

  StreamStats stats() const { return stats_.snapshot(); }

 private:
  struct ConnectMeasurement {
    using Clock = std::chrono::steady_clock;
    using Stage = ConnectStageTiming ConnectTiming::*;
    using Status = ConnectStageTiming::Status;

    ConnectMeasurement(std::uint32_t attempt, bool tls) noexcept {
      event.attempt = attempt;
      event.reconnect = attempt > 1;
      if (!tls) event.tls.status = Status::NotApplicable;
    }

    void begin_stage(Stage member) noexcept {
      stage = member;
      stage_begin = Clock::now();
    }

    void finish_stage(Status status = Status::Succeeded,
                      Clock::time_point now = Clock::now()) noexcept {
      auto& entry = event.*stage;
      entry.status = status;
      entry.elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(now - stage_begin);
      stage = nullptr;
    }

    ConnectTiming finish(ConnectTiming::Outcome outcome) noexcept {
      const auto now = Clock::now();
      if (stage) {
        const bool connected = outcome == ConnectTiming::Outcome::Connected;
        finish_stage(connected ? Status::Succeeded : Status::Failed, now);
      }
      event.outcome = outcome;
      event.total = std::chrono::duration_cast<std::chrono::nanoseconds>(now - begin);
      return event;
    }

    ConnectTiming event;
    Clock::time_point begin = Clock::now();
    Clock::time_point stage_begin{};
    Stage stage = nullptr;
  };

  struct Connection : std::enable_shared_from_this<Connection> {
    std::uint64_t id = 0;
    tcp::resolver resolver;
    std::unique_ptr<PlainWs> plain;
    std::unique_ptr<TlsWs> tls;
    beast::flat_buffer read_buf;
    std::deque<std::string> write_queue;
    websocket::close_reason peer_close;
    bool write_in_progress = false;
    std::optional<ConnectMeasurement> timing;

    Connection(std::uint64_t conn_id, asio::io_context& io) : id(conn_id), resolver(io) {
      read_buf.reserve(65536);
    }

    std::optional<ConnectTiming> finish_timing(ConnectTiming::Outcome outcome) noexcept {
      if (!timing) return std::nullopt;
      const auto event = timing->finish(outcome);
      timing.reset();
      return event;
    }
  };

  static StreamClientImpl*& current_io_client() noexcept {
    thread_local StreamClientImpl* self = nullptr;
    return self;
  }

  static int on_new_ssl_session(SSL* ssl, SSL_SESSION* session) {
    SSL_CTX* ctx = SSL_get_SSL_CTX(ssl);
    auto* self =
        ctx ? static_cast<StreamClientImpl*>(SSL_CTX_get_ex_data(ctx, ssl_client_ex_index()))
            : nullptr;
    if (!self) return 0;
    if (self->cached_session_) SSL_SESSION_free(self->cached_session_);
    self->cached_session_ = session;
    return 1;  // ownership transferred to StreamClientImpl
  }

  EngineHooks make_hooks() {
    EngineHooks hooks;
    hooks.send = [this](std::string_view frame) { send_frame(frame); };
    hooks.connect = [this] { connect_now(); };
    hooks.schedule_connect = [this](std::chrono::milliseconds delay) {
      const std::uint64_t sid = current_session_;
      reconnect_timer_.expires_after(delay);
      reconnect_timer_.async_wait([this, sid](beast::error_code ec) {
        if (!ec && !stopped_ && sid == current_session_ && engine_) engine_->on_connect_due();
      });
    };
    hooks.schedule_ping = [this](std::chrono::milliseconds delay) {
      const std::uint64_t cid = active_conn_ ? active_conn_->id : 0;
      ping_timer_.expires_after(delay);
      ping_timer_.async_wait([this, cid](beast::error_code ec) {
        if (!ec && !stopped_ && active_conn_ && active_conn_->id == cid && engine_) {
          engine_->on_ping_due();
        }
      });
    };
    hooks.schedule_liveness = [this](std::chrono::milliseconds delay) {
      const std::uint64_t cid = active_conn_ ? active_conn_->id : 0;
      liveness_timer_.expires_after(delay);
      liveness_timer_.async_wait([this, cid](beast::error_code ec) {
        if (!ec && !stopped_ && active_conn_ && active_conn_->id == cid && engine_) {
          engine_->on_liveness_due();
        }
      });
    };
    hooks.close_transport = [this] { close_transport(); };
    hooks.on_connection = [this](const ConnectionEvent& ev) {
      if (ev.phase == ConnectionEvent::Phase::Connecting && handlers_.on_connect_timing) {
        connect_attempt_ = ev.attempt;
      }
      invoke([&] { call_handler(handlers_.on_connection, ev); });
    };
    hooks.on_frame = [this](ParsedFrame& frame) { dispatch_frame(frame); };
    hooks.on_error = [this](const StreamError& err) {
      invoke([&] { call_handler(handlers_.on_error, err); });
    };
    return hooks;
  }

  template <class Fn>
  void invoke(Fn&& fn) {
    try {
      fn();
    } catch (const std::exception& e) {
      on_handler_exception(e.what());
    } catch (...) {
      on_handler_exception("unknown exception");
    }
  }

  void on_handler_exception(const char* what) {
    if (engine_) engine_->note_handler_exception();
    StreamError err;
    err.code = "handler_exception";
    err.message = what;
    try {
      if (handlers_.on_error) handlers_.on_error(err);
    } catch (...) {
    }
  }

  template <class Handler, class Value>
  void call_handler(Handler& handler, const Value& value) {
    if (!handler) return;
    try {
      handler(value);
    } catch (const std::exception& e) {
      on_handler_exception(e.what());
    } catch (...) {
      on_handler_exception("unknown exception");
    }
  }

  void dispatch_frame(ParsedFrame& f) {
    using detail::FrameKind;
    switch (f.kind) {
      case FrameKind::Tick: call_handler(handlers_.on_tick, f.tick); break;
      case FrameKind::Bbo: call_handler(handlers_.on_bbo, f.bbo); break;
      case FrameKind::Book: call_handler(handlers_.on_book, f.book); break;
      case FrameKind::L3: call_handler(handlers_.on_l3, f.l3); break;
      case FrameKind::OptionChain: call_handler(handlers_.on_option_chain, f.chain); break;
      case FrameKind::OptionTrade: call_handler(handlers_.on_option_trade, f.option_trade); break;
      case FrameKind::Flash: call_handler(handlers_.on_flash, f.flash); break;
      case FrameKind::Welcome: call_handler(handlers_.on_welcome, f.welcome); break;
      case FrameKind::Subscribed: call_handler(handlers_.on_subscribed, f.subscribed); break;
      case FrameKind::Feed: call_handler(handlers_.on_feed, f.feed); break;
      case FrameKind::Warning: call_handler(handlers_.on_warning, f.warning); break;
      case FrameKind::Error: call_handler(handlers_.on_error, f.error); break;
      case FrameKind::Pong: call_handler(handlers_.on_pong, f.pong); break;
      case FrameKind::Unknown:
        if (handlers_.on_unknown) call_handler(handlers_.on_unknown, f.raw);
        break;
      case FrameKind::Ping:
        break;
    }
  }

  void report_config_error(const std::string& message) {
    StreamError err;
    err.code = "config_error";
    err.message = message;
    if (handlers_.on_error) {
      try {
        handlers_.on_error(err);
      } catch (...) {
      }
    }
  }

  void begin_shutdown() {
    if (stopped_) return;
    active_session_.store(0, std::memory_order_release);
    stopped_ = true;
    need_restart_ = true;
    if (engine_) engine_->stop();
    reconnect_timer_.cancel();
    close_transport();
    work_.reset();
  }

  // -------------------------------------------------------------------------
  // WebSocket transport (shared_ptr<Connection> lifetime; zero UAF)
  // -------------------------------------------------------------------------

  void connect_now() {
    if (stopped_ || !engine_) return;
    close_transport();
    auto conn = std::make_shared<Connection>(++next_conn_id_, io_);
    active_conn_ = conn;

    const StreamConfig& cfg = engine_->config();
    if (handlers_.on_connect_timing) conn->timing.emplace(connect_attempt_, cfg.tls);
    if (cfg.connect_timeout.count() > 0) {
      connect_timer_.expires_after(cfg.connect_timeout);
      connect_timer_.async_wait([this, conn](beast::error_code ec) {
        if (!ec && !stopped_ && conn == active_conn_) {
          handle_connect_failed(conn, "connect_timeout", ConnectTiming::Outcome::TimedOut);
        }
      });
    }

    if (cfg.tls) {
      conn->tls = std::make_unique<TlsWs>(io_, ssl_ctx_);
      start_connect(conn, *conn->tls);
    } else {
      conn->plain = std::make_unique<PlainWs>(io_);
      start_connect(conn, *conn->plain);
    }
  }

  template <class Ws>
  void start_connect(const std::shared_ptr<Connection>& conn, Ws& ws) {
    const StreamConfig& cfg = engine_->config();
    const std::string port = std::to_string(cfg.port);
    if (conn->timing) conn->timing->begin_stage(&ConnectTiming::dns);
    conn->resolver.async_resolve(
        cfg.host, port,
        [this, conn, &ws](beast::error_code ec, tcp::resolver::results_type results) {
          if (stopped_ || conn != active_conn_) return;
          if (ec) {
            handle_connect_failed(conn, ec);
            return;
          }
          if (conn->timing) {
            conn->timing->finish_stage();
            conn->timing->begin_stage(&ConnectTiming::tcp);
          }
          beast::get_lowest_layer(ws).async_connect(
              results, [this, conn, &ws](beast::error_code ec2, const tcp::endpoint&) {
                if (stopped_ || conn != active_conn_) return;
                if (ec2) {
                  handle_connect_failed(conn, ec2);
                  return;
                }
                if (conn->timing) conn->timing->finish_stage();
                apply_socket_options(ws);
                continue_handshake(conn, ws);
              });
        });
  }

  template <class Ws>
  void apply_socket_options(Ws& ws) {
    const StreamConfig& cfg = engine_->config();
    auto& sock = beast::get_lowest_layer(ws).socket();
    boost::system::error_code ec;
    sock.set_option(tcp::no_delay(cfg.tcp_nodelay), ec);
    if (cfg.recv_buffer_bytes > 0) {
      sock.set_option(asio::socket_base::receive_buffer_size(cfg.recv_buffer_bytes), ec);
    }
  }

  template <class Ws>
  void continue_handshake(const std::shared_ptr<Connection>& conn, Ws& ws) {
    const StreamConfig& cfg = engine_->config();
    if constexpr (std::is_same_v<Ws, TlsWs>) {
      // RFC 6066: only set SNI for DNS hostnames, not literal IP addresses.
      boost::system::error_code ip_ec;
      asio::ip::make_address(cfg.host, ip_ec);
      if (ip_ec) {
        SSL_set_tlsext_host_name(ws.next_layer().native_handle(), cfg.host.c_str());
      }
      ws.next_layer().set_verify_callback(ssl::host_name_verification(cfg.host));
      if (cached_session_) {
        const bool attached = SSL_set_session(ws.next_layer().native_handle(), cached_session_) == 1;
        if (conn->timing) conn->timing->event.tls_resumption_attempted = attached;
      }
      if (conn->timing) conn->timing->begin_stage(&ConnectTiming::tls);
      ws.next_layer().async_handshake(
          ssl::stream_base::client, [this, conn, &ws](beast::error_code ec) {
            if (stopped_ || conn != active_conn_) return;
            if (ec) {
              handle_connect_failed(conn, ec);
              return;
            }
            if (conn->timing) {
              conn->timing->finish_stage();
              conn->timing->event.tls_session_reused =
                  SSL_session_reused(ws.next_layer().native_handle()) != 0;
            }
            websocket_handshake(conn, ws);
          });
    } else {
      websocket_handshake(conn, ws);
    }
  }

  template <class Ws>
  void websocket_handshake(const std::shared_ptr<Connection>& conn, Ws& ws) {
    const StreamConfig& cfg = engine_->config();
    const std::string ua =
        cfg.user_agent.empty() ? (std::string("tickstream-cpp/") + version()) : cfg.user_agent;
    const auto extra = cfg.extra_headers;
    ws.set_option(websocket::stream_base::decorator([ua, extra](websocket::request_type& req) {
      req.set(boost::beast::http::field::user_agent, ua);
      for (const auto& kv : extra) req.set(kv.first, kv.second);
    }));
    ws.read_size_hint(16384);
    // Capture weak_ptr to avoid Connection -> ws -> callback -> Connection leak cycle.
    std::weak_ptr<Connection> weak_conn = conn;
    ws.control_callback([this, weak_conn, &ws](websocket::frame_type kind, beast::string_view) {
      if (auto c = weak_conn.lock(); c && !stopped_ && c == active_conn_ && engine_) {
        if (kind == websocket::frame_type::close) c->peer_close = ws.reason();
        engine_->on_activity();
      }
    });
    std::string host = cfg.host;
    if ((cfg.tls && cfg.port != 443) || (!cfg.tls && cfg.port != 80)) {
      host += ':' + std::to_string(cfg.port);
    }
    const std::string target = engine_->build_target();
    ws.binary(false);
    auto response = std::make_shared<websocket::response_type>();
    if (conn->timing) conn->timing->begin_stage(&ConnectTiming::ws_upgrade);
    ws.async_handshake(*response, host, target, [this, conn, &ws, response](beast::error_code ec) {
      if (stopped_ || conn != active_conn_) return;
      if (ec) {
        const auto timing = conn->finish_timing(ConnectTiming::Outcome::Failed);
        handle_connect_failed(conn, upgrade_failure(*response, ec), timing);
        return;
      }
      handle_opened(conn, ws);
    });
  }

  template <class Ws>
  void handle_opened(const std::shared_ptr<Connection>& conn, Ws& ws) {
    const auto timing = conn->finish_timing(ConnectTiming::Outcome::Connected);
    connect_timer_.cancel();
    if (engine_) engine_->on_opened();
    if (timing && !stopped_) call_handler(handlers_.on_connect_timing, *timing);
    if (!stopped_ && conn == active_conn_) start_read(conn, ws);
  }

  template <class Ws>
  void start_read(const std::shared_ptr<Connection>& conn, Ws& ws) {
    ws.async_read(conn->read_buf,
                  [this, conn, &ws](beast::error_code ec, std::size_t n) {
                    if (stopped_ || conn != active_conn_) return;
                    if (ec) {
                      handle_socket_error(conn, ec);
                      return;
                    }
                    if (!ws.got_text()) {
                      if (engine_) engine_->on_activity();
                      conn->read_buf.clear();
                      if (!stopped_ && conn == active_conn_) start_read(conn, ws);
                      return;
                    }
                    const std::int64_t recv_ts_ns =
                        cfg_.capture_recv_ts ? steady_clock_ns() : 0;
                    // Zero-copy SIMDJSON padding directly in Beast's flat_buffer.
                    auto pad = conn->read_buf.prepare(simdjson::SIMDJSON_PADDING);
                    std::memset(pad.data(), 0, simdjson::SIMDJSON_PADDING);
                    char* msg_ptr = static_cast<char*>(pad.data()) - n;
                    const std::size_t cap = n + simdjson::SIMDJSON_PADDING;
                    if (engine_) engine_->on_text_padded(msg_ptr, n, cap, recv_ts_ns);
                    conn->read_buf.clear();
                    if (!stopped_ && conn == active_conn_) start_read(conn, ws);
                  });
  }

  void handle_connect_failed(const std::shared_ptr<Connection>& conn, beast::error_code ec) {
    const auto timing = conn->finish_timing(ConnectTiming::Outcome::Failed);
    handle_connect_failed(conn, ec.message(), timing);
  }

  void handle_connect_failed(const std::shared_ptr<Connection>& conn, std::string_view reason,
                             ConnectTiming::Outcome outcome) {
    handle_connect_failed(conn, reason, conn->finish_timing(outcome));
  }

  void handle_connect_failed(const std::shared_ptr<Connection>& conn, std::string_view reason,
                             const std::optional<ConnectTiming>& timing) {
    if (conn != active_conn_) return;
    close_transport();
    if (engine_) engine_->on_open_failed(reason);
    if (timing && !stopped_) call_handler(handlers_.on_connect_timing, *timing);
  }

  void handle_closed(const std::shared_ptr<Connection>& conn, int close_code,
                     const std::string& reason) {
    if (conn != active_conn_) return;
    close_transport();
    if (engine_) engine_->on_closed(close_code, reason);
  }

  void handle_socket_error(const std::shared_ptr<Connection>& conn, beast::error_code ec) {
    // Either completion can win when a peer close and a write overlap. Keep
    // the received close code/reason even if Beast reports a write error.
    const auto& close = conn->peer_close;
    const int code = close.code == websocket::close_code::none ? 0 : static_cast<int>(close.code);
    handle_closed(conn, code, close.reason.empty()
                                  ? ec.message()
                                  : std::string(close.reason.data(), close.reason.size()));
  }

  template <class Ws>
  static void cancel_and_close_ws(Ws* ws) {
    if (!ws) return;
    beast::error_code ec;
    beast::get_lowest_layer(*ws).socket().cancel(ec);
    beast::get_lowest_layer(*ws).socket().close(ec);
  }

  void close_transport() {
    connect_timer_.cancel();
    ping_timer_.cancel();
    liveness_timer_.cancel();
    // Detach active_conn_ BEFORE cancelling so stale completions ignore it,
    // and keep old write_queue/read_buf intact until cancelled ops unwind.
    auto old = std::move(active_conn_);
    if (!old) return;
    old->resolver.cancel();
    cancel_and_close_ws(old->plain.get());
    cancel_and_close_ws(old->tls.get());
  }

  void send_frame(std::string_view frame) {
    if (stopped_ || !active_conn_) return;
    auto conn = active_conn_;
    if (conn->write_queue.size() >= engine_->config().max_pending_writes) {
      if (engine_) engine_->note_write_queue_overflow();
      close_transport();
      if (engine_) engine_->on_closed(0, "write_queue_overflow");
      return;
    }
    conn->write_queue.emplace_back(frame);
    if (!conn->write_in_progress) start_write(conn);
  }

  void start_write(const std::shared_ptr<Connection>& conn) {
    if (conn != active_conn_ || conn->write_in_progress || conn->write_queue.empty()) return;
    conn->write_in_progress = true;
    if (conn->plain) {
      write_next(conn, *conn->plain);
    } else if (conn->tls) {
      write_next(conn, *conn->tls);
    } else {
      conn->write_in_progress = false;
    }
  }

  template <class Ws>
  void write_next(const std::shared_ptr<Connection>& conn, Ws& ws) {
    ws.text(true);
    ws.async_write(asio::buffer(conn->write_queue.front()),
                   [this, conn, &ws](beast::error_code ec, std::size_t) {
                     if (stopped_ || conn != active_conn_) return;
                     conn->write_in_progress = false;
                     if (ec) {
                       handle_socket_error(conn, ec);
                       return;
                     }
                     conn->write_queue.pop_front();
                     if (!conn->write_queue.empty()) start_write(conn);
                   });
  }

  StreamConfig cfg_;
  StreamHandlers handlers_;
  asio::io_context io_{1};
  std::optional<asio::executor_work_guard<asio::io_context::executor_type>> work_;
  asio::steady_timer connect_timer_{io_};
  asio::steady_timer reconnect_timer_{io_};
  asio::steady_timer ping_timer_{io_};
  asio::steady_timer liveness_timer_{io_};
  ssl::context ssl_ctx_{ssl::context::tls_client};
  SSL_SESSION* cached_session_ = nullptr;
  std::shared_ptr<Connection> active_conn_;
  std::uint64_t next_conn_id_ = 0;
  std::uint32_t connect_attempt_ = 0;
  bool stopped_ = false;
  bool need_restart_ = false;
  std::atomic<std::uint64_t> next_sub_id_{0};
  std::uint64_t session_gen_ = 0;
  std::uint64_t current_session_ = 0;
  std::atomic<std::uint64_t> active_session_{0};
  std::unique_ptr<StreamEngine> engine_;
  std::mutex lifecycle_mu_;
  std::thread thread_;
  std::string ca_error_;
  AtomicStreamStats stats_;
};

}  // namespace tickstream::detail

namespace tickstream {

StreamClient::StreamClient(StreamConfig config, StreamHandlers handlers)
    : impl_(std::make_unique<detail::StreamClientImpl>(std::move(config), std::move(handlers))) {}

StreamClient::~StreamClient() = default;
StreamClient::StreamClient(StreamClient&&) noexcept = default;
StreamClient& StreamClient::operator=(StreamClient&&) noexcept = default;

void StreamClient::start() { impl_->start(); }

SubscriptionId StreamClient::subscribe(Channel channel, std::span<const std::string_view> symbols) {
  return impl_->subscribe(channel, symbols);
}

void StreamClient::unsubscribe(SubscriptionId id) { impl_->unsubscribe(id); }

void StreamClient::stop() { impl_->stop(); }

StreamStats StreamClient::stats() const { return impl_->stats(); }

}  // namespace tickstream
