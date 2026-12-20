#include "tickstream/stream_client.hpp"

#include <atomic>
#include <cctype>
#include <cstdlib>
#include <memory>
#include <span>
#include <type_traits>
#include <vector>
#include <cstdio>
#include <deque>
#include <exception>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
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

namespace tickstream::detail {
namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = asio::ip::tcp;
namespace ssl = boost::asio::ssl;

std::string url_encode(std::string_view s) {
  static const char* kHex = "0123456789ABCDEF";
  std::string out;
  out.reserve(s.size());
  for (unsigned char c : s) {
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
      out.push_back(static_cast<char>(c));
    } else {
      out.push_back('%');
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 0x0f]);
    }
  }
  return out;
}

std::string upper_ascii(std::string_view s) {
  std::string out(s);
  for (char& c : out) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  return out;
}

}  // namespace

class StreamClientImpl {
 public:
  StreamClientImpl(StreamConfig config, StreamHandlers handlers)
      : cfg_(std::move(config)), handlers_(std::move(handlers)) {
    if (cfg_.api_key.empty()) {
      const char* env = std::getenv("TICKSTREAM_API_KEY");
      if (env) cfg_.api_key = env;
    }
    ssl_ctx_.set_default_verify_paths();
    ssl_ctx_.set_verify_mode(ssl::verify_peer);
    ca_error_.clear();
    if (!cfg_.ca_file.empty()) {
      boost::system::error_code ec;
      ssl_ctx_.load_verify_file(cfg_.ca_file, ec);
      if (ec) ca_error_ = "cannot load ca_file: " + ec.message();
    }
  }

  ~StreamClientImpl() { stop(); }

  void start() {
    if (thread_.joinable()) return;  // already running
    if (!ca_error_.empty()) {
      report_config_error(ca_error_);
      return;
    }
    if (cfg_.api_key.empty()) {
      report_config_error("missing api_key (and TICKSTREAM_API_KEY is not set)");
      return;
    }
    if (stopped_) {
      io_.restart();
      stopped_ = false;
      published_stats_ = StreamStats{};
      write_queue_.clear();
      write_in_progress_ = false;
    }
    engine_ = std::make_unique<StreamEngine>(cfg_, make_hooks());
    asio::post(io_, [this] { engine_->start(); });
    thread_ = std::thread([this] {
      io_thread_id_ = std::this_thread::get_id();
      io_.run();
      io_thread_id_ = std::thread::id{};
    });
  }

  SubscriptionId subscribe(Channel channel, std::span<const std::string_view> symbols) {
    std::vector<std::string> owned;
    owned.reserve(symbols.size());
    for (std::string_view s : symbols) {
      if (!s.empty()) owned.push_back(upper_ascii(s));
    }
    if (owned.empty() || !thread_.joinable()) return SubscriptionId();
    const std::uint64_t id = ++next_sub_id_;
    asio::post(io_, [this, id, channel, owned = std::move(owned)] {
      if (!engine_) return;
      std::vector<std::string_view> views;
      views.reserve(owned.size());
      for (const auto& s : owned) views.push_back(s);
      engine_->add_subscription(SubscriptionId(id), channel, views);
    });
    return SubscriptionId(id);
  }

  void unsubscribe(SubscriptionId id) {
    if (!id.valid() || !thread_.joinable()) return;
    asio::post(io_, [this, id] {
      if (engine_) engine_->unsubscribe(id);
    });
  }

  void stop() {
    if (!thread_.joinable()) return;
    if (std::this_thread::get_id() == io_thread_id_) {
      // Called from inside a handler on the I/O thread: request shutdown without
      // joining ourselves; the thread exits once the handler returns.
      begin_shutdown();
      return;
    }
    asio::post(io_, [this] { begin_shutdown(); });
    thread_.join();
  }

  StreamStats stats() const {
    std::lock_guard<std::mutex> lock(stats_mu_);
    return published_stats_;
  }

 private:
  EngineHooks make_hooks() {
    EngineHooks hooks;
    hooks.send = [this](std::string_view frame) { send_frame(frame); };
    hooks.connect = [this] { connect_now(); };
    hooks.schedule_connect = [this](std::chrono::milliseconds delay) {
      reconnect_timer_.expires_after(delay);
      reconnect_timer_.async_wait([this](beast::error_code ec) {
        if (!ec && engine_) engine_->on_connect_due();
      });
    };
    hooks.schedule_ping = [this](std::chrono::milliseconds delay) {
      ping_timer_.expires_after(delay);
      ping_timer_.async_wait([this](beast::error_code ec) {
        if (!ec && engine_) engine_->on_ping_due();
      });
    };
    hooks.schedule_liveness = [this](std::chrono::milliseconds delay) {
      liveness_timer_.expires_after(delay);
      liveness_timer_.async_wait([this](beast::error_code ec) {
        if (!ec && engine_) engine_->on_liveness_due();
      });
    };
    hooks.close_transport = [this] { close_transport(); };
    hooks.now = [] { return std::chrono::steady_clock::now(); };
    hooks.on_connection = [this](const ConnectionEvent& ev) { invoke([&] { call_handler(handlers_.on_connection, ev); }); };
    hooks.on_frame = [this](ParsedFrame& frame) { dispatch_frame(frame); };
    hooks.on_error = [this](const StreamError& err) { invoke([&] { call_handler(handlers_.on_error, err); }); };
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
      case FrameKind::Ping:
      case FrameKind::Unknown: break;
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
    stopped_ = true;
    if (engine_) engine_->stop();
    reconnect_timer_.cancel();
    ping_timer_.cancel();
    liveness_timer_.cancel();
    close_transport();
    work_.reset();
  }

  void publish_stats() {
    if (!engine_) return;
    std::lock_guard<std::mutex> lock(stats_mu_);
    published_stats_ = engine_->stats();
  }

  // -------------------------------------------------------------------------
  // WebSocket transport
  // -------------------------------------------------------------------------

  using PlainWs = websocket::stream<beast::tcp_stream>;
  using TlsWs = websocket::stream<beast::ssl_stream<beast::tcp_stream>>;

  void connect_now() {
    if (stopped_ || !engine_) return;
    const StreamConfig& cfg = engine_->config();
    if (cfg.tls) {
      tls_ = std::make_unique<TlsWs>(io_, ssl_ctx_);
      start_connect(*tls_);
    } else {
      plain_ = std::make_unique<PlainWs>(io_);
      start_connect(*plain_);
    }
  }

  template <class Ws>
  void start_connect(Ws& ws) {
    const StreamConfig& cfg = engine_->config();
    const std::string port = std::to_string(cfg.port);
    auto resolver = std::make_shared<tcp::resolver>(io_);
    resolver->async_resolve(cfg.host, port, [this, &ws, resolver, port](beast::error_code ec,
                                                                        tcp::resolver::results_type results) {
      if (stopped_) return;
      if (ec) {
        handle_connect_failed(ec.message());
        return;
      }
      beast::get_lowest_layer(ws).async_connect(
          results, [this, &ws](beast::error_code ec2, const tcp::endpoint&) {
            if (stopped_) return;
            if (ec2) {
              handle_connect_failed(ec2.message());
              return;
            }
            continue_handshake(ws);
          });
    });
  }

  template <class Ws>
  void continue_handshake(Ws& ws) {
    const StreamConfig& cfg = engine_->config();
    if constexpr (std::is_same_v<Ws, TlsWs>) {
      SSL_set_tlsext_host_name(ws.next_layer().native_handle(), cfg.host.c_str());
      ws.next_layer().async_handshake(ssl::stream_base::client, [this, &ws](beast::error_code ec) {
        if (stopped_) return;
        if (ec) {
          handle_connect_failed(ec.message());
          return;
        }
        websocket_handshake(ws);
      });
    } else {
      websocket_handshake(ws);
    }
  }

  template <class Ws>
  void websocket_handshake(Ws& ws) {
    const StreamConfig& cfg = engine_->config();
    const std::string ua = cfg.user_agent.empty() ? (std::string("tickstream-cpp/") + version()) : cfg.user_agent;
    const auto extra = cfg.extra_headers;
    ws.set_option(websocket::stream_base::decorator([ua, extra](websocket::request_type& req) {
      req.set(boost::beast::http::field::user_agent, ua);
      for (const auto& kv : extra) req.set(kv.first, kv.second);
    }));
    std::string host = cfg.host;
    if ((cfg.tls && cfg.port != 443) || (!cfg.tls && cfg.port != 80)) {
      host += ':' + std::to_string(cfg.port);
    }
    const std::string target = cfg.path + "?key=" + url_encode(cfg.api_key);
    ws.binary(false);
    ws.async_handshake(host, target, [this, &ws](beast::error_code ec) {
      if (stopped_) return;
      if (ec) {
        handle_connect_failed(ec.message());
        return;
      }
      handle_opened(ws);
    });
  }

  template <class Ws>
  void handle_opened(Ws& ws) {
    if (engine_) engine_->on_opened();
    publish_stats();
    start_read(ws);
  }

  template <class Ws>
  void start_read(Ws& ws) {
    read_buf_.clear();
    ws.async_read(read_buf_, [this, &ws](beast::error_code ec, std::size_t n) {
      if (stopped_) return;
      if (ec) {
        handle_closed(ec.message());
        return;
      }
      const auto data = read_buf_.data();
      const std::string_view text(static_cast<const char*>(data.data()), n);
      if (engine_) engine_->on_text(text);
      publish_stats();
      read_buf_.consume(n);
      start_read(ws);
    });
  }

  void handle_connect_failed(const std::string& reason) {
    close_transport();
    if (engine_) engine_->on_open_failed(reason);
    publish_stats();
  }

  void handle_closed(const std::string& reason) {
    close_transport();
    if (engine_) engine_->on_closed(0, reason);
    publish_stats();
  }

  template <class Ws>
  void close_ws(Ws* ws) {
    if (!ws) return;
    beast::error_code ec;
    beast::get_lowest_layer(*ws).socket().cancel(ec);
    beast::get_lowest_layer(*ws).socket().close(ec);
  }

  void close_transport() {
    close_ws(plain_.get());
    close_ws(tls_.get());
    write_queue_.clear();
    write_in_progress_ = false;
  }

  void send_frame(std::string_view frame) {
    if (stopped_) return;
    if (write_queue_.size() >= engine_->config().max_pending_writes) {
      close_transport();
      if (engine_) engine_->on_closed(0, "write_queue_overflow");
      return;
    }
    write_queue_.emplace_back(frame);
    if (!write_in_progress_) start_write();
  }

  void start_write() {
    if (write_in_progress_ || write_queue_.empty()) return;
    write_in_progress_ = true;
    if (plain_) {
      write_next(*plain_);
    } else if (tls_) {
      write_next(*tls_);
    } else {
      write_in_progress_ = false;
    }
  }

  template <class Ws>
  void write_next(Ws& ws) {
    ws.text(true);
    ws.async_write(asio::buffer(write_queue_.front()), [this, &ws](beast::error_code ec, std::size_t) {
      if (stopped_) return;
      write_in_progress_ = false;
      if (ec) {
        handle_closed(ec.message());
        return;
      }
      write_queue_.pop_front();
      if (!write_queue_.empty()) start_write();
    });
  }

  StreamConfig cfg_;
  StreamHandlers handlers_;
  asio::io_context io_;
  asio::executor_work_guard<asio::io_context::executor_type> work_{asio::make_work_guard(io_)};
  asio::steady_timer reconnect_timer_{io_};
  asio::steady_timer ping_timer_{io_};
  asio::steady_timer liveness_timer_{io_};
  ssl::context ssl_ctx_{ssl::context::tls_client};
  std::unique_ptr<PlainWs> plain_;
  std::unique_ptr<TlsWs> tls_;
  beast::flat_buffer read_buf_;
  std::deque<std::string> write_queue_;
  bool write_in_progress_ = false;
  bool stopped_ = false;
  std::atomic<std::uint64_t> next_sub_id_{0};
  std::unique_ptr<StreamEngine> engine_;
  std::thread thread_;
  std::thread::id io_thread_id_;
  std::string ca_error_;
  mutable std::mutex stats_mu_;
  StreamStats published_stats_;
};

}  // namespace tickstream::detail

namespace tickstream {

StreamClient::StreamClient(StreamConfig config, StreamHandlers handlers)
    : impl_(std::make_unique<detail::StreamClientImpl>(std::move(config), std::move(handlers))) {}

StreamClient::~StreamClient() = default;

void StreamClient::start() { impl_->start(); }

SubscriptionId StreamClient::subscribe(Channel channel, std::span<const std::string_view> symbols) {
  return impl_->subscribe(channel, symbols);
}

void StreamClient::unsubscribe(SubscriptionId id) { impl_->unsubscribe(id); }

void StreamClient::stop() { impl_->stop(); }

StreamStats StreamClient::stats() const { return impl_->stats(); }

}  // namespace tickstream
