#include "tickstream/detail/http_transport.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <curl/curl.h>

#include "tickstream/rest_client.hpp"
#include "util.hpp"

namespace tickstream::detail {
namespace {

// Intentionally no static curl_global_cleanup(): avoids teardown races with
// worker threads or host applications that also use libcurl.
CURLcode curl_global_status() {
  static const CURLcode status = curl_global_init(CURL_GLOBAL_DEFAULT);
  return status;
}

struct WriteState {
  std::string* body = nullptr;
  std::size_t max_bytes = 64u * 1024u * 1024u;
};

std::size_t write_cb(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
  try {
    auto* st = static_cast<WriteState*>(userdata);
    const std::size_t total = size * nmemb;
    if (st->body->size() > st->max_bytes || total > st->max_bytes - st->body->size()) {
      return 0;  // triggers CURLE_WRITE_ERROR
    }
    st->body->append(ptr, total);
    return total;
  } catch (...) {
    return 0;
  }
}

std::size_t header_cb(char* buffer, std::size_t size, std::size_t nitems, void* userdata) {
  try {
    auto* headers = static_cast<std::vector<std::pair<std::string, std::string>>*>(userdata);
    const std::size_t len = size * nitems;
    std::string_view line(buffer, len);
    // Reset headers on each new HTTP status block (e.g. 100 Continue, redirects).
    if (line.size() >= 5 && line.compare(0, 5, "HTTP/") == 0) {
      headers->clear();
      return len;
    }
    const auto colon = line.find(':');
    if (colon != std::string_view::npos) {
      std::string name = to_lower_ascii(line.substr(0, colon));
      std::string_view value = line.substr(colon + 1);
      while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) {
        value.remove_prefix(1);
      }
      while (!value.empty() && (value.back() == '\r' || value.back() == '\n' ||
                                value.back() == ' ' || value.back() == '\t')) {
        value.remove_suffix(1);
      }
      if (!name.empty()) headers->emplace_back(std::move(name), std::string(value));
    }
    return len;
  } catch (...) {
    return 0;
  }
}

Error connection_config_error(std::string message) {
  return Error{ErrorCategory::Config, 0, "config_error", std::move(message), "", std::nullopt, {}};
}

std::optional<Error> set_http_protocol(CURL* curl, RestProtocol protocol, std::string_view url) {
  long version = CURL_HTTP_VERSION_NONE;
  switch (protocol) {
    case RestProtocol::Automatic: return std::nullopt;
    case RestProtocol::Http11:
      version = CURL_HTTP_VERSION_1_1;
      break;
    case RestProtocol::Http2Tls: {
#if LIBCURL_VERSION_NUM >= 0x072f00  // CURL_HTTP_VERSION_2TLS (7.47.0)
      const auto* runtime = curl_version_info(CURLVERSION_NOW);
      if (!runtime || runtime->version_num < 0x072f00 || !(runtime->features & CURL_VERSION_HTTP2)) {
        return connection_config_error("Http2Tls requires libcurl 7.47+ with HTTP/2 support");
      }
      version = CURL_HTTP_VERSION_2TLS;
      break;
#else
      return connection_config_error("Http2Tls requires libcurl 7.47+ with HTTP/2 support");
#endif
    }
    case RestProtocol::Http3Only: {
      if (to_lower_ascii(url.substr(0, 8)) != "https://") {
        return connection_config_error("Http3Only requires an https:// URL");
      }
#if LIBCURL_VERSION_NUM >= 0x075800  // CURL_HTTP_VERSION_3ONLY (7.88.0)
      const auto* runtime = curl_version_info(CURLVERSION_NOW);
      if (!runtime || runtime->version_num < 0x075800 || !(runtime->features & CURL_VERSION_HTTP3)) {
        return connection_config_error("Http3Only requires libcurl 7.88+ with HTTP/3 support");
      }
      version = CURL_HTTP_VERSION_3ONLY;
      break;
#else
      return connection_config_error("Http3Only requires libcurl 7.88+ with HTTP/3 support");
#endif
    }
    default: return connection_config_error("invalid REST protocol policy");
  }
  const auto rc = curl_easy_setopt(curl, CURLOPT_HTTP_VERSION, version);
  if (rc != CURLE_OK) {
    return connection_config_error(std::string("cannot set REST protocol: ") + curl_easy_strerror(rc));
  }
  return std::nullopt;
}

template <class T>
std::optional<T> curl_info(CURL* curl, CURLINFO info) {
  T value{};
  if (curl_easy_getinfo(curl, info, &value) != CURLE_OK) return std::nullopt;
  return value;
}

RestTransfer transfer_info(CURL* curl, CURLcode status, long http_status) {
  RestTransfer transfer;
  transfer.http_status = http_status;
  transfer.transport_ok = status == CURLE_OK;
  transfer.new_connections = curl_info<long>(curl, CURLINFO_NUM_CONNECTS).value_or(-1);
#if LIBCURL_VERSION_NUM >= 0x073200  // CURLINFO_HTTP_VERSION (7.50.0)
  // A connection or proxy tunnel alone tells us nothing about the response
  // protocol. Read the version only when libcurl has observed an HTTP status.
  if (http_status != 0) {
    switch (curl_info<long>(curl, CURLINFO_HTTP_VERSION).value_or(0)) {
      case CURL_HTTP_VERSION_1_0: transfer.http_version = 10; break;
      case CURL_HTTP_VERSION_1_1: transfer.http_version = 11; break;
      case CURL_HTTP_VERSION_2_0: transfer.http_version = 20; break;
#if LIBCURL_VERSION_NUM >= 0x074200  // CURL_HTTP_VERSION_3 (7.66.0)
      case CURL_HTTP_VERSION_3: transfer.http_version = 30; break;
#endif
      default: break;
    }
  }
#endif
  // No new connection plus a completed transfer proves reuse. A zero count
  // on a failed DNS/TCP/TLS or stale-connection attempt does not.
  const bool reused = transfer.transport_ok && transfer.new_connections == 0;
  if (reused) {
    transfer.dns_us = transfer.tcp_us = transfer.tls_us = 0;
  }

#if LIBCURL_VERSION_NUM >= 0x073d00  // CURLINFO_*_TIME_T (7.61.0)
  const auto micros = [curl](CURLINFO info) -> std::int64_t {
    const auto value = curl_info<curl_off_t>(curl, info);
    return value && *value >= 0 && std::in_range<std::int64_t>(*value)
               ? static_cast<std::int64_t>(*value) : -1;
  };
  transfer.total_us = micros(CURLINFO_TOTAL_TIME_T);
  const auto start_transfer = micros(CURLINFO_STARTTRANSFER_TIME_T);
  if (start_transfer > 0) transfer.ttfb_us = start_transfer;
  if (reused) return transfer;

  const auto name_lookup = micros(CURLINFO_NAMELOOKUP_TIME_T);
  const auto connect = micros(CURLINFO_CONNECT_TIME_T);
  const auto pretransfer = micros(CURLINFO_PRETRANSFER_TIME_T);
  if (name_lookup > 0 && (transfer.new_connections > 0 || pretransfer == 0)) {
    transfer.dns_us = name_lookup;
  } else if (name_lookup == 0 && connect > 0 && transfer.new_connections > 0) {
    transfer.dns_us = 0;
  }
  // QUIC integrates transport setup and the TLS handshake; these timers do
  // not represent separate TCP/TLS phases. Confirmed reuse already returned 0.
  if (transfer.http_version == 30) return transfer;
  if (transfer.new_connections > 0 && connect > 0 && transfer.dns_us >= 0 &&
      connect >= transfer.dns_us) {
    transfer.tcp_us = connect - transfer.dns_us;
  }

  bool direct = false;
#if LIBCURL_VERSION_NUM >= 0x080700  // CURLINFO_USED_PROXY (8.7.0)
  direct = curl_info<long>(curl, CURLINFO_USED_PROXY) == 0;
#endif
  const auto scheme_info = curl_info<char*>(curl, CURLINFO_SCHEME).value_or(nullptr);
  const std::string_view scheme = scheme_info ? scheme_info : "";
  const auto app_connect = micros(CURLINFO_APPCONNECT_TIME_T);
  // HTTP can still traverse an HTTPS proxy. libcurl's two endpoints do
  // not isolate a TLS phase when proxy use is unknown or a tunnel is present.
  if (scheme == "http" && direct) {
    transfer.tls_us = 0;
  } else if (scheme == "https" && direct && transfer.new_connections > 0 && connect > 0 &&
             app_connect >= connect) {
    transfer.tls_us = app_connect - connect;
  }
#endif
  return transfer;
}

class CurlTransport final : public CurlHttpTransport {
 public:
  explicit CurlTransport(CurlTransportOptions opts)
      : opts_(std::move(opts)), init_status_(curl_global_status()) {
    if (opts_.timeout.count() <= 0) opts_.timeout = std::chrono::milliseconds(30000);
    if (opts_.max_response_bytes == 0) opts_.max_response_bytes = 64u * 1024u * 1024u;
  }

  ~CurlTransport() override {
    std::lock_guard<std::mutex> lock(pool_mu_);
    for (std::size_t i = 0; i < pool_size_; ++i) curl_easy_cleanup(pool_[i]);
  }

  Result<HttpResponse> perform(const HttpRequest& request) override {
    return perform_impl(request, nullptr);
  }

  Result<HttpResponse> perform_timed(const HttpRequest& request,
                                     std::optional<RestTransfer>& transfer) override {
    transfer.reset();
    return perform_impl(request, &transfer);
  }

 private:
  std::optional<Error> connection_options(CURL* curl) const {
    if (opts_.max_idle_age.count() != 0) {
      const auto seconds = opts_.max_idle_age.count();
      if (seconds < 0 || !std::in_range<long>(seconds)) {
        return connection_config_error("invalid max_idle_age: expected nonnegative seconds in libcurl range");
      }
#if LIBCURL_VERSION_NUM >= 0x074100  // CURLOPT_MAXAGE_CONN (7.65.0)
      const auto rc = curl_easy_setopt(curl, CURLOPT_MAXAGE_CONN, static_cast<long>(seconds));
      if (rc != CURLE_OK) {
        return connection_config_error(std::string("cannot set max_idle_age: ") + curl_easy_strerror(rc));
      }
#else
      return connection_config_error("max_idle_age requires libcurl 7.65.0 or later");
#endif
    }
    if (opts_.tcp_keepalive) {
#if LIBCURL_VERSION_NUM >= 0x071900  // CURLOPT_TCP_KEEPALIVE (7.25.0)
      const auto rc = curl_easy_setopt(curl, CURLOPT_TCP_KEEPALIVE, 1L);
      if (rc != CURLE_OK) {
        return connection_config_error(std::string("cannot set tcp_keepalive: ") + curl_easy_strerror(rc));
      }
#else
      return connection_config_error("tcp_keepalive requires libcurl 7.25.0 or later");
#endif
    }
    return std::nullopt;
  }

  Result<HttpResponse> perform_impl(const HttpRequest& request,
                                    std::optional<RestTransfer>* transfer) {
    struct PooledHandle {
      CurlTransport* owner;
      CURL* handle;
      ~PooledHandle() {
        if (handle) owner->release_handle(handle);
      }
    };

    if (init_status_ != CURLE_OK) {
      return Error{ErrorCategory::Transport, 0, "network_error", curl_easy_strerror(init_status_), "",
                   std::nullopt, {}};
    }

    char errbuf[CURL_ERROR_SIZE] = {};
    HttpResponse response;
    WriteState write_state{&response.body, opts_.max_response_bytes};
    std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> list(nullptr, curl_slist_free_all);

    CURL* curl = acquire_handle();
    if (!curl) {
      return Error{ErrorCategory::Transport, 0, "network_error", "curl_easy_init failed", "",
                   std::nullopt, {}};
    }
    PooledHandle guard{this, curl};
    if (opts_.protocol != RestProtocol::Automatic) {
      if (auto error = set_http_protocol(curl, opts_.protocol, request.url)) return std::move(*error);
    }
    if (opts_.max_idle_age.count() != 0 || opts_.tcp_keepalive) {
      if (auto error = connection_options(curl)) return std::move(*error);
    }

    std::string line;
    for (const auto& [name, value] : request.headers) {
      line.clear();
      line.reserve(name.size() + 2 + value.size());
      line += name;
      line += ": ";
      line += value;
      curl_slist* next = curl_slist_append(list.get(), line.c_str());
      if (!next) {
        return Error{ErrorCategory::Transport, 0, "network_error", "curl_slist_append failed", "",
                     std::nullopt, {}};
      }
      // Appending to a nonempty list keeps the same head.
      if (!list) list.reset(next);
    }

    curl_easy_setopt(curl, CURLOPT_URL, request.url.c_str());
    curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, errbuf);
    if (list) curl_easy_setopt(curl, CURLOPT_HTTPHEADER, list.get());
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_cb);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &write_state);
    curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, header_cb);
    curl_easy_setopt(curl, CURLOPT_HEADERDATA, &response.headers);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, static_cast<long>(opts_.timeout.count()));
    if (opts_.connect_timeout.count() > 0) {
      curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT_MS,
                       static_cast<long>(opts_.connect_timeout.count()));
    }
    curl_easy_setopt(curl, CURLOPT_TCP_NODELAY, 1L);
    curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(curl, CURLOPT_ACCEPT_ENCODING, "");
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 1L);
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 2L);
    if (!opts_.ca_file.empty()) {
      curl_easy_setopt(curl, CURLOPT_CAINFO, opts_.ca_file.c_str());
    }
#if LIBCURL_VERSION_NUM >= 0x075500
    const bool https_only = opts_.protocol == RestProtocol::Http3Only;
    const auto allowed = curl_easy_setopt(curl, CURLOPT_PROTOCOLS_STR, https_only ? "https" : "http,https");
    if (https_only && allowed != CURLE_OK) {
      return connection_config_error(std::string("cannot require https for Http3Only: ") +
                                     curl_easy_strerror(allowed));
    }
#else
    // Http3Only is rejected by set_http_protocol before reaching this branch.
    curl_easy_setopt(curl, CURLOPT_PROTOCOLS, CURLPROTO_HTTP | CURLPROTO_HTTPS);
#endif

    if (request.method == "POST") {
      // libcurl can resend a request if an existing connection closes before
      // the response. A POST may already have taken effect on the server.
      const CURLcode fresh = curl_easy_setopt(curl, CURLOPT_FRESH_CONNECT, 1L);
      if (fresh != CURLE_OK) {
        return Error{ErrorCategory::Transport, 0, "network_error", curl_easy_strerror(fresh), "",
                     std::nullopt, {}};
      }
      curl_easy_setopt(curl, CURLOPT_POST, 1L);
      curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE_LARGE,
                       static_cast<curl_off_t>(request.body.size()));
      curl_easy_setopt(curl, CURLOPT_POSTFIELDS,
                       request.body.empty() ? "" : request.body.data());
    } else if (request.method != "GET") {
      curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, request.method.c_str());
      if (!request.body.empty()) {
        curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE_LARGE,
                         static_cast<curl_off_t>(request.body.size()));
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, request.body.data());
      }
    }

    const CURLcode rc = curl_easy_perform(curl);
    if (rc == CURLE_OK || transfer) curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &response.status);
    if (transfer) transfer->emplace(transfer_info(curl, rc, response.status));
    if (rc != CURLE_OK) {
      auto msg = std::string(errbuf[0] ? errbuf : curl_easy_strerror(rc));
      if (rc == CURLE_OPERATION_TIMEDOUT) {
        return Error{ErrorCategory::Timeout, 0, "timeout", std::move(msg), "", std::nullopt, {}};
      }
      return Error{ErrorCategory::Transport, 0, "network_error", std::move(msg), "", std::nullopt, {}};
    }
    return response;
  }

  static constexpr std::size_t kMaxPooledHandles = 16;

  CURL* acquire_handle() {
    {
      std::lock_guard<std::mutex> lock(pool_mu_);
      if (pool_size_ != 0) return pool_[--pool_size_];
    }
    return curl_easy_init();
  }

  void release_handle(CURL* h) noexcept {
    // Drop request pointers before their storage dies; keep the connection cache.
    curl_easy_reset(h);
    {
      std::lock_guard<std::mutex> lock(pool_mu_);
      if (pool_size_ < pool_.size()) {
        pool_[pool_size_++] = h;
        return;
      }
    }
    curl_easy_cleanup(h);
  }

  CurlTransportOptions opts_;
  const CURLcode init_status_;
  std::mutex pool_mu_;
  std::array<CURL*, kMaxPooledHandles> pool_{};
  std::size_t pool_size_ = 0;
};

}  // namespace

std::shared_ptr<HttpTransport> make_curl_transport(std::chrono::milliseconds timeout) {
  CurlTransportOptions opts;
  opts.timeout = timeout;
  return std::make_shared<CurlTransport>(std::move(opts));
}

std::shared_ptr<HttpTransport> make_curl_transport(const CurlTransportOptions& options) {
  return make_rest_curl_transport(options);
}

std::shared_ptr<CurlHttpTransport> make_rest_curl_transport(const CurlTransportOptions& options) {
  return std::make_shared<CurlTransport>(options);
}

}  // namespace tickstream::detail
