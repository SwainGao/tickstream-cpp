#include "tickstream/detail/http_transport.hpp"

#include <array>
#include <cstddef>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include <curl/curl.h>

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

class CurlTransport final : public HttpTransport {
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

    for (const auto& h : request.headers) {
      const std::string line = h.first + ": " + h.second;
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
    curl_easy_setopt(curl, CURLOPT_PROTOCOLS_STR, "http,https");
#else
    curl_easy_setopt(curl, CURLOPT_PROTOCOLS, CURLPROTO_HTTP | CURLPROTO_HTTPS);
#endif

    if (request.method == "POST") {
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
    if (rc != CURLE_OK) {
      auto msg = std::string(errbuf[0] ? errbuf : curl_easy_strerror(rc));
      if (rc == CURLE_OPERATION_TIMEDOUT) {
        return Error{ErrorCategory::Timeout, 0, "timeout", std::move(msg), "", std::nullopt, {}};
      }
      return Error{ErrorCategory::Transport, 0, "network_error", std::move(msg), "", std::nullopt, {}};
    }
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &response.status);
    return response;
  }

 private:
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
  return std::make_shared<CurlTransport>(options);
}

}  // namespace tickstream::detail
