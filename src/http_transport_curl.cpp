#include "tickstream/detail/http_transport.hpp"

#include <algorithm>
#include <cctype>
#include <string>
#include <utility>

#include <curl/curl.h>

namespace tickstream::detail {
namespace {

struct CurlGlobal {
  CurlGlobal() { curl_global_init(CURL_GLOBAL_DEFAULT); }
  ~CurlGlobal() { curl_global_cleanup(); }
};

void ensure_curl() { static CurlGlobal global; (void)global; }

std::size_t write_cb(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
  auto* out = static_cast<std::string*>(userdata);
  out->append(ptr, size * nmemb);
  return size * nmemb;
}

std::size_t header_cb(char* buffer, std::size_t size, std::size_t nitems, void* userdata) {
  auto* headers = static_cast<std::vector<std::pair<std::string, std::string>>*>(userdata);
  const std::size_t len = size * nitems;
  std::string line(buffer, len);
  const auto colon = line.find(':');
  if (colon != std::string::npos) {
    std::string name = line.substr(0, colon);
    std::string value = line.substr(colon + 1);
    for (char& c : name) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) value.erase(value.begin());
    while (!value.empty() && (value.back() == '\r' || value.back() == '\n' || value.back() == ' ')) value.pop_back();
    if (!name.empty()) headers->emplace_back(std::move(name), std::move(value));
  }
  return len;
}

struct ThreadCurlEasy {
  CURL* handle = nullptr;
  ThreadCurlEasy() { handle = curl_easy_init(); }
  ~ThreadCurlEasy() {
    if (handle) curl_easy_cleanup(handle);
  }
};

// One reusable easy handle per thread: keeps TCP/TLS connections alive between
// REST calls (libcurl keeps the connection cache on the handle).
CURL* thread_easy_handle() {
  thread_local ThreadCurlEasy easy;
  return easy.handle;
}

class CurlTransport final : public HttpTransport {
 public:
  explicit CurlTransport(std::chrono::milliseconds timeout) : timeout_(timeout) { ensure_curl(); }

  Result<HttpResponse> perform(const HttpRequest& request) override {
    CURL* curl = thread_easy_handle();
    if (!curl) {
      return Error{ErrorCategory::Transport, 0, "network_error", "curl_easy_init failed", "", std::nullopt, {}};
    }
    curl_easy_reset(curl);
    HttpResponse response;
    curl_slist* list = nullptr;
    for (const auto& h : request.headers) {
      const std::string line = h.first + ": " + h.second;
      list = curl_slist_append(list, line.c_str());
    }
    curl_easy_setopt(curl, CURLOPT_URL, request.url.c_str());
    if (list) curl_easy_setopt(curl, CURLOPT_HTTPHEADER, list);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_cb);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response.body);
    curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, header_cb);
    curl_easy_setopt(curl, CURLOPT_HEADERDATA, &response.headers);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, static_cast<long>(timeout_.count()));
    curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(curl, CURLOPT_ACCEPT_ENCODING, "");
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 1L);
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 2L);
    if (request.method != "GET") {
      curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, request.method.c_str());
    }
    const CURLcode rc = curl_easy_perform(curl);
    long status = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &status);
    if (list) curl_slist_free_all(list);

    if (rc == CURLE_OPERATION_TIMEDOUT) {
      return Error{ErrorCategory::Timeout, 0, "timeout", curl_easy_strerror(rc), "", std::nullopt, {}};
    }
    if (rc != CURLE_OK) {
      return Error{ErrorCategory::Transport, 0, "network_error", curl_easy_strerror(rc), "", std::nullopt, {}};
    }
    response.status = status;
    return response;
  }

 private:
  std::chrono::milliseconds timeout_;
};

}  // namespace

std::shared_ptr<HttpTransport> make_curl_transport(std::chrono::milliseconds timeout) {
  return std::make_shared<CurlTransport>(timeout);
}

}  // namespace tickstream::detail
