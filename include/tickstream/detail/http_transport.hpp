#pragma once

#include <chrono>
#include <cstddef>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "tickstream/error.hpp"

namespace tickstream::detail {

struct HttpRequest {
  std::string method = "GET";
  std::string url;
  std::vector<std::pair<std::string, std::string>> headers;
  std::string body;
};

struct HttpResponse {
  long status = 0;
  std::vector<std::pair<std::string, std::string>> headers;  // names lower-cased
  std::string body;
};

struct CurlTransportOptions {
  std::chrono::milliseconds timeout{30000};
  std::chrono::milliseconds connect_timeout{10000};
  std::string ca_file;
  std::size_t max_response_bytes = 64u * 1024u * 1024u;
};

/// HTTP transport seam: the default implementation drives libcurl; tests inject
/// a fake that replays recorded responses without any network access.
class HttpTransport {
 public:
  virtual ~HttpTransport() = default;
  virtual Result<HttpResponse> perform(const HttpRequest& request) = 0;
};

std::shared_ptr<HttpTransport> make_curl_transport(std::chrono::milliseconds timeout);
std::shared_ptr<HttpTransport> make_curl_transport(const CurlTransportOptions& options);

}  // namespace tickstream::detail
