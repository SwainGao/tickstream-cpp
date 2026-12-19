#pragma once

#include <chrono>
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
};

struct HttpResponse {
  long status = 0;
  std::vector<std::pair<std::string, std::string>> headers;  // names lower-cased
  std::string body;
};

/// HTTP transport seam: the default implementation drives libcurl; tests inject
/// a fake that replays recorded responses without any network access.
class HttpTransport {
 public:
  virtual ~HttpTransport() = default;
  virtual Result<HttpResponse> perform(const HttpRequest& request) = 0;
};

std::shared_ptr<HttpTransport> make_curl_transport(std::chrono::milliseconds timeout);

}  // namespace tickstream::detail
