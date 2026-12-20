#pragma once

#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "tickstream/error.hpp"

namespace tickstream {
struct RestTransfer;

/// Protocol preference for the default REST transport.
enum class RestProtocol {
  Automatic,  ///< Leave negotiation to libcurl.
  Http11,      ///< Request HTTP/1.1.
  Http2Tls,    ///< Prefer HTTP/2 on HTTPS, allowing HTTP/1.1 fallback.
  Http3Only,   ///< Require HTTP/3 on HTTPS, with no fallback.
};
}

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
  std::chrono::seconds max_idle_age{0};
  bool tcp_keepalive = false;
  RestProtocol protocol = RestProtocol::Automatic;

  bool operator==(const CurlTransportOptions&) const = default;
};

/// HTTP transport seam: the default implementation drives libcurl; tests inject
/// a fake that replays recorded responses without any network access.
class HttpTransport {
 public:
  virtual ~HttpTransport() = default;
  virtual Result<HttpResponse> perform(const HttpRequest& request) = 0;
};

/// Concrete libcurl capability kept separate from the injected HTTP seam.
class CurlHttpTransport : public HttpTransport {
 public:
  virtual Result<HttpResponse> perform_timed(const HttpRequest& request,
                                             std::optional<RestTransfer>& transfer) = 0;
};

std::shared_ptr<HttpTransport> make_curl_transport(std::chrono::milliseconds timeout);
std::shared_ptr<HttpTransport> make_curl_transport(const CurlTransportOptions& options);
std::shared_ptr<CurlHttpTransport> make_rest_curl_transport(const CurlTransportOptions& options);

}  // namespace tickstream::detail
