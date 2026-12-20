// Installed SDK, synthetic credential, IPv4 loopback only.
#include <charconv>
#include <chrono>
#include <cstdint>
#include <string_view>
#include <tickstream/rest_client.hpp>

int main(int argc, char** argv) {
  if (argc != 2) return 2;
  std::uint16_t port{};
  const std::string_view text(argv[1]);
  const auto end = text.data() + text.size();
  const auto parsed = std::from_chars(text.data(), end, port);
  if (parsed.ec != std::errc{} || parsed.ptr != end || !port) return 2;

  tickstream::RestConfig config;
  config.protocol = tickstream::RestProtocol::Http3Only;
  config.api_key = "loopback";
  config.base_url = "https://127.0.0.1:" + std::to_string(port) + "/v1";
  config.ca_file = "ca.pem";
  config.strict_l1_parsing = true;
  config.timeout = config.connect_timeout = std::chrono::seconds(4);
  tickstream::RestTransfer stats;
  int attempts = 0;
  config.on_transfer = [&](const auto& t) { stats = t; ++attempts; };
  tickstream::RestClient client(config);
  for (int n = 1; n <= 2; ++n) {
    const auto quote = client.get_quote("SI");
    if (!quote || quote->symbol != "SI" || quote->bid != 32.12 || quote->ask != 32.13 ||
        attempts != n || stats.http_version != 30 || !stats.transport_ok ||
        stats.http_status != 200 || stats.new_connections != 2 - n) return 1;
    if (n == 1 && (stats.tcp_us != -1 || stats.tls_us != -1)) return 1;
    if (n == 2 && (stats.dns_us || stats.tcp_us || stats.tls_us)) return 1;
  }
}
