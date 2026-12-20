// Manual live futures smoke: two WebSocket connections on the same API key.
// Set TICKSTREAM_API_KEY, then run ./build/ts_two_conn_smoke [root_a] [root_b].
// Never run by automated tests.

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string_view>
#include <thread>

#include "smoke_observation.hpp"

int main(int argc, char** argv) {
  const std::string_view symbol_a = argc > 1 ? argv[1] : "ES";
  const std::string_view symbol_b = argc > 2 ? argv[2] : "NQ";
  if (argc > 3 || symbol_a.empty() || symbol_a.front() == '-' ||
      symbol_b.empty() || symbol_b.front() == '-') {
    std::fprintf(stderr, "usage: ts_two_conn_smoke [root_a] [root_b]\n");
    return 2;
  }
  const char* key = std::getenv("TICKSTREAM_API_KEY");
  if (!key || !*key) {
    std::fprintf(stderr, "set TICKSTREAM_API_KEY\n");
    return 2;
  }
  tickstream::StreamConfig config;
  config.api_key = key;
  config.auto_reconnect = false;

  ts_smoke::Observation a(symbol_a);
  ts_smoke::Observation b(symbol_b);
  tickstream::StreamClient client_a(config, a.handlers());
  tickstream::StreamClient client_b(config, b.handlers());
  a.start(client_a);
  b.start(client_b);

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
  while (!((a.failed() || a.has_data()) && (b.failed() || b.has_data())) &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }

  client_a.stop();
  client_b.stop();
  const auto result_a = ts_smoke::report("conn0", a, client_a.stats());
  const auto result_b = ts_smoke::report("conn1", b, client_b.stats());
  return ts_smoke::exit_code(result_a, result_b);
}
