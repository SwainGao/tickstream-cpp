// Manual live futures smoke (never run by automated tests).
// Set TICKSTREAM_API_KEY, then run ./build/ts_smoke [root_symbol] [--book].
// Default: latest L1 REST quote and WebSocket futures ticks. --book adds L2.

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string_view>
#include <thread>

#include "smoke_observation.hpp"
#include "tickstream/rest_client.hpp"

namespace {

const char* category_name(tickstream::ErrorCategory category) {
  using tickstream::ErrorCategory;
  switch (category) {
    case ErrorCategory::Api: return "api";
    case ErrorCategory::Transport: return "transport";
    case ErrorCategory::Timeout: return "timeout";
    case ErrorCategory::Parse: return "parse";
    case ErrorCategory::Config: return "config";
  }
  return "error";
}

int usage() {
  std::fprintf(stderr, "usage: ts_smoke [root_symbol] [--book]\n");
  return 2;
}

}  // namespace

int main(int argc, char** argv) {
  std::string_view symbol = "ES";
  bool have_symbol = false;
  bool want_book = false;
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg = argv[i];
    if (arg == "--book" && !want_book) {
      want_book = true;
    } else if (!have_symbol && !arg.empty() && arg.front() != '-') {
      symbol = arg;
      have_symbol = true;
    } else {
      return usage();
    }
  }
  const char* key = std::getenv("TICKSTREAM_API_KEY");
  if (!key || !*key) {
    std::fprintf(stderr, "set TICKSTREAM_API_KEY\n");
    return 2;
  }

  ts_smoke::Observation observation(symbol, want_book);
  {
    tickstream::RestConfig config;
    config.api_key = key;
    config.strict_l1_parsing = true;
    tickstream::RestClient rest(config);
    const auto quote = rest.get_quote(observation.symbol());
    if (!quote.ok()) {
      std::fprintf(stderr, "quote FAILED category=%s http_status=%d\n",
                   category_name(quote.error().category), quote.error().http_status);
      return 1;
    }
    if (quote->symbol != observation.symbol()) {
      std::fprintf(stderr, "quote FAILED unexpected symbol\n");
      return 1;
    }
    std::printf("quote PASS delayed=%d\n", quote->delayed);
  }

  tickstream::StreamConfig config;
  config.api_key = key;
  config.auto_reconnect = false;
  tickstream::StreamClient client(config, observation.handlers());
  observation.start(client);

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
  while (!observation.failed() && !observation.has_data() &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  client.stop();
  return ts_smoke::exit_code(ts_smoke::report("stream", observation, client.stats(), want_book));
}
