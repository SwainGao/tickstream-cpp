// Offline REST request construction and end-to-end decode.
#include <array>
#include <benchmark/benchmark.h>
#include "tickstream/rest_client.hpp"
#include "tickstream/version.hpp"

namespace {
using namespace tickstream;

struct Tape final : detail::HttpTransport {
  std::string body;
  explicit Tape(int count) {
    body = R"({"symbol":"SI","start":1797606000,"end":1797606005,"truncated":false,"count":)" +
           std::to_string(count) + R"(,"ticks":[)";
    for (int i = 0; i < count; ++i) {
      if (i) body += ',';
      body += R"({"ts":)" + std::to_string(1797606000000000LL + i) +
              (i % 2 ? R"(,"price":32.105,"size":2,"side":"buy"})"
                     : R"(,"price":32.115,"size":1,"side":"sell"})");
    }
    body += "]}";
  }
  Result<detail::HttpResponse> perform(const detail::HttpRequest&) override {
    return detail::HttpResponse{200, {}, body};
  }
};

void history(benchmark::State& state, bool strict) {
  const auto n = static_cast<int>(state.range(0));
  auto transport = std::make_shared<Tape>(n);
  RestConfig cfg;
  cfg.api_key = "offline";
  cfg.strict_l1_parsing = strict;
  RestClient client(cfg, transport);
  const HistoryQuery query{"SI", "1797606000", "1797606005", n};
  for (auto _ : state) {
    auto page = client.get_history_ticks(query);
    if (!page || page->rows.size() != static_cast<std::size_t>(n) ||
        page->rows.back().ts_us != 1797606000000000LL + n - 1 ||
        page->rows.front().price != 32.115 || page->rows.back().side != "buy") {
      state.SkipWithError("unexpected SI tick page");
      return;
    }
    benchmark::DoNotOptimize(page->rows.data());
  }
  state.SetItemsProcessed(state.iterations() * n);
}

// Quote is the periodic REST half of HybridClient. Include request building,
// strict validation, raw ownership, and optional vendor extension fields.
void strict_quote(benchmark::State& state) {
  auto transport = std::make_shared<Tape>(0);
  std::string body = "{";
  for (int i = 0; i < state.range(0); ++i)
    body += "\"ext" + std::to_string(i) + "\":[1,0],";
  body += R"("symbol":"SI","price":32.125,"bid":32.12,"ask":32.13,"ts":1797606000,)"
          R"("price_ts":1797605990,"quote_ts":1797606000,"delayed":false,"delay_secs":0})";
  transport->body = std::move(body);
  RestConfig cfg;
  cfg.api_key = "offline";
  cfg.strict_l1_parsing = true;
  RestClient client(cfg, transport);
  for (auto _ : state) {
    auto q = client.get_quote("SI");
    if (!q || q->bid != 32.12 || q->ask != 32.13 || q->quote_ts != 1797606000 ||
        !q->has_delayed || q->delayed) {
      state.SkipWithError("unexpected SI quote");
      return;
    }
    benchmark::DoNotOptimize(q->bid);
  }
}

// Real request construction out to the transport seam. The raw endpoint
// avoids JSON decode; the untimed probe checks the request and response.
struct RequestSink final : detail::HttpTransport {
  bool probe = true;
  bool request_matches = false;

  Result<detail::HttpResponse> perform(const detail::HttpRequest& req) override {
    if (probe) {
      const std::vector<std::pair<std::string, std::string>> expected{
          {"Authorization", "Bearer offline-request-build-key-123456"},
          {"Accept", "application/json"},
          {"User-Agent", std::string("tickstream-cpp/") + version()}};
      request_matches = req.method == "GET" && req.body.empty() && req.headers == expected &&
                        req.url == "https://bench.invalid/v1/history/ticks?symbol=SI%2FCME"
                                   "&start=1797606000&end=1797606005&limit=100";
    }
    auto* request = &req;
    benchmark::DoNotOptimize(request);
    return detail::HttpResponse{200, {}, "{}"};
  }
};

void rest_request_build(benchmark::State& state) {
  auto transport = std::make_shared<RequestSink>();
  RestConfig cfg;
  cfg.api_key = "offline-request-build-key-123456";
  cfg.base_url = "https://bench.invalid/v1/";
  RestClient client(cfg, transport);
  using Param = std::pair<std::string_view, std::string_view>;
  constexpr std::array params{Param{"symbol", "SI/CME"}, Param{"start", "1797606000"},
                              Param{"end", "1797606005"}, Param{"limit", "100"}};
  const auto probe = client.get_raw("/history/ticks", params);
  if (!probe || probe->meta.status != 200 || probe->body != "{}" || !transport->request_matches) {
    state.SkipWithError("unexpected authenticated history request or raw response");
    return;
  }
  transport->probe = false;
  for (auto _ : state) {
    auto result = client.get_raw("/history/ticks", params);
    benchmark::DoNotOptimize(result);
  }
}

BENCHMARK(rest_request_build);
BENCHMARK(strict_quote)->Arg(0)->Arg(24);
BENCHMARK_CAPTURE(history, compatible, false)->Arg(100)->Arg(50000);
BENCHMARK_CAPTURE(history, strict, true)->Arg(100)->Arg(50000);
}  // namespace
BENCHMARK_MAIN();
