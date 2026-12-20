// External consumer. Only the driver reads this anonymous pipe; raw data is
// never part of the report. In replay/loopback mode no account key is used.
#include <boost/json/src.hpp>
#include <tickstream/rest_client.hpp>
#include <tickstream/version.hpp>

#include <bit>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

namespace j = boost::json;
using namespace tickstream;

namespace {
struct Once final : detail::HttpTransport {
  std::string expected;
  std::shared_ptr<detail::HttpTransport> wire;
  j::object info;
  bool called = false;
  Result<detail::HttpResponse> perform(const detail::HttpRequest& req) override {
    if (called || req.method != "GET" || req.url != expected || !req.body.empty())
      throw std::runtime_error("request outside plan");
    called = true;
    info["url"] = req.url;
    info["method"] = req.method;
    if (!wire) {
      std::string body{std::istreambuf_iterator<char>(std::cin), {}};
      info["status"] = 200;
      return detail::HttpResponse{200, {}, std::move(body)};
    }
    const auto start = std::chrono::steady_clock::now();
    auto result = wire->perform(req);
    info["transport_us"] = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - start).count();
    info["status"] = result ? result->status : 0;
    if (result) {
      for (const auto& [key, val] : result->headers) {
        if (key == "date" || key == "etag" || key == "last-modified" ||
            key == "x-history-clamped" || key == "x-end-clamped") info[key] = val;
      }
    }
    return result;
  }
};

template<class T>
j::object describe(const Result<T>& result) {
  j::object out;
  if (!result) {
    const auto& err = result.error();
    out["error"] = err.category == ErrorCategory::Timeout ? "timeout" :
                   err.category == ErrorCategory::Parse ? "parse" :
                   err.category == ErrorCategory::Transport ? "transport" : "api";
    out["code"] = err.code;
    out["gated"] = err.is_gated();
    return out;
  }
  const T& page = *result;
  out["raw"] = page.raw;
  j::array rows;
  if constexpr (std::is_same_v<T, Symbols>) {
    for (const auto& s : page.futures)
      rows.emplace_back(j::object{{"symbol",s.symbol}, {"contract",s.contract},
          {"exchange",s.exchange}, {"contractSince",s.contract_since},
          {"subscribed",s.subscribed}, {"streaming",s.streaming}});
  } else if constexpr (std::is_same_v<T, Quote>) {
    j::object quote{{"symbol", page.symbol}, {"ts", page.ts},
                    {"price_ts", page.price_ts}, {"quote_ts", page.quote_ts},
                    {"price_bits", std::bit_cast<std::uint64_t>(page.price)},
                    {"bid_bits", std::bit_cast<std::uint64_t>(page.bid)},
                    {"ask_bits", std::bit_cast<std::uint64_t>(page.ask)}};
    if (page.has_delayed) quote["delayed"] = page.delayed;
    if (page.has_delay_secs) quote["delay_secs"] = page.delay_secs;
    rows.emplace_back(std::move(quote));
  } else {
    out["count"] = page.count;
    out["truncated"] = page.truncated;
    if constexpr (std::is_same_v<T, TickPage>) {
      out["order"] = page.order;
      if (page.has_window) {
        out["start"] = page.window_start;
        out["end"] = page.window_end;
      }
    } else {
      out["symbol"] = page.symbol;
      out["history_clamped"] = page.history_clamped;
      if constexpr (std::is_same_v<T, TickHistory>) {
        out["start"] = page.start;
        out["end"] = page.end;
        out["snapshot_until"] = page.snapshot_until ? j::value(*page.snapshot_until) : j::value(nullptr);
      }
    }
    for (const auto& r : page.rows) {
      j::object row{{"ts", r.ts_us}, {"size", r.size},
                    {"price_bits", std::bit_cast<std::uint64_t>(r.price)}};
      if constexpr (std::is_same_v<T, BookHistory>) {
        row["side"] = r.side == BookSide::Bid ? "bid" : r.side == BookSide::Ask ? "ask" : "unknown";
        row["level"] = r.level;
        row["flag"] = r.flag;
      } else {
        row["side"] = r.side;
      }
      rows.emplace_back(std::move(row));
    }
  }
  out["rows"] = std::move(rows);
  return out;
}
}  // namespace

int main(int argc, char** argv) try {
  if (argc == 2 && std::string_view(argv[1]) == "version") {
    std::cout << version();
    return 0;
  }
  struct stat st{};
  if (argc != 8 || fstat(STDOUT_FILENO, &st) || !S_ISFIFO(st.st_mode)) return 2;
  const std::string mode = argv[1], op = argv[2], symbol = argv[3], start = argv[4], end = argv[5];
  const auto limit = std::stoll(argv[6]);
  RestConfig cfg;
  cfg.strict_l1_parsing = true;
  cfg.max_retries = 0;
  cfg.timeout = std::chrono::seconds(10);
  auto tap = std::make_shared<Once>();
  if (mode != "live") {
    cfg.api_key = "loopback";
    if (mode != "replay") {
      const auto port = std::stoi(mode);
      if (port < 1 || port > 65535) return 2;
      cfg.base_url = "http://127.0.0.1:" + std::to_string(port) + "/v1";
      cfg.timeout = std::chrono::milliseconds(350);
    }
  }
  if (mode == "live" && (op == "book" || (op != "symbols" && symbol != "SI"))) return 2;
  if (mode != "replay") {
    detail::CurlTransportOptions options;
    options.timeout = cfg.timeout;
    options.max_response_bytes = 4 * 1024 * 1024;
    tap->wire = detail::make_curl_transport(options);
  }
  tap->expected = cfg.base_url + argv[7];
  RestClient client(cfg, tap);
  j::object out;
  if (op == "symbols") out = describe(client.get_symbols());
  else if (op == "quote") out = describe(client.get_quote(symbol));
  else if (op == "recent")
    out = describe(client.get_ticks(TickQuery{symbol, start, end, std::nullopt, std::nullopt}));
  else if (op == "ticks")
    out = describe(client.get_history_ticks(HistoryQuery{symbol, start, end, limit}));
  else if (op == "book")
    out = describe(client.get_history_book(BookHistoryQuery{symbol, start, end, std::nullopt, limit}));
  else return 2;
  if (!tap->called) return 3;
  out["request"] = std::move(tap->info);
  std::cout << j::serialize(out);
  return 0;
} catch (...) {
  return 4;  // Never echo exceptions or request headers.
}
