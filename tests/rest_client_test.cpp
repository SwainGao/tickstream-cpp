#include <gtest/gtest.h>

#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "tickstream/rest_client.hpp"

namespace {

using namespace tickstream;
using tickstream::detail::HttpRequest;
using tickstream::detail::HttpResponse;
using tickstream::detail::HttpTransport;

std::string read_fixture(const char* name) {
  std::string path = std::string(TS_FIXTURE_DIR) + "/" + name;
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    std::fprintf(stderr, "missing fixture: %s\n", path.c_str());
    return {};
  }
  std::ostringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

struct Reply {
  long status = 200;
  std::vector<std::pair<std::string, std::string>> headers;
  std::string body;
};

class FakeTransport : public HttpTransport {
 public:
  std::function<Result<Reply>(const HttpRequest&)> handler;
  mutable std::vector<HttpRequest> requests;

  Result<HttpResponse> perform(const HttpRequest& req) override {
    requests.push_back(req);
    auto reply = handler(req);
    if (!reply.ok()) return reply.error();
    HttpResponse resp;
    resp.status = reply.value().status;
    resp.headers = reply.value().headers;
    resp.body = reply.value().body;
    return resp;
  }
};

class RestClientTest : public ::testing::Test {
 protected:
  void SetUp() override { transport_ = std::make_shared<FakeTransport>(); }

  void reply(long status, std::string body,
             std::vector<std::pair<std::string, std::string>> headers = {}) {
    transport_->handler = [status, body = std::move(body), headers = std::move(headers)](
                              const HttpRequest&) -> Result<Reply> {
      return Reply{status, headers, body};
    };
  }

  void reply_failure(Error err) {
    transport_->handler = [err = std::move(err)](const HttpRequest&) -> Result<Reply> { return err; };
  }

  void reply_fixture(const char* name) { reply(200, read_fixture(name)); }

  RestClient make_client() {
    RestConfig cfg;
    cfg.api_key = "sk_test_key";
    return RestClient(cfg, transport_);
  }

  std::shared_ptr<FakeTransport> transport_;
};

bool has_header(const HttpRequest& req, std::string_view name, std::string_view value) {
  for (const auto& [k, v] : req.headers) {
    if (k == name && v == value) return true;
  }
  return false;
}

TEST_F(RestClientTest, GetSymbolsParsesVerifiedShape) {
  reply_fixture("symbols.json");
  auto client = make_client();
  auto res = client.get_symbols();
  ASSERT_TRUE(res.ok()) << res.error().message;
  const Symbols& s = res.value();
  EXPECT_EQ(s.meta.status, 200);
  ASSERT_EQ(s.futures.size(), 54u);
  EXPECT_EQ(s.futures[0].symbol, "ES");
  EXPECT_EQ(s.futures[0].name, "E-mini S&P 500");
  EXPECT_EQ(s.futures[0].exchange, "CME");
  EXPECT_EQ(s.futures[0].contract, "ESH7");
  EXPECT_TRUE(s.futures[0].subscribed);
  EXPECT_TRUE(s.futures[0].streaming);
  ASSERT_EQ(s.options.size(), 15u);
  EXPECT_EQ(s.options[0].symbol, "ES");
  EXPECT_EQ(s.raw_json(), read_fixture("symbols.json"));
  ASSERT_EQ(transport_->requests.size(), 1u);
  const HttpRequest& req = transport_->requests.back();
  EXPECT_EQ(req.method, "GET");
  EXPECT_EQ(req.url, "https://api.tick-stream.xyz/v1/symbols");
  EXPECT_TRUE(has_header(req, "Authorization", "Bearer sk_test_key"));
  EXPECT_TRUE(has_header(req, "Accept", "application/json"));
}

TEST_F(RestClientTest, GetMetricsNeedsNoAuth) {
  reply_fixture("metrics.json");
  auto client = make_client();
  auto res = client.get_metrics();
  ASSERT_TRUE(res.ok()) << res.error().message;
  const Metrics& m = res.value();
  EXPECT_EQ(m.as_of, 1797717309);
  EXPECT_EQ(m.feed_age_secs, 15829);
  EXPECT_EQ(m.symbols_warm, 68);
  EXPECT_EQ(m.option_roots_warm, 20);
  EXPECT_EQ(m.streams_active, 90);
  EXPECT_EQ(m.streams_rounded_to, 10);
  const HttpRequest& req = transport_->requests.back();
  EXPECT_EQ(req.url, "https://api.tick-stream.xyz/v1/public/metrics");
  EXPECT_TRUE(has_header(req, "User-Agent", "tickstream-cpp/0.1.0"));
  for (const auto& [k, v] : req.headers) {
    EXPECT_NE(k, "Authorization");
  }
}

TEST_F(RestClientTest, GetQuote) {
  reply_fixture("quote.json");
  auto client = make_client();
  auto res = client.get_quote("ES");
  ASSERT_TRUE(res.ok()) << res.error().message;
  const Quote& q = res.value();
  EXPECT_EQ(q.symbol, "ES");
  EXPECT_DOUBLE_EQ(q.price, 5283.25);
  EXPECT_DOUBLE_EQ(q.bid, 5283.00);
  EXPECT_DOUBLE_EQ(q.ask, 5283.25);
  EXPECT_EQ(q.ts, 1749556800);
  EXPECT_EQ(q.price_ts, 1749556800);
  EXPECT_EQ(q.quote_ts, 1749556800);
  EXPECT_FALSE(q.delayed);
  EXPECT_EQ(transport_->requests.back().url,
            "https://api.tick-stream.xyz/v1/quote?symbol=ES");
}

TEST_F(RestClientTest, GetTicksQueryAndParse) {
  reply_fixture("ticks.json");
  auto client = make_client();
  TickQuery q;
  q.symbol = "ES";
  q.start = "1749553200";
  q.limit = 0;  // zero must be sent, not filtered out
  q.order = "asc";
  auto res = client.get_ticks(q);
  ASSERT_TRUE(res.ok()) << res.error().message;
  const TickPage& p = res.value();
  EXPECT_EQ(p.count, 2u);
  EXPECT_FALSE(p.truncated);
  EXPECT_EQ(p.order, "asc");
  EXPECT_TRUE(p.has_window);
  EXPECT_EQ(p.window_start, 1749553200);
  EXPECT_EQ(p.window_end, 1749556800);
  ASSERT_EQ(p.rows.size(), 2u);
  EXPECT_EQ(p.rows[0].ts_us, 1749556800021114LL);
  EXPECT_DOUBLE_EQ(p.rows[0].price, 5283.25);
  EXPECT_EQ(p.rows[0].size, 3);
  EXPECT_EQ(p.rows[0].side, "buy");
  EXPECT_EQ(transport_->requests.back().url,
            "https://api.tick-stream.xyz/v1/ticks?symbol=ES&start=1749553200&limit=0&order=asc");
}

TEST_F(RestClientTest, GetL3) {
  reply_fixture("l3_rows.json");
  auto client = make_client();
  L3Query q;
  q.symbol = "NQ";
  auto res = client.get_l3(q);
  ASSERT_TRUE(res.ok()) << res.error().message;
  const L3Page& p = res.value();
  EXPECT_EQ(p.count, 1u);
  ASSERT_EQ(p.rows.size(), 1u);
  const L3Row& r = p.rows[0];
  EXPECT_EQ(r.order_id, "7412998336104");
  EXPECT_EQ(r.action, L3Action::Delete);
  EXPECT_EQ(r.side, BookSide::Ask);
  EXPECT_TRUE(r.inferred);
  EXPECT_EQ(r.ord, 1789775234000189LL);
  EXPECT_EQ(r.ns, 412903999);
  EXPECT_EQ(transport_->requests.back().url,
            "https://api.tick-stream.xyz/v1/l3?symbol=NQ");
}

TEST_F(RestClientTest, GetHistoryTicks) {
  reply_fixture("history_ticks.json");
  auto client = make_client();
  HistoryQuery q;
  q.symbol = "NQ";
  q.start = "2022-06-13T00:00:00Z";
  q.end = "2022-06-14T00:00:00Z";
  auto res = client.get_history_ticks(q);
  ASSERT_TRUE(res.ok()) << res.error().message;
  const TickHistory& h = res.value();
  EXPECT_EQ(h.symbol, "NQ");
  EXPECT_EQ(h.start, 1655078400);
  EXPECT_EQ(h.end, 1655164800);
  EXPECT_EQ(h.count, 48213u);
  EXPECT_FALSE(h.truncated);
  EXPECT_FALSE(h.snapshot_until.has_value());
  EXPECT_FALSE(h.history_clamped);
  ASSERT_EQ(h.rows.size(), 1u);
  EXPECT_EQ(h.rows[0].ts_us, 1655128800021114LL);
  EXPECT_DOUBLE_EQ(h.rows[0].price, 12043.25);
  EXPECT_EQ(h.rows[0].size, 2);
  EXPECT_EQ(h.rows[0].side, "buy");
  EXPECT_EQ(transport_->requests.back().url,
            "https://api.tick-stream.xyz/v1/history/ticks?symbol=NQ&start=2022-06-13T00%3A00%3A00Z&end=2022-06-14T00%3A00%3A00Z");
}

TEST_F(RestClientTest, GetHistoryBook) {
  reply_fixture("history_book.json");
  auto client = make_client();
  BookHistoryQuery q;
  q.symbol = "NQ";
  q.levels = 5;
  q.limit = 100;
  auto res = client.get_history_book(q);
  ASSERT_TRUE(res.ok()) << res.error().message;
  const BookHistory& h = res.value();
  EXPECT_EQ(h.symbol, "NQ");
  EXPECT_EQ(h.count, 1u);
  EXPECT_TRUE(h.truncated);
  ASSERT_EQ(h.rows.size(), 1u);
  EXPECT_EQ(h.rows[0].ts_us, 1704897000012503LL);
  EXPECT_EQ(h.rows[0].side, BookSide::Bid);
  EXPECT_EQ(h.rows[0].level, 1);
  EXPECT_DOUBLE_EQ(h.rows[0].price, 16942.50);
  EXPECT_EQ(h.rows[0].size, 14);
  EXPECT_EQ(h.rows[0].flag, 0);
  EXPECT_EQ(transport_->requests.back().url,
            "https://api.tick-stream.xyz/v1/history/book?symbol=NQ&levels=5&limit=100");
}

TEST_F(RestClientTest, GetOptionChain) {
  reply_fixture("option_chain.json");
  auto client = make_client();
  auto res = client.get_option_chain("QQQ");
  ASSERT_TRUE(res.ok()) << res.error().message;
  const OptionChainResult& c = res.value();
  EXPECT_EQ(c.symbol, "QQQ");
  EXPECT_EQ(c.count, 2u);
  ASSERT_EQ(c.rows.size(), 2u);
  const OptionChainDataRow& r = c.rows[0];
  EXPECT_DOUBLE_EQ(r.strike, 600);
  EXPECT_EQ(r.right, "C");
  EXPECT_EQ(r.expiry, "2026-09-18");
  EXPECT_DOUBLE_EQ(r.bid.value(), 3.1);
  EXPECT_DOUBLE_EQ(r.open_interest.value(), 4500);
  EXPECT_DOUBLE_EQ(r.iv_error.value(), 0.0);
  EXPECT_DOUBLE_EQ(r.veta.value(), 0.004);
  EXPECT_FALSE(r.raw.empty());
  const OptionChainDataRow& r1 = c.rows[1];
  EXPECT_DOUBLE_EQ(r1.iv_error.value(), 100.0);
  EXPECT_FALSE(r1.volume.has_value());
  EXPECT_EQ(transport_->requests.back().url,
            "https://api.tick-stream.xyz/v1/options/chain?symbol=QQQ");
}

TEST_F(RestClientTest, GetOptionRowsGreeksHistory) {
  reply_fixture("option_greeks_history.json");
  auto client = make_client();
  OptionQuery q;
  q.symbol = "QQQ";
  q.exp = "2026-10-16";
  q.date = "2026-09-25";
  q.interval_ms = 60000;
  auto res = client.get_option_rows(OptionRequest::GreeksHistory, q);
  ASSERT_TRUE(res.ok()) << res.error().message;
  const OptionRows& rows = res.value();
  ASSERT_EQ(rows.contracts.size(), 1u);
  const ContractRows& cr = rows.contracts[0];
  EXPECT_EQ(cr.key.symbol, "QQQ");
  EXPECT_EQ(cr.key.expiration, "2026-10-16");
  EXPECT_DOUBLE_EQ(cr.key.strike, 661.0);
  EXPECT_EQ(cr.key.right, "CALL");
  ASSERT_EQ(cr.data.size(), 1u);
  const Row& row = cr.data[0];
  EXPECT_TRUE(row.has("bid"));
  EXPECT_TRUE(row.has("implied_vol"));
  EXPECT_FALSE(row.has("nonexistent"));
  EXPECT_DOUBLE_EQ(row.number("bid").value(), 84.37);
  EXPECT_DOUBLE_EQ(row.number("implied_vol").value(), 0.2974);
  EXPECT_EQ(row.string("timestamp").value(), "2026-09-25T14:30:00.000");
  EXPECT_TRUE(row.boolean("active"));
  EXPECT_FALSE(row.string("bid").has_value());
  EXPECT_NE(row.raw_json().find("\"timestamp\""), std::string_view::npos);
  EXPECT_EQ(transport_->requests.back().url,
            "https://api.tick-stream.xyz/v1/options/greeks_history?symbol=QQQ&exp=2026-10-16&date=2026-09-25&interval=60000");
}

TEST_F(RestClientTest, OptionRequestWireNames) {
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::Greeks)), "greeks");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::Eod)), "eod");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::Ohlc)), "ohlc");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::Oi)), "oi");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::Quote)), "quote");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::Trade)), "trade");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::TradeQuote)), "trade_quote");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::GreeksHistory)), "greeks_history");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::TradeGreeks)), "trade_greeks");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::AtTime)), "at_time");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::Root)), "root");
}

TEST_F(RestClientTest, OptionExpirationsAndStrikes) {
  {
    reply_fixture("expirations.json");
    auto client = make_client();
    auto res = client.get_option_expirations("PLTR");
    ASSERT_TRUE(res.ok()) << res.error().message;
    EXPECT_EQ(res.value().symbol, "PLTR");
    ASSERT_EQ(res.value().expirations.size(), 2u);
    EXPECT_EQ(res.value().expirations[0], "2026-10-16");
    EXPECT_EQ(transport_->requests.back().url,
              "https://api.tick-stream.xyz/v1/options/expirations?symbol=PLTR");
  }
  {
    reply_fixture("strikes.json");
    auto client = make_client();
    auto res = client.get_option_strikes("PLTR", "2026-10-16");
    ASSERT_TRUE(res.ok()) << res.error().message;
    EXPECT_EQ(res.value().symbol, "PLTR");
    EXPECT_EQ(res.value().expiration, "2026-10-16");
    ASSERT_EQ(res.value().strikes.size(), 3u);
    EXPECT_DOUBLE_EQ(res.value().strikes[1], 18.5);
    EXPECT_EQ(transport_->requests.back().url,
              "https://api.tick-stream.xyz/v1/options/strikes?symbol=PLTR&expiration=2026-10-16");
  }
}

TEST_F(RestClientTest, ApiErrorEnvelopePreserved) {
  reply(403, read_fixture("errors.json"));
  auto client = make_client();
  OptionQuery q;
  q.symbol = "QQQ";
  auto res = client.get_option_rows(OptionRequest::TradeQuote, q);
  ASSERT_FALSE(res.ok());
  const Error& e = res.error();
  EXPECT_EQ(e.category, ErrorCategory::Api);
  EXPECT_EQ(e.http_status, 403);
  EXPECT_EQ(e.code, "request_type_not_in_plan");
  EXPECT_EQ(e.message, "'trade_quote' needs Options Pro ($119/mo)");
  EXPECT_EQ(e.requires_plan, "options_p3");
  ASSERT_EQ(e.your_request_types.size(), 1u);
  EXPECT_EQ(e.your_request_types[0], "chain");
}

TEST_F(RestClientTest, RetryAfterOnHistoryBusy) {
  reply(503, read_fixture("error_history_busy.json"), {{"retry-after", "17"}});
  auto client = make_client();
  OptionQuery q;
  q.symbol = "QQQ";
  auto res = client.get_option_rows(OptionRequest::Eod, q);
  ASSERT_FALSE(res.ok());
  EXPECT_EQ(res.error().code, "history_busy");
  EXPECT_EQ(res.error().http_status, 503);
  ASSERT_TRUE(res.error().retry_after_seconds.has_value());
  EXPECT_EQ(*res.error().retry_after_seconds, 17);
}

TEST_F(RestClientTest, NonEnvelopeErrorUsesHttpCode) {
  reply(502, "upstream gateway is down");
  auto client = make_client();
  auto res = client.get_quote("ES");
  ASSERT_FALSE(res.ok());
  EXPECT_EQ(res.error().category, ErrorCategory::Api);
  EXPECT_EQ(res.error().http_status, 502);
  EXPECT_EQ(res.error().code, "http_502");
  EXPECT_EQ(res.error().message, "upstream gateway is down");
}

TEST_F(RestClientTest, RestMetaFromHeaders) {
  reply(200, read_fixture("history_ticks.json"),
        {{"x-history-clamped", "true"}, {"x-history-years", "7"}, {"x-end-clamped", "running-day"}});
  auto client = make_client();
  HistoryQuery q;
  q.symbol = "NQ";
  auto res = client.get_history_ticks(q);
  ASSERT_TRUE(res.ok()) << res.error().message;
  EXPECT_TRUE(res.value().meta.history_clamped);
  ASSERT_TRUE(res.value().meta.history_years.has_value());
  EXPECT_EQ(*res.value().meta.history_years, 7u);
  EXPECT_EQ(res.value().meta.end_clamped, "running-day");
}

TEST_F(RestClientTest, TransportErrorPropagates) {
  reply_failure(Error{ErrorCategory::Transport, 0, "network_error", "connection refused", "", std::nullopt, {}});
  auto client = make_client();
  auto res = client.get_quote("ES");
  ASSERT_FALSE(res.ok());
  EXPECT_EQ(res.error().category, ErrorCategory::Transport);
  EXPECT_EQ(res.error().code, "network_error");
}

TEST_F(RestClientTest, TimeoutPropagates) {
  reply_failure(Error{ErrorCategory::Timeout, 0, "timeout", "curl timeout", "", std::nullopt, {}});
  auto client = make_client();
  auto res = client.get_symbols();
  ASSERT_FALSE(res.ok());
  EXPECT_EQ(res.error().category, ErrorCategory::Timeout);
  EXPECT_EQ(res.error().code, "timeout");
}

TEST_F(RestClientTest, InvalidJsonIsParseError) {
  reply(200, R"({"symbol":"ES",)");
  auto client = make_client();
  auto res = client.get_quote("ES");
  ASSERT_FALSE(res.ok());
  EXPECT_EQ(res.error().category, ErrorCategory::Parse);
  EXPECT_EQ(res.error().code, "parse_error");
}

TEST_F(RestClientTest, OfficialErrorCodesMatrix) {
  struct Case {
    const char* fixture;
    long status;
    const char* code;
    long long retry_after;
  };
  const Case cases[] = {
      {"err_missing_symbol.json", 400, "missing_symbol", -1},
      {"err_bad_range.json", 400, "bad_range", -1},
      {"err_unauthorized.json", 401, "unauthorized", -1},
      {"err_options_plan_required.json", 403, "options_plan_required", -1},
      {"err_no_data.json", 404, "no_data", -1},
      {"err_chain_loading.json", 503, "chain_loading", 60},
      {"err_rate_limited.json", 429, "rate_limited", -1},
      {"err_read_failed.json", 500, "read_failed", -1},
  };
  for (const auto& c : cases) {
    std::vector<std::pair<std::string, std::string>> headers;
    if (c.retry_after > 0) headers.emplace_back("retry-after", std::to_string(c.retry_after));
    reply(c.status, read_fixture(c.fixture), headers);
    auto client = make_client();
    auto res = client.get_quote("ES");
    ASSERT_FALSE(res.ok()) << c.fixture;
    EXPECT_EQ(res.error().category, ErrorCategory::Api) << c.fixture;
    EXPECT_EQ(res.error().http_status, c.status) << c.fixture;
    EXPECT_EQ(res.error().code, c.code) << c.fixture;
    EXPECT_FALSE(res.error().message.empty()) << c.fixture;
    if (c.retry_after > 0) {
      ASSERT_TRUE(res.error().retry_after_seconds.has_value()) << c.fixture;
      EXPECT_EQ(*res.error().retry_after_seconds, c.retry_after) << c.fixture;
    } else {
      EXPECT_FALSE(res.error().retry_after_seconds.has_value()) << c.fixture;
    }
  }
}

TEST_F(RestClientTest, Retries5xxWhenConfigured) {
  int calls = 0;
  transport_->handler = [&](const HttpRequest&) -> Result<Reply> {
    ++calls;
    if (calls == 1) return Reply{503, {{"retry-after", "0"}}, "busy"};
    return Reply{200, {}, read_fixture("quote.json")};
  };
  RestConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.max_retries = 1;
  cfg.retry_delay = std::chrono::milliseconds(1);
  RestClient client(cfg, transport_);
  auto res = client.get_quote("ES");
  ASSERT_TRUE(res.ok());
  EXPECT_EQ(calls, 2);
  EXPECT_EQ(res.value().symbol, "ES");
}

TEST_F(RestClientTest, DoesNotRetry4xx) {
  int calls = 0;
  transport_->handler = [&](const HttpRequest&) -> Result<Reply> {
    ++calls;
    return Reply{403, {}, read_fixture("errors.json")};
  };
  RestConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.max_retries = 3;
  cfg.retry_delay = std::chrono::milliseconds(1);
  RestClient client(cfg, transport_);
  auto res = client.get_quote("ES");
  ASSERT_FALSE(res.ok());
  EXPECT_EQ(calls, 1);
  EXPECT_EQ(res.error().code, "request_type_not_in_plan");
}

TEST_F(RestClientTest, RetriesTransportFailureWhenConfigured) {
  int calls = 0;
  transport_->handler = [&](const HttpRequest&) -> Result<Reply> {
    ++calls;
    if (calls == 1) {
      return Error{ErrorCategory::Transport, 0, "network_error", "reset", "", std::nullopt, {}};
    }
    return Reply{200, {}, read_fixture("quote.json")};
  };
  RestConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.max_retries = 1;
  cfg.retry_delay = std::chrono::milliseconds(1);
  RestClient client(cfg, transport_);
  auto res = client.get_quote("ES");
  ASSERT_TRUE(res.ok());
  EXPECT_EQ(calls, 2);
}

TEST_F(RestClientTest, RawBodyPreservedOnSuccess) {
  const std::string body = read_fixture("quote.json");
  reply(200, body);
  auto client = make_client();
  auto res = client.get_quote("ES");
  ASSERT_TRUE(res.ok());
  EXPECT_EQ(res.value().raw_json(), body);
}

TEST_F(RestClientTest, Non2xx301IsApiError) {
  reply(301, R"({"redirect":"/v1/options"})");
  auto client = make_client();
  auto res = client.get_quote("ES");
  ASSERT_FALSE(res.ok());
  EXPECT_EQ(res.error().category, ErrorCategory::Api);
  EXPECT_EQ(res.error().http_status, 301);
}

TEST_F(RestClientTest, NonObjectRootReturnsParseError) {
  reply(200, "null");
  auto client = make_client();
  auto res = client.get_quote("ES");
  ASSERT_FALSE(res.ok());
  EXPECT_EQ(res.error().category, ErrorCategory::Parse);

  reply(200, "[]");
  auto res2 = client.get_symbols();
  ASSERT_FALSE(res2.ok());
  EXPECT_EQ(res2.error().category, ErrorCategory::Parse);
}

TEST_F(RestClientTest, ConfigValidationAndMetricsWithoutKey) {
  const char* saved = std::getenv("TICKSTREAM_API_KEY");
  std::string saved_val = saved ? saved : "";
  unsetenv("TICKSTREAM_API_KEY");

  RestConfig cfg;  // empty key
  RestClient client(cfg, transport_);
  auto q = client.get_quote("ES");
  ASSERT_FALSE(q.ok());
  EXPECT_EQ(q.error().category, ErrorCategory::Config);

  // Public metrics endpoint still works without API key.
  reply_fixture("metrics.json");
  auto m = client.get_metrics();
  ASSERT_TRUE(m.ok()) << m.error().message;

  RestConfig crlf;
  crlf.api_key = "sk_bad\r\nX-Injected: 1";
  RestClient bad_client(crlf, transport_);
  auto q2 = bad_client.get_quote("ES");
  ASSERT_FALSE(q2.ok());
  EXPECT_EQ(q2.error().category, ErrorCategory::Config);

  if (saved) setenv("TICKSTREAM_API_KEY", saved_val.c_str(), 1);
}

TEST_F(RestClientTest, InvalidOptionRequestIsConfigError) {
  auto client = make_client();
  OptionQuery q;
  q.symbol = "QQQ";
  auto res = client.get_option_rows(static_cast<OptionRequest>(999), q);
  ASSERT_FALSE(res.ok());
  EXPECT_EQ(res.error().category, ErrorCategory::Config);
  EXPECT_TRUE(transport_->requests.empty());
}

TEST_F(RestClientTest, TimeoutRetriedOnGetButPostNeverRetried) {
  int get_calls = 0;
  transport_->handler = [&](const HttpRequest&) -> Result<Reply> {
    ++get_calls;
    if (get_calls == 1) {
      return Error{ErrorCategory::Timeout, 0, "timeout", "timed out", "", std::nullopt, {}};
    }
    return Reply{200, {}, read_fixture("quote.json")};
  };
  RestConfig cfg;
  cfg.api_key = "sk_test_key";
  cfg.max_retries = 2;
  cfg.retry_delay = std::chrono::milliseconds(1);
  RestClient client(cfg, transport_);
  auto res = client.get_quote("ES");
  ASSERT_TRUE(res.ok());
  EXPECT_EQ(get_calls, 2);

  int post_calls = 0;
  transport_->handler = [&](const HttpRequest& req) -> Result<Reply> {
    EXPECT_EQ(req.method, "POST");
    EXPECT_EQ(req.body, R"({"symbol":"ES"})");
    ++post_calls;
    return Reply{503, {}, "busy"};
  };
  auto pres = client.post_raw("/exec/order", R"({"symbol":"ES"})");
  ASSERT_FALSE(pres.ok());
  EXPECT_EQ(post_calls, 1);  // POST MUST NEVER auto-retry
}

TEST_F(RestClientTest, IsGatedHelper) {
  reply(403, read_fixture("errors.json"));
  auto client = make_client();
  OptionQuery q;
  q.symbol = "QQQ";
  auto res = client.get_option_rows(OptionRequest::TradeQuote, q);
  ASSERT_FALSE(res.ok());
  EXPECT_TRUE(res.error().is_gated());

  reply(403, read_fixture("err_options_plan_required.json"));
  auto res2 = client.get_quote("ES");
  ASSERT_FALSE(res2.ok());
  EXPECT_TRUE(res2.error().is_gated());
}

TEST_F(RestClientTest, RowPreserves64BitIntegersAndCompatAccessors) {
  reply(200, R"({"response":[{"contract":{"symbol":"QQQ","expiration":"2026-10-16","strike":600,"right":"CALL"},"data":[{"seq":9007199254740993,"flag":1,"price":12.5}]}]})");
  auto client = make_client();
  OptionQuery q;
  q.symbol = "QQQ";
  auto res = client.get_option_rows(OptionRequest::Trade, q);
  ASSERT_TRUE(res.ok());
  const Row& row = res.value().contracts[0].data[0];
  ASSERT_TRUE(row.integer("seq").has_value());
  EXPECT_EQ(*row.integer("seq"), 9007199254740993LL);
  ASSERT_TRUE(row.number("seq").has_value());
  EXPECT_TRUE(row.boolean("flag"));
  ASSERT_TRUE(row.number("flag").has_value());
  EXPECT_EQ(*row.number("flag"), 1.0);
}

TEST_F(RestClientTest, NewOptionRequestWireNamesAndL3Limit) {
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::GreeksFirstOrder)),
            "greeks_first_order");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::GreeksSecondOrder)),
            "greeks_second_order");
  EXPECT_EQ(std::string(option_request_wire_name(OptionRequest::GreeksThirdOrder)),
            "greeks_third_order");

  reply_fixture("l3_rows.json");
  auto client = make_client();
  L3Query q;
  q.symbol = "NQ";
  q.limit = 50;
  auto res = client.get_l3(q);
  ASSERT_TRUE(res.ok());
  EXPECT_EQ(transport_->requests.back().url,
            "https://api.tick-stream.xyz/v1/l3?symbol=NQ&limit=50");
}

TEST_F(RestClientTest, HistoryClampedSyncedWithBodyAndHeader) {
  reply(200, R"({"symbol":"NQ","count":0,"truncated":false,"history_clamped":true,"ticks":[]})");
  auto client = make_client();
  HistoryQuery q;
  q.symbol = "NQ";
  auto res = client.get_history_ticks(q);
  ASSERT_TRUE(res.ok());
  EXPECT_TRUE(res.value().history_clamped);
  EXPECT_TRUE(res.value().meta.history_clamped);
}

TEST_F(RestClientTest, StrictRetryAfterRejectsTrailingJunk) {
  reply(503, read_fixture("error_history_busy.json"), {{"retry-after", "17abc"}});
  auto client = make_client();
  auto res = client.get_quote("ES");
  ASSERT_FALSE(res.ok());
  EXPECT_FALSE(res.error().retry_after_seconds.has_value());
}

}  // namespace
