#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <future>
#include <limits>
#include <memory>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "quote_poller.hpp"

namespace {

using namespace tickstream;
using namespace tickstream::detail;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

class QuoteTransport : public HttpTransport {
 public:
  std::vector<Result<HttpResponse>> replies;
  std::vector<HttpRequest> requests;
  std::vector<Clock::time_point> starts;
  std::vector<Clock::time_point> finishes;
  std::chrono::milliseconds service_time{0};

  Result<HttpResponse> perform(const HttpRequest& request) override {
    const auto i = requests.size();
    requests.push_back(request);
    starts.push_back(Clock::now());
    if (service_time > 0ms) std::this_thread::sleep_for(service_time);
    finishes.push_back(Clock::now());
    EXPECT_LT(i, replies.size());
    return i < replies.size() ? replies[i] : HttpResponse{500, {}, "{}"};
  }

  void add_quote() {
    replies.emplace_back(HttpResponse{200, {},
        R"({"symbol":"ES","price":5000,"bid":4999,"ask":5001,"ts":123,"price_ts":122,"quote_ts":123})"});
  }

  void add_error(long status) { replies.emplace_back(HttpResponse{status, {}, "{}"}); }
};

RestConfig quote_config() {
  RestConfig config;
  config.api_key = "test-only";
  config.base_url = "https://test.invalid/v1";
  config.retry_delay = 20ms;
  return config;
}

TEST(QuotePoller, FixedCountAndIntervalAfterCompletedRequest) {
  auto transport = std::make_shared<QuoteTransport>();
  transport->service_time = 10ms;
  transport->add_quote();
  transport->add_quote();
  std::vector<std::chrono::microseconds> latencies;
  QuotePoller(quote_config(), transport).run({}, "ES", 15ms, 2,
              [&](const Result<Quote>& result, std::chrono::microseconds latency) {
                EXPECT_TRUE(result.ok());
                if (result) {
                  EXPECT_EQ(result->bid, 4999);
                }
                latencies.push_back(latency);
                return true;
              });

  ASSERT_EQ(transport->requests.size(), 2u);
  EXPECT_EQ(transport->requests[0].method, "GET");
  EXPECT_EQ(transport->requests[0].url, "https://test.invalid/v1/quote?symbol=ES");
  EXPECT_GE(transport->starts[1] - transport->finishes[0], 15ms);
  ASSERT_EQ(latencies.size(), 2u);
  EXPECT_GE(latencies[0], 10ms);
  EXPECT_GE(latencies[1], 10ms);
}

TEST(QuotePoller, StrictParsingAndSinkCanStopUnboundedPoll) {
  auto transport = std::make_shared<QuoteTransport>();
  transport->replies.emplace_back(HttpResponse{200, {}, R"({"symbol":"ES","bid":4999})"});
  int observations = 0;
  QuotePoller(quote_config(), transport).run({}, "ES", 1ms, 0,
              [&](const Result<Quote>& result, std::chrono::microseconds) {
                EXPECT_FALSE(result.ok());
                EXPECT_EQ(result.error().category, ErrorCategory::Parse);
                ++observations;
                return false;
              });

  EXPECT_EQ(transport->requests.size(), 1u);
  EXPECT_EQ(observations, 1);
}

TEST(QuotePoller, GateCanBlockTheFirstRequestOrAnyLaterRequest) {
  for (const int allowed_requests : {0, 1}) {
    SCOPED_TRACE(allowed_requests);
    auto transport = std::make_shared<QuoteTransport>();
    transport->add_quote();
    int gates = 0;
    int observations = 0;
    QuotePoller(quote_config(), transport).run({}, "ES", 1ms, 2,
                [&](const Result<Quote>&, std::chrono::microseconds) {
                  ++observations;
                  return true;
                },
                [&] { return gates++ < allowed_requests; });

    EXPECT_EQ(observations, allowed_requests);
    EXPECT_EQ(gates, allowed_requests + 1);
    EXPECT_EQ(transport->requests.size(), static_cast<std::size_t>(allowed_requests));
  }
}

TEST(QuotePoller, StopRequestedInGatePreventsTheRequest) {
  auto transport = std::make_shared<QuoteTransport>();
  std::stop_source source;
  QuotePoller(quote_config(), transport).run(source.get_token(), "ES", 1ms, 1,
              [](const Result<Quote>&, std::chrono::microseconds) {
                ADD_FAILURE() << "no quote result expected";
                return false;
              },
              [&] {
                source.request_stop();
                return true;
              });

  EXPECT_TRUE(transport->requests.empty());
}

TEST(QuotePoller, TerminalHttpErrorsAreReportedOnce) {
  for (const int status : {400, 401, 403, 404}) {
    SCOPED_TRACE(status);
    auto transport = std::make_shared<QuoteTransport>();
    transport->add_error(status);
    transport->add_quote();
    int observations = 0;
    QuotePoller(quote_config(), transport).run({}, "ES", 1ms, 2,
                [&](const Result<Quote>& result, std::chrono::microseconds) {
                  EXPECT_EQ(result.error().http_status, status);
                  ++observations;
                  return true;
                });

    EXPECT_EQ(transport->requests.size(), 1u);
    EXPECT_EQ(observations, 1);
  }
}

TEST(QuotePoller, BacksOffAcrossErrorsWithoutInnerRetries) {
  auto transport = std::make_shared<QuoteTransport>();
  transport->add_error(503);
  transport->replies.emplace_back(Error{
      ErrorCategory::Timeout, 0, "timeout", "request timed out", "", {}, {}});
  transport->add_quote();

  auto config = quote_config();
  config.max_retries = 3;
  std::vector<ErrorCategory> categories;
  QuotePoller(config, transport).run({}, "ES", 5ms, 3,
              [&](const Result<Quote>& result, std::chrono::microseconds) {
                if (!result) categories.push_back(result.error().category);
                return true;
              });

  EXPECT_EQ(categories, (std::vector{ErrorCategory::Api, ErrorCategory::Timeout}));
  ASSERT_EQ(transport->requests.size(), 3u);
  EXPECT_GE(transport->starts[1] - transport->finishes[0], 20ms);
  EXPECT_GE(transport->starts[2] - transport->finishes[1], 40ms);
}

TEST(QuotePoller, RateLimitHonorsCappedRetryAfter) {
  auto transport = std::make_shared<QuoteTransport>();
  const auto header = std::to_string(std::numeric_limits<std::int64_t>::max());
  transport->replies.emplace_back(HttpResponse{429, {{"retry-after", header}}, "{}"});
  transport->add_quote();

  auto config = quote_config();
  config.max_retry_after = 1s;
  QuotePoller(config, transport).run({}, "ES", 1ms, 2,
              [&](const Result<Quote>& result, std::chrono::microseconds) {
                if (!result) {
                  EXPECT_EQ(result.error().http_status, 429);
                  EXPECT_EQ(result.error().retry_after_seconds,
                            std::numeric_limits<std::int64_t>::max());
                }
                return true;
              });

  ASSERT_EQ(transport->requests.size(), 2u);
  EXPECT_GE(transport->starts[1] - transport->finishes[0], 1s);
}

TEST(QuotePoller, StopInterruptsLongBackoff) {
  auto transport = std::make_shared<QuoteTransport>();
  transport->add_error(503);
  transport->add_quote();
  auto config = quote_config();
  config.retry_delay = 10s;

  std::promise<void> observed;
  auto observation = observed.get_future();
  std::jthread worker([&](std::stop_token stop) {
    QuotePoller(config, transport).run(stop, "ES", 1ms, 2,
                [&](const Result<Quote>& result, std::chrono::microseconds) {
                  if (!result) observed.set_value();
                  return true;
                });
  });
  ASSERT_EQ(observation.wait_for(2s), std::future_status::ready);
  // Give the worker time to reach the interval wait after dispatching the error.
  std::this_thread::sleep_for(20ms);
  const auto stopping = Clock::now();
  worker.request_stop();
  worker.join();

  EXPECT_LT(Clock::now() - stopping, 2s);
  EXPECT_EQ(transport->requests.size(), 1u);
}

}  // namespace
