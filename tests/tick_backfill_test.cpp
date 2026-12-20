#include <gtest/gtest.h>
#include "tickstream/tick_backfill.hpp"

namespace {
using namespace tickstream;

struct Pages final : detail::HttpTransport {
  std::vector<std::string> requests;
  std::vector<std::string> pages;
  int status = 200;
  Result<detail::HttpResponse> perform(const detail::HttpRequest& req) override {
    requests.push_back(req.url);
    return detail::HttpResponse{status, {}, pages.at(requests.size() - 1)};
  }
};

std::string page(std::initializer_list<int> times, bool truncated = false) {
  std::string out = R"({"symbol":"SI","order":"asc","count":)" + std::to_string(times.size()) +
                    ",\"truncated\":" + (truncated ? "true" : "false") + ",\"ticks\":[";
  for (int t : times) {
    if (out.back() != '[') out += ',';
    out += "{\"ts\":" + std::to_string(t) + R"(,"price":32.125,"size":3,"side":"buy"})";
  }
  return out + "]}";
}

class Backfill : public ::testing::Test {
 protected:
  RestConfig cfg;
  std::shared_ptr<Pages> wire = std::make_shared<Pages>();
  TickGap gap{"SI", 1, 4, 3, 3};
  void SetUp() override { cfg.api_key = "loopback"; }
};

TEST_F(Backfill, OverlapIsAPrefixNotASet) {
  wire->pages = {page({1000001, 2000002, 2000002}, true),
                 page({2000002, 2000002, 2000002}, true),
                 page({2000002, 2000002, 2000002, 3000000})};
  const RecentTick prefix[] = {{1000001, 32.125, 3, "buy"}};
  auto result = backfill_ticks(cfg, gap, prefix, wire);
  ASSERT_TRUE(result.ok()) << result.error().code;
  ASSERT_EQ(result->size(), 4u);
  EXPECT_EQ((*result)[2].ts_us, 2000002);
  EXPECT_EQ(result->back().ts_us, 3000000);
  ASSERT_EQ(wire->requests.size(), 3u);
  EXPECT_TRUE(wire->requests[1].ends_with("symbol=SI&start=2&end=4&limit=3&order=asc"));
  EXPECT_TRUE(wire->requests[2].ends_with("symbol=SI&start=2&end=4&limit=6&order=asc"));
}

TEST_F(Backfill, ExpandedPageKeepsRoomForProgressInNextSecond) {
  gap.page_size = 2;
  wire->pages = {page({1000001, 1000002}, true),
                 page({1000001, 1000002, 2000001, 2000002}, true),
                 page({2000001, 2000002, 2000003})};
  auto result = backfill_ticks(cfg, gap, {}, wire);
  ASSERT_TRUE(result.ok()) << result.error().code;
  EXPECT_EQ(result->size(), 5u);
  EXPECT_TRUE(wire->requests[2].ends_with("start=2&end=4&limit=3&order=asc"));
}

TEST_F(Backfill, RejectsBodyClampingWithoutHeaders) {
  wire->pages = {R"({"order":"asc","count":0,"truncated":false,"history_clamped":true})"};
  EXPECT_FALSE(backfill_ticks(cfg, gap, {}, wire).ok());
}

TEST_F(Backfill, RevisedPrefixCannotBeSilentlySkipped) {
  wire->pages = {page({1000001, 2000002}, true), page({2000003})};
  EXPECT_EQ(backfill_ticks(cfg, gap, {}, wire).error().code, "overlap_changed");
}

TEST_F(Backfill, NoPartialSuccessOrHiddenRetry) {
  gap.max_pages = 1;
  wire->pages = {page({1000001, 2000002}, true)};
  EXPECT_EQ(backfill_ticks(cfg, gap, {}, wire).error().code, "page_budget_exhausted");
  EXPECT_EQ(wire->requests.size(), 1u);
  wire->requests.clear();
  cfg.max_retries = 3;
  wire->status = 503;
  EXPECT_EQ(backfill_ticks(cfg, gap, {}, wire).error().http_status, 503);
  EXPECT_EQ(wire->requests.size(), 1u);
}

TEST_F(Backfill, RejectInvalidPageOrInvalidGap) {
  for (auto body : {page({3000001, 2000002}), page({4000000}), page({}, true),
                    std::string(R"({"count":1,"ticks":[null],"truncated":false})"),
                    std::string(R"({"count":0,"ticks":[],"window":{"start":2,"end":4},"truncated":false})")}) {
    wire->requests.clear();
    wire->pages = {body};
    EXPECT_FALSE(backfill_ticks(cfg, gap, {}, wire).ok());
  }
  wire->requests.clear();
  gap.end_sec = gap.start_sec;
  EXPECT_FALSE(backfill_ticks(cfg, gap, {}, wire).ok());
  EXPECT_TRUE(wire->requests.empty());
}
}  // namespace
