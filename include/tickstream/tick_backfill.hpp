#pragma once

#include "tickstream/rest_client.hpp"

namespace tickstream {

/// A closed-off interval of the recent ticks feed, [start_sec, end_sec) UTC.
/// Set max_pages explicitly: one page consumes at most one request.
struct TickGap {
  std::string root;
  std::int64_t start_sec;
  std::int64_t end_sec;
  std::size_t max_pages;
  std::int64_t page_size = 10000;
};

/// Run on a worker, never inside a StreamClient handler. After disconnect or
/// ticks_lagged, start at the last committed second. Supply ALL prints already
/// committed in that second, in delivery order. If that prefix is unavailable,
/// replace the entire interval instead of appending it. No partial result on
/// error. The server's order must be stable; the API has no unique trade IDs.
/// Forces strict parsing, ascending order and zero retries for this call only.
Result<std::vector<RecentTick>> backfill_ticks(
    RestConfig config, const TickGap& gap, std::span<const RecentTick> committed = {},
    std::shared_ptr<detail::HttpTransport> transport = {});

}  // namespace tickstream
