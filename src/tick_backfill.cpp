#include "tickstream/tick_backfill.hpp"

#include <algorithm>
#include <iterator>

namespace tickstream {
namespace {
constexpr std::int64_t max_limit = 100000;
std::int64_t second(const RecentTick& t) { return t.ts_us / 1000000; }

bool same_print(const RecentTick& a, const RecentTick& b) {
  return a.ts_us == b.ts_us && a.price == b.price && a.size == b.size && a.side == b.side;
}

Error failure(const char* code, ErrorCategory category = ErrorCategory::Parse) {
  Error error;
  error.category = category;
  error.code = code;
  error.message = code;
  return error;
}
}  // namespace

Result<std::vector<RecentTick>> backfill_ticks(RestConfig config, const TickGap& gap,
    std::span<const RecentTick> committed, std::shared_ptr<detail::HttpTransport> transport) {
  if (gap.root.empty() || gap.start_sec < 0 || gap.end_sec <= gap.start_sec ||
      gap.max_pages == 0 || gap.page_size <= 0 || gap.page_size > max_limit ||
      committed.size() >= max_limit ||
      !std::ranges::all_of(committed, [&](const auto& t) { return second(t) == gap.start_sec; })) {
    return failure("invalid_tick_gap", ErrorCategory::Config);
  }
  config.strict_l1_parsing = true;
  config.max_retries = 0;
  RestClient client(std::move(config), std::move(transport));
  const auto initial = committed.size();
  std::vector<RecentTick> out(committed.begin(), committed.end());
  std::int64_t cursor = gap.start_sec;
  auto limit = std::max(gap.page_size, static_cast<std::int64_t>(committed.size()) + 1);
  for (std::size_t i = 0; i < gap.max_pages; ++i) {
    auto result = client.get_ticks({gap.root, std::to_string(cursor), std::to_string(gap.end_sec),
                                    limit, std::string("asc")});
    if (!result) return std::move(result).error();
    auto& page = *result;
    auto& rows = page.rows;
    if (page.meta.history_clamped || !page.meta.end_clamped.empty() ||
        (page.has_window && (page.window_start != cursor || page.window_end != gap.end_sec)))
      return failure("backfill_window_changed");
    if (page.order != "asc" || rows.size() > static_cast<std::size_t>(limit) ||
        !std::ranges::is_sorted(rows, {}, &RecentTick::ts_us) ||
        (!rows.empty() && (second(rows.front()) < cursor || second(rows.back()) >= gap.end_sec)))
      return failure("invalid_tick_page");
    if (rows.size() < committed.size() ||
        !std::equal(committed.begin(), committed.end(), rows.begin(), same_print))
      return failure("overlap_changed");

    // start is in seconds. A full boundary second can straddle multiple pages.
    // Retain its exact ordered prefix, including any pre-gap trades not in out.
    const auto skip = committed.size();
    if (rows.empty() && page.truncated) return failure("empty_truncated_page");
    const auto next = rows.empty() ? cursor : second(rows.back());
    out.insert(out.end(), std::make_move_iterator(rows.begin() + skip),
               std::make_move_iterator(rows.end()));
    if (!page.truncated) {
      if (initial) out.erase(out.begin(), out.begin() + initial);
      return out;
    }
    if (next == cursor && limit == max_limit) return failure("second_exceeds_limit");
    limit = next == cursor ? std::min(max_limit, limit * 2) : gap.page_size;
    cursor = next;
    const auto boundary = std::ranges::lower_bound(out, cursor, {}, second);
    committed = std::span<const RecentTick>(boundary, out.end());
    // A grown page can already contain a full nominal page of the next second.
    limit = std::max(limit, static_cast<std::int64_t>(committed.size()) + 1);
  }
  return failure("page_budget_exhausted");
}
}  // namespace tickstream
