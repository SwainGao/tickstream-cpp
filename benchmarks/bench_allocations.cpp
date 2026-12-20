// Single-threaded, offline allocation probe. Replace ordinary C++ new/new[]
// only in this executable; counts exclude C malloc and over-aligned allocations.
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <new>
#include <string>

#include "frame_parser.hpp"
#include "frames.hpp"
#if TS_HAS_STREAM
#include "stream_engine.hpp"
#include "tickstream/tick_queue.hpp"
#endif
#if TS_HAS_REST
#include "tickstream/rest_client.hpp"
#endif

namespace {
struct AllocationCount {
  std::size_t calls = 0;
  std::size_t bytes = 0;
};
thread_local AllocationCount allocations;
}  // namespace

void* operator new(std::size_t n) {
  if (void* p = std::malloc(n ? n : 1)) {
    ++allocations.calls;
    allocations.bytes += n;
    return p;
  }
  throw std::bad_alloc{};
}

void* operator new[](std::size_t n) { return ::operator new(n); }
// Keep the allocator boundary visible to GCC's allocation-pair analysis.
#if defined(__GNUC__)
[[gnu::noinline]]
#endif
static void release_storage(void* p) noexcept { std::free(p); }
void operator delete(void* p) noexcept { release_storage(p); }
void operator delete[](void* p) noexcept { release_storage(p); }
void operator delete(void* p, std::size_t) noexcept { release_storage(p); }
void operator delete[](void* p, std::size_t) noexcept { release_storage(p); }

namespace {
bool stream_probe() {
  simdjson::padded_string book(bench_frames::make_book(400));
  tickstream::detail::FrameParser parser;
  std::string err;
  std::size_t delivered = 0, retained = 0;
  auto replay = [&] {
    return parser.parse_message(book.data(), book.size(), book.size() + simdjson::SIMDJSON_PADDING,
        [&](const auto& f) {
          if (f.book.bids.size() == 400 && f.book.asks.size() == 400) ++delivered;
          retained = f.levels.capacity() * sizeof(tickstream::Level);
        }, err);
  };
  allocations = {};
  if (!replay()) return false;
  const auto cold = allocations;
  allocations = {};
  for (int i = 0; i < 10000; ++i) {
    if (!replay()) return false;
  }
  const auto warm = allocations;
  std::printf("book400: cold %zu calls / %zu B, retained levels %zu B, "
              "next 10000 frames %zu calls / %zu B\n",
              cold.calls, cold.bytes, retained, warm.calls, warm.bytes);
  return delivered == 10001 && warm.calls == 0;
}

#if TS_HAS_STREAM
bool queue_probe() {
  tickstream::TickQueue queue(4096);
  tickstream::Tick tick{};
  tick.symbol = "SI";
  tick.exch = "COMEX";
  tickstream::QueuedTick row;
  allocations = {};
  for (int i = 0; i < 100000; ++i) {
    tick.size = i + 1;
    if (!queue.try_push(tick) || !queue.try_pop(row) || row.size != tick.size ||
        row.symbol() != tick.symbol || row.exch() != tick.exch) return false;
  }
  const auto hot = allocations;
  std::printf("tick_queue: %zu B slots; 100000 push/pop pairs %zu ordinary new calls / %zu B\n",
              queue.capacity() * sizeof(row), hot.calls, hot.bytes);
  return !queue.gap_detected() && hot.calls == 0;
}
#endif

#if TS_HAS_REST
using namespace tickstream;
struct Replay final : detail::HttpTransport {
  static constexpr std::size_t rows = 50000;
  std::string body;
  Replay() {
    body = R"({"symbol":"NQ","count":50000,"truncated":false,"ticks":[)";
    for (std::size_t i = 0; i < rows; ++i) {
      if (i > 0) body += ',';
      body += R"({"ts":1749556800021114,"price":5283.25,"size":3,"side":"buy"})";
    }
    body += "]}";
  }
  Result<detail::HttpResponse> perform(const detail::HttpRequest&) override {
    detail::HttpResponse res;
    res.status = 200;
    res.body.reserve(body.size() + 512);
    res.body.append(body);
    return res;
  }
};

bool rest_probe(bool strict) {
  RestConfig config;
  config.strict_l1_parsing = strict;
  config.api_key = "sk_test_key";
  auto transport = std::make_shared<Replay>();
  RestClient client(config, transport);
  HistoryQuery q;
  q.symbol = "NQ";
  allocations = {};
  auto res = client.get_history_ticks(q);
  if (!res || res->rows.size() != Replay::rows || res->rows.back().ts_us != 1749556800021114LL ||
      res->raw != transport->body) return false;
  const auto calls = allocations.calls;
  const auto bytes = allocations.bytes;
  std::printf("history_ticks/%s: %zu rows / %zu payload B, %zu calls / %zu cumulative B\n",
              strict ? "strict" : "compatible", Replay::rows, transport->body.size(), calls, bytes);
  return true;
}
#endif
}  // namespace

int main() {
  if (!stream_probe()) return 1;
#if TS_HAS_STREAM
  if (!queue_probe()) return 1;
  tickstream::StreamConfig config;
  config.api_key = "sk_test_key";
  allocations = {};
  tickstream::detail::StreamEngine engine(std::move(config), {});
  std::printf("engine construction: %zu calls / %zu B\n", allocations.calls, allocations.bytes);
#endif
#if TS_HAS_REST
  if (!rest_probe(false) || !rest_probe(true)) return 1;
#endif
}
