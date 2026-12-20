#include <benchmark/benchmark.h>

#include <array>
#include <cstdint>
#include <string>
#include <string_view>

#include "frame_parser.hpp"
#include "frames.hpp"
#include "tickstream/spsc_ring.hpp"

namespace {

using tickstream::detail::FrameParser;
using tickstream::detail::FrameKind;
using tickstream::detail::ParsedFrame;

using namespace bench_frames;

void bench_frame(benchmark::State& state, const std::string& json) {
  simdjson::padded_string buf(json);
  FrameParser parser;
  std::string err;
  std::uint64_t sink = 0;
  std::size_t capacity = 0;
  if (!parser.parse_message(buf.data(), buf.size(), buf.size() + simdjson::SIMDJSON_PADDING,
                            [&](const ParsedFrame& f) { capacity = f.levels.capacity(); }, err)) {
    state.SkipWithError(err.c_str());
    return;
  }
  if (capacity) state.counters["level_bytes"] = capacity * sizeof(tickstream::Level);
  for (auto _ : state) {
    bool ok = parser.parse_message(buf.data(), buf.size(), buf.size() + simdjson::SIMDJSON_PADDING,
                                   [&](const ParsedFrame& f) { sink += static_cast<std::uint64_t>(f.kind) + 1; },
                                   err);
    if (!ok) { state.SkipWithError(err.c_str()); break; }
    benchmark::DoNotOptimize(sink);
  }
}

void BM_Tick(benchmark::State& state) { bench_frame(state, kTick); }
void BM_TickMixed(benchmark::State& state) {
  // Include common wire order, reordered fields, an extension, whitespace,
  // and different widths. Each iteration decodes one standalone frame.
  const std::array<std::string_view, 8> json{
      kTick,
      R"({"type":"tick","symbol":"NQ","price":27801.5,"size":17,"side":"sell","exch":"CME","ts":1794809497,"tsu":1794809497496241})",
      R"({"type":"tick","symbol":"SI","price":81.145,"size":5,"side":"buy","exch":"CME","ts":1794809497,"tsu":1794809497496241})",
      R"({"type":"tick","symbol":"SI","size":3,"side":"buy","exch":"CME","price":81.145,"ts":1794809497,"tsu":1794809497496241})",
      R"({"type":"tick","symbol":"SI","exch":"CME","tsu":1794809497496241,"ts":1794809497,"size":2,"price":81.15,"side":"sell"})",
      R"({"type":"tick","symbol":"NQ","price":27801.5,"size":17,"side":"sell","exch":"CME","ts":1794809497,"tsu":1794809497496241,"x":true})",
      R"({ "type":"tick", "symbol":"SI", "price":81.145, "size":1, "side":"buy", "ts":1794809497, "tsu":1794809497496241 })",
      R"({"type":"tick","symbol":"QMN26","price":0.000101,"size":1234,"side":"sell","exch":"NYMEX","ts":1794809497,"tsu":1794809497496241})",
  };
  constexpr std::array<std::int64_t, 8> expected_sizes{3, 17, 5, 3, 2, 17, 1, 1234};
  std::array<simdjson::padded_string, json.size()> buffers;
  FrameParser parser;
  std::string err;
  for (std::size_t i = 0; i < buffers.size(); ++i) {
    auto& buf = buffers[i];
    buf = simdjson::padded_string(json[i]);
    unsigned calls = 0;
    bool valid = false;
    if (!parser.parse_message(buf.data(), buf.size(), buf.size() + simdjson::SIMDJSON_PADDING,
                              [&](const ParsedFrame& f) {
                                ++calls;
                                valid = f.kind == FrameKind::Tick && f.tick.size == expected_sizes[i];
                              }, err) ||
        calls != 1 || !valid) {
      state.SkipWithError(err.empty() ? "invalid mixed Tick frame" : err.c_str());
      return;
    }
  }

  std::size_t index = 0;
  std::int64_t ticks = 0;
  for (auto _ : state) {
    auto& buf = buffers[index];
    index = (index + 1) % buffers.size();
    if (!parser.parse_message(buf.data(), buf.size(), buf.size() + simdjson::SIMDJSON_PADDING,
                              [&](const ParsedFrame& f) {
                                ticks += f.kind == FrameKind::Tick;
                              }, err)) {
      state.SkipWithError(err.c_str());
      return;
    }
    benchmark::DoNotOptimize(ticks);
  }
  if (ticks != state.iterations()) state.SkipWithError("wrong mixed Tick callback count");
}

void BM_Bbo(benchmark::State& state) { bench_frame(state, kBbo); }
void BM_L3(benchmark::State& state) { bench_frame(state, kL3); }
void BM_Book400(benchmark::State& state) {
  static const std::string book = make_book(400);
  bench_frame(state, book);
}
void BM_Book400Short(benchmark::State& state) {
  static const std::string book = make_book(400, true);
  bench_frame(state, book);
}
void BM_Batch(benchmark::State& state) {
  static const std::string batch = '[' + kTick + ',' + kBbo + ',' + kL3 + ']';
  bench_frame(state, batch);
}
void BM_SpscRing(benchmark::State& state) {
  struct Slot {
    std::int64_t seq;
    double price;
  };
  tickstream::SpscRing<Slot> ring(1024);
  Slot out{};
  std::int64_t i = 0;
  for (auto _ : state) {
    Slot in{i++, 5283.25};
    ring.try_push(in);
    ring.try_pop(out);
    benchmark::DoNotOptimize(out);
  }
}

void BM_SpscBatch(benchmark::State& state) {
  // A non-divisor of capacity exercises both contiguous and wrapped copies.
  tickstream::SpscRing<std::uint64_t> ring(1024);
  std::array<std::uint64_t, 63> src{}, dst{};
  for (auto _ : state) {
    ++src.front();
    if (ring.try_push_batch(src) != src.size() || ring.try_pop_batch(dst) != dst.size()) {
      state.SkipWithError("short batch");
      break;
    }
    benchmark::DoNotOptimize(dst);
  }
}

}  // namespace

BENCHMARK(BM_Tick)->Iterations(1000000);
BENCHMARK(BM_TickMixed)->Iterations(1000000);
BENCHMARK(BM_Bbo)->Iterations(1000000);
BENCHMARK(BM_L3)->Iterations(1000000);
BENCHMARK(BM_Book400)->Iterations(200000);
BENCHMARK(BM_Book400Short)->Iterations(100000);
BENCHMARK(BM_Batch)->Iterations(200000);
BENCHMARK(BM_SpscRing)->Iterations(1000000);

BENCHMARK(BM_SpscBatch)->Iterations(1000000);

BENCHMARK_MAIN();
