#include <benchmark/benchmark.h>

#include <cstdint>
#include <string>

#include "frame_parser.hpp"
#include "tickstream/spsc_ring.hpp"

namespace {

using tickstream::detail::FrameParser;
using tickstream::detail::ParsedFrame;

const std::string kTick =
    R"({"type":"tick","symbol":"ES","price":5283.25,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})";
const std::string kBbo =
    R"({"type":"bbo","symbol":"ES","bid":5283.00,"ask":5283.25,"bid_size":12,"ask_size":8,"ts":1749556800,"tsu":1749556800412000})";
const std::string kL3 =
    R"({"type":"l3","symbol":"NQ","contract":"NQZ6","order_id":"7412998336104","action":"new","side":"bid","price":23481.25,"size":3,"priority":110934567812,"seq":0,"ord":1789775234000188,"snap":false,"snap_i":0,"snap_rows":0,"inferred":false,"ts":1753900800,"ns":412903771})";

std::string make_book(int levels) {
  std::string json = R"({"type":"book","symbol":"ES","bids":[)";
  for (int i = 0; i < levels; ++i) {
    if (i) json += ',';
    json += '[' + std::to_string(5300.0 - i * 0.25) + ',' + std::to_string(10 + i) + ']';
  }
  json += R"(],"asks":[)";
  for (int i = 0; i < levels; ++i) {
    if (i) json += ',';
    json += '[' + std::to_string(5300.25 + i * 0.25) + ',' + std::to_string(20 + i) + ']';
  }
  json += R"(],"imbalance":0.05,"ts":1749556800})";
  return json;
}

void bench_frame(benchmark::State& state, const std::string& json) {
  simdjson::padded_string buf(json);
  FrameParser parser;
  std::string err;
  std::uint64_t sink = 0;
  for (auto _ : state) {
    bool ok = parser.parse_message(buf.data(), buf.size(), buf.size() + simdjson::SIMDJSON_PADDING,
                                   [&](const ParsedFrame& f) { sink += static_cast<std::uint64_t>(f.kind) + 1; },
                                   err);
    benchmark::DoNotOptimize(ok);
    benchmark::DoNotOptimize(sink);
  }
}

void BM_Tick(benchmark::State& state) { bench_frame(state, kTick); }
void BM_Bbo(benchmark::State& state) { bench_frame(state, kBbo); }
void BM_L3(benchmark::State& state) { bench_frame(state, kL3); }
void BM_Book400(benchmark::State& state) {
  static const std::string book = make_book(400);
  bench_frame(state, book);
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

}  // namespace

BENCHMARK(BM_Tick)->Iterations(1000000);
BENCHMARK(BM_Bbo)->Iterations(1000000);
BENCHMARK(BM_L3)->Iterations(1000000);
BENCHMARK(BM_Book400)->Iterations(200000);
BENCHMARK(BM_SpscRing)->Iterations(1000000);

BENCHMARK_MAIN();
