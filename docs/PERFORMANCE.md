# Performance notes

Measured with `tools/verify.sh bench` (Release, g++ 15.2, `-O3 -DNDEBUG`,
Linux x86-64, 16 cores). Numbers are per-frame wall time for the in-process
parse benchmark (`benchmarks/bench_parse.cpp`); the host has CPU scaling
enabled so treat these as baselines, not guarantees.

| Frame | Size | Time per frame |
|---|---|---|
| `tick` (single print) | ~140 B | ~160 ns |
| `l3` (single order event) | ~250 B | ~285 ns |
| `book` (400 levels per side) | ~25 KB | ~11.9 µs |

Per-stage latency histogram (`./build/benchmarks/tickstream_latency_bench`, report-only,
all targets PASS on the baseline host):

| Stage | P50 | P99 | P99.9 | Target |
|---|---|---|---|---|
| `parse_tick` (bytes → ParsedFrame) | 171 ns | 238 ns | 683 ns | P99 ≤ 5 µs |
| `dispatch` (parsed Tick → handler) | 15 ns | 17 ns | 19 ns | P99 ≤ 1 µs |
| `e2e_tick` (engine on_text → callback) | 178 ns | 278 ns | 667 ns | P99 ≤ 20 µs, P99.9 ≤ 100 µs |
| `e2e_book400` (engine on_text → callback) | 11.8 µs | 16.9 µs | 23.4 µs | P99 ≤ 20 µs, P99.9 ≤ 100 µs |

## What was optimized

1. **Zero-allocation steady state.** `FrameParser` reuses its `ParsedFrame`
   storage (`levels`, `chain_rows`, `views` vectors keep their capacity across
   frames), so after the first frame of each shape no heap allocation happens on
   the parse path.
2. **Fast path for large `book` frames.** A 400-level-per-side book frame is
   ~2400 JSON tokens; simdjson on-demand traversal costs ~25–28 µs on it. The
   parser now scans `book` frames directly from the message buffer
   (`parse_book_fast`) and falls back to the on-demand parser on any unexpected
   form (pretty-printed JSON, escaped strings, unexpected keys). Level arrays
   use a compact scanner with a digit-pair / 8-digit SWAR digit reader
   (`consume_digits`) and fraction scaling by reciprocal multiply instead of
   division; `std::from_chars` is the fallback for exponents and >18-digit
   integers.
   Result: 400-level book frame 28.5 µs → ~11.9 µs (2.4× faster).
3. **Callback delivery.** Parsed values hold `std::string_view`/`std::span` into
   the receive buffer and parser storage; no string copies, no `std::string`
   allocations per frame. Strings are compared on `string_view`.

## Known limits / next steps

- The `book` fast path is still byte-at-a-time for punctuation; a SIMD number
  scanner could bring the 400-level frame closer to ~5 µs. (The P99 ≤ 5 µs
  JSON-parse target is already met for typical frames: tick 238 ns P99.)
- `e2e_book400` P99 is 16.9 µs, inside the 20 µs end-to-end target on this
  host; treat the margin as thin under CPU scaling/noise.
- The benchmark measures the parser in isolation; network, frame dispatch and
  the Boost.Beast receive loop are measured only through the manual smoke tool.
- Normalization (building the typed values) is folded into `parse_tick`; there
  is no separate ≤ 2 µs measurement because value construction happens inside
  the parser with no extra pass.
