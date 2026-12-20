# Performance notes

Measured with `tools/verify.sh bench` (Release, g++ 15.2, `-O3 -DNDEBUG`,
Linux x86-64, 16 cores). Numbers are per-frame wall time for the in-process
parse benchmark (`benchmarks/bench_parse.cpp`); the host has CPU scaling
enabled so treat these as baselines, not guarantees.

| Frame | Size | Time per frame |
|---|---|---|
| `tick` (single print) | ~140 B | ~230 ns |
| `l3` (single order event) | ~250 B | ~450 ns |
| `book` (400 levels per side) | ~25 KB | ~18.6 µs |

## What was optimized

1. **Zero-allocation steady state.** `FrameParser` reuses its `ParsedFrame`
   storage (`levels`, `chain_rows`, `views` vectors keep their capacity across
   frames), so after the first frame of each shape no heap allocation happens on
   the parse path.
2. **Fast path for large `book` frames.** A 400-level-per-side book frame is
   ~2400 JSON tokens; simdjson on-demand traversal costs ~25–28 µs on it. The
   parser now scans `book` frames directly from the message buffer
   (`parse_book_fast`) and falls back to the on-demand parser on any unexpected
   form. Level arrays are parsed with a digit-pair / 8-digit SWAR scanner
   (`consume_digits`, `fast_double`), with `std::from_chars` fallback for
   exponents and >18-digit integers.
   Result: 400-level book frame 28.5 µs → ~18.6 µs.
3. **Callback delivery.** Parsed values hold `std::string_view`/`std::span` into
   the receive buffer and parser storage; no string copies, no `std::string`
   allocations per frame. Strings are compared on `string_view`.

## Known limits / next steps

- The `book` fast path is still byte-at-a-time for whitespace and punctuation;
  a SIMD number scanner (or a table-driven whitespace skip) could bring the
  400-level frame closer to ~5 µs, matching the P99 ≤ 5 µs JSON-parse target
  for typical frames.
- The benchmark measures the parser in isolation; network, frame dispatch and
  the Boost.Beast receive loop are measured only through the manual smoke tool.
- Targets from the plan (P99): JSON parse ≤ 5 µs, normalization ≤ 2 µs,
  callback dispatch ≤ 1 µs, end-to-end local processing P99 ≤ 20 µs /
  P99.9 ≤ 100 µs. These should be wired into a P99 histogram benchmark (the
  current benchmark reports mean/median per iteration via Google Benchmark).
