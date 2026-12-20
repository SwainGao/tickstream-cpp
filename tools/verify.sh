#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

case "${1:-release}" in
  release)
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
    cmake --build build -j
    ctest --test-dir build --output-on-failure
    ;;
  san)
    cmake -S . -B build-san -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer" \
      -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=address,undefined" \
      -DCMAKE_SHARED_LINKER_FLAGS="-fsanitize=address,undefined"
    cmake --build build-san -j
    UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 ctest --test-dir build-san --output-on-failure
    ;;
  tsan)
    cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DCMAKE_CXX_FLAGS="-fsanitize=thread -fno-omit-frame-pointer" \
      -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=thread" \
      -DCMAKE_SHARED_LINKER_FLAGS="-fsanitize=thread"
    cmake --build build-tsan -j
    ctest --test-dir build-tsan --output-on-failure
    ;;
  hybrid)
    unset TICKSTREAM_API_KEY SSLKEYLOGFILE
    export no_proxy=127.0.0.1,localhost
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DTS_BUILD_REST=ON -DTS_BUILD_STREAM=ON -DTS_BUILD_TESTS=ON -DTS_BUILD_EXAMPLES=ON
    cmake --build build -j2
    ctest --test-dir build --output-on-failure
    python3 -I -B tools/hybrid/test_credentials.py
    python3 -I -B tools/hybrid/run.py
    timeout 90s build/tests/tickstream_hybrid_soak "${TS_SOAK_TRADES:-1000000}"
    ;;
  edge)
    unset TICKSTREAM_API_KEY SSLKEYLOGFILE
    export no_proxy=127.0.0.1,localhost NO_PROXY=127.0.0.1,localhost
    out="$PWD/build-ws-latency"
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DTS_BUILD_REST=ON -DTS_BUILD_STREAM=ON -DTS_BUILD_TESTS=ON
    cmake --build build -j2 --target tickstream_hybrid_soak
    cmake --install build --prefix "$out/prefix"
    cmake -S tools/ws_latency -B "$out/consumer" -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_PREFIX_PATH="$out/prefix"
    cmake --build "$out/consumer" -j2
    python3 -I -B tools/ws_latency/test_window.py
    python3 -I -B tools/ws_latency/run.py
    timeout 90s build/tests/tickstream_hybrid_soak --strategy "${TS_SOAK_TRADES:-1000000}"
    ;;
  pair)
    unset TICKSTREAM_API_KEY SSLKEYLOGFILE
    out="$PWD/build-pair-cpp"
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DTS_BUILD_STREAM=ON
    cmake --build build -j2 --target tickstream
    cmake --install build --prefix "$out/prefix"
    cmake -S tools/ws_latency -B "$out" -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_PREFIX_PATH="$out/prefix" -Utickstream_DIR
    cmake --build "$out" -j2 --target ts_ws_pair
    python3 -I -B tools/ws_latency/test_window.py
    python3 -I -B tools/ws_latency/test_pair_analysis.py
    python3 -I -B tools/ws_latency/test_compare.py
    "$out/ts_ws_pair" --self-test
    python3 -I -B tools/ws_latency/pair_loopback.py "$out/ts_ws_pair"
    ;;
  dispatch|tails)
    task="$1"
    shift
    unset TICKSTREAM_API_KEY SSLKEYLOGFILE
    out="$PWD/build-dispatch/build"
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DTS_BUILD_STREAM=ON
    cmake --build build -j2 --target tickstream
    cmake --install build --prefix "$out/prefix"
    cmake -S tools/dispatch -B "$out/consumer" -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_PREFIX_PATH="$out/prefix"
    cmake --build "$out/consumer" -j2
    if [[ $task == tails ]]; then
      python3 -I -B tools/dispatch/test_placement.py
      python3 -I -B tools/dispatch/test_tail.py "$out/consumer/ts_dispatch"
      python3 -I -B tools/dispatch/tails.py "$out/consumer/ts_dispatch" "$@"
    else
      python3 -I -B tools/dispatch/matrix.py "$out/consumer/ts_dispatch" "$@"
    fi
    ;;
  reuse)
    unset TICKSTREAM_API_KEY SSLKEYLOGFILE
    export no_proxy=127.0.0.1,localhost NO_PROXY=127.0.0.1,localhost
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DTS_BUILD_REST=ON -DTS_BUILD_BENCHMARKS=ON
    cmake --build build -j2 --target tickstream_l1_bench tickstream_rest_reuse_bench
    ./build/benchmarks/tickstream_l1_bench --benchmark_filter='^rest_request_build$'
    ./build/benchmarks/tickstream_rest_reuse_bench
    ./build/benchmarks/tickstream_rest_reuse_bench --warmup
    ;;
  bench)
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
    cmake --build build -j --target tickstream_bench tickstream_latency_bench tickstream_multi_conn_bench tickstream_allocations_bench tickstream_l1_bench
    ./build/benchmarks/tickstream_bench
    ./build/benchmarks/tickstream_latency_bench
    ./build/benchmarks/tickstream_multi_conn_bench
    ./build/benchmarks/tickstream_multi_conn_bench --latency
    ./build/benchmarks/tickstream_allocations_bench
    ./build/benchmarks/tickstream_l1_bench
    ;;
  *)
    echo "usage: $0 release|san|tsan|hybrid|edge|pair|dispatch|tails|reuse|bench" >&2
    exit 2
    ;;
esac
