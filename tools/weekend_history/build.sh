#!/usr/bin/env bash
set -eu
unset TICKSTREAM_API_KEY
cd "$(dirname "$0")/../.."
out=$PWD/build-l1-replay
# Never fetch or rebuild the user's SDK from this smoke test.
test -f build/libtickstream.a
ninja -C build -n tickstream | grep -q 'no work to do'
cmake --install build --prefix "$out/prefix" >/dev/null
cmp build/libtickstream.a "$out/prefix/lib/libtickstream.a"
cmake -S tools/weekend_history -B "$out/consumer" -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -Dtickstream_DIR="$out/prefix/lib/cmake/tickstream"
cmake --build "$out/consumer" --target history_consumer sunday_probe -j2
