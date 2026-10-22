#!/usr/bin/env bash
# Cross-compiles raftkv for Windows, macOS and Linux from one Linux machine
# using `zig c++` (clang + bundled MinGW / macOS / glibc headers), to check that
# every platform still compiles and links. It does not run the binaries.
#
# Needs zig on PATH, e.g. `mamba activate raftkv` (see README).
# Usage: ./scripts/cross_build.sh [out-dir]   -> prints one line per target

set -u
cd "$(dirname "$0")/.."
OUT=${1:-data/xbuild}
mkdir -p "$OUT"
export ZIG_GLOBAL_CACHE_DIR=${ZIG_GLOBAL_CACHE_DIR:-$PWD/data/zig-cache}
export ZIG_LOCAL_CACHE_DIR=$ZIG_GLOBAL_CACHE_DIR
echo "zig $(zig version)"

status=0
for target in x86_64-windows-gnu x86_64-macos aarch64-macos x86_64-linux-gnu; do
  bin="$OUT/raftkv-$target"
  libs=""
  case $target in *windows*) bin="$bin.exe"; libs="-lws2_32" ;; esac
  if zig c++ -target "$target" -std=c++20 -O2 -pthread -Wall -Wextra -Wno-unused-parameter \
       -Iinclude src/*.cpp -o "$bin" $libs >"$OUT/$target.log" 2>&1; then
    echo "$target: OK, $(grep -c warning "$OUT/$target.log") warnings"
  else
    echo "$target: FAILED (see $OUT/$target.log)"
    status=1
  fi
done
exit $status
