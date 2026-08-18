#!/usr/bin/env bash
# Compiles the whole project into a single executable.
#   Linux / macOS -> ./raftkv
#   Windows        -> ./raftkv.exe   (run this from Git Bash or MSYS2)
#
# Usage: ./build.sh

set -e
cd "$(dirname "$0")"

CXX=${CXX:-g++}
OUT=raftkv
EXTRA=""

case "$(uname -s)" in
  MINGW* | MSYS* | CYGWIN*)
    # Windows sockets live in ws2_32; static libgcc/libstdc++ means the exe
    # runs without needing the compiler's DLLs alongside it.
    OUT=raftkv.exe
    EXTRA="-static-libgcc -static-libstdc++ -lws2_32"
    ;;
esac

echo "compiling with $CXX ..."
"$CXX" -std=c++20 -O2 -pthread -Wall -Wextra -Wno-unused-parameter \
  -Iinclude src/*.cpp -o "$OUT" $EXTRA

echo "done -> ./$OUT"
