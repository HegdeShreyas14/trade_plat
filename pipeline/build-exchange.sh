#!/bin/sh
# Builds the submission in /work/src and leaves the program at /work/out/exchange.
# Runs inside the builder image, with no network. One of these decides how:
#   CMakeLists.txt  configure and build; the project must have a target named "exchange"
#   Makefile        run make; it must produce ./exchange
#   neither         compile every .cpp and .cc file together with g++
set -eu
exec 2>&1   # one stream, so the log keeps compiler messages in order

cd /work/src
if [ -f CMakeLists.txt ]; then
    echo "build: CMake project"
    cmake -S . -B /work/build -DCMAKE_BUILD_TYPE=Release
    cmake --build /work/build --parallel 4
    built=/work/build/exchange
elif [ -f Makefile ]; then
    echo "build: Makefile"
    make -j4
    built=./exchange
else
    # The archive check only lets through names without spaces or shell
    # characters, so this list is safe to expand unquoted.
    sources=$(find . -name '*.cpp' -o -name '*.cc' | sort)
    echo "build: g++ -std=c++20 -O2 -pthread" $sources
    g++ -std=c++20 -O2 -pthread -o /work/out/exchange $sources
    exit 0
fi

if [ ! -f "$built" ]; then
    echo "build: the build finished but did not produce $built"
    exit 1
fi
cp "$built" /work/out/exchange
