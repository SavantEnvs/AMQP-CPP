#!/usr/bin/env bash
#
# mayhem/build.sh — build AMQP-CPP's fuzz harnesses and the known-answer selftest.
#
# The library is the 11 files in src/*.cpp (what upstream's CMakeLists.txt globs with the default
# AMQP-CPP_LINUX_TCP=OFF; the optional src/linux_tcp socket/OpenSSL layer is not built), compiled
# with -std=c++17 -Iinclude -DVERSION=<x.y.z> exactly as upstream does. It is compiled twice:
#   build/fuzz/  with $SANITIZER_FLAGS $DEBUG_FLAGS -> libamqpcpp.a linked into every harness
#   build/test/  with normal flags                  -> the selftest that mayhem/test.sh runs
# Both directories are under /build, which upstream's .gitignore already ignores.
set -euo pipefail
[ -n "${SOURCE_DATE_EPOCH:-}" ] || unset SOURCE_DATE_EPOCH

: "${SANITIZER_FLAGS=-fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer}"
: "${DEBUG_FLAGS:=-g -gdwarf-3}"
: "${CC:=clang}" ; : "${CXX:=clang++}" ; : "${LIB_FUZZING_ENGINE:=-fsanitize=fuzzer}"
: "${AR:=ar}"
: "${MAYHEM_JOBS:=$(nproc)}"
: "${COVERAGE_FLAGS=}"
: "${STANDALONE_FUZZ_MAIN:=/opt/mayhem/StandaloneFuzzTargetMain.c}"
export SANITIZER_FLAGS DEBUG_FLAGS CC CXX LIB_FUZZING_ENGINE MAYHEM_JOBS COVERAGE_FLAGS

cd "$SRC"
VERSION=$(sed -n 's/^set (VERSION_\(MAJOR\|MINOR\|PATCH\) \([0-9]*\))/\2/p' CMakeLists.txt | paste -sd.)
COMMON="-std=c++17 -Iinclude -DVERSION=$VERSION"

# build_lib <dir> <flags...>: compile src/*.cpp into <dir>/libamqpcpp.a
build_lib() {
  local dir="$1"; shift
  local flags="$*"
  mkdir -p "$dir/obj"
  rm -f "$dir"/obj/*.o "$dir/libamqpcpp.a"
  printf '%s\n' src/*.cpp | xargs -P "$MAYHEM_JOBS" -I{} sh -c \
    'f="{}"; o="'"$dir"'/obj/$(basename "$f" .cpp).o"; exec '"$CXX $COMMON $flags"' -c "$f" -o "$o"'
  "$AR" rcs "$dir/libamqpcpp.a" "$dir"/obj/*.o
}

# 1) the sanitized, instrumented library (the fuzzed code) — coverage instrumentation comes from
#    -fsanitize=fuzzer-no-link so libFuzzer sees edges inside the library, not just the harness
FUZZ_FLAGS="$SANITIZER_FLAGS $DEBUG_FLAGS -O1 -fsanitize=fuzzer-no-link"
build_lib build/fuzz $FUZZ_FLAGS

# 2) harnesses: a libFuzzer binary and a run-once -standalone reproducer each
$CC $SANITIZER_FLAGS $DEBUG_FLAGS -c mayhem/lsan_off.cc -o build/fuzz/lsan_off.o
$CC $SANITIZER_FLAGS $DEBUG_FLAGS -c "$STANDALONE_FUZZ_MAIN" -o build/fuzz/standalone_main.o
for t in fuzz_connection fuzz_reliable fuzz_table fuzz_address; do
  $CXX $COMMON $FUZZ_FLAGS -Imayhem/harnesses -c "mayhem/harnesses/$t.cpp" -o "build/fuzz/$t.o"
  $CXX $SANITIZER_FLAGS $DEBUG_FLAGS $LIB_FUZZING_ENGINE "build/fuzz/$t.o" build/fuzz/lsan_off.o \
    build/fuzz/libamqpcpp.a -o "/mayhem/$t"
  $CXX $SANITIZER_FLAGS $DEBUG_FLAGS "build/fuzz/$t.o" build/fuzz/standalone_main.o build/fuzz/lsan_off.o \
    build/fuzz/libamqpcpp.a -o "/mayhem/$t-standalone"
done

# 3) the functional selftest, with the project's normal flags (no sanitizers)
build_lib build/test -O2 $COVERAGE_FLAGS
$CXX $COMMON -O2 $COVERAGE_FLAGS mayhem/selftest/selftest.cpp build/test/libamqpcpp.a -o build/test/selftest
