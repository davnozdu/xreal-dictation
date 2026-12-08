#!/bin/sh
# Builds xrealdict for the glasses (aarch64, glibc 2.25): tinyasr as a Rust static library + this C file.
#   TINYASR=/path/to/tinyasr ./build.sh      (git clone https://github.com/dkaraush/tinyasr)
set -e
cd "$(dirname "$0")"
T=${TINYASR:?set TINYASR to a tinyasr checkout}
rustup target add aarch64-unknown-linux-gnu >/dev/null
(cd "$T" && RUSTFLAGS="-C target-cpu=cortex-a53" cargo build --release --lib --features c-api --target aarch64-unknown-linux-gnu)
zig cc -target aarch64-linux-gnu.2.25 -mcpu=cortex_a53 -O2 -Wall -Wextra -I"$T/include" xrealdict.c \
    "$T/target/aarch64-unknown-linux-gnu/release/libtinyasr.a" -lunwind -ldl -lpthread -lm -o xrealdict
llvm-strip xrealdict 2>/dev/null || /opt/homebrew/opt/llvm/bin/llvm-strip xrealdict
ls -la xrealdict
