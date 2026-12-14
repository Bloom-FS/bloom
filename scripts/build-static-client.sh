#!/bin/bash
# Builds a static bloom and checks it. usage: scripts/build-static-client.sh [gnu|musl]   (default gnu)
# for this machine's architecture (x86_64, aarch64), or BLOOM_ARCH's
# gnu  : glibc, `-C target-feature=+crt-static` => static-pie
# musl : adds the rustup target (network once); the C code of ring needs a compiler for it (musl-gcc, or
#        CC_<arch>_unknown_linux_musl=clang, docs/OPERATIONS.md "Static client")
set -eu
V=${1:-gnu}; A=${BLOOM_ARCH:-$(uname -m)}; T=$A-unknown-linux-$V; HERE=$(cd "$(dirname "$0")" && pwd)
[ "$V" = musl ] && rustup target add "$T"
cd "$HERE/../client"
RUSTFLAGS='-C target-feature=+crt-static' nice -n 10 cargo build --release --locked --target "$T" -p bloom-fs --bin bloom
B=target/$T/release/bloom
file "$B"; (ldd "$B" 2>&1 || true) | head -2
"$B" 2>&1 | head -2 || true
echo "built $PWD/$B"
