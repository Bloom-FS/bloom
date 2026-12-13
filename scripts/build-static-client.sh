#!/bin/bash
# Builds a static bloom and checks it. usage: scripts/build-static-client.sh [gnu|musl]   (default gnu)
# gnu  : glibc, `-C target-feature=+crt-static` => static-pie
# musl : needs `rustup target add x86_64-unknown-linux-musl` (network once)
set -eu
V=${1:-gnu}; T=x86_64-unknown-linux-$V; HERE=$(cd "$(dirname "$0")" && pwd)
[ "$V" = musl ] && rustup target add "$T"
cd "$HERE/../client"
RUSTFLAGS='-C target-feature=+crt-static' nice -n 10 cargo build --release --locked --target "$T" -p bloom-fs --bin bloom
B=target/$T/release/bloom
file "$B"; (ldd "$B" 2>&1 || true) | head -2
"$B" 2>&1 | head -2 || true
echo "built $PWD/$B"
