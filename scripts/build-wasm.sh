#!/bin/sh
# Builds the browser WebAssembly verifier (`crates/mylla-wasm`) and installs it into
# `crates/mylla/src/send/mylla_wasm.wasm` so the daemon and static exports can serve it without
# requiring the wasm32 target on every build host.
set -eu

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cargo build --manifest-path "$root/crates/mylla-wasm/Cargo.toml" \
    --target wasm32-unknown-unknown --release
out="$root/crates/mylla/src/send/mylla_wasm.wasm"
mkdir -p "$(dirname -- "$out")"
cp "$root/crates/mylla-wasm/target/wasm32-unknown-unknown/release/mylla_wasm.wasm" "$out"
ls -lh "$out"
