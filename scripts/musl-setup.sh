#!/bin/sh
# Sets up an Ubuntu runner of GitHub to build for musl on its own architecture: Rust
# ($RUSTUP_TOOLCHAIN) with the target, and musl-gcc for the C code (ring, SQLite).
#
#   scripts/musl-setup.sh <target>, such as x86_64-unknown-linux-musl
set -eu
target=$1

sudo apt-get update -qq
sudo apt-get install -y -qq musl-tools
if ! command -v rustup >/dev/null; then
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs |
        sh -s -- -y --profile minimal --default-toolchain none
    echo "$HOME/.cargo/bin" >>"$GITHUB_PATH"
    PATH=$HOME/.cargo/bin:$PATH
fi
rustup toolchain install "$RUSTUP_TOOLCHAIN" --profile minimal --target "$target"
# cc looks for a compiler named after the target, such as aarch64-linux-musl-gcc, which Ubuntu does
# not have. musl-gcc is that compiler for the runner's own architecture.
echo "CC_$(echo "$target" | tr - _)=musl-gcc" >>"$GITHUB_ENV"
