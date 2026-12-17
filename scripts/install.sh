#!/bin/sh
# One-line installer for Mylla on macOS (arm64/x86_64) and Linux (x86_64/arm64).
# Downloads the release archive and SHA256SUMS, verifies the checksum, installs `~/.local/bin/mylla`,
# and optionally installs the launchd or systemd user background service.
#
#   curl -fsSL https://raw.githubusercontent.com/srcfl/mylla/main/scripts/install.sh | sh
#   MYLLA_VERSION=0.1.0 MYLLA_SERVICE=1 sh scripts/install.sh
set -eu

REPO=${MYLLA_REPO:-srcfl/mylla}
VERSION=${MYLLA_VERSION:-0.1.0}
BIN_DIR=${MYLLA_BIN_DIR:-$HOME/.local/bin}
INSTALL_SERVICE=${MYLLA_SERVICE:-0}

os=$(uname -s)
arch=$(uname -m)

case "$os:$arch" in
    Darwin:arm64) target="aarch64-apple-darwin" ;;
    Darwin:x86_64) target="x86_64-apple-darwin" ;;
    Linux:x86_64) target="x86_64-unknown-linux-musl" ;;
    Linux:aarch64|Linux:arm64) target="aarch64-unknown-linux-musl" ;;
    *)
        echo "mylla install: unsupported platform $os/$arch" >&2
        exit 1
        ;;
esac

archive="mylla-$VERSION-$target.tar.gz"
base="https://github.com/$REPO/releases/download/v$VERSION"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/mylla-install.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

echo "Downloading $archive..."
curl -fsSL -o "$tmp/$archive" "$base/$archive"
curl -fsSL -o "$tmp/SHA256SUMS" "$base/SHA256SUMS"

echo "Verifying SHA-256 checksum..."
(
    cd "$tmp"
    if command -v sha256sum >/dev/null 2>&1; then
        grep " $archive\$" SHA256SUMS | sha256sum -c -
    else
        grep " $archive\$" SHA256SUMS | shasum -a 256 -c -
    fi
)

tar -xzf "$tmp/$archive" -C "$tmp"
mkdir -p "$BIN_DIR"
cp "$tmp/mylla-$VERSION-$target/mylla" "$BIN_DIR/mylla"
chmod 0755 "$BIN_DIR/mylla"

if [ "$os" = "Darwin" ] && command -v xattr >/dev/null 2>&1; then
    xattr -d com.apple.quarantine "$BIN_DIR/mylla" 2>/dev/null || :
fi

echo "Installed: $("$BIN_DIR/mylla" --version)"

if [ "$INSTALL_SERVICE" = "1" ]; then
    unpacked="$tmp/mylla-$VERSION-$target"
    if [ "$os" = "Darwin" ]; then
        plist="$HOME/Library/LaunchAgents/io.github.srcfl.mylla.plist"
        mkdir -p "$HOME/Library/LaunchAgents"
        sed "s|USER_HOME|$HOME|g" "$unpacked/io.github.srcfl.mylla.plist" >"$plist"
        launchctl bootstrap "gui/$(id -u)" "$plist" 2>/dev/null || \
            launchctl kickstart -k "gui/$(id -u)/io.github.srcfl.mylla"
        echo "Started launchd agent: $plist"
    elif [ "$os" = "Linux" ] && command -v systemctl >/dev/null 2>&1; then
        mkdir -p "$HOME/.config/systemd/user"
        cp "$unpacked/mylla.service" "$HOME/.config/systemd/user/mylla.service"
        systemctl --user daemon-reload
        systemctl --user enable --now mylla
        echo "Started systemd user service: mylla.service"
    fi
fi

case ":$PATH:" in
    *":$BIN_DIR:"*) ;;
    *)
        echo "Note: add $BIN_DIR to your PATH (e.g. export PATH=\"$BIN_DIR:\$PATH\")."
        ;;
esac
echo "Next: run 'mylla daemon' (or set MYLLA_SERVICE=1), then 'mylla ui --open' or 'mylla share <dir>'."
