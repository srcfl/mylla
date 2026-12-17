#!/bin/sh
# Packs a built `mylla` for a release: <out>/mylla-<version>-<target>.tar.gz, with the binary, the
# license, the README and the service files of dist/ in a directory of the same name.
#
#   scripts/package.sh <version> <target> <mylla> <out>
set -eu
version=$1
target=$2
binary=$3
out=$4

root=$(cd "$(dirname "$0")/.." && pwd)
name=mylla-$version-$target
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

mkdir "$work/$name"
cp "$binary" "$work/$name/mylla"
chmod 755 "$work/$name/mylla"
cp "$root/LICENSE" "$root/README.md" "$root/dist/io.github.srcfl.mylla.plist" \
    "$root/dist/mylla.service" "$work/$name/"
mkdir -p "$out"
# No owner from the machine that built it, and on macOS no extended attributes.
case $(uname) in
Darwin) COPYFILE_DISABLE=1 tar --no-mac-metadata --no-xattrs --uid 0 --gid 0 --numeric-owner \
    -C "$work" -czf "$out/$name.tar.gz" "$name" ;;
*) tar --owner=0 --group=0 --numeric-owner -C "$work" -czf "$out/$name.tar.gz" "$name" ;;
esac
echo "$out/$name.tar.gz"
