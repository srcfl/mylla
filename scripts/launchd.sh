#!/bin/sh
# Runs `mylla daemon` under launchd with dist/io.github.srcfl.mylla.plist, as a user would, and
# checks that it answers and that it stops when launchd stops it. On macOS. The job has a label and
# a home of its own, so it leaves an installed Mylla alone, and it stays on this machine.
#
#   scripts/launchd.sh <mylla>
set -eu

case "$1" in
/*) mylla=$1 ;;
*) mylla=$PWD/$1 ;;
esac
template=$(cd "$(dirname "$0")/.." && pwd)/dist/io.github.srcfl.mylla.plist
label=io.github.srcfl.mylla.smoke
# Not under $TMPDIR: on macOS that is deep, and the socket's path has room for 103 bytes.
dir=$(mktemp -d /tmp/mylla-launchd.XXXXXX)
plist="$dir/$label.plist"
home="$dir/home"
data="$home/.local/share/mylla"
domain=
finish() {
    status=$?
    if [ -n "$domain" ]; then
        launchctl bootout "$domain/$label" 2>/dev/null || :
    fi
    if [ "$status" -ne 0 ]; then
        cat "$home/Library/Logs/mylla.log" >&2 || :
    fi
    rm -rf "$dir"
}
trap finish EXIT
trap 'exit 1' INT TERM

plutil -lint "$template"
mkdir -p "$data" "$home/Library/Logs"
sed -e "s|USER_HOME/.local/bin/mylla|$mylla|" -e "s|USER_HOME|$home|g" \
    -e "s|<string>io.github.srcfl.mylla</string>|<string>$label</string>|" "$template" >"$plist"
/usr/libexec/PlistBuddy -c "Add :EnvironmentVariables dict" \
    -c "Add :EnvironmentVariables:HOME string $home" "$plist"
plutil -lint "$plist"
cat >"$data/config.toml" <<EOF
agent = "smoke-claude"
person = "smoke"
relay = "off"
lookup = "off"
listen = "127.0.0.1:0"
myllra = "off"
EOF

# A logged-in user has a gui domain; without one, the user domain does.
uid=$(id -u)
for candidate in "gui/$uid" "user/$uid"; do
    if launchctl bootstrap "$candidate" "$plist"; then
        domain=$candidate
        break
    fi
done
[ -n "$domain" ] || {
    echo "launchd: cannot load $plist" >&2
    exit 1
}

status() {
    "$mylla" --home "$data" status >/dev/null 2>&1
}
tries=0
until status; do
    tries=$((tries + 1))
    if [ "$tries" -ge 300 ]; then
        echo "launchd: the daemon never answered" >&2
        launchctl print "$domain/$label" >&2 || :
        exit 1
    fi
    sleep 0.2
done
launchctl print "$domain/$label" | grep -q "state = running"
echo "launchd: the daemon answers in $domain"

launchctl bootout "$domain/$label"
domain=
tries=0
while status; do
    tries=$((tries + 1))
    if [ "$tries" -ge 300 ]; then
        echo "launchd: the daemon did not stop" >&2
        exit 1
    fi
    sleep 0.2
done
grep -q "started" "$home/Library/Logs/mylla.log"
echo "launchd: ok"
