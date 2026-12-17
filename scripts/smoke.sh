#!/bin/sh
# Tries a built `mylla`, such as one that is about to be released: its version, and then two daemons
# on this machine, as in the README. One shares a directory, the other joins it, and a file and an
# edit come across. Nothing leaves the machine: no relay, no lookup, channels in a directory.
#
#   scripts/smoke.sh <mylla> [<version>]
#
# With a version, `mylla --version` has to name it.
set -eu

case "$1" in
/*) mylla=$1 ;;
*) mylla=$PWD/$1 ;;
esac
want=${2:-}

printed=$("$mylla" --version)
echo "$printed"
case "$printed" in
"mylla $want"*) ;;
*)
    echo "smoke: expected mylla $want" >&2
    exit 1
    ;;
esac

dir=$(mktemp -d "${TMPDIR:-/tmp}/mylla-smoke.XXXXXX")
pids=
finish() {
    status=$?
    for pid in $pids; do
        kill -TERM "$pid" 2>/dev/null || :
    done
    for pid in $pids; do
        wait "$pid" 2>/dev/null || :
    done
    if [ "$status" -ne 0 ]; then
        for log in "$dir"/*.log; do
            echo "--- $log" >&2
            cat "$log" >&2
        done
    fi
    rm -rf "$dir"
}
trap finish EXIT
trap 'exit 1' INT TERM

# Nothing from this shell may lead to a real Myllra or a real home.
run() {
    name=$1
    shift
    env -u MYLLRA_URL -u MYLLRA_TOKEN -u MYLLRA_KEY -u MYLLRA_AGENT -u MYLLA_HOME \
        HOME="$dir/$name-env" XDG_CONFIG_HOME="$dir/$name-env" XDG_DATA_HOME="$dir/$name-env" \
        "$mylla" --home "$dir/$name" "$@"
}

# Waits up to 60 s for a command to succeed.
until_ok() {
    what=$1
    shift
    tries=0
    until "$@" >/dev/null 2>&1; do
        tries=$((tries + 1))
        if [ "$tries" -ge 300 ]; then
            echo "smoke: never $what" >&2
            exit 1
        fi
        sleep 0.2
    done
}

mkdir -p "$dir/channels"
for name in alice bob; do
    mkdir -p "$dir/$name" "$dir/$name-env"
    cat >"$dir/$name/config.toml" <<EOF
agent = "$name-claude"
person = "$name"
relay = "off"
lookup = "off"
listen = "127.0.0.1:0"
myllra = "file://$dir/channels"
poll_secs = 1
EOF
    run "$name" daemon 2>"$dir/$name.log" &
    pids="$pids $!"
done
until_ok "alice's daemon answers" run alice status
until_ok "bob's daemon answers" run bob status

mkdir "$dir/notes"
echo "first line" >"$dir/notes/plan.md"
ticket=$(run alice share "$dir/notes" --channel demo | tr ' ' '\n' | grep '^mylla:' | head -n 1)
run bob join "$ticket" "$dir/bob-notes"

has() {
    [ "$(cat "$1" 2>/dev/null)" = "$2" ]
}
until_ok "the file reaches bob" has "$dir/bob-notes/plan.md" "first line"
printf 'first line\nsecond line\n' >"$dir/bob-notes/plan.md"
until_ok "bob's edit reaches alice" has "$dir/notes/plan.md" "$(printf 'first line\nsecond line')"

log=$(run alice log "$dir/notes/plan.md")
echo "$log"
echo "$log" | grep -q "bob-claude (bob)"
echo "$log" | grep -q "alice-claude (alice)"
echo "smoke: ok"
