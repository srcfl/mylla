#!/bin/sh
# Measures an idle daemon (target T7 in docs/PLAN.md: under 50 MB RSS, about 0% CPU). Two daemons
# on this machine share a folder of <files> small files, as in the README, and wait until both have
# all of them and have been idle for a minute. Then it measures each for <seconds>: the resident
# memory at the end, and the CPU time over that time. Nothing leaves the machine: no relay, no
# lookup, channels in a directory, which each daemon reads every 5 s.
#
#   scripts/idle.sh <mylla> [<files> [<seconds>]]
#
# Use a release build: `cargo build --release`, then `scripts/idle.sh target/release/mylla`.
set -eu

if [ "$#" -lt 1 ]; then
    echo "usage: scripts/idle.sh <mylla> [<files> [<seconds>]]" >&2
    exit 2
fi
case "$1" in
/*) mylla=$1 ;;
*) mylla=$PWD/$1 ;;
esac
files=${2:-200}
seconds=${3:-60}

dir=$(mktemp -d "${TMPDIR:-/tmp}/mylla-idle.XXXXXX")
pids=
finish() {
    for pid in $pids; do
        kill -TERM "$pid" 2>/dev/null || :
    done
    for pid in $pids; do
        wait "$pid" 2>/dev/null || :
    done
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

# Like `run`, but replaces the subshell so `$!` is the daemon itself on shells such as dash.
start() {
    name=$1
    shift
    exec env -u MYLLRA_URL -u MYLLRA_TOKEN -u MYLLRA_KEY -u MYLLRA_AGENT -u MYLLA_HOME \
        HOME="$dir/$name-env" XDG_CONFIG_HOME="$dir/$name-env" XDG_DATA_HOME="$dir/$name-env" \
        "$mylla" --home "$dir/$name" "$@"
}

# Waits up to 30 minutes for a command to succeed: a join of many files takes a while.
until_ok() {
    what=$1
    shift
    tries=0
    until "$@" >/dev/null 2>&1; do
        tries=$((tries + 1))
        if [ "$tries" -ge 9000 ]; then
            echo "idle: never $what" >&2
            exit 1
        fi
        sleep 0.2
    done
}

# Resident memory in KiB, what of it is swapped out (Linux only, else 0), and CPU time in
# milliseconds, of a process. On a machine that is short of memory, the kernel swaps an idle daemon
# out, and its resident memory alone says little.
rss_kib() {
    ps -o rss= -p "$1" | tr -d ' '
}
swap_kib() {
    if [ -r "/proc/$1/status" ]; then
        awk '/^VmSwap:/ { kib = $2 } END { print kib + 0 }' "/proc/$1/status"
    else
        echo 0
    fi
}
cpu_ms() {
    if [ -r "/proc/$1/stat" ]; then
        # utime and stime, in clock ticks, after the command name, which may have spaces.
        sed 's/.*) //' "/proc/$1/stat" | awk -v hz="$(getconf CLK_TCK)" '{ print int(($12 + $13) * 1000 / hz) }'
    else
        # [[dd-]hh:]mm:ss.cc
        ps -o time= -p "$1" | tr -d ' ' | awk -F'[-:]' '{ s = 0; for (i = 1; i <= NF; i++) s = s * 60 + $i; print int(s * 1000) }'
    fi
}

mkdir -p "$dir/channels" "$dir/notes"
i=0
while [ "$i" -lt "$files" ]; do
    printf 'note %s\n' "$i" >"$dir/notes/note-$i.md"
    i=$((i + 1))
done
for name in alice bob; do
    mkdir -p "$dir/$name" "$dir/$name-env"
    cat >"$dir/$name/config.toml" <<EOF
agent = "$name-claude"
person = "$name"
relay = "off"
lookup = "off"
listen = "127.0.0.1:0"
myllra = "file://$dir/channels"
EOF
done
start alice daemon 2>"$dir/alice.log" &
alice=$!
start bob daemon 2>"$dir/bob.log" &
bob=$!
pids="$alice $bob"
until_ok "alice's daemon answers" run alice status
until_ok "bob's daemon answers" run bob status
ticket=$(run alice share "$dir/notes" --channel demo | tr ' ' '\n' | grep '^mylla:' | head -n 1)
run bob join "$ticket" "$dir/bob-notes"
has_all() {
    count=0
    for file in "$dir"/bob-notes/note-*; do
        [ -e "$file" ] && count=$((count + 1))
    done
    [ "$count" -eq "$files" ]
}
until_ok "bob has all files" has_all
in_sync() {
    run alice status | grep -q '  in sync:' && run bob status | grep -q '  in sync:'
}
until_ok "both are in sync" in_sync
sleep 60

report() {
    name=$1
    pid=$2
    before=$3
    rss=$(rss_kib "$pid")
    swap=$(swap_kib "$pid")
    cpu=$(($(cpu_ms "$pid") - before))
    percent=$(awk -v c="$cpu" -v s="$seconds" 'BEGIN { printf "%.2f", c / s / 10 }')
    echo "$name: $((rss / 1024)) MiB resident and $((swap / 1024)) MiB swapped out, $cpu ms of CPU in $seconds s ($percent%), $files files"
}
cpu_alice=$(cpu_ms "$alice")
cpu_bob=$(cpu_ms "$bob")
sleep "$seconds"
report alice "$alice" "$cpu_alice"
report bob "$bob" "$cpu_bob"
