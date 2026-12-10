#!/bin/bash
# lib.sh - small helpers used by run_test.sh and experiments.sh
# Every peer is started in the background and reads its commands from a FIFO,
# so a script can "type" commands into it:   cmd A "/peers"
declare -A FD PID
WORK=${WORK:-work}

start_peer() {            # start_peer NAME PORT [BOOTSTRAP_PORT]
    local name=$1 port=$2 boot=$3
    mkdir -p "$WORK"; rm -f "$WORK/in_$name"; mkfifo "$WORK/in_$name"
    local args=(--name "$name" --port "$port" --dir "$WORK/data_$name")
    [ -n "$boot" ] && args+=(--bootstrap "127.0.0.1:$boot")
    ./peer "${args[@]}" < "$WORK/in_$name" > "$WORK/log_$name.txt" 2>&1 &
    PID[$name]=$!
    exec {fd}> "$WORK/in_$name"          # opening the write end lets the peer start
    FD[$name]=$fd
}
cmd()      { echo "$2" >&"${FD[$1]}"; }                  # cmd NAME "text or /command"
crash()    { kill -9 "${PID[$1]}" 2>/dev/null; }         # simulate a crash
stop_all() { for n in "${!PID[@]}"; do kill -9 "${PID[$n]}" 2>/dev/null; done; sleep 0.3; }
wait_log() {              # wait_log NAME PATTERN SECONDS  -> 0 if the pattern shows up in the log
    for ((i = 0; i < $3 * 10; i++)); do
        grep -q -- "$2" "$WORK/log_$1.txt" && return 0
        sleep 0.1
    done
    return 1
}
wait_count() {            # wait_count NAME PATTERN COUNT SECONDS -> 0 when the pattern appears COUNT times
    for ((i = 0; i < $4 * 10; i++)); do
        [ "$(grep -c -- "$2" "$WORK/log_$1.txt")" -ge "$3" ] && return 0
        sleep 0.1
    done
    return 1
}
wait_any() {              # wait_any PATTERN SECONDS -> 0 when the pattern appears in the log of any peer
    for ((i = 0; i < $2 * 10; i++)); do
        grep -q -- "$1" "$WORK"/log_*.txt && return 0
        sleep 0.1
    done
    return 1
}

# chunk_report FILE PEER...   : prints how many chunks of FILE every peer stores (read from the disk
# folders data_PEER/chunks) and how many copies every chunk has. Returns 0 only if every chunk has
# at least 2 copies and no peer stores all chunks of the file.
chunk_report() {
    local f=$1; shift
    local n=$(( ($(stat -c %s "$WORK/$f") + 65535) / 65536 ))      # chunk size = 64 KB
    local bad=0
    printf "    %-10s %d chunks | chunks stored per peer:" "$f" "$n"
    for p in "$@"; do
        c=$(ls "$WORK/data_$p/chunks" 2>/dev/null | grep -c "^${f}_")
        printf " %s=%d" "$p" "$c"
        [ "$c" -ge "$n" ] && bad=1
    done
    local stats
    stats=$(for p in "$@"; do ls "$WORK/data_$p/chunks" 2>/dev/null; done | grep "^${f}_" | sort | uniq -c |
            awk 'BEGIN{min=99} {h[$1]++; c++; if($1<min)min=$1} END{s=""; for(k in h) s=s " " k "copies:" h[k]; print c, min, s}')
    set -- $stats
    local have=$1 min=$2; shift 2
    printf "\n    %-10s copies per chunk:%s  (distinct chunks stored: %s, minimum copies: %s)\n" "" "$*" "$have" "$min"
    [ "$have" -lt "$n" ] && bad=1
    [ "$min" -lt 2 ] && bad=1
    return $bad
}
