#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/common.sh
mkdir -p .lab
run_dir=$(mktemp -d .lab/drill.XXXXXX)
http_base=${RAFT_DRILL_HTTP_BASE:-18780}
grpc_base=${RAFT_DRILL_GRPC_BASE:-18700}
declare -a processes=()

cleanup() {
    local pid
    for pid in "${processes[@]}"; do
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    printf '\nRaft logs and WALs are in %s\n' "$run_dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

peer_list=""
for i in 0 1 2; do
    peer_list+="${peer_list:+,}raft-$i=127.0.0.1:$((grpc_base+i))@127.0.0.1:$((http_base+i))"
done

start_node() {
    local i=$1
    bin/raft -id="raft-$i" -peers="$peer_list" -data-dir="$run_dir/raft-$i" -snapshot-threshold=8 \
        -grpc-listen="127.0.0.1:$((grpc_base+i))" -http-listen="127.0.0.1:$((http_base+i))" \
        >>"$run_dir/raft-$i.log" 2>&1 &
    processes[i]=$!
}

request() {
    local i=$1 route=$2
    shift 2
    http "http://127.0.0.1:$((http_base+i))/$route" "$@"
}

leader=-1
find_leader() {
    local exclude=${1:--1} i status
    for i in 0 1 2; do
        [[ $i == "$exclude" ]] && continue
        if status=$(request "$i" status --fail 2>/dev/null) &&
            jq -e --arg id "raft-$i" '.id == $id and .ready and .role == "Leader"' <<<"$status" >/dev/null; then
            leader=$i
            return
        fi
    done
    return 1
}

show_status() {
    local i
    for i in 0 1 2; do
        request "$i" status --fail | jq -r '[.id, .role, "term \(.term)", "commit \(.commitIndex)", "snapshot \(.snapshotIndex)"] | @tsv'
    done
}

ready() {
    request "$1" readyz --fail >/dev/null 2>&1
}

printf 'Raft Study / The Flight Recorder\n\n'
for i in 0 1 2; do start_node "$i"; done
wait_for 12 find_leader
before=$leader
follower=$(((before + 1) % 3))
wait_for 12 ready "$follower"
show_status

printf '\nSending the first flight log through follower raft-%s...\n' "$follower"
redirect=$(request "$follower" kv/flight-plan -X PUT --data-binary 'route: polar' -o /dev/null -w '%{http_code}')
[[ $redirect == 307 ]] || die "Expected HTTP 307 from the follower, got $redirect"
request "$follower" kv/flight-plan --fail --location -X PUT --data-binary 'route: polar' | jq -e '.index > 0' >/dev/null
printf 'Follower redirected the PUT. The leader acknowledged it after quorum commit.\n'

printf '\nCutting power to raft-%s...\n' "$before"
started=$(now_ms)
kill -KILL "${processes[before]}"
wait "${processes[before]}" 2>/dev/null || true
unset 'processes[before]'
wait_for 12 find_leader "$before"
request "$leader" kv/beacon --fail -X PUT --data-binary 'recovery confirmed' >/dev/null
printf 'raft-%s committed a new write after %s ms.\n' "$leader" "$(( $(now_ms) - started ))"
[[ $(request "$leader" kv/flight-plan --fail) == 'route: polar' ]] || die 'The acknowledged flight plan was lost'

printf '\nRecording 24 updates while the old leader is offline...\n'
for i in {1..24}; do
    request "$leader" "kv/telemetry-$i" --fail -X PUT --data-binary "sample-$i" >/dev/null
done
compacted=$(request "$leader" status --fail | jq -er '.snapshotIndex | select(. >= 24)')
printf 'The live leader compacted through index %s. Restarting raft-%s with its original WAL...\n' "$compacted" "$before"
start_node "$before"

caught_up() {
    local value
    value=$(request "$before" local/telemetry-24 --fail 2>/dev/null) || return 1
    [[ $value == sample-24 ]]
}
wait_for 15 caught_up
jq -es 'any(.[]; .msg == "installed snapshot")' "$run_dir/raft-$before.log" >/dev/null
for i in 0 1 2; do
    wait_for 10 ready "$i"
    [[ $(request "$i" local/flight-plan --fail) == 'route: polar' ]] || die "Flight plan missing on raft-$i"
    [[ $(request "$i" local/beacon --fail) == 'recovery confirmed' ]] || die "Recovery write missing on raft-$i"
    for sample in {1..24}; do
        [[ $(request "$i" "local/telemetry-$sample" --fail) == "sample-$sample" ]] ||
            die "Telemetry sample $sample missing on raft-$i"
    done
done
show_status
printf '\nAll 26 records agree across three replicas. The restarted node installed a snapshot.\n'
