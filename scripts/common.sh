#!/usr/bin/env bash
set -euo pipefail

http() {
    curl --noproxy '*' --silent --show-error --connect-timeout 0.35 --max-time 3 "$@"
}

wait_for() {
    local timeout=$1
    shift
    local deadline=$((SECONDS + timeout))
    until "$@"; do
        if (( SECONDS >= deadline )); then
            printf 'Timed out waiting for %s\n' "$*" >&2
            return 1
        fi
        sleep 0.2
    done
}

now_ms() {
    date +%s%3N
}

die() {
    printf '%s\n' "$*" >&2
    exit 1
}
