#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/common.sh
[[ -s .lab/kubeconfig ]] || die 'No lab kubeconfig. Run just up first.'
export KUBECONFIG="$PWD/.lab/kubeconfig"
base_port=${RAFT_FORWARD_BASE:-$((18000 + RANDOM % 10000))}
pods=(raft-0 raft-1 raft-2)
run_dir=$(mktemp -d .lab/kube.XXXXXX)
run_id=${run_dir##*.}
run_id=${run_id,,}
declare -A forwards=()
leader=""
leader_term=0
experiment=""

k() {
    kubectl --context kind-raft-study "$@"
}

cleanup() {
    local pid
    if [[ -n $experiment ]]; then
        k -n chaos-testing delete "$experiment" --ignore-not-found --timeout=45s >/dev/null ||
            printf 'Failed to remove %s. Inspect it in namespace chaos-testing.\n' "$experiment" >&2
    fi
    for pid in "${forwards[@]}"; do
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

ensure_forwards() {
    local pod pid
    for pod in "${pods[@]}"; do
        pid=${forwards[$pod]:-}
        if [[ -n $pid ]] && kill -0 "$pid" 2>/dev/null; then
            continue
        fi
        kubectl --context kind-raft-study -n raft-system port-forward "pod/$pod" "$((base_port+${pod##*-})):8080" \
            --address 127.0.0.1 --pod-running-timeout=5s >> "$run_dir/$pod.log" 2>&1 &
        forwards[$pod]=$!
    done
}

request() {
    local pod=$1 route=$2
    shift 2
    http "http://127.0.0.1:$((base_port+${pod##*-}))/$route" "$@"
}

find_leader() {
    local excluded=${1:-} pod status term
    ensure_forwards
    leader=""
    leader_term=0
    for pod in "${pods[@]}"; do
        [[ $pod == "$excluded" ]] && continue
        if status=$(request "$pod" status --fail 2>/dev/null) &&
            term=$(jq -er --arg pod "$pod" 'select(.id == $pod and .ready and .role == "Leader") | .term' <<<"$status"); then
            [[ -z $leader ]] || return 1
            leader=$pod
            leader_term=$term
        fi
    done
    [[ -n $leader ]]
}

all_ready() {
    ensure_forwards
    local pod status
    for pod in "${pods[@]}"; do
        status=$(request "$pod" status --fail 2>/dev/null) || return 1
        jq -e --arg pod "$pod" '.id == $pod and .ready' <<<"$status" >/dev/null || return 1
    done
}

show_status() {
    local pod status
    ensure_forwards
    printf 'POD\tROLE\tTERM\tREADY\tCOMMIT\tAPPLIED\tSNAPSHOT\n'
    for pod in "${pods[@]}"; do
        if status=$(request "$pod" status --fail 2>/dev/null); then
            jq -r '[.id,.role,.term,.ready,.commitIndex,.lastApplied,.snapshotIndex] | @tsv' <<<"$status"
        else
            printf '%s\tunreachable\n' "$pod"
        fi
    done
}

put() {
    local key=$1 body=$2
    request "$leader" "kv/$key" --fail -X PUT --data-binary "$body" "${@:3}"
}

check_all() {
    local key=$1 want=$2 pod value
    ensure_forwards
    for pod in "${pods[@]}"; do
        value=$(request "$pod" "local/$key" --fail 2>/dev/null) || return 1
        [[ $value == "$want" ]] || return 1
    done
}

verify_start() {
    local pod metrics redirect key="redirect-$run_id"
    wait_for 90 all_ready
    wait_for 20 find_leader
    for pod in "${pods[@]}"; do
        metrics=$(request "$pod" metrics --fail)
        grep -q '^raft_current_term ' <<<"$metrics" || die "Missing /metrics on $pod"
        if [[ $pod != "$leader" ]]; then
            redirect=$(request "$pod" "kv/$key" -X PUT --data-binary redirect -o /dev/null -w '%{http_code} %{redirect_url}')
            [[ $redirect == "307 http://$leader.raft-headless.raft-system.svc.cluster.local:8080/kv/$key" ]] ||
                die "Wrong follower redirect from $pod ($redirect)"
        fi
    done
}

verify_client_service() {
    k -n raft-system get endpointslices -l kubernetes.io/service-name=raft-client -o json |
        jq -e '[.items[].endpoints[] | select(.conditions.ready == true)] | length == 3' >/dev/null || return 1
    k get --raw /api/v1/namespaces/raft-system/services/http:raft-client:http/proxy/readyz |
        grep -qx ok
}

kill_drill() {
    local injector=$1 old old_uid pvc_uid new_uid token started elapsed index
    verify_start
    wait_for 20 verify_client_service
    token="ledger-$run_id"
    for index in {1..12}; do
        put "$token-$index" "packet-$index" >/dev/null
        wait_for 12 check_all "$token-$index" "packet-$index"
    done
    old=$leader
    old_uid=$(k -n raft-system get pod "$old" -o jsonpath='{.metadata.uid}')
    pvc_uid=$(k -n raft-system get pvc "data-$old" -o jsonpath='{.metadata.uid}')
    printf 'Twelve acknowledged entries; removing leader %s in term %s.\n' "$old" "$leader_term"
    started=$(now_ms)
    if [[ $injector == mesh ]]; then
        experiment="podchaos/leader-kill-$run_id"
        POD="$old" NAME="${experiment#*/}" yq '
          .metadata.name = strenv(NAME) |
          .spec.selector = {"pods": {"raft-system": [strenv(POD)]}}
        ' chaos/pod-kill.yaml | k create -f -
    else
        k -n raft-system delete pod "$old" --wait=false
    fi
    commit_after_kill() {
        find_leader "$old" && put "$token-after" 'new term' >/dev/null 2>&1
    }
    wait_for 45 commit_after_kill
    elapsed=$(( $(now_ms) - started ))
    printf '%s committed after %s ms (includes injection and client polling).\n' "$leader" "$elapsed"
    [[ $(request "$leader" "kv/$token-1" --fail) == packet-1 ]] || die 'Committed entry unavailable after failover'

    replacement_ready() {
        new_uid=$(k -n raft-system get pod "$old" -o jsonpath='{.metadata.uid}' 2>/dev/null) || return 1
        [[ -n $new_uid && $new_uid != "$old_uid" ]] && all_ready
    }
    wait_for 120 replacement_ready
    [[ $(k -n raft-system get pvc "data-$old" -o jsonpath='{.metadata.uid}') == "$pvc_uid" ]] ||
        die "Persistent volume claim changed for $old"
    for index in {1..12}; do
        wait_for 12 check_all "$token-$index" "packet-$index"
    done
    wait_for 12 check_all "$token-after" 'new term'
    printf '13 of 13 acknowledged writes agree across all replicas. %s returned with the same PVC.\n' "$old"
    show_status
}

network_partition() {
    local isolated others token code index before_snapshot caught_snapshot pod
    verify_start
    isolated=$leader
    token="partition-$run_id"
    put "$token-before" 'outside the storm' >/dev/null
    wait_for 12 check_all "$token-before" 'outside the storm'
    before_snapshot=$(request "$isolated" status --fail | jq -er .lastLogIndex)
    others=$(printf '%s\n' "${pods[@]}" | jq -Rc --arg pod "$isolated" 'select(. != $pod)' | jq -sc .)
    experiment="networkchaos/network-partition-$run_id"
    POD="$isolated" OTHERS="$others" NAME="${experiment#*/}" yq '
      .metadata.name = strenv(NAME) |
      .spec.selector.pods.raft-system = [strenv(POD)] |
      .spec.target.selector.pods.raft-system = env(OTHERS)
    ' chaos/network-partition.yaml | k create -f -
    k -n chaos-testing wait --for=condition=AllInjected "$experiment" --timeout=35s
    wait_for 20 find_leader "$isolated"
    code=$(request "$isolated" "kv/$token-phantom" -X PUT --data-binary 'minority write' -o /dev/null -w '%{http_code}')
    [[ $code == 503 ]] || die "Expected 503 from the isolated leader, got $code"
    code=$(request "$isolated" readyz -o /dev/null -w '%{http_code}')
    [[ $code == 503 ]] || die "Isolated node still reports Ready ($code)"
    request "$isolated" healthz --fail >/dev/null
    printf 'Minority %s rejected the write and lost readiness. Majority leader %s is taking traffic.\n' "$isolated" "$leader"
    for index in {1..80}; do
        put "$token-$index" "storm-$index" >/dev/null
    done
    caught_snapshot=$(request "$leader" status --fail | jq -er --argjson before "$before_snapshot" '.snapshotIndex | select(. > $before)')
    printf 'The majority compacted through %s. Healing the link.\n' "$caught_snapshot"
    k -n chaos-testing delete "$experiment" --timeout=45s
    experiment=""
    wait_for 90 all_ready
    wait_for 20 check_all "$token-before" 'outside the storm'
    for index in {1..80}; do
        wait_for 12 check_all "$token-$index" "storm-$index"
    done
    for pod in "${pods[@]}"; do
        code=$(request "$pod" "local/$token-phantom" -o /dev/null -w '%{http_code}')
        [[ $code == 404 ]] || die "Minority write appeared on $pod ($code)"
    done
    request "$isolated" status --fail | jq -e --argjson wanted "$caught_snapshot" '.snapshotIndex >= $wanted' >/dev/null
    printf 'Recovered all 81 acknowledged writes. The minority-only key is absent from every replica.\n'
    show_status
}

network_latency() {
    local baseline term index start
    verify_start
    baseline=$leader
    term=$leader_term
    experiment="networkchaos/network-latency-$run_id"
    printf 'Baseline PUT time (seconds): '
    put "baseline-$run_id" 'clear skies' -o /dev/null -w '%{time_total}\n'
    NAME="${experiment#*/}" yq '.metadata.name = strenv(NAME)' chaos/network-latency.yaml | k create -f -
    k -n chaos-testing wait --for=condition=AllInjected "$experiment" --timeout=35s
    printf 'One PUT per second during 80 ms ± 20 ms peer latency:\n'
    start=$(now_ms)
    for index in {1..15}; do
        wait_for 3 find_leader
        [[ $leader == "$baseline" && $leader_term == "$term" ]] || die "Election during latency injection"
        put "latency-$run_id-$index" "sample-$index" -o /dev/null -w '%{time_total}\n'
        sleep 0.75
    done
    printf 'The leader stayed in term %s for %s ms of sampling. Compare the RPC percentiles in Grafana.\n' "$term" "$(( $(now_ms) - start ))"
}

case "${1:-}" in
    status) ensure_forwards; sleep 0.5; show_status ;;
    watch)
        ensure_forwards
        while true; do
            [[ ! -t 1 ]] || printf '\033[H\033[J'
            printf '%s\n\n' "$(date -u '+%H:%M:%S UTC')"
            show_status
            sleep 1
        done
        ;;
    load)
        count=${2:-80}
        [[ $count =~ ^[1-9][0-9]{0,3}$ ]] || die 'Write count must be between 1 and 9999.'
        wait_for 30 find_leader
        started=$(now_ms)
        for ((i=1; i<=count; i++)); do
            put "load-$run_id-$i" "telemetry-$i" >/dev/null
            sleep 0.05
        done
        printf '%s acknowledged writes in %s ms.\n' "$count" "$(( $(now_ms) - started ))"
        ;;
    smoke) kill_drill kubectl ;;
    leader-kill|pod-kill) kill_drill mesh ;;
    partition|network-partition) network_partition ;;
    latency|network-latency) network_latency ;;
    *) die "Usage: $0 {status|watch|load [count]|smoke|leader-kill|partition|latency}" ;;
esac
