#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
export KIND_EXPERIMENTAL_PROVIDER=podman
cluster=raft-study
kubeconfig="$PWD/.lab/kubeconfig"
mkdir -p .lab
policy_args=()
if [[ ! -e /etc/containers/policy.json && ! -e "$HOME/.config/containers/policy.json" ]]; then
    policy_args=(--signature-policy "$PWD/infra/podman-policy.json")
fi

cluster_up() {
    podman info >/dev/null
    local clusters
    clusters=$(kind get clusters)
    if ! grep -Fxq "$cluster" <<<"$clusters"; then
        if (( ${#policy_args[@]} )); then
            local image
            while IFS= read -r image; do
                podman pull --policy missing "${policy_args[@]}" "$image"
            done < <(yq -r '.nodes[].image' infra/kind-config.yaml | sort -u)
        fi
        local -a create=(kind create cluster --config infra/kind-config.yaml --kubeconfig "$kubeconfig" --wait 180s)
        if [[ $(podman info --format '{{.Host.Security.Rootless}}') == true ]] && command -v systemd-run >/dev/null; then
            systemd-run --scope --user -p Delegate=yes "${create[@]}"
        else
            "${create[@]}"
        fi
    fi
    (umask 077; kind get kubeconfig --name "$cluster" > "$kubeconfig.tmp")
    mv -f "$kubeconfig.tmp" "$kubeconfig"
}

build_and_load() {
    local id tag image archive="$PWD/.lab/raft-image.tar"
    id=$(podman build --quiet "${policy_args[@]}" --file Dockerfile --tag localhost/raft-study:build .)
    id=${id#sha256:}
    tag="local-${id:0:16}"
    image="localhost/raft-study:$tag"
    podman tag "$id" "$image"
    podman push "${policy_args[@]}" "$image" "docker-archive:$archive:$image"
    kind load image-archive --name "$cluster" "$archive"
    rm -f "$archive"
    printf '%s\n' "$tag" > .lab/image-tag
}

apply() {
    tofu -chdir=infra/tofu init -input=false
    tofu -chdir=infra/tofu apply -input=false -auto-approve -var="image_tag=$(<.lab/image-tag)"
    kubectl --kubeconfig "$kubeconfig" -n raft-system rollout status statefulset/raft --timeout=180s
}

case "${1:-}" in
    cluster) cluster_up ;;
    prepare) cluster_up; build_and_load ;;
    up) cluster_up; build_and_load; apply ;;
    deploy) build_and_load; apply ;;
    destroy)
        clusters=$(kind get clusters)
        if grep -Fxq "$cluster" <<<"$clusters"; then
            if [[ -f infra/tofu/terraform.tfstate ]]; then
                tofu -chdir=infra/tofu destroy -input=false -auto-approve
            fi
            kind delete cluster --name "$cluster" --kubeconfig "$kubeconfig"
        elif [[ -f infra/tofu/terraform.tfstate ]] &&
             jq -e '(.resources // []) | length > 0' infra/tofu/terraform.tfstate >/dev/null; then
            printf 'The Kind cluster is missing while OpenTofu still records lab resources. See docs/LAB_EXERCISES.md.\n' >&2
            exit 1
        fi
        ;;
    *) printf 'usage: %s {cluster|prepare|up|deploy|destroy}\n' "$0" >&2; exit 2 ;;
esac
