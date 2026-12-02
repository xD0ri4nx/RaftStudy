# Raft Study lab

You are on call for a three-replica flight recorder. Your job is to keep acknowledged records intact through a crash and a network split. Before each fault, predict which replica will be able to acknowledge writes and what the graphs will show. Keep the final terms, recovery times and verified record counts as your incident notes.

## Get set up on NixOS or NixOS-WSL

From a clean checkout, run `nix develop`. Use `nix develop path:.` while working with new, untracked flake files. The flake pins Go, gopls, golangci-lint, Protobuf and both Go generators, Podman, Kind, kubectl, Helm, Kustomize, K9s, OpenTofu, Just, jq, yq, curl and grpcurl.

Podman runs natively and rootlessly inside NixOS. For a standard system setup, enable the Podman module in your NixOS configuration. It supplies the host container policy and related configuration. The shell still uses its pinned Podman CLI.

```nix
{
  virtualisation.podman.enable = true;

  boot.kernel.sysctl = {
    "fs.inotify.max_user_watches" = 524288;
    "fs.inotify.max_user_instances" = 1024;
  };
}
```

The account needs subordinate UID and GID ranges and the host's privileged `newuidmap` and `newgidmap` wrappers. NixOS normally allocates ranges for regular users. Check both files and verify that Podman reports cgroup v2 with the systemd manager.

```bash
id -un
awk -F: -v user="$(id -un)" '$1 == user' /etc/subuid /etc/subgid
podman info --format '{{.Host.CgroupsVersion}} {{.Host.CgroupManager}}'
```

The lab starts Kind in a delegated systemd user scope. The Nix-only path can pre-pull the pinned node image and build the app with the repository's narrow, explicit image policy if the system has no policy. Rootless Kind needs the host networking modules that its Kubernetes nodes use. The latency experiment also needs `sch_netem` in the running Linux kernel, either built in or available as a module. On NixOS-WSL this depends on the running WSL kernel. Give the lab roughly 4 CPUs and 8 GiB of RAM, and keep the checkout and Podman storage on the Linux filesystem. [Rootless Kind host requirements](https://kind.sigs.k8s.io/docs/user/rootless/) · [Chaos Mesh network fault requirements](https://chaos-mesh.org/docs/simulate-network-chaos-on-kubernetes/)

### Warm-up · Pull the power

```bash
just drill
```

The drill starts three loopback processes and writes through a follower by following its HTTP 307. It kills the elected process with SIGKILL, measures the first write to the replacement, advances the log on the two survivors and restarts the killed process on its original WAL. It checks all three copies of the flight plan and requires an actual `InstallSnapshot` event on the restarted member. Inspect the JSON logs and WAL files in the printed `.lab/drill.*` directory. Run it twice and see whether the same ordinal wins both elections.

## Exercise 1 · Provision the flight recorder

Run the infrastructure in two stages on your first pass. The first command builds the image with Podman and imports it into all three Kind nodes. The rest shows the exact OpenTofu plan you are applying.

```bash
just prepare
tofu -chdir=infra/tofu init
tofu -chdir=infra/tofu plan -var="image_tag=$(cat .lab/image-tag)" -out=lab.tfplan
tofu -chdir=infra/tofu apply lab.tfplan

export KUBECONFIG="$PWD/.lab/kubeconfig"
kubectl -n raft-system rollout status statefulset/raft --timeout=180s
kubectl get nodes
just status
```

Find the dependency that installs Prometheus Operator CRDs before Helm creates the Raft ServiceMonitor. Which Kubernetes resource lets peers resolve each other when all three readiness probes are failing? Check the headless Service before answering.

On subsequent runs use `just up`. It provisions the same cluster and applies the same OpenTofu configuration. `just deploy` rebuilds and loads the image before upgrading the Helm release on an existing cluster. The image ID is reflected in the local tag, so a changed build produces a new StatefulSet pod template.

## Exercise 2 · Track identities through a rolling update

```bash
export KUBECONFIG="$PWD/.lab/kubeconfig"
k9s -n raft-system
```

In K9s, open `:sts`, `:pods` and `:pvc`. Try viewing a Raft pod's logs. From a second terminal, check pod placement, inspect the headless Service endpoints and record pod and claim UIDs.

```bash
export KUBECONFIG="$PWD/.lab/kubeconfig"
kubectl -n raft-system get pods -o wide
kubectl -n raft-system get endpointslice -l kubernetes.io/service-name=raft-headless
kubectl -n raft-system get pvc -o custom-columns=NAME:.metadata.name,UID:.metadata.uid,PV:.spec.volumeName
kubectl -n raft-system logs raft-0 | jq -c '{node_id, term, rpc_type, msg}'
```

Run `just watch` in one terminal. In another, roll the StatefulSet.

```bash
export KUBECONFIG="$PWD/.lab/kubeconfig"
kubectl -n raft-system rollout restart statefulset/raft
kubectl -n raft-system rollout status statefulset/raft --timeout=180s
kubectl -n raft-system get pvc -o custom-columns=NAME:.metadata.name,UID:.metadata.uid,PV:.spec.volumeName
```

Which identities stayed the same? A member named `raft-0` keeps its DNS name and its `data-raft-0` claim, while the recreated Kubernetes pod has a new UID. A local PV is pinned to one Kind node. Restarting a pod can reuse that PV. Deleting its Kind node destroys access to the data on that node.

### Try the API

After `just status`, forward a specific member in one terminal. Use a leader ordinal when you want to send key-value traffic from localhost.

```bash
kubectl -n raft-system port-forward pod/raft-0 8080:8080
```

```bash
curl -sS localhost:8080/status | jq
curl -i -X PUT --data-binary 'route: polar' localhost:8080/kv/flight-plan
curl -i localhost:8080/kv/flight-plan
curl -sS localhost:8080/metrics | head -25
```

A successful PUT returns the durable, applied index. GET on `/kv/` commits a no-op barrier to give a linearizable read. GET on `/local/` exposes that pod's applied state for diagnostics, even if it is behind. A 503 means the contacted member cannot serve the request, while a 504 on a pending write leaves the outcome unknown. PUT accepts UTF-8 keys up to 128 bytes and values up to 16 KiB.

A follower advertises the leader's stable pod DNS name in its 307. Clients using `raft-client.raft-system.svc.cluster.local:8080` inside Kind can follow it with a redirect-aware HTTP client. From a host port-forward, inspect the `Location` and forward the leader pod separately.

## Exercise 3 · Watch the logs compact

Open Grafana at `http://localhost:3000` after running the forward. Read the admin password from the Kubernetes Secret and sign in as `admin`.

```bash
export KUBECONFIG="$PWD/.lab/kubeconfig"
kubectl -n monitoring get secret monitoring-grafana -o jsonpath='{.data.admin-password}' | base64 -d
printf '\n'
just grafana
```

Open **Raft Flight Recorder**. Use **Last 5 minutes** and five-second refresh. In another terminal run `just load 150`. Compare the continuously increasing commit and applied indices with the stepwise snapshot index. Watch one lane per member in **Who can lead?** and compare it with the role and readiness shown by `just watch`. The kubelet reports CPU, working-set memory, and local-volume filesystem metrics. The local-path provisioner does not enforce a separate filesystem quota for each claim, so usage panels can show shared disk utilization.

Predict whether an isolated follower has high *apply lag* or simply a lower *absolute commit index*. The local state machine applies committed entries synchronously, so a lagging follower can show zero apply lag while missing the majority's most recent records.

For a second run, deploy with `TF_VAR_snapshot_threshold=16 just deploy` and repeat the same load. Compare the staircase and number of compaction events in the logs. Run `just deploy` to return to the default threshold of 64.

## Exercise 4 · Run the incident drills

Keep Grafana and `just watch` open, and run one experiment at a time. Each experiment targets the lab context, prints its checks, and removes its fault on exit. The manifests are in [chaos/](../chaos/).

| Drill | Predict first | Evidence to record |
| --- | --- | --- |
| `just chaos leader-kill` | Who can take over, and when will the first write return? | New leader and term, first acknowledged write latency, 13 verified keys, replacement pod UID and original PVC UID |
| `just chaos partition` | Can the old leader still call itself leader while refusing writes? | Minority 503 and healthy liveness, majority writes, 81 recovered keys, missing minority-only key, installed snapshot index |
| `just chaos latency` | Will 80 ms ± 20 ms trigger a new election? | Baseline and injected PUT times, stable leader term, AppendEntries p50/p95/p99 |

The leader-kill script resolves the current leader before applying the PodChaos. The bare manifest selects a random Raft member. The partition script targets the leader and places exactly two peers on the other side. During the split the minority loses readiness, and the majority installs a new leader. After the link heals, compare the isolated member's snapshot index with its pre-partition index.

The latency drill delays peer packets and samples 15 writes. A successful AppendEntries RPC needs packets in both directions, so round-trip time can rise by more than the configured one-way delay. Search for corresponding changes in the latency histogram. A five-second Prometheus scrape can miss a sub-second leadership gap, so use the script's client timing and the JSON logs for finer detail.

`just smoke` uses direct Kubernetes pod deletion, verifies a new Ready pod with the original PVC and checks the written ledger on every replica. It can run when Chaos Mesh is disabled. Compare this with the one-shot Chaos Mesh fault and explain what each recovery time includes.

## Clean up or investigate

`just destroy` removes the lab's OpenTofu resources, Kind nodes and their local persistent data. To retain a trace, save the dashboard time range, reported timings, or logs first.

- **Podman image policy missing.** Use the NixOS Podman host module for the normal policy at `/etc/containers/policy.json`. The lab's explicit fallback only covers its three image repositories.
- **Kind boot times out.** Check `podman info`, the user systemd bus and kernel modules listed in the [rootless Kind documentation](https://kind.sigs.k8s.io/docs/user/rootless/). Kind's node images require cgroup v2.
- **Kind starts but pods stay Pending.** Run `kubectl -n raft-system describe pod raft-0` and inspect the PVC events. Hard anti-affinity needs all three Kind nodes, and the Raft pod intentionally tolerates the control-plane taint.
- **Latency will not inject.** Check `kubectl -n chaos-testing get networkchaos -o yaml`, the chaos-daemon logs, and support for `sch_netem` in the running kernel. Use `just smoke` to validate failover independently of fault injection.
- **The cluster was already deleted outside OpenTofu.** Move `infra/tofu/terraform.tfstate` and its backup to a private backup location before provisioning a fresh lab. The old state refers to the previous cluster's resource IDs.
