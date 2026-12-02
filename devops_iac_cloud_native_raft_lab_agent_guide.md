# AGENTS_EXTRA.md — Cloud-Native Raft Lab (DevOps, IaC & SRE Edition)

## 1. Project Objective

Build a **production-inspired, cloud-native distributed systems mini-lab** centered around a robust **Raft Consensus Key-Value Store** (similar in architecture to `etcd`).

This repository is designed as a **hands-on learning laboratory** to teach real-world **DevOps, Infrastructure as Code (IaC), Kubernetes, Observability, CI/CD, and Chaos Engineering** practices while running entirely locally on **NixOS** and **NixOS-WSL**.

## 2. Target Environment: NixOS & NixOS-WSL

Every component must be reproducible and compatible with both **NixOS** and **NixOS-WSL**:

* **Single-Command DevShell:** Provide a comprehensive `flake.nix` that supplies all CLIs without polluting the host:

  * **Build & Code:** `go`, `gopls`, `golangci-lint`, `protobuf`, `protoc-gen-go`, `protoc-gen-go-grpc`

  * **Containers & K8s:** `kind`, `kubectl`, `kubernetes-helm`, `kustomize`, `k9s`

  * **IaC & Automation:** `opentofu` (or `terraform`), `just` (or `gnumake`), `jq`, `yq-go`, `curl`, `grpcurl`

* **Container Runtime Compatibility:** Assume Docker daemon is running on the host (via `virtualisation.docker.enable = true` on NixOS, or Docker Engine / Docker Desktop integration on NixOS-WSL). Point `DOCKER_HOST` cleanly if `/var/run/docker.sock` exists.

* **WSL2 / NixOS Considerations:** Document required `sysctl` inotify limits (`fs.inotify.max_user_watches`, `fs.inotify.max_user_instances`) for running multi-node `kind` clusters.

* **No FHS Hardcoding:** All scripts must use `#!/usr/bin/env bash` and `set -euo pipefail`.

## 3. Architecture & Engineering Scope

### Layer 1: Robust Raft Key-Value Engine (Go)

Upgrade the baseline Raft implementation to production-grade patterns:

* **Storage Engine:** Replace JSON file dumps with an embedded transactional **Write-Ahead Log (WAL)** using **`bbolt`** (BoltDB) for `currentTerm`, `votedFor`, and log entries.

* **Log Compaction / Snapshotting (§7):** Implement `InstallSnapshot` RPC and periodic snapshotting once the log exceeds a configurable threshold.

* **Client Redirection:** Followers receiving write requests return `HTTP 307 Temporary Redirect` pointing to the current Leader's address.

* **Graceful Shutdown & Health Probes:**

  * `/healthz` (Liveness probe)

  * `/readyz` (Readiness probe — returns `200 OK` only when the node has an active leader/quorum)

* **Observability Instrumentation:**

  * **Metrics (Prometheus):** Expose `/metrics` with `raft_current_term`, `raft_node_role`, `raft_commit_index`, `raft_applied_index`, `raft_rpc_duration_seconds` (histogram), and `raft_elections_total` (counter).

  * **Structured JSON Logging:** `log/slog` JSON handler with correlation fields (`node_id`, `term`, `rpc_type`).

### Layer 2: Containerization & Supply Chain Security

* **Multi-Stage `Dockerfile`:**

  * Builder stage: `golang:1.22-alpine` with `CGO_ENABLED=0` static compilation and stripped symbols (`-ldflags="-w -s"`).

  * Runtime stage: `gcr.io/distroless/static:nonroot` running as UID `65532:65532`.

* **Optional Nix Container Build:** Include a `packages.dockerImage` output in `flake.nix` using `pkgs.dockerTools.buildLayeredImage` to demonstrate reproducible Nix-built containers alongside the standard `Dockerfile`.

### Layer 3: Infrastructure as Code (IaC) & Kubernetes

* **Local Multi-Node Cluster (IaC):** Provision a 3-node Kubernetes cluster using **Kind** configured declaratively via `infra/kind-config.yaml` (1 control-plane + 2 worker nodes).

* **OpenTofu / Terraform Layer (`infra/tofu/`):**

  * Use the Kubernetes and Helm providers to declaratively provision namespaces (`raft-system`, `monitoring`, `chaos-testing`), deploy the Helm chart, and configure observability stacks.

* **Helm Chart (`charts/raft-cluster/`):**

  * `StatefulSet` with `podManagementPolicy: Parallel` (or `OrderedReady`), `PodDisruptionBudget` (`minAvailable: 2`), anti-affinity rules, resource requests/limits, and `volumeClaimTemplates` (PVCs).

  * Headless `Service` for stable peer DNS (`raft-0.raft-headless.raft-system.svc.cluster.local`).

  * Client `Service` (ClusterIP / NodePort) for external KV reads/writes.

  * `ServiceMonitor` CRD for automatic Prometheus scraping.

### Layer 4: Observability Stack

* Deploy **`kube-prometheus-stack`** (Prometheus + Grafana) via Helm/OpenTofu.

* Provide a pre-built **Grafana Dashboard JSON** (`infra/grafana/raft-dashboard.json`) visualizing:

  * Active Leader timeline & election frequency

  * Commit index vs. Applied index lag per pod

  * gRPC latency percentiles (p50, p95, p99)

  * Pod CPU/Memory and PVC disk usage

### Layer 5: Chaos Engineering & Resilience Testing

* Deploy **Chaos Mesh** (or provide reproducible chaos manifests in `chaos/`) with 3 documented experiments:

  1. `pod-kill.yaml`: Randomly kills the Leader pod to measure failover latency.

  2. `network-partition.yaml`: Isolates 1 pod from the other 2 to verify split-brain prevention (minority cannot commit; majority continues serving writes).

  3. `network-latency.yaml`: Injects `80ms ± 20ms` jitter to observe RPC latency spikes in Grafana without triggering false elections.

### Layer 6: CI/CD Pipeline (GitHub Actions)

Create `.github/workflows/ci.yaml` implementing:

1. `golangci-lint` + `go test -race ./...`

2. Container image build

3. Ephemeral `kind` cluster spin-up in CI

4. Helm chart deployment & `kubectl rollout status`

5. Automated smoke test (propose KV pairs, kill leader, verify data durability)

## 4. Repository Structure

```
raft-cloud-lab/
├── flake.nix
├── justfile                    # Unified task runner (build, up, deploy, chaos, destroy)
├── Dockerfile
├── proto/
│   └── raft.proto
├── internal/
│   ├── raft/                   # Consensus engine, bbolt WAL, snapshotting
│   └── metrics/                # Prometheus collectors
├── cmd/server/main.go
├── charts/raft-cluster/        # Parameterized Helm chart (StatefulSet, PDB, ServiceMonitor)
├── infra/
│   ├── kind-config.yaml        # Multi-node Kind cluster definition
│   ├── tofu/                   # OpenTofu IaC for namespaces, Helm releases, monitoring
│   └── grafana/                # Pre-provisioned Grafana dashboard JSON
├── chaos/                      # Chaos Mesh experiments (pod-kill, partition, latency)
├── .github/workflows/ci.yaml   # Full CI/CD pipeline
└── docs/
    └── LAB_EXERCISES.md        # Step-by-step guided DevOps/SRE learning exercises

```

## 5. Learning & Documentation Requirements (`docs/LAB_EXERCISES.md`)

The agent must generate a guided `docs/LAB_EXERCISES.md` walking the user through:

1. **Exercise 1 (IaC):** Provisioning the cluster and observability stack from scratch with `tofu apply`.

2. **Exercise 2 (Operations):** Using `k9s` and `kubectl` to inspect StatefulSet DNS, PVCs, and rolling updates.

3. **Exercise 3 (Observability):** Opening Grafana via `kubectl port-forward` and interpreting Raft metrics under load.

4. **Exercise 4 (Chaos/SRE):** Running the network partition and leader-kill experiments, observing recovery time, and verifying zero data loss.

## 6. Acceptance Criteria (Agent Verification Checklist)

Before completing the lab, the agent must verify:

1. `nix develop` enters the shell cleanly on NixOS / NixOS-WSL with all tools available.

2. `go test -race ./...` passes all consensus, WAL persistence, and snapshotting tests.

3. `just up` (or `make up`) provisions Kind, builds and loads the image, and deploys the Helm chart via OpenTofu.

4. All 3 Raft pods reach `Ready`, elect a leader, accept KV writes, and expose metrics on `/metrics`.

5. Running the leader-kill chaos test results in automatic failover and full PVC state recovery.