# Raft Study

Run a three-replica key-value store, cut links between its members, and use Grafana and a live terminal view to explain what survived. The lab pairs a Go Raft implementation with rootless Podman, Kind, OpenTofu, Helm, Prometheus, and Chaos Mesh on NixOS and NixOS-WSL.

```bash
nix develop path:.
just drill         # Three local processes, one crash, one snapshot recovery
just up            # Three Kind nodes, Raft, monitoring and Chaos Mesh
just watch         # Live terms, roles, readiness and replication progress
```

[Start the guided lab](docs/LAB_EXERCISES.md) for NixOS setup, a Grafana dashboard, and three measured experiments. [Original lab guide](devops_iac_cloud_native_raft_lab_agent_guide.md)

| Command | What it runs |
| --- | --- |
| `just test` | Go race tests for elections, WAL recovery, split-brain prevention, and snapshot catch-up |
| `just prepare` | Create the Kind cluster and load a local OCI image ahead of a manual OpenTofu plan |
| `just load 80` | Record 80 acknowledged writes and trigger log compaction |
| `just grafana` | Forward the Raft Flight Recorder dashboard to localhost |
| `just chaos leader-kill` | Kill the elected leader and check volume reuse and every acknowledged value |
| `just chaos partition` | Separate the leader from its peers, write on the majority, and heal the link |
| `just chaos latency` | Inject 80 ms ± 20 ms of delay and track RPC percentiles |
| `just smoke` | Run the CI leader-deletion and durability check |
| `just destroy` | Remove the lab cluster and its persistent data |
