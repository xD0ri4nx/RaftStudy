# How Raft works in Raft Study

Three Go replicas maintain one key-value store by agreeing on an ordered log. Two replicas form a majority, so the lab can keep serving after one replica fails. Peers communicate over gRPC using `RequestVote`, `AppendEntries`, and `InstallSnapshot`. [RPC definitions](../proto/raft.proto)

Membership is fixed at startup through `-peers`. Online membership changes via joint consensus are outside the lab’s scope. [Server configuration](../cmd/server/main.go) · [Raft paper, §§5–8](https://raft.github.io/raft.pdf)

---

## Electing a leader

- Each node starts as a follower. The leader schedules `AppendEntries` heartbeats every 100 ms. When a follower’s randomized election timeout expires, it increments its term, votes for itself, and asks peers for votes. [Node timers](../internal/raft/node.go) · [Election code](../internal/raft/election.go)
- **Election Safety.** A node persists one vote per term before granting it. A candidate needs a majority to lead, and any two majorities share a voter. Nodes step down when they learn of a higher term. [Election code](../internal/raft/election.go) · [Term handling](../internal/raft/node.go)

---

## Replicating the log

- **Leader Append-Only.** The leader appends a term-tagged entry for each write and persists it locally before sending it to followers. [Proposal code](../internal/raft/node.go)
- **Log Matching.** `AppendEntries` checks the previous entry’s index and term. On a mismatch, the leader retries from an index supplied by the follower. Once the prefix matches, the follower replaces any conflicting uncommitted suffix and preserves committed entries. The leader tracks each follower’s next and highest matched indexes. [Replication code](../internal/raft/replication.go)

---

## Committing and applying entries

- **Leader Completeness.** Voters compare the candidate’s last log term first, then its last index. The leader advances the commit index by counting replicas for a current-term entry. It appends a no-op on election so that committing that entry also commits any inherited prefix. Together, these rules preserve committed entries across leadership changes. [Election code](../internal/raft/election.go) · [Commit code](../internal/raft/replication.go)
- **State Machine Safety.** Followers advance their commit index only through the prefix verified by `AppendEntries`. Each node applies committed commands in index order to its local map. A write succeeds only after the leader applies it. [Follower commit code](../internal/raft/replication.go) · [State machine](../internal/raft/node.go)

---

## Recovering after a crash or a long outage

- **Durable state.** A bbolt transaction persists the term, vote, commit index, and affected log entries. On restart, the node loads its snapshot and replays the remaining committed entries. [Storage code](../internal/raft/storage.go) · [Startup recovery](../internal/raft/node.go)
- **Log compaction.** After a configurable number of applied entries, the node saves its key-value state and the last included index and term, then removes the covered log prefix in the same transaction. If a follower needs entries already compacted by the leader, `InstallSnapshot` sends the snapshot in chunks. The follower installs it after the final valid chunk and resumes log replication. [Snapshot code](../internal/raft/snapshot.go)

---

## Serving clients and observing the cluster

- Followers return HTTP `307` when they know the leader’s address. The leader requires recent quorum contact to accept proposals. `GET /kv/{key}` commits a no-op before reading the map, so an isolated former leader cannot serve stale client reads. [HTTP routes](../cmd/server/http.go) · [Quorum and read code](../internal/raft/node.go)
- `/healthz` reports node health, and `/readyz` reflects recent evidence of an active leader and quorum. `/metrics` exposes term, role, commit and apply indexes, election count, and RPC latency. The server uses structured JSON logs and drains HTTP and gRPC on shutdown before closing storage. [HTTP routes](../cmd/server/http.go) · [Metrics](../internal/metrics/metrics.go) · [Server lifecycle](../cmd/server/main.go)

---

## What the tests demonstrate

- `just test` checks vote persistence across restart, repair of conflicting logs, the current-term majority rule, and snapshot installation. The partition test isolates the leader, verifies that it rejects writes, and checks that it catches up by snapshot and log replay after the network heals. [Raft tests](../internal/raft/raft_test.go)
