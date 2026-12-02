package raft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	raftpb "github.com/xD0ri4nx/RaftStudy/proto"
	"google.golang.org/grpc"
)

var testLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// Direct RPCs isolate consensus rules from transport timing. The process drill
// exercises the same paths over real TCP and gRPC.
type testPeer struct {
	target    *Node
	blocked   atomic.Bool
	snapshots atomic.Uint64
}

func (p *testPeer) RequestVote(ctx context.Context, req *raftpb.RequestVoteRequest, _ ...grpc.CallOption) (*raftpb.RequestVoteResponse, error) {
	if p.blocked.Load() {
		return nil, errors.New("link partitioned")
	}
	return p.target.RequestVote(ctx, req)
}

func (p *testPeer) AppendEntries(ctx context.Context, req *raftpb.AppendEntriesRequest, _ ...grpc.CallOption) (*raftpb.AppendEntriesResponse, error) {
	if p.blocked.Load() {
		return nil, errors.New("link partitioned")
	}
	return p.target.AppendEntries(ctx, req)
}

func (p *testPeer) InstallSnapshot(ctx context.Context, req *raftpb.InstallSnapshotRequest, _ ...grpc.CallOption) (*raftpb.InstallSnapshotResponse, error) {
	if p.blocked.Load() {
		return nil, errors.New("link partitioned")
	}
	p.snapshots.Add(1)
	return p.target.InstallSnapshot(ctx, req)
}

func openTestNode(t *testing.T, id, dir string, peers map[string]raftpb.RaftClient, threshold uint64) *Node {
	t.Helper()
	n, err := NewNode(id, dir, peers, threshold, testLogger)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func seedWAL(t *testing.T, dir string, state diskState) {
	t.Helper()
	store, _, err := openStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.save(state, state.SnapshotIndex+1, len(state.Snapshot) > 0); err != nil {
		t.Fatal(err)
	}
	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestVoteFreshnessAndWALPersistence(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, diskState{hardState: hardState{Term: 3}, Log: []entry{{Term: 1}, {Term: 3}}})
	clients := map[string]raftpb.RaftClient{"b": &testPeer{}, "c": &testPeer{}}
	node := openTestNode(t, "a", dir, clients, 32)
	vote := func(candidate string, term, lastTerm, index uint64, granted bool, expectedTerm uint64) {
		t.Helper()
		resp, err := node.RequestVote(context.Background(), &raftpb.RequestVoteRequest{
			CandidateId: candidate, Term: term, LastLogTerm: lastTerm, LastLogIndex: index,
		})
		if err != nil || resp.GetVoteGranted() != granted || resp.GetTerm() != expectedTerm {
			t.Fatalf("vote for %s in term %d: got %v, %v; want granted=%t, term=%d",
				candidate, term, resp, err, granted, expectedTerm)
		}
	}
	vote("b", 2, 2, 100, false, 3)
	vote("b", 4, 2, 100, false, 4)
	vote("b", 4, 3, 1, false, 4)
	vote("b", 4, 3, 2, true, 4)
	vote("c", 4, 4, 2, false, 4)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}

	node = openTestNode(t, "a", dir, clients, 32)
	t.Cleanup(func() { _ = node.Close() })
	vote("c", 4, 4, 2, false, 4)
	vote("b", 4, 3, 2, true, 4)
	vote("c", 5, 4, 1, true, 5)
}

func TestReplicationRepairsDivergentSuffix(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, diskState{hardState: hardState{Term: 2, CommitIndex: 1}, Log: []entry{
		{Term: 1, Command: `{"Key":"shared","Value":"before"}`},
		{Term: 2, Command: `{"Key":"orphan","Value":"discard me"}`},
		{Term: 2},
	}})
	node := openTestNode(t, "a", dir, map[string]raftpb.RaftClient{"b": &testPeer{}}, 32)
	ctx := context.Background()
	reply, err := node.AppendEntries(ctx, &raftpb.AppendEntriesRequest{
		Term: 3, LeaderId: "b", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 3,
	})
	if err != nil || !reply.GetSuccess() || node.Status().CommitIndex != 1 {
		t.Fatalf("heartbeat committed unmatched suffix: response=%v err=%v status=%+v", reply, err, node.Status())
	}
	reply, err = node.AppendEntries(ctx, &raftpb.AppendEntriesRequest{
		Term: 3, LeaderId: "b", PrevLogIndex: 3, PrevLogTerm: 3,
	})
	if err != nil || reply.GetSuccess() || reply.GetRetryIndex() != 2 {
		t.Fatalf("got %v, %v; want retry at start of conflict term", reply, err)
	}
	reply, err = node.AppendEntries(ctx, &raftpb.AppendEntriesRequest{
		Term: 3, LeaderId: "b", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 2,
		Entries: []*raftpb.LogEntry{{Term: 3, Command: `{"Key":"shared","Value":"after"}`}},
	})
	if err != nil || !reply.GetSuccess() || node.Status().LastLogIndex != 2 {
		t.Fatalf("replacement failed: response=%v err=%v status=%+v", reply, err, node.Status())
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	node = openTestNode(t, "a", dir, nil, 32)
	t.Cleanup(func() { _ = node.Close() })
	if got, _ := node.LocalValue("shared"); got != "after" || node.Status().LastLogIndex != 2 {
		t.Fatalf("wrong recovered state: value=%q status=%+v", got, node.Status())
	}
	if _, found := node.LocalValue("orphan"); found {
		t.Fatal("abandoned write survived")
	}
}

func TestCommitRequiresMajorityInCurrentTerm(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, diskState{hardState: hardState{Term: 2}, Log: []entry{{Term: 1}, {Term: 2}}})
	n := openTestNode(t, "a", dir, map[string]raftpb.RaftClient{"b": &testPeer{}, "c": &testPeer{}}, 32)
	t.Cleanup(func() { _ = n.Close() })
	advance := func(want uint64) {
		t.Helper()
		if err := n.advanceCommitLocked(); err != nil {
			t.Fatal(err)
		}
		if s := n.Status(); s.CommitIndex != want || s.LastApplied != want {
			t.Fatalf("want commit and apply through %d, got %+v", want, s)
		}
	}
	n.peers["b"].match = 1
	advance(0)
	n.peers["c"].match = 2
	advance(2)
}

func TestSnapshotInstallsOnlyAfterValidFinalChunk(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, diskState{hardState: hardState{Term: 2}, Log: []entry{
		{Term: 1}, {Term: 2}, {Term: 2, Command: `{"Key":"suffix","Value":"kept"}`},
	}})
	follower := openTestNode(t, "a", dir, map[string]raftpb.RaftClient{"b": &testPeer{}}, 32)
	ctx := context.Background()
	install := func(offset uint64, data string, done, accepted bool) {
		t.Helper()
		reply, err := follower.InstallSnapshot(ctx, &raftpb.InstallSnapshotRequest{
			Term: 3, LeaderId: "b", LastIncludedIndex: 2, LastIncludedTerm: 2,
			Offset: offset, Data: []byte(data), Done: done,
		})
		if err != nil || reply.GetAccepted() != accepted {
			t.Fatalf("InstallSnapshot at offset %d: %v, %v", offset, reply, err)
		}
	}
	first := `{"base":"`
	install(0, first, false, true)
	install(2, "wrong offset", true, false)
	if s := follower.Status(); s.CommitIndex != 0 || s.Keys != 0 {
		t.Fatalf("partial snapshot changed visible state: %+v", s)
	}
	install(uint64(len(first)), `restored"}`, true, true)
	if s := follower.Status(); s.SnapshotIndex != 2 || s.LastLogIndex != 3 || s.LastApplied != 2 {
		t.Fatalf("wrong installed snapshot boundary: %+v", s)
	}
	reply, err := follower.AppendEntries(ctx, &raftpb.AppendEntriesRequest{
		Term: 3, LeaderId: "b", PrevLogIndex: 3, PrevLogTerm: 2, LeaderCommit: 3,
	})
	if err != nil || !reply.GetSuccess() {
		t.Fatalf("matching post-snapshot suffix was lost: %v, %v", reply, err)
	}
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}
	recovered := openTestNode(t, "a", dir, nil, 32)
	t.Cleanup(func() { _ = recovered.Close() })
	for key, want := range map[string]string{"base": "restored", "suffix": "kept"} {
		if got, _ := recovered.LocalValue(key); got != want {
			t.Fatalf("after restart %q = %q, want %q", key, got, want)
		}
	}
}

func TestPartitionAndSnapshotCatchUp(t *testing.T) {
	const members = 3
	var nodes [members]*Node
	var links [members][members]*testPeer
	var dirs [members]string
	for i := range nodes {
		peers := make(map[string]raftpb.RaftClient)
		for j := range nodes {
			if i != j {
				links[i][j] = &testPeer{}
				peers[fmt.Sprint(j)] = links[i][j]
			}
		}
		dirs[i] = t.TempDir()
		nodes[i] = openTestNode(t, fmt.Sprint(i), dirs[i], peers, 4)
		t.Cleanup(func() { _ = nodes[i].Close() })
	}
	for i := range nodes {
		for j := range nodes {
			if i != j {
				links[i][j].target = nodes[j]
			}
		}
	}
	runCtx, stop := context.WithCancel(context.Background())
	defer stop()
	for _, n := range nodes {
		done := make(chan error, 1)
		go func() { done <- n.Run(runCtx) }()
		t.Cleanup(func() {
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
	}
	waitLeader := func(excluded int) int {
		t.Helper()
		leader := -1
		eventually(t, "one ready leader", func() bool {
			leader = -1
			for i, n := range nodes {
				if s := n.Status(); i != excluded && s.Ready && s.Role == Leader {
					if leader >= 0 {
						return false
					}
					leader = i
				}
			}
			return leader >= 0
		})
		return leader
	}
	put := func(n *Node, key, value string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _, err := n.Put(ctx, key, value)
		return err
	}
	old := waitLeader(-1)
	if err := put(nodes[old], "before", "durable"); err != nil {
		t.Fatal(err)
	}
	for i := range nodes {
		if i != old {
			links[i][old].blocked.Store(true)
			links[old][i].blocked.Store(true)
		}
	}
	newLeader := waitLeader(old)
	if err := put(nodes[old], "phantom", "minority"); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("expected isolated leader to reject writes, got %v", err)
	}
	value := strings.Repeat("x", MaxValueBytes)
	for i := range 24 {
		if err := put(nodes[newLeader], fmt.Sprintf("record-%02d", i), value); err != nil {
			t.Fatal(err)
		}
	}
	if s := nodes[newLeader].Status(); s.SnapshotIndex < 20 {
		t.Fatalf("majority did not compact its committed writes: %+v", s)
	}
	for i := range nodes {
		if i != old {
			links[i][old].blocked.Store(false)
			links[old][i].blocked.Store(false)
		}
	}
	eventually(t, "minority to install the multi-chunk snapshot and replay its suffix", func() bool {
		got, _ := nodes[old].LocalValue("record-23")
		_, phantom := nodes[old].LocalValue("phantom")
		return got == value && !phantom && nodes[old].Status().SnapshotIndex >= 20
	})
	if got := links[newLeader][old].snapshots.Load(); got < 2 {
		t.Fatalf("expected multiple InstallSnapshot chunks, saw %d", got)
	}
}

func eventually(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}
