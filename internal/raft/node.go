package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"time"
	"unicode/utf8"

	raftpb "github.com/xD0ri4nx/RaftStudy/proto"
)

type Role string

const (
	Follower  Role = "Follower"
	Candidate Role = "Candidate"
	Leader    Role = "Leader"

	heartbeatInterval = 100 * time.Millisecond
	rpcTimeout        = 350 * time.Millisecond
	quorumWindow      = 550 * time.Millisecond
	electionMin       = 750 * time.Millisecond
	electionSpread    = 500 * time.Millisecond
	MaxValueBytes     = 16 * 1024
)

var (
	ErrNotLeader    = errors.New("node is not the leader")
	ErrNoQuorum     = errors.New("no recent quorum")
	ErrInvalidValue = errors.New("key must contain 1 to 128 bytes and value at most 16384 bytes, both valid UTF-8")
)

type operation struct {
	Key   string
	Value string
}

type Status struct {
	ID            string `json:"id"`
	Role          Role   `json:"role"`
	LeaderID      string `json:"leaderId"`
	Ready         bool   `json:"ready"`
	Term          uint64 `json:"term"`
	CommitIndex   uint64 `json:"commitIndex"`
	LastApplied   uint64 `json:"lastApplied"`
	LastLogIndex  uint64 `json:"lastLogIndex"`
	SnapshotIndex uint64 `json:"snapshotIndex"`
	Elections     uint64 `json:"elections"`
	Keys          int    `json:"keys"`
}

type peerProgress struct {
	client raftpb.RaftClient
	wake   chan struct{}
	next   uint64
	match  uint64
	ack    time.Time
}

type Node struct {
	raftpb.UnimplementedRaftServer

	// mu protects the durable state and all election, replication and application state.
	mu      sync.Mutex
	id      string
	peers   map[string]*peerProgress
	logger  *slog.Logger
	storage storage
	state   diskState

	role              Role
	leaderID          string
	deadline          time.Time
	leaderReadyUntil  time.Time
	votes             int
	elections         uint64
	lastApplied       uint64
	snapshotThreshold uint64
	incoming          incomingSnapshot
	kv                map[string]string
	changed           chan struct{}
	failure           error
	failed            chan struct{}
}

func NewNode(id, dataDir string, clients map[string]raftpb.RaftClient, snapshotThreshold uint64, logger *slog.Logger) (*Node, error) {
	if id == "" || dataDir == "" || snapshotThreshold == 0 {
		return nil, errors.New("node ID, data directory and positive snapshot threshold are required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	store, state, err := openStorage(dataDir)
	if err != nil {
		return nil, fmt.Errorf("open Raft WAL: %w", err)
	}
	node := &Node{
		id: id, peers: make(map[string]*peerProgress), logger: logger.With("node_id", id),
		storage: store, state: state, role: Follower, failed: make(chan struct{}),
		changed: make(chan struct{}), snapshotThreshold: snapshotThreshold,
		kv: make(map[string]string), lastApplied: state.SnapshotIndex,
	}
	for peerID, client := range clients {
		if peerID == "" || peerID == id || client == nil {
			_ = node.Close()
			return nil, fmt.Errorf("invalid peer %q", peerID)
		}
		node.peers[peerID] = &peerProgress{client: client, wake: make(chan struct{}, 1)}
	}
	if len(state.Snapshot) > 0 {
		if err := decodeSnapshot(state.Snapshot, &node.kv); err != nil {
			_ = node.Close()
			return nil, err
		}
	}
	node.resetElectionLocked()
	node.logger.Info("opened Raft WAL", "term", state.Term, "snapshot_index", state.SnapshotIndex, "commit_index", state.CommitIndex)
	if err := node.applyLocked(); err != nil {
		_ = node.Close()
		return nil, err
	}
	return node, nil
}

// Close releases the WAL after Run and its RPC servers have stopped.
func (n *Node) Close() error {
	return n.storage.db.Close()
}

// Run drives elections and replication until cancellation or a storage failure.
func (n *Node) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	for id, peer := range n.peers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			n.replicate(ctx, id, peer)
		}()
	}

	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-n.failed:
			n.mu.Lock()
			err := n.failure
			n.mu.Unlock()
			return err
		case <-heartbeat.C:
			n.mu.Lock()
			n.wakePeersLocked()
			n.mu.Unlock()
		case <-ticker.C:
			n.mu.Lock()
			if n.failure == nil && n.role != Leader && !time.Now().Before(n.deadline) {
				n.startElectionLocked(ctx, &workers)
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID: n.id, Role: n.role, LeaderID: n.leaderID, Ready: n.readyLocked(time.Now()), Term: n.state.Term,
		CommitIndex: n.state.CommitIndex, LastApplied: n.lastApplied, LastLogIndex: n.lastIndexLocked(),
		SnapshotIndex: n.state.SnapshotIndex, Elections: n.elections, Keys: len(n.kv),
	}
}

func (n *Node) Healthy() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.failure == nil
}

func (n *Node) readyLocked(now time.Time) bool {
	if n.failure != nil {
		return false
	}
	if n.role != Leader {
		return n.leaderID != "" && now.Before(n.leaderReadyUntil)
	}
	if n.termAtLocked(n.state.CommitIndex) != n.state.Term {
		return false
	}
	replicas := 1
	for _, peer := range n.peers {
		if now.Sub(peer.ack) < quorumWindow {
			replicas++
		}
	}
	return replicas >= n.majority()
}

func ValidKey(key string) bool {
	return key != "" && len(key) <= 128 && utf8.ValidString(key)
}

func (n *Node) Put(ctx context.Context, key, value string) (uint64, string, error) {
	if !ValidKey(key) || len(value) > MaxValueBytes || !utf8.ValidString(value) {
		return 0, "", ErrInvalidValue
	}
	command, err := json.Marshal(operation{Key: key, Value: value})
	if err != nil {
		return 0, "", err
	}
	return n.propose(ctx, string(command))
}

// Read commits a no-op barrier in the current term before inspecting local state.
func (n *Node) Read(ctx context.Context, key string) (string, bool, string, error) {
	_, leader, err := n.propose(ctx, "")
	if err != nil {
		return "", false, leader, err
	}
	value, found := n.LocalValue(key)
	return value, found, leader, nil
}

// LocalValue is a diagnostic view of this node's applied state.
func (n *Node) LocalValue(key string) (string, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	value, found := n.kv[key]
	return value, found
}

func (n *Node) propose(ctx context.Context, command string) (uint64, string, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.failure != nil {
		return 0, "", n.failure
	}
	if n.role != Leader {
		leader := n.leaderID
		if time.Now().After(n.deadline) {
			leader = ""
		}
		return 0, leader, ErrNotLeader
	}
	if !n.readyLocked(time.Now()) {
		return 0, "", ErrNoQuorum
	}
	if err := ctx.Err(); err != nil {
		return 0, "", err
	}
	term := n.state.Term
	n.state.Log = append(n.state.Log, entry{Term: term, Command: command})
	index := n.lastIndexLocked()
	if err := n.persistLocked(index, false); err != nil {
		return 0, "", err
	}
	if err := n.advanceCommitLocked(); err != nil {
		return 0, "", err
	}
	n.wakePeersLocked()

	for n.failure == nil && n.role == Leader && n.state.Term == term && n.lastApplied < index {
		changed := n.changed
		n.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
		}
		n.mu.Lock()
		if err := ctx.Err(); err != nil {
			return 0, "", err
		}
	}
	if n.failure != nil {
		return 0, "", n.failure
	}
	if n.state.Term != term || n.lastApplied < index {
		return 0, "", ErrNotLeader
	}
	return index, n.id, nil
}

func (n *Node) notifyLocked() {
	close(n.changed)
	n.changed = make(chan struct{})
}

func (n *Node) failLocked(err error) error {
	n.failure = err
	close(n.failed)
	n.notifyLocked()
	return err
}

func (n *Node) persistLocked(dirtyFrom uint64, snapshotChanged bool) error {
	if err := n.storage.save(n.state, dirtyFrom, snapshotChanged); err != nil {
		return n.failLocked(fmt.Errorf("persist Raft WAL: %w", err))
	}
	return nil
}

func (n *Node) lastIndexLocked() uint64 {
	return n.state.SnapshotIndex + uint64(len(n.state.Log))
}

func (n *Node) termAtLocked(index uint64) uint64 {
	if index == n.state.SnapshotIndex {
		return n.state.SnapshotTerm
	}
	return n.state.Log[index-n.state.SnapshotIndex-1].Term
}

func (n *Node) applyLocked() error {
	for n.lastApplied < n.state.CommitIndex {
		n.lastApplied++
		item := n.state.Log[n.lastApplied-n.state.SnapshotIndex-1]
		if item.Command != "" {
			var op operation
			if err := json.Unmarshal([]byte(item.Command), &op); err != nil || !ValidKey(op.Key) {
				return n.failLocked(fmt.Errorf("invalid command at index %d", n.lastApplied))
			}
			n.kv[op.Key] = op.Value
		}
	}
	if n.lastApplied-n.state.SnapshotIndex >= n.snapshotThreshold {
		if err := n.compactLocked(); err != nil {
			return err
		}
	}
	n.notifyLocked()
	return nil
}

func (n *Node) resetElectionLocked() {
	n.deadline = time.Now().Add(electionMin + time.Duration(rand.Int63n(int64(electionSpread))))
}

func (n *Node) observeTermLocked(term uint64) error {
	if term <= n.state.Term {
		return nil
	}
	n.state.Term = term
	n.state.VotedFor = ""
	n.role = Follower
	n.leaderID = ""
	n.leaderReadyUntil = time.Time{}
	n.incoming = incomingSnapshot{}
	n.resetElectionLocked()
	n.notifyLocked()
	return n.persistLocked(0, false)
}

func (n *Node) followLocked(id string) {
	if n.role != Follower || n.leaderID != id {
		n.logger.Info("following leader", "leader_id", id, "term", n.state.Term)
		n.leaderReadyUntil = time.Time{}
		n.notifyLocked()
	}
	n.role = Follower
	n.leaderID = id
	n.resetElectionLocked()
}

func (n *Node) updateFollowerReadinessLocked(quorum bool) {
	n.leaderReadyUntil = time.Time{}
	if quorum {
		n.leaderReadyUntil = time.Now().Add(quorumWindow)
	}
}

func (n *Node) majority() int {
	return (len(n.peers)+1)/2 + 1
}
