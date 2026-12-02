package raft

import (
	"context"
	"errors"
	"time"

	raftpb "github.com/xD0ri4nx/RaftStudy/proto"
)

// A full batch fits below gRPC's default message limit, even with JSON escaping.
const maxAppendBatch = 24

func (n *Node) AppendEntries(_ context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.failure != nil {
		return nil, n.failure
	}
	response := &raftpb.AppendEntriesResponse{Term: n.state.Term}
	if _, member := n.peers[req.GetLeaderId()]; !member || req.GetTerm() < n.state.Term {
		return response, nil
	}
	if err := n.observeTermLocked(req.GetTerm()); err != nil {
		return nil, err
	}
	response.Term = n.state.Term
	n.followLocked(req.GetLeaderId())

	prev := req.GetPrevLogIndex()
	switch {
	case prev < n.state.SnapshotIndex:
		response.RetryIndex = n.state.SnapshotIndex + 1
		return response, nil
	case prev > n.lastIndexLocked():
		response.RetryIndex = n.lastIndexLocked() + 1
		return response, nil
	case n.termAtLocked(prev) != req.GetPrevLogTerm():
		conflictTerm := n.termAtLocked(prev)
		for prev > n.state.SnapshotIndex && n.termAtLocked(prev-1) == conflictTerm {
			prev--
		}
		response.RetryIndex = max(1, prev)
		return response, nil
	}

	entries := req.GetEntries()
	previousTerm := req.GetPrevLogTerm()
	for _, item := range entries {
		if item.GetTerm() == 0 || item.GetTerm() < previousTerm || item.GetTerm() > n.state.Term {
			return nil, errors.New("invalid entry term in AppendEntries")
		}
		previousTerm = item.GetTerm()
	}
	var dirtyFrom uint64
	for offset, item := range entries {
		index := prev + uint64(offset) + 1
		if index <= n.lastIndexLocked() && n.termAtLocked(index) == item.GetTerm() {
			continue
		}
		if index <= n.state.CommitIndex {
			return nil, errors.New("AppendEntries conflicts with a committed entry")
		}
		if index <= n.lastIndexLocked() {
			n.logger.Info("truncated conflicting log", "from_index", index, "term", n.state.Term, "rpc_type", "AppendEntries")
		}
		n.state.Log = n.state.Log[:index-n.state.SnapshotIndex-1]
		for _, suffix := range entries[offset:] {
			n.state.Log = append(n.state.Log, entry{Term: suffix.GetTerm(), Command: suffix.GetCommand()})
		}
		dirtyFrom = index
		break
	}

	// Only the prefix covered by this request is known to match the leader.
	commit := min(req.GetLeaderCommit(), prev+uint64(len(entries)))
	if dirtyFrom != 0 || commit > n.state.CommitIndex {
		n.state.CommitIndex = max(n.state.CommitIndex, commit)
		if err := n.persistLocked(dirtyFrom, false); err != nil {
			return nil, err
		}
		if err := n.applyLocked(); err != nil {
			return nil, err
		}
	}
	n.updateFollowerReadinessLocked(req.GetQuorum())
	response.Success = true
	return response, nil
}

func (n *Node) wakePeersLocked() {
	if n.role != Leader || n.failure != nil {
		return
	}
	for _, peer := range n.peers {
		select {
		case peer.wake <- struct{}{}:
		default:
		}
	}
}

// A single worker owns each peer's RPC stream so older replies cannot undo progress.
func (n *Node) replicate(ctx context.Context, id string, peer *peerProgress) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-peer.wake:
			for ctx.Err() == nil && n.sendAppend(ctx, id, peer) {
			}
		}
	}
}

func (n *Node) sendAppend(ctx context.Context, id string, peer *peerProgress) bool {
	n.mu.Lock()
	if n.role != Leader || n.failure != nil {
		n.mu.Unlock()
		return false
	}
	if peer.next <= n.state.SnapshotIndex {
		transfer := snapshotTransfer{
			index: n.state.SnapshotIndex, lastTerm: n.state.SnapshotTerm,
			term: n.state.Term, data: n.state.Snapshot,
			quorum: n.readyLocked(time.Now()),
		}
		n.mu.Unlock()
		return n.sendSnapshot(ctx, id, peer, transfer)
	}
	prev := peer.next - 1
	last := min(n.lastIndexLocked(), prev+maxAppendBatch)
	base := n.state.SnapshotIndex
	req := &raftpb.AppendEntriesRequest{
		Term: n.state.Term, LeaderId: n.id, PrevLogIndex: prev,
		PrevLogTerm: n.termAtLocked(prev), LeaderCommit: n.state.CommitIndex,
		Quorum: n.readyLocked(time.Now()),
	}
	for _, item := range n.state.Log[prev-base : last-base] {
		req.Entries = append(req.Entries, &raftpb.LogEntry{Term: item.Term, Command: item.Command})
	}
	n.mu.Unlock()

	sentAt := time.Now()
	callCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	resp, err := peer.client.AppendEntries(callCtx, req)
	cancel()
	if err != nil {
		return false
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.currentReplyLocked(req.GetTerm(), resp.GetTerm()) {
		return false
	}
	if !resp.GetSuccess() {
		retry := resp.GetRetryIndex()
		if retry == 0 || retry == peer.next || retry > n.lastIndexLocked()+1 {
			return false
		}
		peer.next = retry
		n.logger.Debug("retrying log replication", "peer", id, "next_index", peer.next,
			"term", n.state.Term, "rpc_type", "AppendEntries")
		return true
	}

	peer.ack = sentAt
	peer.match = last
	peer.next = last + 1
	return n.advanceCommitLocked() == nil && last < n.lastIndexLocked()
}

func (n *Node) currentReplyLocked(requestTerm, responseTerm uint64) bool {
	return n.failure == nil && n.observeTermLocked(responseTerm) == nil &&
		n.role == Leader && n.state.Term == requestTerm && responseTerm == requestTerm
}

func (n *Node) advanceCommitLocked() error {
	for index := n.lastIndexLocked(); index > n.state.CommitIndex; index-- {
		if n.termAtLocked(index) != n.state.Term {
			break
		}
		replicas := 1
		for _, peer := range n.peers {
			if peer.match >= index {
				replicas++
			}
		}
		if replicas < n.majority() {
			continue
		}
		n.state.CommitIndex = index
		if err := n.persistLocked(0, false); err != nil {
			return err
		}
		if err := n.applyLocked(); err != nil {
			return err
		}
		n.logger.Debug("advanced commit index", "index", index, "term", n.state.Term, "replicas", replicas)
		n.wakePeersLocked()
		break
	}
	return nil
}
