package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	raftpb "github.com/xD0ri4nx/RaftStudy/proto"
)

const snapshotChunkBytes = 256 * 1024

type incomingSnapshot struct {
	index uint64
	term  uint64
	data  []byte
}

type snapshotTransfer struct {
	index    uint64
	lastTerm uint64
	term     uint64
	data     []byte
	quorum   bool
}

func decodeSnapshot(raw []byte, kv *map[string]string) error {
	if err := json.Unmarshal(raw, kv); err != nil {
		return fmt.Errorf("decode snapshot: %w", err)
	}
	if *kv == nil {
		return errors.New("empty snapshot state")
	}
	return nil
}

func (n *Node) compactLocked() error {
	raw, err := json.Marshal(n.kv)
	if err != nil {
		return n.failLocked(fmt.Errorf("encode snapshot: %w", err))
	}
	index := n.lastApplied
	n.state.SnapshotTerm = n.termAtLocked(index)
	n.state.Log = append([]entry(nil), n.state.Log[index-n.state.SnapshotIndex:]...)
	n.state.SnapshotIndex = index
	n.state.Snapshot = raw
	if err := n.persistLocked(0, true); err != nil {
		return err
	}
	n.logger.Info("compacted log", "snapshot_index", index, "term", n.state.Term, "bytes", len(raw))
	return nil
}

func (n *Node) InstallSnapshot(_ context.Context, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.failure != nil {
		return nil, n.failure
	}
	reply := &raftpb.InstallSnapshotResponse{Term: n.state.Term}
	if _, member := n.peers[req.GetLeaderId()]; !member || req.GetTerm() < n.state.Term {
		return reply, nil
	}
	if err := n.observeTermLocked(req.GetTerm()); err != nil {
		return nil, err
	}
	reply.Term = n.state.Term
	if req.GetLastIncludedIndex() == 0 || req.GetLastIncludedTerm() == 0 ||
		req.GetLastIncludedTerm() > n.state.Term || len(req.GetData()) > snapshotChunkBytes {
		return reply, nil
	}
	if n.leaderID != req.GetLeaderId() {
		n.incoming = incomingSnapshot{}
	}
	n.followLocked(req.GetLeaderId())

	index := req.GetLastIncludedIndex()
	term := req.GetLastIncludedTerm()
	if index <= n.state.CommitIndex {
		reply.Accepted = true
		n.updateFollowerReadinessLocked(req.GetQuorum())
		return reply, nil
	}
	incoming := &n.incoming
	if req.GetOffset() == 0 {
		*incoming = incomingSnapshot{index: index, term: term}
	}
	if incoming.index != index || incoming.term != term || uint64(len(incoming.data)) != req.GetOffset() {
		return reply, nil
	}
	incoming.data = append(incoming.data, req.GetData()...)
	if req.GetDone() {
		if err := n.installLocked(index, term, incoming.data); err != nil {
			*incoming = incomingSnapshot{}
			return nil, err
		}
		*incoming = incomingSnapshot{}
	}
	n.updateFollowerReadinessLocked(req.GetQuorum())
	reply.Accepted = true
	return reply, nil
}

func (n *Node) installLocked(index, term uint64, data []byte) error {
	var kv map[string]string
	if err := decodeSnapshot(data, &kv); err != nil {
		return err
	}
	var dirtyFrom uint64
	if index <= n.lastIndexLocked() && n.termAtLocked(index) == term {
		n.state.Log = append([]entry(nil), n.state.Log[index-n.state.SnapshotIndex:]...)
	} else {
		n.state.Log = nil
		dirtyFrom = index + 1 // remove any suffix that didn't match the snapshot boundary
	}
	n.state.SnapshotIndex = index
	n.state.SnapshotTerm = term
	n.state.Snapshot = data
	n.state.CommitIndex = index
	if err := n.persistLocked(dirtyFrom, true); err != nil {
		return err
	}
	n.kv = kv
	n.lastApplied = index
	n.notifyLocked()
	n.logger.Info("installed snapshot", "snapshot_index", index, "term", n.state.Term,
		"bytes", len(data), "rpc_type", "InstallSnapshot")
	return nil
}

func (n *Node) sendSnapshot(ctx context.Context, id string, peer *peerProgress, transfer snapshotTransfer) bool {
	for offset := 0; offset < len(transfer.data); {
		end := min(offset+snapshotChunkBytes, len(transfer.data))
		req := &raftpb.InstallSnapshotRequest{
			Term: transfer.term, LeaderId: n.id, LastIncludedIndex: transfer.index,
			LastIncludedTerm: transfer.lastTerm, Offset: uint64(offset),
			Data: transfer.data[offset:end], Done: end == len(transfer.data), Quorum: transfer.quorum,
		}

		sentAt := time.Now()
		callCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
		resp, err := peer.client.InstallSnapshot(callCtx, req)
		cancel()
		if err != nil {
			return false
		}

		n.mu.Lock()
		if !n.currentReplyLocked(transfer.term, resp.GetTerm()) || !resp.GetAccepted() {
			n.mu.Unlock()
			return false
		}
		if req.Done {
			peer.ack = sentAt
			peer.match = transfer.index
			peer.next = transfer.index + 1
			n.logger.Info("sent snapshot", "peer", id, "snapshot_index", transfer.index,
				"term", transfer.term, "rpc_type", "InstallSnapshot")
		} else {
			transfer.quorum = n.readyLocked(time.Now())
		}
		n.mu.Unlock()
		offset = end
	}
	return true
}
