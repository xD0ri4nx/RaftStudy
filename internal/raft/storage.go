package raft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	metaBucket  = []byte("metadata")
	logBucket   = []byte("log")
	stateKey    = []byte("hard-state")
	snapshotKey = []byte("snapshot")
)

type entry struct {
	Term    uint64
	Command string
}

type hardState struct {
	Term          uint64
	VotedFor      string
	CommitIndex   uint64
	SnapshotIndex uint64
	SnapshotTerm  uint64
}

type diskState struct {
	hardState
	Log      []entry
	Snapshot []byte
}

type storage struct {
	db *bolt.DB
}

func openStorage(dir string) (storage, diskState, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return storage{}, diskState{}, err
	}
	db, err := bolt.Open(filepath.Join(dir, "raft.db"), 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return storage{}, diskState{}, err
	}
	var state diskState
	err = db.Update(func(tx *bolt.Tx) error {
		meta, err := tx.CreateBucketIfNotExists(metaBucket)
		if err != nil {
			return err
		}
		log, err := tx.CreateBucketIfNotExists(logBucket)
		if err != nil {
			return err
		}
		if raw := meta.Get(stateKey); raw != nil {
			if err := json.Unmarshal(raw, &state.hardState); err != nil {
				return err
			}
		}
		state.Snapshot = append([]byte(nil), meta.Get(snapshotKey)...)
		if state.SnapshotIndex > state.CommitIndex || state.SnapshotTerm > state.Term ||
			(state.SnapshotIndex == 0) != (state.SnapshotTerm == 0) ||
			(state.SnapshotIndex == 0) != (len(state.Snapshot) == 0) {
			return errors.New("invalid snapshot metadata")
		}
		previous := state.SnapshotTerm
		err = log.ForEach(func(key, value []byte) error {
			index := state.SnapshotIndex + uint64(len(state.Log)) + 1
			if len(key) != 8 || binary.BigEndian.Uint64(key) != index || len(value) < 8 {
				return fmt.Errorf("invalid log record at index %d", index)
			}
			term := binary.BigEndian.Uint64(value)
			if term == 0 || term < previous || term > state.Term {
				return fmt.Errorf("invalid term %d at index %d", term, index)
			}
			state.Log = append(state.Log, entry{Term: term, Command: string(value[8:])})
			previous = term
			return nil
		})
		if state.CommitIndex-state.SnapshotIndex > uint64(len(state.Log)) {
			return errors.New("commit index exceeds durable log")
		}
		return err
	})
	if err != nil {
		_ = db.Close()
		return storage{}, diskState{}, err
	}
	return storage{db: db}, state, nil
}

// save changes the hard state and any affected log range in one fsynced transaction.
// A zero dirtyFrom leaves the suffix intact. Compaction deletes only the prefix.
func (s storage) save(state diskState, dirtyFrom uint64, snapshotChanged bool) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		log := tx.Bucket(logBucket)
		raw, err := json.Marshal(state.hardState)
		if err != nil {
			return err
		}
		if err := meta.Put(stateKey, raw); err != nil {
			return err
		}

		if snapshotChanged {
			if err := meta.Put(snapshotKey, state.Snapshot); err != nil {
				return err
			}
			for {
				key, _ := log.Cursor().First()
				if key == nil || binary.BigEndian.Uint64(key) > state.SnapshotIndex {
					break
				}
				if err := log.Delete(key); err != nil {
					return err
				}
			}
		}
		if dirtyFrom == 0 {
			return nil
		}
		for {
			key, _ := log.Cursor().Seek(indexKey(dirtyFrom))
			if key == nil {
				break
			}
			if err := log.Delete(key); err != nil {
				return err
			}
		}
		for offset, item := range state.Log[dirtyFrom-state.SnapshotIndex-1:] {
			value := binary.BigEndian.AppendUint64(nil, item.Term)
			value = append(value, item.Command...)
			if err := log.Put(indexKey(dirtyFrom+uint64(offset)), value); err != nil {
				return err
			}
		}
		return nil
	})
}

func indexKey(index uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, index)
}
