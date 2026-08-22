package store

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"sync"
	"time"

	"github.com/ayushk-1801/PercolateDB/internal/command"
	"github.com/ayushk-1801/PercolateDB/internal/raft"
)

const snapshotVersion uint8 = 1

const maxAppliedResults = 1024

type dedupEntry struct {
	LastSequence uint64
	LastResult   MutationResult
}

// MutationResult is the stable state-machine outcome returned for an applied
// mutation. Retried requests receive the cached result of their original
// mutation instead of executing the mutation again.
type MutationResult struct {
	Code string
}

type snapshotState struct {
	Version uint8
	DB      map[string]string
	Dedup   map[uint64]dedupEntry
}

type Snapshotter interface {
	Snapshot(index int, snapshot []byte)
}

type KVStore struct {
	mu      sync.RWMutex
	db      map[string]string
	dedup   map[uint64]dedupEntry
	results map[int]MutationResult

	applyCh <-chan raft.ApplyMsg
	node    Snapshotter

	lastApplied int
	applyCond   *sync.Cond
}

func NewKVStore(applyCh <-chan raft.ApplyMsg, node Snapshotter) *KVStore {
	kv := &KVStore{
		db:      make(map[string]string),
		dedup:   make(map[uint64]dedupEntry),
		results: make(map[int]MutationResult),
		applyCh: applyCh,
		node:    node,
	}
	kv.applyCond = sync.NewCond(&kv.mu)
	go kv.readApplyCh()
	return kv
}

func (kv *KVStore) Snapshot() []byte {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	return kv.snapshotLocked()
}

// snapshotLocked serializes the state while the caller holds kv.mu for either
// reading or writing. Keeping lock ownership explicit avoids recursively
// acquiring sync.RWMutex from the apply loop.
func (kv *KVStore) snapshotLocked() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	state := snapshotState{
		Version: snapshotVersion,
		DB:      kv.db,
		Dedup:   kv.dedup,
	}
	if err := enc.Encode(state); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVStore) RestoreFromSnapshot(data []byte) {
	state, err := decodeSnapshot(data)
	if err != nil {
		panic(err)
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.restoreFromSnapshotLocked(state)
}

func decodeSnapshot(data []byte) (snapshotState, error) {
	var state snapshotState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&state); err == nil {
		if state.Version != snapshotVersion {
			return snapshotState{}, fmt.Errorf("unsupported snapshot version %d", state.Version)
		}
		if state.DB == nil {
			state.DB = make(map[string]string)
		}
		if state.Dedup == nil {
			state.Dedup = make(map[uint64]dedupEntry)
		}
		return state, nil
	}

	// Version 0 snapshots contained only the KV map. They remain readable, but
	// naturally cannot recover deduplication state created before version 1.
	var legacyDB map[string]string
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&legacyDB); err != nil {
		return snapshotState{}, fmt.Errorf("decode snapshot: %w", err)
	}
	return snapshotState{
		Version: snapshotVersion,
		DB:      legacyDB,
		Dedup:   make(map[uint64]dedupEntry),
	}, nil
}

func (kv *KVStore) restoreFromSnapshotLocked(state snapshotState) {
	kv.db = state.DB
	kv.dedup = state.Dedup
	kv.results = make(map[int]MutationResult)
}

func (kv *KVStore) applyMutationLocked(mutation command.Mutation) MutationResult {
	if entry, found := kv.dedup[mutation.ClientID]; found && mutation.Sequence <= entry.LastSequence {
		return entry.LastResult
	}

	switch mutation.Operation {
	case command.Put:
		kv.db[mutation.Key] = mutation.Value
	case command.Delete:
		delete(kv.db, mutation.Key)
	}
	result := MutationResult{Code: "APPLIED"}
	kv.dedup[mutation.ClientID] = dedupEntry{
		LastSequence: mutation.Sequence,
		LastResult:   result,
	}
	return result
}

func (kv *KVStore) recordResultLocked(index int, result MutationResult) {
	kv.results[index] = result
	if len(kv.results) <= maxAppliedResults {
		return
	}
	cutoff := index - maxAppliedResults
	for appliedIndex := range kv.results {
		if appliedIndex <= cutoff {
			delete(kv.results, appliedIndex)
		}
	}
}

func (kv *KVStore) readApplyCh() {
	for msg := range kv.applyCh {
		if !msg.CommandValid {
			if len(msg.Data) > 0 {
				state, err := decodeSnapshot(msg.Data)
				if err != nil {
					panic(err)
				}
				kv.mu.Lock()
				kv.restoreFromSnapshotLocked(state)
				kv.lastApplied = msg.CommandIndex
				kv.applyCond.Broadcast()
				kv.mu.Unlock()
			}
			continue
		}

		mutation, err := command.DecodeMutation(msg.Command)
		if err != nil {
			panic(fmt.Errorf("decode replicated command at index %d: %w", msg.CommandIndex, err))
		}

		var snapshotData []byte
		kv.mu.Lock()
		result := kv.applyMutationLocked(mutation)
		kv.recordResultLocked(msg.CommandIndex, result)
		kv.lastApplied = msg.CommandIndex
		kv.applyCond.Broadcast()

		if msg.CommandIndex%100 == 0 && kv.node != nil {
			snapshotData = kv.snapshotLocked()
		}
		kv.mu.Unlock()

		if snapshotData != nil {
			kv.node.Snapshot(msg.CommandIndex, snapshotData)
		}
	}
}

func (kv *KVStore) WaitForMutationResult(ctx context.Context, index int) (MutationResult, error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		kv.mu.RLock()
		result, found := kv.results[index]
		applied := kv.lastApplied >= index
		kv.mu.RUnlock()
		if found {
			return result, nil
		}
		if applied {
			return MutationResult{}, fmt.Errorf("mutation result for applied index %d is unavailable", index)
		}

		select {
		case <-ctx.Done():
			return MutationResult{}, fmt.Errorf("mutation result wait canceled: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func (kv *KVStore) WaitForApply(index int) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	for kv.lastApplied < index {
		kv.applyCond.Wait()
	}
}

func (kv *KVStore) WaitForApplyContext(ctx context.Context, index int) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		kv.mu.RLock()
		applied := kv.lastApplied
		kv.mu.RUnlock()
		if applied >= index {
			return nil
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("apply wait canceled: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func (kv *KVStore) Get(key string) (string, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	val, ok := kv.db[key]
	return val, ok
}
