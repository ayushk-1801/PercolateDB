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

// DefaultMaxClientSessions bounds the durable deduplication table. Sessions
// are never evicted implicitly: when full, a new client is rejected before its
// mutation can execute. This preserves at-most-once execution for every
// accepted client session.
const DefaultMaxClientSessions = 100_000

// Config controls state-machine snapshot creation. A zero value disables an
// individual threshold; at least one threshold should normally be configured.
type Config struct {
	SnapshotEveryEntries int
	SnapshotEveryBytes   int64
	SnapshotInterval     time.Duration
	MaxClientSessions    int
}

func DefaultConfig() Config {
	return Config{SnapshotEveryEntries: 100, MaxClientSessions: DefaultMaxClientSessions}
}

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
	config  Config

	lastApplied               int
	lastSnapshotIndex         int
	lastSnapshotAt            time.Time
	bytesAppliedSinceSnapshot int64
	applyCond                 *sync.Cond
	fatalErr                  error
	fatalCh                   chan error
}

func NewKVStore(applyCh <-chan raft.ApplyMsg, node Snapshotter) *KVStore {
	return NewKVStoreWithConfig(applyCh, node, DefaultConfig())
}

func NewKVStoreWithConfig(applyCh <-chan raft.ApplyMsg, node Snapshotter, config Config) *KVStore {
	if config.MaxClientSessions == 0 {
		config.MaxClientSessions = DefaultMaxClientSessions
	}
	kv := &KVStore{
		db:             make(map[string]string),
		dedup:          make(map[uint64]dedupEntry),
		results:        make(map[int]MutationResult),
		applyCh:        applyCh,
		node:           node,
		config:         config,
		lastSnapshotAt: time.Now(),
		fatalCh:        make(chan error, 1),
	}
	kv.applyCond = sync.NewCond(&kv.mu)
	go kv.readApplyCh()
	return kv
}

func (kv *KVStore) Snapshot() []byte {
	kv.mu.RLock()
	state := kv.copySnapshotStateLocked()
	kv.mu.RUnlock()
	return encodeSnapshot(state)
}

// copySnapshotStateLocked creates an immutable point-in-time copy while the
// caller holds kv.mu. Encoding happens after the lock is released so slow
// serialization cannot delay reads or application of new commands.
func (kv *KVStore) copySnapshotStateLocked() snapshotState {
	db := make(map[string]string, len(kv.db))
	for key, value := range kv.db {
		db[key] = value
	}
	dedup := make(map[uint64]dedupEntry, len(kv.dedup))
	for clientID, entry := range kv.dedup {
		dedup[clientID] = entry
	}
	return snapshotState{
		Version: snapshotVersion,
		DB:      db,
		Dedup:   dedup,
	}
}

func encodeSnapshot(state snapshotState) []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(state); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVStore) RestoreFromSnapshot(data []byte) error {
	state, err := decodeSnapshot(data)
	if err != nil {
		return err
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.restoreFromSnapshotLocked(state)
	return nil
}

// FatalErrors reports corruption discovered while applying replicated data.
// A caller at the process boundary must stop serving once it receives an
// error: continuing with a state machine that no longer matches the log would
// be unsafe.
func (kv *KVStore) FatalErrors() <-chan error {
	return kv.fatalCh
}

// FatalError returns the first unrecoverable state-machine error, if any.
func (kv *KVStore) FatalError() error {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	return kv.fatalErr
}

func (kv *KVStore) fail(err error) {
	kv.mu.Lock()
	if kv.fatalErr != nil {
		kv.mu.Unlock()
		return
	}
	kv.fatalErr = err
	kv.applyCond.Broadcast()
	kv.mu.Unlock()

	select {
	case kv.fatalCh <- err:
	default:
	}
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
	if entry, found := kv.dedup[mutation.ClientID]; found {
		if mutation.Sequence <= entry.LastSequence {
			return entry.LastResult
		}
	} else if kv.config.MaxClientSessions > 0 && len(kv.dedup) >= kv.config.MaxClientSessions {
		return MutationResult{Code: "CLIENT_SESSION_LIMIT"}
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

func (kv *KVStore) snapshotDueLocked(index int) bool {
	if kv.node == nil {
		return false
	}
	if kv.config.SnapshotEveryEntries > 0 && index-kv.lastSnapshotIndex >= kv.config.SnapshotEveryEntries {
		return true
	}
	if kv.config.SnapshotEveryBytes > 0 && kv.bytesAppliedSinceSnapshot >= kv.config.SnapshotEveryBytes {
		return true
	}
	if kv.config.SnapshotInterval > 0 && time.Since(kv.lastSnapshotAt) >= kv.config.SnapshotInterval {
		return true
	}
	return false
}

func (kv *KVStore) recordSnapshotLocked(index int) {
	kv.lastSnapshotIndex = index
	kv.lastSnapshotAt = time.Now()
	kv.bytesAppliedSinceSnapshot = 0
}

func (kv *KVStore) readApplyCh() {
	for msg := range kv.applyCh {
		if !msg.CommandValid {
			if len(msg.Data) > 0 {
				state, err := decodeSnapshot(msg.Data)
				if err != nil {
					kv.fail(fmt.Errorf("decode snapshot at index %d: %w", msg.CommandIndex, err))
					return
				}
				kv.mu.Lock()
				kv.restoreFromSnapshotLocked(state)
				kv.lastApplied = msg.CommandIndex
				kv.lastSnapshotIndex = msg.CommandIndex
				kv.lastSnapshotAt = time.Now()
				kv.bytesAppliedSinceSnapshot = 0
				kv.applyCond.Broadcast()
				kv.mu.Unlock()
			} else {
				kv.mu.Lock()
				kv.lastApplied = msg.CommandIndex
				kv.applyCond.Broadcast()
				kv.mu.Unlock()
			}
			continue
		}

		mutation, err := command.DecodeMutation(msg.Command)
		if err != nil {
			kv.fail(fmt.Errorf("decode replicated command at index %d: %w", msg.CommandIndex, err))
			return
		}

		var snapshot *snapshotState
		kv.mu.Lock()
		result := kv.applyMutationLocked(mutation)
		kv.recordResultLocked(msg.CommandIndex, result)
		kv.lastApplied = msg.CommandIndex
		kv.bytesAppliedSinceSnapshot += int64(len(msg.Command))
		kv.applyCond.Broadcast()

		if kv.snapshotDueLocked(msg.CommandIndex) {
			state := kv.copySnapshotStateLocked()
			snapshot = &state
			kv.recordSnapshotLocked(msg.CommandIndex)
		}
		kv.mu.Unlock()

		if snapshot != nil {
			kv.node.Snapshot(msg.CommandIndex, encodeSnapshot(*snapshot))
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
		fatalErr := kv.fatalErr
		kv.mu.RUnlock()
		if fatalErr != nil {
			return MutationResult{}, fmt.Errorf("state machine failed: %w", fatalErr)
		}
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
	for kv.lastApplied < index && kv.fatalErr == nil {
		kv.applyCond.Wait()
	}
}

func (kv *KVStore) WaitForApplyContext(ctx context.Context, index int) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		kv.mu.RLock()
		applied := kv.lastApplied
		fatalErr := kv.fatalErr
		kv.mu.RUnlock()
		if fatalErr != nil {
			return fmt.Errorf("state machine failed: %w", fatalErr)
		}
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
