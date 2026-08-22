package store

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ayushk-1801/PercolateDB/internal/command"
	"github.com/ayushk-1801/PercolateDB/internal/raft"
)

type capturedSnapshot struct {
	index int
	data  []byte
}

type recordingSnapshotter struct {
	once      sync.Once
	snapshots chan capturedSnapshot
}

func newRecordingSnapshotter() *recordingSnapshotter {
	return &recordingSnapshotter{snapshots: make(chan capturedSnapshot, 1)}
}

func (s *recordingSnapshotter) Snapshot(index int, snapshot []byte) {
	s.once.Do(func() {
		s.snapshots <- capturedSnapshot{
			index: index,
			data:  append([]byte(nil), snapshot...),
		}
	})
}

func waitForApply(t *testing.T, kv *KVStore, index int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := kv.WaitForApplyContext(ctx, index); err != nil {
		t.Fatalf("wait for apply index %d: %v", index, err)
	}
}

func encodeMutation(t *testing.T, clientID, sequence uint64, operation command.MutationOperation, key, value string) []byte {
	t.Helper()
	data, err := command.EncodeMutation(command.Mutation{
		ClientID:  clientID,
		Sequence:  sequence,
		Operation: operation,
		Key:       key,
		Value:     value,
	})
	if err != nil {
		t.Fatalf("encode mutation: %v", err)
	}
	return data
}

func decodeStoreSnapshot(t *testing.T, data []byte) snapshotState {
	t.Helper()
	state, err := decodeSnapshot(data)
	if err != nil {
		t.Fatalf("decode snapshot: %v", err)
	}
	return state
}

func TestApplyPutDeleteAndSnapshotRestore(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 3)
	kv := NewKVStore(applyCh, nil)
	t.Cleanup(func() { close(applyCh) })

	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 1, Command: encodeMutation(t, 1, 1, command.Put, "a", "one")}
	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 2, Command: encodeMutation(t, 1, 2, command.Put, "b", "two")}
	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 3, Command: encodeMutation(t, 1, 3, command.Delete, "a", "")}
	waitForApply(t, kv, 3)

	if _, ok := kv.Get("a"); ok {
		t.Fatal("deleted key a is still present")
	}
	if value, ok := kv.Get("b"); !ok || value != "two" {
		t.Fatalf("Get(b) = %q, %v; want %q, true", value, ok, "two")
	}

	restoredApplyCh := make(chan raft.ApplyMsg)
	restored := NewKVStore(restoredApplyCh, nil)
	t.Cleanup(func() { close(restoredApplyCh) })
	if err := restored.RestoreFromSnapshot(kv.Snapshot()); err != nil {
		t.Fatalf("restore snapshot: %v", err)
	}
	if value, ok := restored.Get("b"); !ok || value != "two" {
		t.Fatalf("restored Get(b) = %q, %v; want %q, true", value, ok, "two")
	}
}

func TestSnapshotAtApplyThresholdDoesNotDeadlock(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 100)
	snapshotter := newRecordingSnapshotter()
	kv := NewKVStore(applyCh, snapshotter)
	t.Cleanup(func() { close(applyCh) })

	for index := 1; index <= 100; index++ {
		applyCh <- raft.ApplyMsg{
			CommandValid: true,
			CommandIndex: index,
			Command:      encodeMutation(t, 1, uint64(index), command.Put, fmt.Sprintf("key-%03d", index), fmt.Sprintf("value-%03d", index)),
		}
	}

	waitForApply(t, kv, 100)

	select {
	case snapshot := <-snapshotter.snapshots:
		if snapshot.index != 100 {
			t.Fatalf("snapshot index = %d; want 100", snapshot.index)
		}
		state := decodeStoreSnapshot(t, snapshot.data)
		if len(state.DB) != 100 {
			t.Fatalf("snapshot contains %d keys; want 100", len(state.DB))
		}
		if got := state.DB["key-100"]; got != "value-100" {
			t.Fatalf("snapshot key-100 = %q; want %q", got, "value-100")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot was not delivered; apply loop may be deadlocked")
	}
}

func TestSnapshotPolicyByBytesAndInterval(t *testing.T) {
	t.Run("bytes", func(t *testing.T) {
		applyCh := make(chan raft.ApplyMsg, 1)
		snapshotter := newRecordingSnapshotter()
		kv := NewKVStoreWithConfig(applyCh, snapshotter, Config{SnapshotEveryBytes: 1})
		t.Cleanup(func() { close(applyCh) })

		applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 1, Command: encodeMutation(t, 1, 1, command.Put, "key", "value")}
		waitForApply(t, kv, 1)
		select {
		case snapshot := <-snapshotter.snapshots:
			if snapshot.index != 1 {
				t.Fatalf("snapshot index = %d; want 1", snapshot.index)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("byte threshold did not create a snapshot")
		}
	})

	t.Run("interval", func(t *testing.T) {
		applyCh := make(chan raft.ApplyMsg, 1)
		snapshotter := newRecordingSnapshotter()
		kv := NewKVStoreWithConfig(applyCh, snapshotter, Config{SnapshotInterval: time.Hour})
		t.Cleanup(func() { close(applyCh) })
		kv.mu.Lock()
		kv.lastSnapshotAt = time.Now().Add(-time.Hour)
		kv.mu.Unlock()

		applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 1, Command: encodeMutation(t, 1, 1, command.Put, "key", "value")}
		waitForApply(t, kv, 1)
		select {
		case snapshot := <-snapshotter.snapshots:
			if snapshot.index != 1 {
				t.Fatalf("snapshot index = %d; want 1", snapshot.index)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("interval threshold did not create a snapshot")
		}
	})
}

func TestApplySnapshotMessageReplacesState(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 2)
	kv := NewKVStore(applyCh, nil)
	t.Cleanup(func() { close(applyCh) })

	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 1, Command: encodeMutation(t, 1, 1, command.Put, "old", "value")}
	waitForApply(t, kv, 1)

	var data bytes.Buffer
	if err := gob.NewEncoder(&data).Encode(snapshotState{
		Version: snapshotVersion,
		DB:      map[string]string{"new": "state"},
		Dedup:   map[uint64]dedupEntry{},
	}); err != nil {
		t.Fatalf("encode snapshot: %v", err)
	}
	applyCh <- raft.ApplyMsg{CommandValid: false, CommandIndex: 50, Data: data.Bytes()}
	waitForApply(t, kv, 50)

	if _, ok := kv.Get("old"); ok {
		t.Fatal("old state survived snapshot installation")
	}
	if value, ok := kv.Get("new"); !ok || value != "state" {
		t.Fatalf("Get(new) = %q, %v; want %q, true", value, ok, "state")
	}
}

func TestConcurrentReadsAndSnapshotsDuringApply(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 200)
	kv := NewKVStore(applyCh, nil)
	t.Cleanup(func() { close(applyCh) })

	readersDone := make(chan struct{})
	var readers sync.WaitGroup
	for reader := 0; reader < 4; reader++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-readersDone:
					return
				default:
					_, _ = kv.Get("shared")
					_ = kv.Snapshot()
				}
			}
		}()
	}

	for index := 1; index <= 200; index++ {
		applyCh <- raft.ApplyMsg{
			CommandValid: true,
			CommandIndex: index,
			Command:      encodeMutation(t, 1, uint64(index), command.Put, "shared", fmt.Sprintf("value-%03d", index)),
		}
	}
	waitForApply(t, kv, 200)
	close(readersDone)
	readers.Wait()

	if value, ok := kv.Get("shared"); !ok || value != "value-200" {
		t.Fatalf("Get(shared) = %q, %v; want %q, true", value, ok, "value-200")
	}
}

func TestDuplicateMutationDoesNotReexecuteAfterSnapshotRestore(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 2)
	kv := NewKVStore(applyCh, nil)
	t.Cleanup(func() { close(applyCh) })

	first := encodeMutation(t, 99, 1, command.Put, "key", "first")
	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 1, Command: first}
	waitForApply(t, kv, 1)
	firstResult, err := kv.WaitForMutationResult(context.Background(), 1)
	if err != nil {
		t.Fatalf("wait for first result: %v", err)
	}
	snapshot := kv.Snapshot()

	restoredCh := make(chan raft.ApplyMsg, 1)
	restored := NewKVStore(restoredCh, nil)
	t.Cleanup(func() { close(restoredCh) })
	if err := restored.RestoreFromSnapshot(snapshot); err != nil {
		t.Fatalf("restore snapshot: %v", err)
	}
	restoredCh <- raft.ApplyMsg{
		CommandValid: true,
		CommandIndex: 1,
		Command:      encodeMutation(t, 99, 1, command.Put, "key", "duplicate"),
	}
	waitForApply(t, restored, 1)
	duplicateResult, err := restored.WaitForMutationResult(context.Background(), 1)
	if err != nil {
		t.Fatalf("wait for duplicate result: %v", err)
	}
	if duplicateResult != firstResult {
		t.Fatalf("duplicate result = %#v; want cached %#v", duplicateResult, firstResult)
	}

	if value, ok := restored.Get("key"); !ok || value != "first" {
		t.Fatalf("Get(key) = %q, %v; want %q, true", value, ok, "first")
	}
}

func TestClientSessionLimitPreservesAcceptedDeduplicationState(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 3)
	kv := NewKVStoreWithConfig(applyCh, nil, Config{MaxClientSessions: 1})
	t.Cleanup(func() { close(applyCh) })

	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 1, Command: encodeMutation(t, 1, 1, command.Put, "accepted", "first")}
	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 2, Command: encodeMutation(t, 2, 1, command.Put, "rejected", "value")}
	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 3, Command: encodeMutation(t, 1, 1, command.Put, "accepted", "duplicate")}
	waitForApply(t, kv, 3)

	rejected, err := kv.WaitForMutationResult(context.Background(), 2)
	if err != nil {
		t.Fatalf("wait for rejected result: %v", err)
	}
	if rejected.Code != "CLIENT_SESSION_LIMIT" {
		t.Fatalf("rejected result = %#v; want CLIENT_SESSION_LIMIT", rejected)
	}
	if _, ok := kv.Get("rejected"); ok {
		t.Fatal("rejected client mutation changed state")
	}
	if value, ok := kv.Get("accepted"); !ok || value != "first" {
		t.Fatalf("accepted duplicate changed state to %q, %v", value, ok)
	}

	// The capacity policy also survives a snapshot; it must not turn a retry
	// into a fresh mutation after restore.
	snapshot := kv.Snapshot()
	restoredCh := make(chan raft.ApplyMsg, 1)
	restored := NewKVStoreWithConfig(restoredCh, nil, Config{MaxClientSessions: 1})
	t.Cleanup(func() { close(restoredCh) })
	restored.RestoreFromSnapshot(snapshot)
	restoredCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 1, Command: encodeMutation(t, 1, 1, command.Put, "accepted", "after-restore")}
	waitForApply(t, restored, 1)
	if value, ok := restored.Get("accepted"); !ok || value != "first" {
		t.Fatalf("restored duplicate changed state to %q, %v", value, ok)
	}
}

func TestRestoreLegacySnapshot(t *testing.T) {
	var data bytes.Buffer
	if err := gob.NewEncoder(&data).Encode(map[string]string{"legacy": "value"}); err != nil {
		t.Fatalf("encode legacy snapshot: %v", err)
	}

	applyCh := make(chan raft.ApplyMsg)
	kv := NewKVStore(applyCh, nil)
	t.Cleanup(func() { close(applyCh) })
	if err := kv.RestoreFromSnapshot(data.Bytes()); err != nil {
		t.Fatalf("restore legacy snapshot: %v", err)
	}
	if value, ok := kv.Get("legacy"); !ok || value != "value" {
		t.Fatalf("Get(legacy) = %q, %v; want %q, true", value, ok, "value")
	}
}

func TestRestoreInvalidSnapshotReturnsError(t *testing.T) {
	kv := NewKVStore(make(chan raft.ApplyMsg), nil)
	if err := kv.RestoreFromSnapshot([]byte("not a snapshot")); err == nil {
		t.Fatal("RestoreFromSnapshot accepted malformed data")
	}
}

func TestMalformedReplicatedCommandReportsFatalError(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 1)
	kv := NewKVStore(applyCh, nil)
	t.Cleanup(func() { close(applyCh) })
	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 1, Command: []byte("not a command")}

	select {
	case err := <-kv.FatalErrors():
		if err == nil {
			t.Fatal("fatal error was nil")
		}
	case <-time.After(time.Second):
		t.Fatal("malformed replicated command did not report a fatal error")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := kv.WaitForApplyContext(ctx, 1); err == nil {
		t.Fatal("wait succeeded after state-machine failure")
	}
}
