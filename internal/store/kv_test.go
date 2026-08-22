package store

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"sync"
	"testing"
	"time"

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

func decodeSnapshot(t *testing.T, data []byte) map[string]string {
	t.Helper()
	var db map[string]string
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&db); err != nil {
		t.Fatalf("decode snapshot: %v", err)
	}
	return db
}

func TestApplyPutDeleteAndSnapshotRestore(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 3)
	kv := NewKVStore(applyCh, nil)
	t.Cleanup(func() { close(applyCh) })

	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 1, Command: Op{Operation: "PUT", Key: "a", Value: "one"}}
	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 2, Command: Op{Operation: "PUT", Key: "b", Value: "two"}}
	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 3, Command: Op{Operation: "DELETE", Key: "a"}}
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
	restored.RestoreFromSnapshot(kv.Snapshot())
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
			Command: Op{
				Operation: "PUT",
				Key:       fmt.Sprintf("key-%03d", index),
				Value:     fmt.Sprintf("value-%03d", index),
			},
		}
	}

	waitForApply(t, kv, 100)

	select {
	case snapshot := <-snapshotter.snapshots:
		if snapshot.index != 100 {
			t.Fatalf("snapshot index = %d; want 100", snapshot.index)
		}
		db := decodeSnapshot(t, snapshot.data)
		if len(db) != 100 {
			t.Fatalf("snapshot contains %d keys; want 100", len(db))
		}
		if got := db["key-100"]; got != "value-100" {
			t.Fatalf("snapshot key-100 = %q; want %q", got, "value-100")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot was not delivered; apply loop may be deadlocked")
	}
}

func TestApplySnapshotMessageReplacesState(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 2)
	kv := NewKVStore(applyCh, nil)
	t.Cleanup(func() { close(applyCh) })

	applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: 1, Command: Op{Operation: "PUT", Key: "old", Value: "value"}}
	waitForApply(t, kv, 1)

	var data bytes.Buffer
	if err := gob.NewEncoder(&data).Encode(map[string]string{"new": "state"}); err != nil {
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
			Command: Op{
				Operation: "PUT",
				Key:       "shared",
				Value:     fmt.Sprintf("value-%03d", index),
			},
		}
	}
	waitForApply(t, kv, 200)
	close(readersDone)
	readers.Wait()

	if value, ok := kv.Get("shared"); !ok || value != "value-200" {
		t.Fatalf("Get(shared) = %q, %v; want %q, true", value, ok, "value-200")
	}
}
