package store

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"sync"
	"time"

	"github.com/ayushk-1801/PercolateDB/internal/raft"
)

type Op struct {
	Operation string
	Key       string
	Value     string
}

type Snapshotter interface {
	Snapshot(index int, snapshot []byte)
}

type KVStore struct {
	mu sync.RWMutex
	db map[string]string

	applyCh <-chan raft.ApplyMsg
	node    Snapshotter

	lastApplied int
	applyCond   *sync.Cond
}

func NewKVStore(applyCh <-chan raft.ApplyMsg, node Snapshotter) *KVStore {
	kv := &KVStore{
		db:      make(map[string]string),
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
	if err := enc.Encode(kv.db); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVStore) RestoreFromSnapshot(data []byte) {
	var db map[string]string
	dec := gob.NewDecoder(bytes.NewBuffer(data))
	if err := dec.Decode(&db); err != nil {
		panic(err)
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.restoreFromSnapshotLocked(db)
}

func (kv *KVStore) restoreFromSnapshotLocked(db map[string]string) {
	kv.db = db
}

func (kv *KVStore) readApplyCh() {
	for msg := range kv.applyCh {
		if !msg.CommandValid {
			if len(msg.Data) > 0 {
				kv.mu.Lock()
				var db map[string]string
				dec := gob.NewDecoder(bytes.NewBuffer(msg.Data))
				if err := dec.Decode(&db); err != nil {
					kv.mu.Unlock()
					panic(err)
				}
				kv.restoreFromSnapshotLocked(db)
				kv.lastApplied = msg.CommandIndex
				kv.applyCond.Broadcast()
				kv.mu.Unlock()
			}
			continue
		}

		op, ok := msg.Command.(Op)
		if ok {
			var snapshotData []byte
			kv.mu.Lock()
			switch op.Operation {
			case "PUT":
				kv.db[op.Key] = op.Value
			case "DELETE":
				delete(kv.db, op.Key)
			}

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
