package integration

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ayushk-1801/PercolateDB/internal/command"
	"github.com/ayushk-1801/PercolateDB/internal/raft"
	"github.com/ayushk-1801/PercolateDB/internal/store"
)

type memoryStorage struct{}

func (memoryStorage) AppendLog([]byte) error                       { return nil }
func (memoryStorage) Sync() error                                  { return nil }
func (memoryStorage) ReadLogRange(int, int) ([][]byte, error)      { return nil, nil }
func (memoryStorage) SaveSnapshot([]byte, []byte) error            { return nil }
func (memoryStorage) SaveMeta([]byte) error                        { return nil }
func (memoryStorage) ReplaceState([]byte, []byte, [][]byte) error  { return nil }
func (memoryStorage) ClearLog() error                              { return nil }
func (memoryStorage) HasData() bool                                { return false }
func (memoryStorage) ReadState() ([]byte, []byte, [][]byte, error) { return nil, nil, nil, nil }

type inMemoryTransport struct {
	mu        sync.RWMutex
	nodes     map[int]*raft.ConsensusModule
	isolation map[int]bool
}

func newInMemoryTransport() *inMemoryTransport {
	return &inMemoryTransport{
		nodes:     make(map[int]*raft.ConsensusModule),
		isolation: make(map[int]bool),
	}
}

func (t *inMemoryTransport) isolate(nodeID int, isolated bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.isolation[nodeID] = isolated
}

func (t *inMemoryTransport) target(from, to int) (*raft.ConsensusModule, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.isolation[from] || t.isolation[to] {
		return nil, fmt.Errorf("link between %d and %d is unavailable", from, to)
	}
	target := t.nodes[to]
	if target == nil {
		return nil, fmt.Errorf("node %d is unavailable", to)
	}
	return target, nil
}

func (t *inMemoryTransport) SendRequestVote(peerID int, args raft.RequestVoteArgs, reply *raft.RequestVoteReply) error {
	target, err := t.target(args.CandidateID, peerID)
	if err != nil {
		return err
	}
	return target.RequestVote(args, reply)
}

func (t *inMemoryTransport) SendAppendEntries(peerID int, args raft.AppendEntriesArgs, reply *raft.AppendEntriesReply) error {
	target, err := t.target(args.LeaderID, peerID)
	if err != nil {
		return err
	}
	return target.AppendEntries(args, reply)
}

func (t *inMemoryTransport) SendInstallSnapshot(peerID int, args raft.InstallSnapshotArgs, reply *raft.InstallSnapshotReply) error {
	target, err := t.target(args.LeaderId, peerID)
	if err != nil {
		return err
	}
	return target.InstallSnapshot(args, reply)
}

type testNode struct {
	cm *raft.ConsensusModule
	kv *store.KVStore
}

type testCluster struct {
	transport *inMemoryTransport
	nodes     map[int]testNode
}

func newTestCluster(t *testing.T, count int) *testCluster {
	t.Helper()
	transport := newInMemoryTransport()
	cluster := &testCluster{
		transport: transport,
		nodes:     make(map[int]testNode, count),
	}
	for nodeID := 0; nodeID < count; nodeID++ {
		peers := make([]int, 0, count-1)
		for peerID := 0; peerID < count; peerID++ {
			if peerID != nodeID {
				peers = append(peers, peerID)
			}
		}
		applyCh := make(chan raft.ApplyMsg, 1024)
		cm := raft.NewConsensusModule(nodeID, peers, transport, memoryStorage{}, applyCh)
		cluster.nodes[nodeID] = testNode{cm: cm, kv: store.NewKVStore(applyCh, cm)}
		transport.nodes[nodeID] = cm
	}
	t.Cleanup(func() {
		for _, node := range cluster.nodes {
			node.cm.Kill()
		}
	})
	return cluster
}

func (c *testCluster) leader(excluded int) (int, bool) {
	for nodeID, node := range c.nodes {
		if nodeID == excluded {
			continue
		}
		_, _, isLeader, _ := node.cm.GetState()
		if isLeader {
			return nodeID, true
		}
	}
	return 0, false
}

func (c *testCluster) waitForLeader(t *testing.T, excluded int) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if leader, ok := c.leader(excluded); ok {
			if _, err := c.nodes[leader].cm.ReadBarrier(); err == nil {
				return leader
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for leader excluding node %d", excluded)
	return 0
}

func submitMutation(t *testing.T, node testNode, mutation command.Mutation) {
	t.Helper()
	encoded, err := command.EncodeMutation(mutation)
	if err != nil {
		t.Fatalf("encode mutation: %v", err)
	}
	index, _, isLeader := node.cm.Submit(encoded)
	if !isLeader {
		t.Fatal("submit to leader was rejected")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := node.kv.WaitForMutationResult(ctx, index); err != nil {
		t.Fatalf("wait for mutation result at index %d: %v", index, err)
	}
}

func TestRawKVRecoversFromLeaderPartitionAndSnapshotCatchup(t *testing.T) {
	cluster := newTestCluster(t, 3)
	initialLeader := cluster.waitForLeader(t, -1)

	submitMutation(t, cluster.nodes[initialLeader], command.Mutation{
		ClientID:  7,
		Sequence:  1,
		Operation: command.Put,
		Key:       "dedup-key",
		Value:     "original",
	})

	cluster.transport.isolate(initialLeader, true)
	newLeader := cluster.waitForLeader(t, initialLeader)
	submitMutation(t, cluster.nodes[newLeader], command.Mutation{
		ClientID:  7,
		Sequence:  1,
		Operation: command.Put,
		Key:       "dedup-key",
		Value:     "duplicate",
	})
	if value, ok := cluster.nodes[newLeader].kv.Get("dedup-key"); !ok || value != "original" {
		t.Fatalf("deduplicated value = %q, %v; want %q, true", value, ok, "original")
	}

	for sequence := uint64(2); sequence <= 110; sequence++ {
		submitMutation(t, cluster.nodes[newLeader], command.Mutation{
			ClientID:  7,
			Sequence:  sequence,
			Operation: command.Put,
			Key:       fmt.Sprintf("key-%03d", sequence),
			Value:     "value",
		})
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cluster.nodes[newLeader].cm.GetStats().LastIncludedIndex > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if cluster.nodes[newLeader].cm.GetStats().LastIncludedIndex == 0 {
		t.Fatal("leader did not compact after the snapshot threshold")
	}

	cluster.transport.isolate(initialLeader, false)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if value, ok := cluster.nodes[initialLeader].kv.Get("key-110"); ok && value == "value" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("isolated follower did not catch up from the leader snapshot")
}
