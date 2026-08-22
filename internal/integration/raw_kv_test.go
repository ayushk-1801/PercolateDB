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

type memoryStorage struct {
	mu   sync.Mutex
	meta []byte
	snap []byte
	logs [][]byte
}

func copyBytes(data []byte) []byte { return append([]byte(nil), data...) }

func copyLogs(logs [][]byte) [][]byte {
	copied := make([][]byte, len(logs))
	for index, entry := range logs {
		copied[index] = copyBytes(entry)
	}
	return copied
}

func (s *memoryStorage) AppendLog(entry []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logs = append(s.logs, copyBytes(entry))
	return nil
}

func (*memoryStorage) Sync() error { return nil }

func (s *memoryStorage) ReadLogRange(start, end int) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if start < 0 {
		start = 0
	}
	if end > len(s.logs) {
		end = len(s.logs)
	}
	if start > end {
		return nil, nil
	}
	return copyLogs(s.logs[start:end]), nil
}

func (s *memoryStorage) SaveSnapshot(meta, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.meta = copyBytes(meta)
	s.snap = copyBytes(data)
	return nil
}

func (s *memoryStorage) SaveMeta(meta []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.meta = copyBytes(meta)
	return nil
}

func (s *memoryStorage) ReplaceState(meta, snapshot []byte, logs [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.meta = copyBytes(meta)
	s.snap = copyBytes(snapshot)
	s.logs = copyLogs(logs)
	return nil
}

func (s *memoryStorage) ClearLog() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logs = nil
	return nil
}

func (s *memoryStorage) HasData() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.meta) > 0 || len(s.snap) > 0 || len(s.logs) > 0
}

func (s *memoryStorage) ReadState() ([]byte, []byte, [][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return copyBytes(s.meta), copyBytes(s.snap), copyLogs(s.logs), nil
}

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

func (t *inMemoryTransport) setNode(nodeID int, node *raft.ConsensusModule) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nodes[nodeID] = node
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
	storages  map[int]*memoryStorage
	peers     map[int][]int
}

func newTestCluster(t *testing.T, count int) *testCluster {
	t.Helper()
	transport := newInMemoryTransport()
	cluster := &testCluster{
		transport: transport,
		nodes:     make(map[int]testNode, count),
		storages:  make(map[int]*memoryStorage, count),
		peers:     make(map[int][]int, count),
	}
	for nodeID := 0; nodeID < count; nodeID++ {
		peers := make([]int, 0, count-1)
		for peerID := 0; peerID < count; peerID++ {
			if peerID != nodeID {
				peers = append(peers, peerID)
			}
		}
		cluster.peers[nodeID] = peers
		cluster.storages[nodeID] = &memoryStorage{}
		cluster.startNode(nodeID)
	}
	t.Cleanup(func() {
		for _, node := range cluster.nodes {
			node.cm.Kill()
		}
	})
	return cluster
}

func (c *testCluster) startNode(nodeID int) {
	applyCh := make(chan raft.ApplyMsg, 1024)
	cm := raft.NewConsensusModule(nodeID, c.peers[nodeID], c.transport, c.storages[nodeID], applyCh)
	c.nodes[nodeID] = testNode{cm: cm, kv: store.NewKVStore(applyCh, cm)}
	c.transport.setNode(nodeID, cm)
}

func (c *testCluster) restartNode(nodeID int) {
	c.nodes[nodeID].cm.Kill()
	c.startNode(nodeID)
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

func TestRawKVSurvivesLeaderKillFollowerRestartAndSnapshotCatchup(t *testing.T) {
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
	cluster.nodes[initialLeader].cm.Kill()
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

	// The killed leader comes back as a follower using exactly the persisted
	// storage from before the outage. It must recover and then install the
	// compacted leader snapshot rather than replaying an unsafe duplicate.
	cluster.transport.isolate(initialLeader, false)
	cluster.restartNode(initialLeader)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if value, ok := cluster.nodes[initialLeader].kv.Get("key-110"); ok && value == "value" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("isolated follower did not catch up from the leader snapshot")
}
