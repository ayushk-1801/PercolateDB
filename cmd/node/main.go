package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ayushk-1801/PercolateDB/internal/command"
	"github.com/ayushk-1801/PercolateDB/internal/raft"
	"github.com/ayushk-1801/PercolateDB/internal/store"
	"github.com/ayushk-1801/PercolateDB/internal/transport"
)

type DiskStorage struct {
	mu           sync.Mutex
	nodeID       int
	wal          *raft.WAL
	walPath      string
	snapshotPath string
}

type diskStateManifest struct {
	Meta         []byte
	SnapshotFile string
	WALFile      string
}

func NewDiskStorage(nodeID int) (*DiskStorage, error) {
	ds := &DiskStorage{
		nodeID:       nodeID,
		walPath:      fmt.Sprintf("node_%d_raft_wal.bin", nodeID),
		snapshotPath: fmt.Sprintf("node_%d_raft_snapshot.bin", nodeID),
	}

	if manifest, ok := ds.readManifest(); ok {
		if manifest.WALFile != "" {
			ds.walPath = manifest.WALFile
		}
		if manifest.SnapshotFile != "" {
			ds.snapshotPath = manifest.SnapshotFile
		}
	}

	wal, err := raft.NewWAL(ds.walPath)
	if err != nil {
		return nil, fmt.Errorf("open raft WAL: %w", err)
	}
	ds.wal = wal
	return ds, nil
}

func (d *DiskStorage) getFilename(k string) string {
	return fmt.Sprintf("node_%d_%s.bin", d.nodeID, k)
}

func (d *DiskStorage) statePath() string {
	return d.getFilename("raft_state")
}

func (d *DiskStorage) versionedPath(kind string) string {
	return fmt.Sprintf("node_%d_%s_%d.bin", d.nodeID, kind, time.Now().UnixNano())
}

func (d *DiskStorage) manifestBytes(meta []byte, snapshotPath string, walPath string) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(diskStateManifest{
		Meta:         meta,
		SnapshotFile: snapshotPath,
		WALFile:      walPath,
	}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func atomicWriteFile(path string, data []byte) error {
	tmpPath := fmt.Sprintf("%s.tmp.%d", path, time.Now().UnixNano())
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func writeWALFile(path string, entries [][]byte) error {
	tmpPath := fmt.Sprintf("%s.tmp.%d", path, time.Now().UnixNano())
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		var sz [4]byte
		binary.BigEndian.PutUint32(sz[:], uint32(len(entry)))
		if _, err := f.Write(sz[:]); err != nil {
			f.Close()
			return err
		}
		if _, err := f.Write(entry); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func loadWALFile(path string) ([][]byte, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	if _, err := f.Seek(0, 0); err != nil {
		return nil, err
	}

	var entries [][]byte
	for {
		var sz [4]byte
		if _, err := io.ReadFull(f, sz[:]); err != nil {
			if err == io.EOF {
				break
			}
			if err == io.ErrUnexpectedEOF {
				break
			}
			return nil, err
		}
		length := binary.BigEndian.Uint32(sz[:])
		data := make([]byte, length)
		if _, err := io.ReadFull(f, data); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return nil, err
		}
		entries = append(entries, data)
	}

	return entries, nil
}

func (d *DiskStorage) readManifest() (diskStateManifest, bool) {
	raw, err := os.ReadFile(d.statePath())
	if err != nil {
		return diskStateManifest{}, false
	}

	var manifest diskStateManifest
	if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&manifest); err != nil || manifest.Meta == nil {
		return diskStateManifest{
			Meta:         raw,
			SnapshotFile: d.getFilename("raft_snapshot"),
			WALFile:      d.getFilename("raft_wal"),
		}, true
	}
	return manifest, true
}

func (d *DiskStorage) AppendLog(entry []byte) error {
	return d.wal.AppendLog(entry)
}

func (d *DiskStorage) Sync() error {
	return d.wal.Sync()
}

func (d *DiskStorage) ReadLogRange(start, end int) ([][]byte, error) {
	return d.wal.ReadLogRange(start, end)
}

func (d *DiskStorage) SaveSnapshot(meta []byte, data []byte) error {
	d.mu.Lock()
	logs, err := d.wal.Load()
	if err != nil {
		d.mu.Unlock()
		return err
	}
	defer d.mu.Unlock()
	return d.replaceStateLocked(meta, data, logs)
}

func (d *DiskStorage) SaveMeta(meta []byte) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	manifestData, err := d.manifestBytes(meta, d.snapshotPath, d.walPath)
	if err != nil {
		return err
	}
	return atomicWriteFile(d.statePath(), manifestData)
}

func (d *DiskStorage) replaceStateLocked(meta []byte, snapshot []byte, logs [][]byte) error {
	newSnapshotPath := d.versionedPath("raft_snapshot")
	newWALPath := d.versionedPath("raft_wal")

	if err := atomicWriteFile(newSnapshotPath, snapshot); err != nil {
		return err
	}
	if err := writeWALFile(newWALPath, logs); err != nil {
		return err
	}
	newWAL, err := raft.NewWAL(newWALPath)
	if err != nil {
		return err
	}

	manifestData, err := d.manifestBytes(meta, newSnapshotPath, newWALPath)
	if err != nil {
		newWAL.Close()
		return err
	}
	if err := atomicWriteFile(d.statePath(), manifestData); err != nil {
		newWAL.Close()
		return err
	}

	oldWALPath := d.walPath
	oldSnapshotPath := d.snapshotPath
	oldWAL := d.wal
	d.wal = newWAL
	d.walPath = newWALPath
	d.snapshotPath = newSnapshotPath

	if oldWAL != nil {
		oldWAL.Close()
	}
	if oldWALPath != "" && oldWALPath != newWALPath {
		_ = os.Remove(oldWALPath)
	}
	if oldSnapshotPath != "" && oldSnapshotPath != newSnapshotPath {
		_ = os.Remove(oldSnapshotPath)
	}
	return nil
}

func (d *DiskStorage) ReplaceState(meta []byte, snapshot []byte, logs [][]byte) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.replaceStateLocked(meta, snapshot, logs)
}

func (d *DiskStorage) ClearLog() error {
	return d.wal.ClearLog()
}

func (d *DiskStorage) ReadState() (meta []byte, snap []byte, logs [][]byte, err error) {
	d.mu.Lock()
	manifest, ok := d.readManifest()
	d.mu.Unlock()
	if !ok {
		logs, err = d.wal.Load()
		return nil, nil, logs, err
	}

	meta = append([]byte(nil), manifest.Meta...)
	if manifest.SnapshotFile != "" {
		snap, err = os.ReadFile(manifest.SnapshotFile)
		if err != nil && !os.IsNotExist(err) {
			return nil, nil, nil, err
		}
	}
	logs, err = loadWALFile(manifest.WALFile)
	return meta, snap, logs, err
}

func (d *DiskStorage) HasData() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, path := range []string{d.statePath(), d.walPath, d.snapshotPath} {
		info, err := os.Stat(path)
		if err == nil && info.Size() > 0 {
			return true
		}
	}
	return false
}

type HTTPServer struct {
	node                *raft.ConsensusModule
	kv                  *store.KVStore
	peerClientAddresses map[int]string
}

const (
	clientIDHeader = "X-Percolate-Client-ID"
	sequenceHeader = "X-Percolate-Sequence"
)

func mutationIdentity(r *http.Request) (uint64, uint64, error) {
	clientID, err := strconv.ParseUint(r.Header.Get(clientIDHeader), 10, 64)
	if err != nil || clientID == 0 {
		return 0, 0, fmt.Errorf("%s must be a non-zero unsigned integer", clientIDHeader)
	}
	sequence, err := strconv.ParseUint(r.Header.Get(sequenceHeader), 10, 64)
	if err != nil || sequence == 0 {
		return 0, 0, fmt.Errorf("%s must be a non-zero unsigned integer", sequenceHeader)
	}
	return clientID, sequence, nil
}

func (s *HTTPServer) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	stats := s.node.GetStats()
	if err := json.NewEncoder(w).Encode(stats); err != nil {
		log.Printf("encode stats response: %v", err)
	}
}

func (s *HTTPServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *HTTPServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	stats := s.node.GetStats()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprint(w, "# HELP percolated_raft_term Current Raft term.\n")
	fmt.Fprint(w, "# TYPE percolated_raft_term gauge\n")
	fmt.Fprintf(w, "percolated_raft_term %d\n", stats.Term)
	fmt.Fprint(w, "# HELP percolated_raft_commit_index Current committed Raft index.\n")
	fmt.Fprint(w, "# TYPE percolated_raft_commit_index gauge\n")
	fmt.Fprintf(w, "percolated_raft_commit_index %d\n", stats.CommitIndex)
	fmt.Fprint(w, "# HELP percolated_raft_last_applied Current applied Raft index.\n")
	fmt.Fprint(w, "# TYPE percolated_raft_last_applied gauge\n")
	fmt.Fprintf(w, "percolated_raft_last_applied %d\n", stats.LastApplied)
}

func (s *HTTPServer) handleKV(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(r.URL.Path, "/")
	if len(parts) < 3 {
		http.Error(w, "Invalid path", http.StatusBadRequest)
		return
	}
	key := parts[2]

	_, _, isLeader, leaderId := s.node.GetState()
	if !isLeader {
		leaderAddr, ok := s.peerClientAddresses[leaderId]
		if !ok {
			http.Error(w, "Leader unknown", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Location", fmt.Sprintf("http://%s/kv/%s", leaderAddr, key))
		w.WriteHeader(http.StatusTemporaryRedirect)
		return
	}

	if r.Method == http.MethodGet {
		readIndex, err := s.node.ReadBarrier()
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := s.kv.WaitForApplyContext(ctx, readIndex); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}

		val, ok := s.kv.Get(key)
		if !ok {
			http.Error(w, "Key not found", http.StatusNotFound)
			return
		}
		w.Write([]byte(val))
		return
	}

	clientID, sequence, err := mutationIdentity(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	mutation := command.Mutation{
		ClientID: clientID,
		Sequence: sequence,
		Key:      key,
	}

	if r.Method == http.MethodPost {
		var body struct{ Value string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "Invalid JSON", http.StatusBadRequest)
			return
		}
		mutation.Operation = command.Put
		mutation.Value = body.Value
	} else if r.Method == http.MethodDelete {
		mutation.Operation = command.Delete
	} else {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	encodedMutation, err := command.EncodeMutation(mutation)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	index, _, isLeader := s.node.Submit(encodedMutation)
	if !isLeader {
		http.Error(w, "Leadership lost", http.StatusServiceUnavailable)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := s.kv.WaitForApplyContext(ctx, index); err != nil {
		_, _, isLeader, _ := s.node.GetState()
		if !isLeader {
			http.Error(w, "Leadership lost before apply", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, err.Error(), http.StatusGatewayTimeout)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(fmt.Sprintf("Applied at index %d", index)))
}

type nodeConfig struct {
	id                  int
	clientAddr          string
	raftAddr            string
	adminAddr           string
	metricsAddr         string
	raftPeerAddresses   map[int]string
	clientPeerAddresses map[int]string
	peerIDs             []int
	transport           string
	shutdownTimeout     time.Duration
}

type shutdownFunc func(context.Context) error

type nodeRuntime struct {
	cm            *raft.ConsensusModule
	publicStops   []shutdownFunc
	raftStop      shutdownFunc
	serveErrors   chan error
	shutdownOnce  sync.Once
	shutdownError error
}

func (n *nodeRuntime) shutdown(ctx context.Context) error {
	n.shutdownOnce.Do(func() {
		var errs []error
		for index := len(n.publicStops) - 1; index >= 0; index-- {
			if err := n.publicStops[index](ctx); err != nil {
				errs = append(errs, err)
			}
		}
		if n.cm != nil {
			n.cm.Kill()
		}
		if n.raftStop != nil {
			if err := n.raftStop(ctx); err != nil {
				errs = append(errs, err)
			}
		}
		n.shutdownError = errors.Join(errs...)
	})
	return n.shutdownError
}

func startHTTPService(name, address string, handler http.Handler, serveErrors chan<- error) (shutdownFunc, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen for %s on %s: %w", name, address, err)
	}

	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			reportServeError(serveErrors, fmt.Errorf("%s server: %w", name, err))
		}
	}()

	return func(ctx context.Context) error {
		if err := server.Shutdown(ctx); err != nil {
			return fmt.Errorf("shutdown %s server: %w", name, err)
		}
		return nil
	}, nil
}

func startGRPCService(name, address string, grpcTransport *transport.GrpcTransport, serveErrors chan<- error) (shutdownFunc, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen for %s on %s: %w", name, address, err)
	}

	server := grpcTransport.NewServer()
	go func() {
		if err := server.Serve(listener); err != nil {
			reportServeError(serveErrors, fmt.Errorf("%s server: %w", name, err))
		}
	}()

	return func(ctx context.Context) error {
		done := make(chan struct{})
		go func() {
			server.GracefulStop()
			close(done)
		}()

		select {
		case <-done:
			return nil
		case <-ctx.Done():
			server.Stop()
			return fmt.Errorf("shutdown %s server: %w", name, ctx.Err())
		}
	}, nil
}

func reportServeError(serveErrors chan<- error, err error) {
	select {
	case serveErrors <- err:
	default:
		log.Printf("server error after shutdown began: %v", err)
	}
}

func parsePeerAddresses(raw string) (map[int]string, []int, error) {
	peers := make(map[int]string)
	if raw == "" {
		return peers, nil, nil
	}

	for _, item := range strings.Split(raw, ",") {
		parts := strings.SplitN(item, ":", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return nil, nil, fmt.Errorf("invalid peer address %q; want nodeID:host:port", item)
		}
		peerID, err := strconv.Atoi(parts[0])
		if err != nil || peerID < 0 {
			return nil, nil, fmt.Errorf("invalid peer node ID %q", parts[0])
		}
		if _, exists := peers[peerID]; exists {
			return nil, nil, fmt.Errorf("duplicate peer node ID %d", peerID)
		}
		if _, err := net.ResolveTCPAddr("tcp", parts[1]); err != nil {
			return nil, nil, fmt.Errorf("invalid address for peer %d: %w", peerID, err)
		}
		peers[peerID] = parts[1]
	}

	peerIDs := make([]int, 0, len(peers))
	for peerID := range peers {
		peerIDs = append(peerIDs, peerID)
	}
	return peers, peerIDs, nil
}

func validateNodeConfig(config nodeConfig) error {
	if config.id < 0 {
		return errors.New("node ID must be non-negative")
	}
	if config.transport != "rpc" && config.transport != "grpc" {
		return fmt.Errorf("unsupported transport %q; want rpc or grpc", config.transport)
	}
	if config.shutdownTimeout <= 0 {
		return errors.New("shutdown timeout must be positive")
	}

	addresses := map[string]string{
		"client":  config.clientAddr,
		"raft":    config.raftAddr,
		"admin":   config.adminAddr,
		"metrics": config.metricsAddr,
	}
	seenAddresses := make(map[string]string)
	for name, address := range addresses {
		if address == "" {
			return fmt.Errorf("%s address is required", name)
		}
		if _, err := net.ResolveTCPAddr("tcp", address); err != nil {
			return fmt.Errorf("invalid %s address %q: %w", name, address, err)
		}
		if other, exists := seenAddresses[address]; exists {
			return fmt.Errorf("%s and %s addresses must be distinct", other, name)
		}
		seenAddresses[address] = name
	}

	for _, peerID := range config.peerIDs {
		if peerID == config.id {
			return fmt.Errorf("peer list must not include local node %d", config.id)
		}
		if _, ok := config.raftPeerAddresses[peerID]; !ok {
			return fmt.Errorf("missing Raft address for peer %d", peerID)
		}
		if _, ok := config.clientPeerAddresses[peerID]; !ok {
			return fmt.Errorf("missing client address for peer %d", peerID)
		}
	}
	for peerID := range config.clientPeerAddresses {
		if _, ok := config.raftPeerAddresses[peerID]; !ok {
			return fmt.Errorf("client address configured for unknown peer %d", peerID)
		}
	}
	return nil
}

func runNode(ctx context.Context, config nodeConfig) error {
	runtime, err := newNodeRuntime(config)
	if err != nil {
		return err
	}

	select {
	case err := <-runtime.serveErrors:
		shutdownCtx, cancel := context.WithTimeout(context.Background(), config.shutdownTimeout)
		defer cancel()
		return errors.Join(err, runtime.shutdown(shutdownCtx))
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), config.shutdownTimeout)
		defer cancel()
		return runtime.shutdown(shutdownCtx)
	}
}

func newNodeRuntime(config nodeConfig) (*nodeRuntime, error) {
	if err := validateNodeConfig(config); err != nil {
		return nil, err
	}

	var grpcTransport *transport.GrpcTransport
	var raftTransport raft.Transporter
	if config.transport == "grpc" {
		grpcTransport = transport.NewGrpcTransport(config.raftPeerAddresses)
		raftTransport = grpcTransport
	} else {
		raftTransport = transport.NewNetworkTransport(config.raftPeerAddresses)
	}

	storage, err := NewDiskStorage(config.id)
	if err != nil {
		return nil, err
	}
	applyCh := make(chan raft.ApplyMsg, 100)
	cm := raft.NewConsensusModule(config.id, config.peerIDs, raftTransport, storage, applyCh)
	kv := store.NewKVStore(applyCh, cm)
	runtime := &nodeRuntime{
		cm:          cm,
		serveErrors: make(chan error, 4),
	}

	shutdownOnError := func(err error) (*nodeRuntime, error) {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), config.shutdownTimeout)
		defer cancel()
		return nil, errors.Join(err, runtime.shutdown(shutdownCtx))
	}

	if config.transport == "grpc" {
		grpcTransport.SetCM(cm)
		runtime.raftStop, err = startGRPCService("Raft gRPC", config.raftAddr, grpcTransport, runtime.serveErrors)
	} else {
		rpcServer := rpc.NewServer()
		if err := rpcServer.Register(transport.NewRPCProxy(cm)); err != nil {
			return shutdownOnError(fmt.Errorf("register Raft RPC service: %w", err))
		}
		raftMux := http.NewServeMux()
		raftMux.Handle(rpc.DefaultRPCPath, rpcServer)
		runtime.raftStop, err = startHTTPService("Raft RPC", config.raftAddr, raftMux, runtime.serveErrors)
	}
	if err != nil {
		return shutdownOnError(err)
	}

	httpServer := &HTTPServer{
		node:                cm,
		kv:                  kv,
		peerClientAddresses: config.clientPeerAddresses,
	}
	clientMux := http.NewServeMux()
	clientMux.HandleFunc("/kv/", httpServer.handleKV)
	clientStop, err := startHTTPService("client", config.clientAddr, clientMux, runtime.serveErrors)
	if err != nil {
		return shutdownOnError(err)
	}
	runtime.publicStops = append(runtime.publicStops, clientStop)

	adminMux := http.NewServeMux()
	adminMux.HandleFunc("/stats", httpServer.handleStats)
	adminMux.HandleFunc("/healthz", httpServer.handleHealth)
	adminMux.HandleFunc("/readyz", httpServer.handleHealth)
	adminStop, err := startHTTPService("admin", config.adminAddr, adminMux, runtime.serveErrors)
	if err != nil {
		return shutdownOnError(err)
	}
	runtime.publicStops = append(runtime.publicStops, adminStop)

	metricsMux := http.NewServeMux()
	metricsMux.HandleFunc("/metrics", httpServer.handleMetrics)
	metricsStop, err := startHTTPService("metrics", config.metricsAddr, metricsMux, runtime.serveErrors)
	if err != nil {
		return shutdownOnError(err)
	}
	runtime.publicStops = append(runtime.publicStops, metricsStop)

	return runtime, nil
}

func parseNodeConfig() (nodeConfig, error) {
	id := flag.Int("id", -1, "Node ID")
	clientAddr := flag.String("client-addr", "", "Client API listen address, for example :8080")
	raftAddr := flag.String("raft-addr", "", "Raft RPC listen address, for example :9080")
	adminAddr := flag.String("admin-addr", "", "Admin API listen address, for example :10080")
	metricsAddr := flag.String("metrics-addr", "", "Metrics listen address, for example :11080")
	legacyPort := flag.String("port", "", "Deprecated: client API port; use -client-addr")
	legacyRPCPort := flag.String("rpc-port", "", "Deprecated: Raft RPC port; use -raft-addr")
	peersFlag := flag.String("peers", "", "Comma-separated Raft peer nodeID:host:port")
	clientPeersFlag := flag.String("client-peers", "", "Comma-separated client peer nodeID:host:port")
	transportType := flag.String("transport", "rpc", "Raft transport: rpc or grpc")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "Graceful shutdown timeout")
	flag.Parse()

	if *clientAddr == "" && *legacyPort != "" {
		*clientAddr = ":" + *legacyPort
	}
	if *raftAddr == "" && *legacyRPCPort != "" {
		*raftAddr = ":" + *legacyRPCPort
	}

	raftPeers, peerIDs, err := parsePeerAddresses(*peersFlag)
	if err != nil {
		return nodeConfig{}, err
	}
	clientPeers, _, err := parsePeerAddresses(*clientPeersFlag)
	if err != nil {
		return nodeConfig{}, fmt.Errorf("parse client peers: %w", err)
	}

	config := nodeConfig{
		id:                  *id,
		clientAddr:          *clientAddr,
		raftAddr:            *raftAddr,
		adminAddr:           *adminAddr,
		metricsAddr:         *metricsAddr,
		raftPeerAddresses:   raftPeers,
		clientPeerAddresses: clientPeers,
		peerIDs:             peerIDs,
		transport:           *transportType,
		shutdownTimeout:     *shutdownTimeout,
	}
	return config, validateNodeConfig(config)
}

func main() {
	config, err := parseNodeConfig()
	if err != nil {
		log.Printf("invalid node configuration: %v", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runNode(ctx, config); err != nil {
		log.Printf("node stopped with error: %v", err)
		os.Exit(1)
	}
}
