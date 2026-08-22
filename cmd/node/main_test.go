package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ayushk-1801/PercolateDB/internal/transport"
)

func TestParsePeerAddresses(t *testing.T) {
	peers, peerIDs, err := parsePeerAddresses("1:127.0.0.1:9081,2:[::1]:9082")
	if err != nil {
		t.Fatalf("parsePeerAddresses returned error: %v", err)
	}
	if len(peerIDs) != 2 {
		t.Fatalf("peer IDs = %v; want two IDs", peerIDs)
	}
	if peers[1] != "127.0.0.1:9081" || peers[2] != "[::1]:9082" {
		t.Fatalf("parsed peers = %#v", peers)
	}
}

func TestParsePeerAddressesRejectsInvalidInput(t *testing.T) {
	for _, raw := range []string{
		"1",
		"node:127.0.0.1:9081",
		"1:127.0.0.1:9081,1:127.0.0.1:9082",
		"1:not a network address",
	} {
		t.Run(raw, func(t *testing.T) {
			if _, _, err := parsePeerAddresses(raw); err == nil {
				t.Fatalf("parsePeerAddresses(%q) succeeded; want error", raw)
			}
		})
	}
}

func TestValidateNodeConfig(t *testing.T) {
	valid := nodeConfig{
		id:                  0,
		clientAddr:          "127.0.0.1:8080",
		raftAddr:            "127.0.0.1:9080",
		adminAddr:           "127.0.0.1:10080",
		metricsAddr:         "127.0.0.1:11080",
		raftPeerAddresses:   map[int]string{1: "127.0.0.1:9081"},
		clientPeerAddresses: map[int]string{1: "127.0.0.1:8081"},
		peerIDs:             []int{1},
		transport:           "grpc",
		shutdownTimeout:     time.Second,
	}
	if err := validateNodeConfig(valid); err != nil {
		t.Fatalf("validateNodeConfig(valid) = %v", err)
	}

	missingClientPeer := valid
	missingClientPeer.clientPeerAddresses = map[int]string{}
	if err := validateNodeConfig(missingClientPeer); err == nil {
		t.Fatal("validateNodeConfig accepted a missing client peer address")
	}

	duplicateAddress := valid
	duplicateAddress.metricsAddr = duplicateAddress.clientAddr
	if err := validateNodeConfig(duplicateAddress); err == nil {
		t.Fatal("validateNodeConfig accepted duplicate listener addresses")
	}
}

func TestHTTPAndGRPCServicesShutdown(t *testing.T) {
	serveErrors := make(chan error, 2)
	httpStop, err := startHTTPService("test HTTP", "127.0.0.1:0", http.NewServeMux(), serveErrors)
	if err != nil {
		t.Fatalf("start HTTP service: %v", err)
	}
	grpcStop, err := startGRPCService("test gRPC", "127.0.0.1:0", transport.NewGrpcTransport(nil), serveErrors)
	if err != nil {
		t.Fatalf("start gRPC service: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := httpStop(ctx); err != nil {
		t.Fatalf("shutdown HTTP service: %v", err)
	}
	if err := grpcStop(ctx); err != nil {
		t.Fatalf("shutdown gRPC service: %v", err)
	}
	select {
	case err := <-serveErrors:
		t.Fatalf("server returned an unexpected error: %v", err)
	default:
	}
}

func TestMutationIdentity(t *testing.T) {
	request := httptest.NewRequest(http.MethodPost, "/kv/key", nil)
	request.Header.Set(clientIDHeader, "42")
	request.Header.Set(sequenceHeader, "7")
	clientID, sequence, err := mutationIdentity(request)
	if err != nil {
		t.Fatalf("mutationIdentity: %v", err)
	}
	if clientID != 42 || sequence != 7 {
		t.Fatalf("mutationIdentity = (%d, %d); want (42, 7)", clientID, sequence)
	}

	request.Header.Del(sequenceHeader)
	if _, _, err := mutationIdentity(request); err == nil {
		t.Fatal("mutationIdentity accepted a missing sequence")
	}
}
