TOOLS_BIN := $(CURDIR)/.tools/bin
PROTOC_GEN_GO_VERSION := v1.36.11
PROTOC_GEN_GO_GRPC_VERSION := v1.6.1
GOVULNCHECK_VERSION := v1.1.4
PROTO_FILES := internal/raftpb/raft.proto
PROTO_OUTPUTS := internal/raftpb/raft.pb.go internal/raftpb/raft_grpc.pb.go

.PHONY: proto-tools generate check-generated lint test race vet vuln verify

proto-tools: $(TOOLS_BIN)/protoc-gen-go $(TOOLS_BIN)/protoc-gen-go-grpc $(TOOLS_BIN)/govulncheck

$(TOOLS_BIN)/protoc-gen-go:
	@mkdir -p $(TOOLS_BIN)
	GOBIN=$(TOOLS_BIN) go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)

$(TOOLS_BIN)/protoc-gen-go-grpc:
	@mkdir -p $(TOOLS_BIN)
	GOBIN=$(TOOLS_BIN) go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

$(TOOLS_BIN)/govulncheck:
	@mkdir -p $(TOOLS_BIN)
	GOBIN=$(TOOLS_BIN) go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

generate: proto-tools
	@command -v protoc >/dev/null || { echo "protoc is required" >&2; exit 1; }
	PATH="$(TOOLS_BIN):$$PATH" protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		$(PROTO_FILES)

check-generated: proto-tools
	@command -v protoc >/dev/null || { echo "protoc is required" >&2; exit 1; }
	@tmp_dir="$$(mktemp -d)"; \
	trap 'rm -rf "$$tmp_dir"' EXIT; \
	PATH="$(TOOLS_BIN):$$PATH" protoc \
		--go_out="$$tmp_dir" --go_opt=paths=source_relative \
		--go-grpc_out="$$tmp_dir" --go-grpc_opt=paths=source_relative \
		$(PROTO_FILES); \
	for output in $(PROTO_OUTPUTS); do \
		cmp "$$output" "$$tmp_dir/$$output" || { \
			echo "$$output is stale; run 'make generate'" >&2; \
			exit 1; \
		}; \
	done

lint:
	@unformatted="$$(gofmt -l $$(find . -name '*.go' -not -path './.tools/*'))"; \
	if [ -n "$$unformatted" ]; then \
		echo "Go files need formatting:" >&2; \
		echo "$$unformatted" >&2; \
		exit 1; \
	fi

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

vuln: $(TOOLS_BIN)/govulncheck
	PATH="$(TOOLS_BIN):$$PATH" govulncheck ./...

verify: check-generated lint test race vet vuln
