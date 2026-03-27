.PHONY: build run test test-raft sim lint proto clean

BINARY   := solidstate
PKG      := github.com/solidstate-db/solidstate
CMD      := ./cmd/solidstate

build:
	go build -o bin/$(BINARY) $(CMD)

run: build
	./bin/$(BINARY)

# Run all tests.
test:
	go test ./... -race -timeout 120s

# Run only raft package unit tests.
test-raft:
	go test ./internal/raft/... -race -v -timeout 60s

# Run deterministic simulation tests.
sim:
	go test ./internal/raft/sim/... -race -v -timeout 120s

# Run WAL raft-log tests.
test-wal:
	go test ./internal/storage/wal/... -race -v

lint:
	golangci-lint run ./...

# Regenerate protobuf stubs (requires protoc + protoc-gen-go + protoc-gen-go-grpc).
proto:
	protoc --go_out=. --go_opt=paths=source_relative \
	       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	       proto/raft/raft.proto

clean:
	rm -rf bin/ data/
```

---

## `go.mod` *(changed — new dependencies)*
```
module github.com/solidstate-db/solidstate

go 1.22

require (
	github.com/chzyer/readline v1.5.1
	github.com/getsentry/sentry-go v0.27.0
	github.com/klauspost/compress v1.17.8
	github.com/spf13/cobra v1.8.0
	go.uber.org/zap v1.27.0
)

require (
	github.com/inconshreveable/mousetrap v1.1.0 // indirect
	github.com/spf13/pflag v1.0.5 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	golang.org/x/sys v0.18.0 // indirect
	golang.org/x/text v0.14.0 // indirect
)