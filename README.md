# SolidState

> A production-grade distributed key-value store with Raft consensus, built from first principles in Go.

[![CI](https://github.com/solidstate-db/solidstate/actions/workflows/ci.yml/badge.svg)](https://github.com/solidstate-db/solidstate/actions)

---

## Phase 1 — Foundation & RACK Protocol

This phase delivers:

- **RACK protocol** — SolidState's own binary wire protocol (typed frames, zero-alloc parser)
- **In-memory KV store** — GET, SET, DEL, EXISTS, EXPIRE, TTL, PERSIST, KEYS, FLUSHALL, DBSIZE
- **Hierarchical TTL wheel** — O(1) key expiration
- **TCP server** — multi-client, pipelined RACK server with graceful shutdown
- **Go client library** (`pkg/rackc`) — typed, context-aware client
- **Structured logging** — `zap` + Sentry free tier integration
- **CI pipeline** — GitHub Actions with race detector, `go vet`, golangci-lint

---

## Quick Start

### Build

```bash
make build
./bin/solidstate server --log-format text --log-level debug
```

### Run with Docker (coming in Phase 2)

```bash
docker build -t solidstate:dev .
docker run -p 6379:6379 solidstate:dev
```

### Environment Variables

| Variable                     | Default         | Description                      |
| ---------------------------- | --------------- | -------------------------------- |
| `SOLIDSTATE_BIND_ADDR`       | `0.0.0.0:6379`  | TCP listen address               |
| `SOLIDSTATE_NODE_ID`         | hostname        | Unique node identifier           |
| `SOLIDSTATE_LOG_LEVEL`       | `info`          | `debug`, `info`, `warn`, `error` |
| `SOLIDSTATE_LOG_FORMAT`      | `json`          | `json` or `text`                 |
| `SOLIDSTATE_MAX_CONNECTIONS` | `0` (unlimited) | Max concurrent clients           |
| `SOLIDSTATE_SENTRY_DSN`      | —               | Sentry DSN (optional)            |
| `SOLIDSTATE_SENTRY_ENV`      | `development`   | Sentry environment label         |

---

## RACK Protocol

RACK (Reliable Async Communication Kit) is SolidState's native binary wire protocol.

### Frame Format

```
+--------+-------------------+
| 1B     | variable          |
| Type   | Payload           |
+--------+-------------------+
```

| Type         | Byte | Encoding                                        |
| ------------ | ---- | ----------------------------------------------- |
| SimpleString | `+`  | `+` \| 4B len \| payload \| CRLF                |
| Error        | `-`  | `-` \| 4B len \| payload \| CRLF                |
| Integer      | `:`  | `:` \| 8B int64 BE                              |
| BulkString   | `$`  | `$` \| 4B len \| payload (null: len=0xFFFFFFFF) |
| Array        | `*`  | `*` \| 4B count \| elements                     |
| Null         | `_`  | `_`                                             |
| Boolean      | `#`  | `#` \| 0x01 or 0x00                             |
| Double       | `%`  | `%` \| 8B float64 IEEE 754 BE                   |
| Map          | `\|` | `\|` \| 4B pair-count \| key-val pairs          |
| Push         | `>`  | `>` \| 4B count \| elements                     |

---

## Supported Commands (Phase 1)

| Command  | Syntax                                                                       |
| -------- | ---------------------------------------------------------------------------- |
| PING     | `PING [message]`                                                             |
| ECHO     | `ECHO message`                                                               |
| SET      | `SET key value [EX s] [PX ms] [EXAT unix] [PXAT unix-ms] [NX\|XX] [KEEPTTL]` |
| GET      | `GET key`                                                                    |
| DEL      | `DEL key [key ...]`                                                          |
| EXISTS   | `EXISTS key [key ...]`                                                       |
| EXPIRE   | `EXPIRE key seconds`                                                         |
| TTL      | `TTL key`                                                                    |
| PTTL     | `PTTL key`                                                                   |
| PERSIST  | `PERSIST key`                                                                |
| KEYS     | `KEYS *`                                                                     |
| DBSIZE   | `DBSIZE`                                                                     |
| FLUSHALL | `FLUSHALL`                                                                   |
| COMMAND  | `COMMAND`                                                                    |

---

## Development

```bash
make test          # Run all tests
make test-race     # Tests with race detector
make test-cover    # Coverage HTML report
make lint          # golangci-lint
make fmt           # gofmt
make vet           # go vet
make tidy          # go mod tidy + verify
make clean         # Remove build artefacts
```

---

## Project Layout

```
solidstate/
├── cmd/solidstate/       # Binary entry point
├── internal/
│   ├── rack/             # RACK wire protocol (reader, writer, types, errors)
│   ├── kvstore/          # In-memory KV store with TTL
│   ├── ttl/              # Hierarchical timing wheel
│   ├── server/           # TCP server + command dispatcher
│   ├── config/           # Configuration loading & validation
│   └── logger/           # Structured logger (zap + Sentry)
├── pkg/rackc/            # Public Go client library
├── scripts/              # Utility scripts
├── .github/workflows/    # CI pipeline
├── Makefile
└── go.mod
```

---

## Roadmap

| Phase | Focus                                   | Status  |
| ----- | --------------------------------------- | ------- |
| 1     | Foundation, RACK Protocol, In-memory KV | ✅ Done |
| 2     | WAL, LSM-tree, MVCC storage engine      | ✅ Done |
| 3     | Raft consensus (from scratch)           | 🔜      |
| 4     | Multi-protocol API (gRPC, HTTP, RESP3)  | 🔜      |
| 5     | Data structures, CRDTs, observability   | 🔜      |
| 6     | Security, chaos testing, Kubernetes     | 🔜      |
