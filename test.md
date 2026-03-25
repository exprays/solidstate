# Phase 1 — Test Guide

This document describes how to verify the Phase 1 implementation of SolidState.

---

## Prerequisites

- Go 1.22+
- `golangci-lint` (optional, for lint step): `go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest`

---

## 1. Module setup

```bash
cd solidstate
go mod tidy          # fetch all dependencies
go mod verify        # verify checksums
```

Expected: no errors.

---

## 2. Run all unit + integration tests

```bash
go test ./... -count=1 -timeout 120s -v
```

Expected output (abbreviated):

```
--- PASS: TestRoundTrip_SimpleString (0.00s)
--- PASS: TestRoundTrip_Error (0.00s)
--- PASS: TestRoundTrip_Integer (0.00s)
--- PASS: TestRoundTrip_BulkString (0.00s)
--- PASS: TestRoundTrip_NullBulkString (0.00s)
--- PASS: TestRoundTrip_Null (0.00s)
--- PASS: TestRoundTrip_Boolean (0.00s)
--- PASS: TestRoundTrip_Double (0.00s)
--- PASS: TestRoundTrip_Array (0.00s)
--- PASS: TestRoundTrip_Map (0.00s)
--- PASS: TestRoundTrip_NestedArray (0.00s)
--- PASS: TestRoundTrip_Push (0.00s)
--- PASS: TestReader_InvalidTypeByte (0.00s)
--- PASS: TestReader_MissingCRLF (0.00s)
--- PASS: TestMapValue_PanicOnOddArgs (0.00s)
--- PASS: TestWheel_FiresSingleKey (0.20s)
--- PASS: TestWheel_CancelPreventsExpiry (0.20s)
--- PASS: TestWheel_ResetTTL (0.30s)
--- PASS: TestWheel_MultipleKeys (0.30s)
--- PASS: TestStore_SetAndGet (0.00s)
--- PASS: TestStore_TTL_Expiry (0.20s)
...
--- PASS: TestServer_MultipleClients (0.01s)
--- PASS: TestClient_Ping (0.00s)
--- PASS: TestClient_SetGet (0.00s)
ok  github.com/solidstate-db/solidstate/internal/rack
ok  github.com/solidstate-db/solidstate/internal/ttl
ok  github.com/solidstate-db/solidstate/internal/kvstore
ok  github.com/solidstate-db/solidstate/internal/server
ok  github.com/solidstate-db/solidstate/pkg/rackc
```

All packages should show `ok` with zero failures.

---

## 3. Run tests with race detector

```bash
go test -race ./... -count=1 -timeout 120s
```

Expected: all tests pass with `PASS`, no `DATA RACE` output.

---

## 4. go vet

```bash
go vet ./...
```

Expected: no output (no issues).

---

## 5. Build the binary

```bash
make build
./bin/solidstate version
```

Expected output:
```
solidstate dev
```

---

## 6. Start the server manually

```bash
./bin/solidstate server --log-format text --log-level debug
```

Expected log output:
```
INFO  solidstate listening  {"addr": "0.0.0.0:6379", "node": "...", "release": "solidstate@dev"}
```

Leave this running and open a second terminal for the next steps.

---

## 7. Manual RACK session (using netcat or a Go test)

### Using the rackc client in a Go program:

Create a quick test file at `/tmp/smoke_test.go`:

```go
package main

import (
    "context"
    "fmt"
    "log"
    "github.com/solidstate-db/solidstate/pkg/rackc"
)

func main() {
    c, err := rackc.Dial("127.0.0.1:6379")
    if err != nil { log.Fatal(err) }
    defer c.Close()
    ctx := context.Background()

    if err := c.Ping(ctx); err != nil { log.Fatal("PING:", err) }
    fmt.Println("PING: OK")

    if err := c.Set(ctx, "hello", []byte("solidstate"), 0); err != nil { log.Fatal("SET:", err) }
    fmt.Println("SET hello solidstate: OK")

    v, _ := c.Get(ctx, "hello")
    fmt.Printf("GET hello: %s\n", v)

    n, _ := c.DBSize(ctx)
    fmt.Printf("DBSIZE: %d\n", n)
}
```

Run:
```bash
cd solidstate && go run /tmp/smoke_test.go
```

Expected:
```
PING: OK
SET hello solidstate: OK
GET hello: solidstate
DBSIZE: 1
```

---

## 8. TTL expiry verification

```go
c.Set(ctx, "expkey", []byte("bye"), 100*time.Millisecond)
time.Sleep(300 * time.Millisecond)
v, _ := c.Get(ctx, "expkey")
// v should be nil
fmt.Println("expired:", v == nil) // → expired: true
```

---

## 9. Coverage report (optional)

```bash
make test-cover
open coverage.html    # macOS
xdg-open coverage.html  # Linux
```

Target: >80% coverage across all packages.

---

## 10. Lint (optional, requires golangci-lint)

```bash
make lint
```

Expected: no errors (warnings for style are acceptable).

---

## Checklist

- [ ] `go mod tidy` completes without errors
- [ ] `go test ./... -count=1` — all packages PASS
- [ ] `go test -race ./...` — no DATA RACE reports
- [ ] `go vet ./...` — no output
- [ ] `make build` produces `./bin/solidstate`
- [ ] Server starts and logs bind address
- [ ] PING returns PONG
- [ ] SET / GET round-trip works
- [ ] TTL expiry fires correctly
- [ ] Multiple concurrent clients work without races
