package server_test

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/solidstate-db/solidstate/internal/config"
	"github.com/solidstate-db/solidstate/internal/kvstore"
	"github.com/solidstate-db/solidstate/internal/logger"
	"github.com/solidstate-db/solidstate/internal/rack"
	"github.com/solidstate-db/solidstate/internal/server"
)

// testServer starts a Server on a random port and returns a cleanup function.
func testServer(t *testing.T) (addr string, cleanup func()) {
	t.Helper()
	cfg := config.Default()
	cfg.Network.BindAddr = "127.0.0.1:0" // OS-assigned port
	cfg.Logging.Level = "error"           // suppress noise in tests
	cfg.Sentry.DSN = ""

	log, err := logger.New(cfg)
	if err != nil {
		t.Fatalf("logger.New: %v", err)
	}
	store := kvstore.New()
	srv := server.New(cfg, log, store)
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	return srv.Addr(), func() {
		srv.Shutdown()
		store.Close()
		log.Sync()
	}
}

// testClient opens a RACK client connection to addr.
func testClient(t *testing.T, addr string) (*rack.Reader, *rack.Writer, net.Conn) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return rack.NewReader(conn, 0), rack.NewWriter(conn, 0), conn
}

// sendCmd sends a RACK array command and returns the response.
func sendCmd(t *testing.T, r *rack.Reader, w *rack.Writer, args ...string) rack.Value {
	t.Helper()
	elems := make([]rack.Value, len(args))
	for i, a := range args {
		elems[i] = rack.BulkStringStr(a)
	}
	if err := w.WriteAndFlush(rack.ArrayValue(elems...)); err != nil {
		t.Fatalf("write command %v: %v", args, err)
	}
	resp, err := r.Read()
	if err != nil {
		t.Fatalf("read response for %v: %v", args, err)
	}
	return resp
}

func TestServer_Ping(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	resp := sendCmd(t, r, w, "PING")
	if resp.Type != rack.TypeSimpleString || string(resp.Str) != "PONG" {
		t.Fatalf("PING: got %+v", resp)
	}
}

func TestServer_PingWithMessage(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	resp := sendCmd(t, r, w, "PING", "hello")
	if resp.Type != rack.TypeBulkString || string(resp.Str) != "hello" {
		t.Fatalf("PING msg: got %+v", resp)
	}
}

func TestServer_SetGet(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	set := sendCmd(t, r, w, "SET", "mykey", "myvalue")
	if set.Type != rack.TypeSimpleString || string(set.Str) != "OK" {
		t.Fatalf("SET: got %+v", set)
	}

	get := sendCmd(t, r, w, "GET", "mykey")
	if get.Type != rack.TypeBulkString || string(get.Str) != "myvalue" {
		t.Fatalf("GET: got %+v", get)
	}
}

func TestServer_GetMissing(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	resp := sendCmd(t, r, w, "GET", "nosuchkey")
	if !resp.IsNullValue() {
		t.Fatalf("GET missing: expected null, got %+v", resp)
	}
}

func TestServer_Del(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	sendCmd(t, r, w, "SET", "delme", "v")
	resp := sendCmd(t, r, w, "DEL", "delme")
	if resp.Type != rack.TypeInteger || resp.Integer != 1 {
		t.Fatalf("DEL: got %+v", resp)
	}
	get := sendCmd(t, r, w, "GET", "delme")
	if !get.IsNullValue() {
		t.Fatalf("GET after DEL: expected null, got %+v", get)
	}
}

func TestServer_Exists(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	sendCmd(t, r, w, "SET", "e1", "v")
	sendCmd(t, r, w, "SET", "e2", "v")
	resp := sendCmd(t, r, w, "EXISTS", "e1", "e2", "e3")
	if resp.Type != rack.TypeInteger || resp.Integer != 2 {
		t.Fatalf("EXISTS: got %+v, want integer 2", resp)
	}
}

func TestServer_SetNX(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	sendCmd(t, r, w, "SET", "nx", "first")
	resp := sendCmd(t, r, w, "SET", "nx", "second", "NX")
	if !resp.IsNullValue() {
		t.Fatalf("SET NX on existing: expected null, got %+v", resp)
	}
	get := sendCmd(t, r, w, "GET", "nx")
	if string(get.Str) != "first" {
		t.Fatalf("SET NX: value was overwritten: %q", get.Str)
	}
}

func TestServer_SetWithEX(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	sendCmd(t, r, w, "SET", "expkey", "v", "PX", "80")
	time.Sleep(200 * time.Millisecond)
	get := sendCmd(t, r, w, "GET", "expkey")
	if !get.IsNullValue() {
		t.Fatalf("key should have expired, got %+v", get)
	}
}

func TestServer_TTL(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	sendCmd(t, r, w, "SET", "ttlkey", "v", "EX", "60")
	resp := sendCmd(t, r, w, "TTL", "ttlkey")
	if resp.Type != rack.TypeInteger || resp.Integer <= 0 || resp.Integer > 60 {
		t.Fatalf("TTL: got %+v", resp)
	}
}

func TestServer_Persist(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	sendCmd(t, r, w, "SET", "pkey", "v", "EX", "60")
	sendCmd(t, r, w, "PERSIST", "pkey")
	resp := sendCmd(t, r, w, "TTL", "pkey")
	if resp.Integer != -1 {
		t.Fatalf("after PERSIST: expected TTL=-1, got %d", resp.Integer)
	}
}

func TestServer_DBSize(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	for i := 0; i < 5; i++ {
		sendCmd(t, r, w, "SET", fmt.Sprintf("k%d", i), "v")
	}
	resp := sendCmd(t, r, w, "DBSIZE")
	if resp.Type != rack.TypeInteger || resp.Integer < 5 {
		t.Fatalf("DBSIZE: got %+v", resp)
	}
}

func TestServer_FlushAll(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	sendCmd(t, r, w, "SET", "fl1", "v")
	sendCmd(t, r, w, "FLUSHALL")
	resp := sendCmd(t, r, w, "DBSIZE")
	if resp.Integer != 0 {
		t.Fatalf("after FLUSHALL DBSIZE: got %d, want 0", resp.Integer)
	}
}

func TestServer_UnknownCommand(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()
	r, w, conn := testClient(t, addr)
	defer conn.Close()

	resp := sendCmd(t, r, w, "NOTACOMMAND")
	if !resp.IsError() {
		t.Fatalf("unknown command: expected error, got %+v", resp)
	}
}

func TestServer_MultipleClients(t *testing.T) {
	addr, cleanup := testServer(t)
	defer cleanup()

	const numClients = 10
	done := make(chan error, numClients)

	for i := 0; i < numClients; i++ {
		go func(id int) {
			r, w, conn := testClient(t, addr)
			defer conn.Close()
			key := fmt.Sprintf("client-%d", id)
			sendCmd(t, r, w, "SET", key, "value")
			resp := sendCmd(t, r, w, "GET", key)
			if string(resp.Str) != "value" {
				done <- fmt.Errorf("client %d: GET mismatch", id)
				return
			}
			done <- nil
		}(i)
	}

	for i := 0; i < numClients; i++ {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
}
