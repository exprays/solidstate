package server_test

import (
	"testing"

	"github.com/solidstate-db/solidstate/internal/kvstore"
	"github.com/solidstate-db/solidstate/internal/rack"
	"github.com/solidstate-db/solidstate/internal/server"
)

func newDispatcher(t *testing.T) (*server.Dispatcher, *kvstore.Store) {
	t.Helper()
	store := kvstore.New()
	t.Cleanup(store.Close)
	return server.NewDispatcher(store), store
}

func dispatchCmd(d *server.Dispatcher, args ...string) rack.Value {
	elems := make([]rack.Value, len(args))
	for i, a := range args {
		elems[i] = rack.BulkStringStr(a)
	}
	return d.Dispatch(rack.ArrayValue(elems...))
}

func TestDispatcher_Ping(t *testing.T) {
	d, _ := newDispatcher(t)
	resp := dispatchCmd(d, "PING")
	if string(resp.Str) != "PONG" {
		t.Fatalf("PING: %+v", resp)
	}
}

func TestDispatcher_Echo(t *testing.T) {
	d, _ := newDispatcher(t)
	resp := dispatchCmd(d, "ECHO", "hello")
	if string(resp.Str) != "hello" {
		t.Fatalf("ECHO: %+v", resp)
	}
}

func TestDispatcher_SetGet(t *testing.T) {
	d, _ := newDispatcher(t)
	dispatchCmd(d, "SET", "k", "v")
	resp := dispatchCmd(d, "GET", "k")
	if string(resp.Str) != "v" {
		t.Fatalf("GET: %+v", resp)
	}
}

func TestDispatcher_CaseInsensitive(t *testing.T) {
	d, _ := newDispatcher(t)
	resp := dispatchCmd(d, "ping")
	if string(resp.Str) != "PONG" {
		t.Fatalf("lowercase ping: %+v", resp)
	}
}

func TestDispatcher_UnknownCommand(t *testing.T) {
	d, _ := newDispatcher(t)
	resp := dispatchCmd(d, "ZORK")
	if !resp.IsError() {
		t.Fatalf("unknown command: expected error, got %+v", resp)
	}
}

func TestDispatcher_BadFrame(t *testing.T) {
	d, _ := newDispatcher(t)
	resp := d.Dispatch(rack.SimpleString("not an array"))
	if !resp.IsError() {
		t.Fatalf("bad frame: expected error, got %+v", resp)
	}
}
