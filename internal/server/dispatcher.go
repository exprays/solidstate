// Package server implements the SolidState RACK TCP server.
//
// The server accepts client connections, reads RACK-framed command arrays,
// dispatches them to command handlers, and writes RACK-framed responses back.
package server

import (
	"bytes"
	"strings"

	"github.com/solidstate-db/solidstate/internal/kvstore"
	"github.com/solidstate-db/solidstate/internal/rack"
)

// CommandFunc is the signature every command handler must implement.
// args contains the command arguments (args[0] is the command name, uppercased).
type CommandFunc func(store kvstore.KVStore, args []rack.Value) rack.Value

// Dispatcher routes incoming RACK command arrays to registered CommandFuncs.
type Dispatcher struct {
	commands map[string]CommandFunc
	store    kvstore.KVStore
}

// NewDispatcher constructs a Dispatcher pre-loaded with all built-in commands.
func NewDispatcher(store kvstore.KVStore) *Dispatcher {
	d := &Dispatcher{
		commands: make(map[string]CommandFunc),
		store:    store,
	}
	d.register()
	return d
}

// Dispatch parses cmd (must be a TypeArray whose first element is the command name)
// and routes it to the appropriate handler. Returns a RACK Value to send to the client.
func (d *Dispatcher) Dispatch(cmd rack.Value) rack.Value {
	if cmd.Type != rack.TypeArray || len(cmd.Elems) == 0 {
		return rack.ErrorValue("ERR malformed command: expected non-empty array")
	}

	nameVal := cmd.Elems[0]
	if nameVal.Type != rack.TypeBulkString {
		return rack.ErrorValue("ERR command name must be a bulk string")
	}

	name := strings.ToUpper(string(nameVal.Str))
	fn, ok := d.commands[name]
	if !ok {
		return rack.Errorf("ERR unknown command '%s'", name)
	}
	return fn(d.store, cmd.Elems)
}

// register wires all built-in command names to their handlers.
func (d *Dispatcher) register() {
	d.commands["PING"] = cmdPing
	d.commands["ECHO"] = cmdEcho
	d.commands["SET"] = cmdSet
	d.commands["GET"] = cmdGet
	d.commands["DEL"] = cmdDel
	d.commands["EXISTS"] = cmdExists
	d.commands["EXPIRE"] = cmdExpire
	d.commands["TTL"] = cmdTTL
	d.commands["PTTL"] = cmdPTTL
	d.commands["PERSIST"] = cmdPersist
	d.commands["KEYS"] = cmdKeys
	d.commands["FLUSHALL"] = cmdFlushAll
	d.commands["DBSIZE"] = cmdDBSize
	d.commands["COMMAND"] = cmdCommand
}

// ---- helpers -------------------------------------------------------------- //

// argStr extracts the string value from a BulkString argument.
// Returns ("", false) if the index is out of range or the type is wrong.
func argStr(args []rack.Value, idx int) (string, bool) {
	if idx >= len(args) {
		return "", false
	}
	if args[idx].Type != rack.TypeBulkString {
		return "", false
	}
	return string(args[idx].Str), true
}

// argBytes extracts the raw bytes from a BulkString argument.
func argBytes(args []rack.Value, idx int) ([]byte, bool) {
	if idx >= len(args) {
		return nil, false
	}
	if args[idx].Type != rack.TypeBulkString {
		return nil, false
	}
	return args[idx].Str, true
}

// equalFold compares two byte slices case-insensitively.
func equalFold(a []byte, b string) bool {
	return bytes.EqualFold(a, []byte(b))
}
