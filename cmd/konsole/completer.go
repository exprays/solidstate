package main

import (
	"strings"

	"github.com/chzyer/readline"
)

// commandDefs holds all supported commands with their descriptions grouped by category.
var commandDefs = map[string][]commandInfo{
	"Connection": {
		{Name: "PING", Desc: "Test connection (returns PONG)"},
		{Name: "ECHO", Desc: "Echo the given message"},
		{Name: "COMMAND", Desc: "Server command introspection"},
	},
	"String": {
		{Name: "SET", Desc: "Set key to value [EX|PX|NX|XX|KEEPTTL]"},
		{Name: "GET", Desc: "Get the value of a key"},
	},
	"Key": {
		{Name: "DEL", Desc: "Delete one or more keys"},
		{Name: "EXISTS", Desc: "Check if keys exist"},
		{Name: "EXPIRE", Desc: "Set a TTL on key (seconds)"},
		{Name: "TTL", Desc: "Get remaining TTL (seconds)"},
		{Name: "PTTL", Desc: "Get remaining TTL (milliseconds)"},
		{Name: "PERSIST", Desc: "Remove the TTL from a key"},
		{Name: "KEYS", Desc: "List all keys matching pattern"},
	},
	"Server": {
		{Name: "DBSIZE", Desc: "Return number of keys in the store"},
		{Name: "FLUSHALL", Desc: "Remove all keys"},
	},
}

// commandInfo holds a command name and its description.
type commandInfo struct {
	Name string
	Desc string
}

// allCommandNames returns a flat list of all known command names.
func allCommandNames() []string {
	var names []string
	for _, cmds := range commandDefs {
		for _, c := range cmds {
			names = append(names, c.Name)
		}
	}
	return names
}

// setSubOptions are auto-completed after "SET key value".
var setSubOptions = []string{"EX", "PX", "EXAT", "PXAT", "NX", "XX", "KEEPTTL"}

// clientCommands are handled locally, not sent to server.
var clientCommands = []string{"HELP", "CLEAR", "EXIT", "QUIT"}

// newCompleter returns a readline-compatible auto-completer.
func newCompleter() *readline.PrefixCompleter {
	var items []readline.PrefixCompleterInterface

	// All server commands.
	for _, name := range allCommandNames() {
		items = append(items, readline.PcItem(name))
		// Also lowercase variant.
		items = append(items, readline.PcItem(strings.ToLower(name)))
	}

	// Client-side commands.
	for _, name := range clientCommands {
		items = append(items, readline.PcItem(name))
		items = append(items, readline.PcItem(strings.ToLower(name)))
	}

	return readline.NewPrefixCompleter(items...)
}
