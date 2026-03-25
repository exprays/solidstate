package server

import (
	"strconv"
	"strings"
	"time"

	"github.com/solidstate-db/solidstate/internal/kvstore"
	"github.com/solidstate-db/solidstate/internal/rack"
)

// ---- PING ----------------------------------------------------------------- //

// cmdPing handles: PING [message]
// Returns PONG, or echoes back the optional message as a BulkString.
func cmdPing(_ kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) == 1 {
		return rack.SimpleString("PONG")
	}
	msg, ok := argBytes(args, 1)
	if !ok {
		return rack.ErrSyntax.ToValue()
	}
	return rack.BulkString(msg)
}

// ---- ECHO ----------------------------------------------------------------- //

// cmdEcho handles: ECHO message
func cmdEcho(_ kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) != 2 {
		return rack.NewErrorf(rack.ErrCodeSyntax, "wrong number of arguments for 'ECHO'").ToValue()
	}
	b, ok := argBytes(args, 1)
	if !ok {
		return rack.ErrSyntax.ToValue()
	}
	return rack.BulkString(b)
}

// ---- SET ------------------------------------------------------------------ //

// cmdSet handles: SET key value [EX seconds | PX milliseconds | EXAT unix-sec | PXAT unix-ms | KEEPTTL] [NX | XX]
func cmdSet(store kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) < 3 {
		return rack.NewErrorf(rack.ErrCodeSyntax, "wrong number of arguments for 'SET'").ToValue()
	}
	key, ok := argStr(args, 1)
	if !ok {
		return rack.ErrSyntax.ToValue()
	}
	value, ok := argBytes(args, 2)
	if !ok {
		return rack.ErrSyntax.ToValue()
	}

	opts := kvstore.SetOptions{}
	for i := 3; i < len(args); i++ {
		flag, ok := argStr(args, i)
		if !ok {
			return rack.ErrSyntax.ToValue()
		}
		flag = strings.ToUpper(flag)
		switch flag {
		case "NX":
			opts.NX = true
		case "XX":
			opts.XX = true
		case "KEEPTTL":
			opts.KeepTTL = true
		case "EX":
			i++
			secs, err := parseIntArg(args, i)
			if err != nil {
				return rack.ErrOutOfRange.ToValue()
			}
			if secs <= 0 {
				return rack.NewError(rack.ErrCodeOutOfRange, "invalid expire time in 'SET'").ToValue()
			}
			opts.TTL = time.Duration(secs) * time.Second
		case "PX":
			i++
			ms, err := parseIntArg(args, i)
			if err != nil {
				return rack.ErrOutOfRange.ToValue()
			}
			if ms <= 0 {
				return rack.NewError(rack.ErrCodeOutOfRange, "invalid expire time in 'SET'").ToValue()
			}
			opts.TTL = time.Duration(ms) * time.Millisecond
		case "EXAT":
			i++
			unix, err := parseIntArg(args, i)
			if err != nil {
				return rack.ErrOutOfRange.ToValue()
			}
			d := time.Until(time.Unix(unix, 0))
			if d <= 0 {
				return rack.NewError(rack.ErrCodeOutOfRange, "invalid expire time in 'SET'").ToValue()
			}
			opts.TTL = d
		case "PXAT":
			i++
			unixMs, err := parseIntArg(args, i)
			if err != nil {
				return rack.ErrOutOfRange.ToValue()
			}
			d := time.Until(time.UnixMilli(unixMs))
			if d <= 0 {
				return rack.NewError(rack.ErrCodeOutOfRange, "invalid expire time in 'SET'").ToValue()
			}
			opts.TTL = d
		default:
			return rack.NewErrorf(rack.ErrCodeSyntax, "unsupported option '%s'", flag).ToValue()
		}
	}

	set, err := store.Set(key, value, opts)
	if err != nil {
		return rack.NewError(rack.ErrCodeGeneral, err.Error()).ToValue()
	}
	if !set {
		return rack.NullBulkString()
	}
	return rack.SimpleString("OK")
}

// ---- GET ------------------------------------------------------------------ //

// cmdGet handles: GET key
func cmdGet(store kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) != 2 {
		return rack.NewErrorf(rack.ErrCodeSyntax, "wrong number of arguments for 'GET'").ToValue()
	}
	key, ok := argStr(args, 1)
	if !ok {
		return rack.ErrSyntax.ToValue()
	}
	v, found := store.Get(key)
	if !found {
		return rack.NullBulkString()
	}
	return rack.BulkString(v)
}

// ---- DEL ------------------------------------------------------------------ //

// cmdDel handles: DEL key [key ...]
func cmdDel(store kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) < 2 {
		return rack.NewErrorf(rack.ErrCodeSyntax, "wrong number of arguments for 'DEL'").ToValue()
	}
	keys := make([]string, 0, len(args)-1)
	for i := 1; i < len(args); i++ {
		k, ok := argStr(args, i)
		if !ok {
			return rack.ErrSyntax.ToValue()
		}
		keys = append(keys, k)
	}
	n := store.Delete(keys...)
	return rack.IntegerValue(int64(n))
}

// ---- EXISTS --------------------------------------------------------------- //

// cmdExists handles: EXISTS key [key ...]
func cmdExists(store kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) < 2 {
		return rack.NewErrorf(rack.ErrCodeSyntax, "wrong number of arguments for 'EXISTS'").ToValue()
	}
	keys := make([]string, 0, len(args)-1)
	for i := 1; i < len(args); i++ {
		k, ok := argStr(args, i)
		if !ok {
			return rack.ErrSyntax.ToValue()
		}
		keys = append(keys, k)
	}
	n := store.Exists(keys...)
	return rack.IntegerValue(int64(n))
}

// ---- EXPIRE --------------------------------------------------------------- //

// cmdExpire handles: EXPIRE key seconds
func cmdExpire(store kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) != 3 {
		return rack.NewErrorf(rack.ErrCodeSyntax, "wrong number of arguments for 'EXPIRE'").ToValue()
	}
	key, ok := argStr(args, 1)
	if !ok {
		return rack.ErrSyntax.ToValue()
	}
	secs, err := parseIntArg(args, 2)
	if err != nil || secs <= 0 {
		return rack.NewError(rack.ErrCodeOutOfRange, "invalid expire time in 'EXPIRE'").ToValue()
	}
	set := store.Expire(key, time.Duration(secs)*time.Second)
	if set {
		return rack.IntegerValue(1)
	}
	return rack.IntegerValue(0)
}

// ---- TTL ------------------------------------------------------------------ //

// cmdTTL handles: TTL key  → returns remaining seconds (-1 no expiry, -2 missing)
func cmdTTL(store kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) != 2 {
		return rack.NewErrorf(rack.ErrCodeSyntax, "wrong number of arguments for 'TTL'").ToValue()
	}
	key, ok := argStr(args, 1)
	if !ok {
		return rack.ErrSyntax.ToValue()
	}
	d := store.TTL(key)
	switch d {
	case -1:
		return rack.IntegerValue(-1)
	case -2:
		return rack.IntegerValue(-2)
	default:
		return rack.IntegerValue(int64(d / time.Second))
	}
}

// ---- PTTL ----------------------------------------------------------------- //

// cmdPTTL handles: PTTL key  → returns remaining milliseconds
func cmdPTTL(store kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) != 2 {
		return rack.NewErrorf(rack.ErrCodeSyntax, "wrong number of arguments for 'PTTL'").ToValue()
	}
	key, ok := argStr(args, 1)
	if !ok {
		return rack.ErrSyntax.ToValue()
	}
	d := store.TTL(key)
	switch d {
	case -1:
		return rack.IntegerValue(-1)
	case -2:
		return rack.IntegerValue(-2)
	default:
		return rack.IntegerValue(int64(d / time.Millisecond))
	}
}

// ---- PERSIST -------------------------------------------------------------- //

// cmdPersist handles: PERSIST key
func cmdPersist(store kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) != 2 {
		return rack.NewErrorf(rack.ErrCodeSyntax, "wrong number of arguments for 'PERSIST'").ToValue()
	}
	key, ok := argStr(args, 1)
	if !ok {
		return rack.ErrSyntax.ToValue()
	}
	if store.Persist(key) {
		return rack.IntegerValue(1)
	}
	return rack.IntegerValue(0)
}

// ---- KEYS ----------------------------------------------------------------- //

// cmdKeys handles: KEYS *  (only wildcard '*' supported in Phase 1)
func cmdKeys(store kvstore.KVStore, args []rack.Value) rack.Value {
	if len(args) != 2 {
		return rack.NewErrorf(rack.ErrCodeSyntax, "wrong number of arguments for 'KEYS'").ToValue()
	}
	pattern, ok := argStr(args, 1)
	if !ok {
		return rack.ErrSyntax.ToValue()
	}
	if pattern != "*" {
		return rack.NewError(rack.ErrCodeSyntax, "only '*' pattern supported in phase 1").ToValue()
	}
	keys := store.Keys()
	elems := make([]rack.Value, len(keys))
	for i, k := range keys {
		elems[i] = rack.BulkStringStr(k)
	}
	return rack.ArrayValue(elems...)
}

// ---- FLUSHALL ------------------------------------------------------------- //

// cmdFlushAll handles: FLUSHALL
func cmdFlushAll(store kvstore.KVStore, args []rack.Value) rack.Value {
	_ = args
	store.FlushAll()
	return rack.SimpleString("OK")
}

// ---- DBSIZE --------------------------------------------------------------- //

// cmdDBSize handles: DBSIZE
func cmdDBSize(store kvstore.KVStore, _ []rack.Value) rack.Value {
	return rack.IntegerValue(int64(store.Len()))
}

// ---- COMMAND -------------------------------------------------------------- //

// cmdCommand handles: COMMAND  (returns a simple OK — full introspection in later phases)
func cmdCommand(_ kvstore.KVStore, _ []rack.Value) rack.Value {
	return rack.SimpleString("OK")
}

// ---- numeric arg helper --------------------------------------------------- //

func parseIntArg(args []rack.Value, idx int) (int64, error) {
	s, ok := argStr(args, idx)
	if !ok {
		return 0, rack.ErrSyntax
	}
	return strconv.ParseInt(s, 10, 64)
}
