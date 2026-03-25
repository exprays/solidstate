package memtable

import "errors"

// ErrFrozen is returned when attempting to write to a frozen (immutable) memtable.
var ErrFrozen = errors.New("memtable: table is frozen (immutable)")
