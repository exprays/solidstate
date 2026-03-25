package rack

import "fmt"

// sprintf is a thin wrapper around fmt.Sprintf used within the rack package.
// It avoids importing fmt at the call site in hot paths.
func sprintf(format string, args ...any) string {
	if len(args) == 0 {
		return format
	}
	return fmt.Sprintf(format, args...)
}
