package main

import (
	"fmt"
	"strings"

	"github.com/solidstate-db/solidstate/internal/rack"
)

// renderValue pretty-prints a RACK Value to stdout with colours.
func renderValue(v rack.Value) {
	renderValueIndent(v, 0)
}

func renderValueIndent(v rack.Value, indent int) {
	pad := strings.Repeat("  ", indent)

	switch v.Type {
	case rack.TypeSimpleString:
		fmt.Printf("%s%s%s%s\n", pad, colorSimpleString, string(v.Str), reset)

	case rack.TypeError:
		msg := string(v.Str)
		// Highlight error code prefix (e.g. "ERR", "SYNTAX").
		parts := strings.SplitN(msg, " ", 2)
		if len(parts) == 2 {
			fmt.Printf("%s%s%s%s %s%s%s\n", pad, colorErrorCode, parts[0], reset, colorError, parts[1], reset)
		} else {
			fmt.Printf("%s%s%s%s\n", pad, colorError, msg, reset)
		}

	case rack.TypeInteger:
		fmt.Printf("%s%s(integer) %d%s\n", pad, colorInteger, v.Integer, reset)

	case rack.TypeBulkString:
		if v.IsNull {
			fmt.Printf("%s%s(nil)%s\n", pad, colorNull, reset)
		} else {
			fmt.Printf("%s%s\"%s\"%s\n", pad, colorBulkString, string(v.Str), reset)
		}

	case rack.TypeNull:
		fmt.Printf("%s%s(nil)%s\n", pad, colorNull, reset)

	case rack.TypeBoolean:
		if v.Bool {
			fmt.Printf("%s%strue%s\n", pad, colorBoolTrue, reset)
		} else {
			fmt.Printf("%s%sfalse%s\n", pad, colorBoolFalse, reset)
		}

	case rack.TypeDouble:
		fmt.Printf("%s%s(double) %.6f%s\n", pad, colorDouble, v.Float, reset)

	case rack.TypeArray:
		if len(v.Elems) == 0 {
			fmt.Printf("%s%s(empty array)%s\n", pad, colorNull, reset)
			return
		}
		for i, elem := range v.Elems {
			fmt.Printf("%s%s%d)%s ", pad, colorArrayIndex, i+1, reset)
			renderValueInline(elem)
		}

	case rack.TypeMap:
		if len(v.MapEntries) == 0 {
			fmt.Printf("%s%s(empty map)%s\n", pad, colorNull, reset)
			return
		}
		for i := 0; i+1 < len(v.MapEntries); i += 2 {
			key := v.MapEntries[i]
			val := v.MapEntries[i+1]
			fmt.Printf("%s%s%s%s %s=>%s ", pad, colorMapKey, valueToString(key), reset, colorMapSep, reset)
			renderValueInline(val)
		}

	case rack.TypePush:
		fmt.Printf("%s%s(push)%s\n", pad, dim+fgMagenta, reset)
		for i, elem := range v.Elems {
			fmt.Printf("%s  %s%d)%s ", pad, colorArrayIndex, i+1, reset)
			renderValueInline(elem)
		}
	}
}

// renderValueInline renders a value on a single line (used inside arrays/maps).
func renderValueInline(v rack.Value) {
	switch v.Type {
	case rack.TypeSimpleString:
		fmt.Printf("%s%s%s\n", colorSimpleString, string(v.Str), reset)
	case rack.TypeError:
		fmt.Printf("%s%s%s\n", colorError, string(v.Str), reset)
	case rack.TypeInteger:
		fmt.Printf("%s(integer) %d%s\n", colorInteger, v.Integer, reset)
	case rack.TypeBulkString:
		if v.IsNull {
			fmt.Printf("%s(nil)%s\n", colorNull, reset)
		} else {
			fmt.Printf("%s\"%s\"%s\n", colorBulkString, string(v.Str), reset)
		}
	case rack.TypeNull:
		fmt.Printf("%s(nil)%s\n", colorNull, reset)
	case rack.TypeBoolean:
		if v.Bool {
			fmt.Printf("%strue%s\n", colorBoolTrue, reset)
		} else {
			fmt.Printf("%sfalse%s\n", colorBoolFalse, reset)
		}
	case rack.TypeDouble:
		fmt.Printf("%s(double) %.6f%s\n", colorDouble, v.Float, reset)
	case rack.TypeArray:
		fmt.Printf("%s[array: %d elements]%s\n", colorNull, len(v.Elems), reset)
	case rack.TypeMap:
		fmt.Printf("%s{map: %d pairs}%s\n", colorNull, len(v.MapEntries)/2, reset)
	default:
		fmt.Printf("%s(unknown)%s\n", colorNull, reset)
	}
}

// valueToString returns a plain string representation of a Value.
func valueToString(v rack.Value) string {
	switch v.Type {
	case rack.TypeSimpleString, rack.TypeError, rack.TypeBulkString:
		if v.IsNull {
			return "(nil)"
		}
		return string(v.Str)
	case rack.TypeInteger:
		return fmt.Sprintf("%d", v.Integer)
	case rack.TypeBoolean:
		if v.Bool {
			return "true"
		}
		return "false"
	case rack.TypeDouble:
		return fmt.Sprintf("%.6f", v.Float)
	case rack.TypeNull:
		return "(nil)"
	default:
		return "(unknown)"
	}
}
