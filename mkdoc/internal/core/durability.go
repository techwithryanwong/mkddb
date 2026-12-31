package core

import "strings"

// DurabilityLevel is configured per collection and maps to a WAL fsync strategy.
type DurabilityLevel string

const (
	// DurabilityStrict fsyncs on every commit (strictest, slowest).
	DurabilityStrict DurabilityLevel = "strict"
	// DurabilityBalanced uses group commit (one fsync per batch), ~1ms. Default.
	DurabilityBalanced DurabilityLevel = "balanced"
	// DurabilityFast fsyncs in the background every ~10ms (bounded loss window).
	DurabilityFast DurabilityLevel = "fast"
	// DurabilityEphemeral never fsyncs (cache/ephemeral collections only).
	DurabilityEphemeral DurabilityLevel = "ephemeral"
)

// Valid reports whether d is one of the four defined durability levels.
func (d DurabilityLevel) Valid() bool {
	switch d {
	case DurabilityStrict, DurabilityBalanced, DurabilityFast, DurabilityEphemeral:
		return true
	default:
		return false
	}
}

// Validate returns a KindValidation error if d is not a valid durability level.
func (d DurabilityLevel) Validate() error {
	if d.Valid() {
		return nil
	}
	return Newf(KindValidation, "invalid durability level %q (want strict, balanced, fast, or ephemeral)", string(d))
}

// ParseDurability parses a durability level name (case-insensitive, surrounding
// whitespace ignored).
func ParseDurability(s string) (DurabilityLevel, error) {
	d := DurabilityLevel(strings.ToLower(strings.TrimSpace(s)))
	if !d.Valid() {
		return "", Newf(KindValidation, "invalid durability level %q (want strict, balanced, fast, or ephemeral)", s)
	}
	return d, nil
}
