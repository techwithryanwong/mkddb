package core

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
