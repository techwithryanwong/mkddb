package core

import "time"

// Clock is a wall-clock abstraction so MVCC GC, TTL, and timeouts are testable.
type Clock interface {
	NowMs() int64
}

// SystemClock is the real clock.
type SystemClock struct{}

func (SystemClock) NowMs() int64 { return time.Now().UnixMilli() }

// HLC is a hybrid logical clock used for multi-region ordering and change-stream
// resume tokens.
// TODO(M8): tick against the local clock; update(remote) on receive; max drift
// check; persist last-seen value to survive clock regression.
type HLC struct {
	WallMs  uint64
	Logical uint32
}

// Tick advances the clock given the current wall time. TODO(M8): implement.
func (h *HLC) Tick(nowMs uint64) HLC {
	panic("TODO(M8): HLC tick/update")
}
