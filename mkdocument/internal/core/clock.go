package core

import (
	"encoding/binary"
	"math"
	"time"
)

// Clock is a wall-clock abstraction so MVCC GC, TTL, and timeouts are testable.
type Clock interface {
	NowMs() int64
}

// SystemClock is the real clock.
type SystemClock struct{}

func (SystemClock) NowMs() int64 { return time.Now().UnixMilli() }

// HLC is a hybrid logical clock used for multi-region ordering and change-stream
// resume tokens. It is a pure value type (methods with pointer receivers mutate
// and return the updated value for convenience).
type HLC struct {
	WallMs  uint64
	Logical uint32
}

// Tick advances the clock given the current wall time in milliseconds.
// It is monotonic even if the wall clock moves backwards: when nowMs is not
// greater than WallMs, only Logical increments.
func (h *HLC) Tick(nowMs uint64) HLC {
	if h == nil {
		return HLC{WallMs: nowMs}
	}
	if nowMs > h.WallMs {
		h.WallMs = nowMs
		h.Logical = 0
	} else {
		h.Logical++
	}
	return *h
}

// Update merges a remote HLC on message receive. The result is strictly greater
// than both the local clock and the remote timestamp.
func (h *HLC) Update(remote HLC) HLC {
	if h == nil {
		return HLC{WallMs: remote.WallMs, Logical: remote.Logical + 1}
	}
	switch {
	case h.WallMs == remote.WallMs:
		if remote.Logical > h.Logical {
			h.Logical = remote.Logical
		}
		h.Logical++
	case h.WallMs > remote.WallMs:
		h.Logical++
	default:
		h.WallMs = remote.WallMs
		h.Logical = remote.Logical + 1
	}
	return *h
}

// Compare orders two HLC values by (WallMs, Logical): -1, 0, or +1.
func CompareHLC(a, b HLC) int {
	if a.WallMs < b.WallMs {
		return -1
	}
	if a.WallMs > b.WallMs {
		return 1
	}
	if a.Logical < b.Logical {
		return -1
	}
	if a.Logical > b.Logical {
		return 1
	}
	return 0
}

// Compare is the method form of CompareHLC.
func (h HLC) Compare(other HLC) int { return CompareHLC(h, other) }

// DriftMs reports how far the HLC wall time is ahead of nowMs (negative means
// behind).
func (h HLC) DriftMs(nowMs uint64) int64 {
	if h.WallMs >= nowMs {
		if h.WallMs-nowMs > math.MaxInt64 {
			return math.MaxInt64
		}
		return int64(h.WallMs - nowMs)
	}
	if nowMs-h.WallMs > math.MaxInt64 {
		return math.MinInt64
	}
	return -int64(nowMs - h.WallMs)
}

// WithinDrift reports whether h is at most maxDriftMs ahead of nowMs.
func (h HLC) WithinDrift(nowMs, maxDriftMs uint64) bool {
	if h.WallMs <= nowMs {
		return true
	}
	return h.WallMs-nowMs <= maxDriftMs
}

// CheckDrift returns a KindValidation error when the HLC is ahead of the local
// wall clock by more than maxDriftMs.
func (h HLC) CheckDrift(nowMs, maxDriftMs uint64) error {
	if h.WithinDrift(nowMs, maxDriftMs) {
		return nil
	}
	return (&Error{
		Kind:    KindValidation,
		Msg:     "hybrid logical clock exceeds maximum drift",
		Details: map[string]string{"wall_ms": utoa(h.WallMs), "now_ms": utoa(nowMs)},
	})
}

// Restore applies a persisted last-seen HLC, keeping whichever value is
// greater; callers supply the last persisted value on startup.
func (h *HLC) Restore(last HLC) HLC {
	if h == nil {
		return last
	}
	if CompareHLC(last, *h) > 0 {
		*h = last
	}
	return *h
}

// MarshalBinary encodes the HLC as 12 bytes (big-endian wall ms + logical) for
// persistence in a checkpoint/metadata file.
func (h HLC) MarshalBinary() ([]byte, error) {
	b := make([]byte, 12)
	binary.BigEndian.PutUint64(b[0:8], h.WallMs)
	binary.BigEndian.PutUint32(b[8:12], h.Logical)
	return b, nil
}

// UnmarshalBinary decodes a value produced by MarshalBinary.
func (h *HLC) UnmarshalBinary(b []byte) error {
	if len(b) != 12 {
		return Newf(KindCorrupt, "hlc encoding must be 12 bytes, got %d", len(b))
	}
	h.WallMs = binary.BigEndian.Uint64(b[0:8])
	h.Logical = binary.BigEndian.Uint32(b[8:12])
	return nil
}

func utoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
