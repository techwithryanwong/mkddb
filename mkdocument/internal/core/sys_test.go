package core

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"testing"
)

func TestErrorKindDetailsAndUnwrap(t *testing.T) {
	cause := io.EOF
	e := Wrap(KindConflict, cause, "write conflict on %s", "users")
	e.Collection = "users"
	e.Key = "abc"
	e.Details = map[string]string{"ts": "42"}

	if KindOf(e) != KindConflict {
		t.Fatalf("KindOf = %v", KindOf(e))
	}
	if !IsKind(e, KindConflict) || IsKind(e, KindIO) {
		t.Fatal("IsKind mismatch")
	}
	if !errors.Is(e, io.EOF) {
		t.Fatal("errors.Is should see wrapped cause")
	}
	if e.Unwrap() != cause {
		t.Fatal("Unwrap returned wrong cause")
	}
	if got := e.Error(); got != "conflict: write conflict on users" {
		t.Fatalf("Error() = %q", got)
	}
	got, ok := AsError(e)
	if !ok || got != e {
		t.Fatal("AsError failed")
	}
	if _, ok := AsError(errors.New("plain")); ok {
		t.Fatal("AsError should reject plain errors")
	}
	if KindOf(errors.New("plain")) != KindInternal {
		t.Fatal("plain error KindOf should be internal")
	}

	// Metadata helpers return copies and do not mutate the original.
	e2 := e.WithCollection("orders").WithKey("k2").WithDetail("extra", "v")
	if e.Collection != "users" || e.Key != "abc" {
		t.Fatal("With* mutated original error")
	}
	if e2.Collection != "orders" || e2.Key != "k2" || e2.Details["extra"] != "v" || e2.Details["ts"] != "42" {
		t.Fatalf("With* lost fields: %+v", e2)
	}
	if _, exists := e.Details["extra"]; exists {
		t.Fatal("WithDetail mutated original details map")
	}

	nf := Newf(KindNotFound, "missing %d", 7)
	if nf.Kind != KindNotFound || nf.Msg != "missing 7" {
		t.Fatalf("Newf = %+v", nf)
	}
	if nf.Unwrap() != nil {
		t.Fatal("Unwrap on nil cause should be nil")
	}
}

func TestHLCTickMonotonicAndRegression(t *testing.T) {
	var h HLC
	if got := h.Tick(1000); got != (HLC{WallMs: 1000, Logical: 0}) {
		t.Fatalf("Tick(1000) = %+v", got)
	}
	if got := h.Tick(1000); got != (HLC{WallMs: 1000, Logical: 1}) {
		t.Fatalf("Tick(1000) again = %+v", got)
	}
	prev := h
	// Clock regression: wall stays, logical increases.
	if got := h.Tick(900); got != (HLC{WallMs: 1000, Logical: 2}) {
		t.Fatalf("Tick(900 regression) = %+v", got)
	}
	if CompareHLC(prev, h) >= 0 {
		t.Fatal("tick must be strictly increasing under regression")
	}
	prev = h
	if got := h.Tick(2000); got != (HLC{WallMs: 2000, Logical: 0}) {
		t.Fatalf("Tick(2000) = %+v", got)
	}
	if CompareHLC(prev, h) >= 0 {
		t.Fatal("wall advance must be > previous")
	}
}

func TestHLCUpdateMergeAndCompare(t *testing.T) {
	local := HLC{WallMs: 1000, Logical: 5}
	if got := (&local).Update(HLC{WallMs: 1000, Logical: 9}); got != (HLC{WallMs: 1000, Logical: 10}) {
		t.Fatalf("update same wall = %+v", got)
	}
	local = HLC{WallMs: 1000, Logical: 5}
	if got := (&local).Update(HLC{WallMs: 1000, Logical: 2}); got != (HLC{WallMs: 1000, Logical: 6}) {
		t.Fatalf("update smaller logical = %+v", got)
	}
	local = HLC{WallMs: 1000, Logical: 5}
	if got := (&local).Update(HLC{WallMs: 2000, Logical: 3}); got != (HLC{WallMs: 2000, Logical: 4}) {
		t.Fatalf("update higher wall = %+v", got)
	}
	local = HLC{WallMs: 3000, Logical: 5}
	if got := (&local).Update(HLC{WallMs: 2000, Logical: 3}); got != (HLC{WallMs: 3000, Logical: 6}) {
		t.Fatalf("update lower wall = %+v", got)
	}

	order := []HLC{
		{WallMs: 1, Logical: 0},
		{WallMs: 1, Logical: 1},
		{WallMs: 2, Logical: 0},
		{WallMs: 2, Logical: 9},
	}
	for i := range order {
		for j := range order {
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if got := CompareHLC(order[i], order[j]); got != want {
				t.Fatalf("CompareHLC[%d,%d] = %d want %d", i, j, got, want)
			}
			if got := order[i].Compare(order[j]); got != want {
				t.Fatalf("HLC.Compare[%d,%d] = %d want %d", i, j, got, want)
			}
		}
	}
}

func TestHLCDriftAndPersistence(t *testing.T) {
	h := HLC{WallMs: 10_000, Logical: 3}
	if h.DriftMs(9_000) != 1000 {
		t.Fatalf("DriftMs = %d", h.DriftMs(9000))
	}
	if h.DriftMs(11_000) != -1000 {
		t.Fatalf("negative DriftMs = %d", h.DriftMs(11000))
	}
	if err := h.CheckDrift(9_000, 1000); err != nil {
		t.Fatalf("exact drift boundary should pass: %v", err)
	}
	err := h.CheckDrift(9_000, 999)
	if !IsKind(err, KindValidation) {
		t.Fatalf("drift check error = %v (kind=%v)", err, KindOf(err))
	}
	if !h.WithinDrift(10_500, 500) {
		t.Fatal("WithinDrift should allow future wall within bound")
	}

	b, err := h.MarshalBinary()
	if err != nil || len(b) != 12 {
		t.Fatalf("MarshalBinary len=%d err=%v", len(b), err)
	}
	var decoded HLC
	if err := decoded.UnmarshalBinary(b); err != nil || decoded != h {
		t.Fatalf("UnmarshalBinary = %+v err=%v", decoded, err)
	}
	if err := decoded.UnmarshalBinary([]byte{1, 2}); !IsKind(err, KindCorrupt) {
		t.Fatalf("short decode err = %v", err)
	}

	var zero HLC
	if got := zero.Restore(h); got != h {
		t.Fatalf("Restore into zero = %+v", got)
	}
	older := HLC{WallMs: 5, Logical: 100}
	if got := zero.Restore(older); got != h {
		t.Fatalf("Restore regressed to %+v", got)
	}
	zero2 := HLC{WallMs: 1, Logical: 0}
	if got := zero2.Restore(h); got != h {
		t.Fatalf("Restore did not adopt newer value: %+v", got)
	}
}

func TestNewObjectIDParallelUniqueness(t *testing.T) {
	const workers = 16
	const perWorker = 500
	var mu sync.Mutex
	seen := make(map[ObjectID]struct{}, workers*perWorker)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]ObjectID, perWorker)
			for i := range local {
				local[i] = NewObjectID()
			}
			mu.Lock()
			for _, id := range local {
				if _, dup := seen[id]; dup {
					t.Errorf("duplicate ObjectID %s", id.Hex())
				}
				seen[id] = struct{}{}
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(seen) != workers*perWorker {
		t.Fatalf("got %d unique IDs, want %d", len(seen), workers*perWorker)
	}

	id := NewObjectIDAt(1_700_000_000_000)
	if secs := binary.BigEndian.Uint32(id[0:4]); secs != 1_700_000_000 {
		t.Fatalf("timestamp field = %d", secs)
	}
	if id[:4] == nil || bytes.Equal(id[:], make([]byte, 12)) {
		t.Fatal("ObjectID should be non-zero")
	}
	if _, err := ParseObjectID("not-hex"); !IsKind(err, KindValidation) {
		t.Fatalf("ParseObjectID invalid err = %v", err)
	}
	if _, err := ParseObjectID("00112233445566778899aabb"); err != nil {
		t.Fatalf("ParseObjectID valid err = %v", err)
	}
}

func TestDurabilityParseAndValidate(t *testing.T) {
	valid := map[string]DurabilityLevel{
		"strict":    DurabilityStrict,
		"BALANCED":  DurabilityBalanced,
		" fast ":    DurabilityFast,
		"Ephemeral": DurabilityEphemeral,
	}
	for in, want := range valid {
		got, err := ParseDurability(in)
		if err != nil || got != want {
			t.Errorf("ParseDurability(%q) = %q, %v; want %q", in, got, err, want)
		}
		if err := got.Validate(); err != nil {
			t.Errorf("Validate(%q) = %v", got, err)
		}
	}
	for _, bad := range []string{"", "sync", "fastest", "strict "} {
		if bad == "strict " {
			// Surrounding whitespace is trimmed and valid.
			if _, err := ParseDurability(bad); err != nil {
				t.Errorf("ParseDurability(%q) should trim: %v", bad, err)
			}
			continue
		}
		got, err := ParseDurability(bad)
		if !IsKind(err, KindValidation) || got != "" {
			t.Errorf("ParseDurability(%q) = %q, %v; want validation error", bad, got, err)
		}
	}
	if !DurabilityStrict.Valid() || DurabilityLevel("nope").Valid() {
		t.Fatal("Valid mismatch")
	}
	if err := DurabilityLevel("nope").Validate(); !IsKind(err, KindValidation) {
		t.Fatalf("invalid Validate err = %v", err)
	}
}
