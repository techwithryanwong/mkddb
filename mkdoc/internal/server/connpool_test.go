package server

import (
	"context"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

func TestCommandPoolLimitsAndReleases(t *testing.T) {
	p := NewCommandPool(CommandPoolConfig{MaxActive: 1, MaxWait: 20 * time.Millisecond})
	rel, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Acquire(context.Background()); core.KindOf(err) != core.KindOverloaded {
		t.Fatalf("second acquire err = %v, want KindOverloaded", err)
	}
	rel()
	rel2, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rel2()
	st := p.Stats()
	if st.Acquired != 2 || st.Timeouts != 1 || st.Active != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestCommandPoolDisabled(t *testing.T) {
	p := NewCommandPool(CommandPoolConfig{})
	rel, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rel()
}
