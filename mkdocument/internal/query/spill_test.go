package query

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func TestSpillQuotasCleanupAndCancellation(t *testing.T) {
	m, err := NewSpillManager(SpillConfig{Dir: t.TempDir(), MaxBytesPerQuery: 8, MaxBytesTotal: 12})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err = m.Create(context.Background(), "blocked", false); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("allowDiskUse %v", err)
	}
	f, err := m.Create(context.Background(), "q")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write([]byte("12345678")); err != nil {
		t.Fatal(err)
	}
	g, err := m.Create(context.Background(), "q")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = g.Write([]byte("x")); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("query quota %v", err)
	}
	if _, err = os.Stat(g.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed file remains %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h, err := m.Create(ctx, "other")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Write([]byte("four")); err != nil {
		t.Fatal(err)
	}
	if n := m.Metrics().Bytes; n != 12 {
		t.Fatalf("quota metrics %d", n)
	}
	over, err := m.Create(context.Background(), "another")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = over.Write([]byte("x")); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("total quota %v", err)
	}
	cancel()
	deadline := time.Now().Add(time.Second)
	for {
		_, err = os.Stat(h.path)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("canceled spill still exists")
		}
		time.Sleep(time.Millisecond)
	}
	var restored bytes.Buffer
	if n, err := f.WriteTo(&restored); err != nil || n != 8 || restored.String() != "12345678" {
		t.Fatalf("readback %d %v %q", n, err, restored.String())
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(f.path); !os.IsNotExist(err) {
		t.Fatalf("closed file remains %v", err)
	}
	if m.Metrics().Bytes != 0 || m.Metrics().Files != 0 {
		t.Fatalf("remaining usage %+v", m.Metrics())
	}
}

func TestSpillEncryptionGuardAndStartupGC(t *testing.T) {
	root := t.TempDir()
	stale := filepath.Join(root, "mkdocument-spill-2147483647-test")
	if err := os.Mkdir(stale, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stale, "query-1.spill"), []byte("stale"), 0600); err != nil {
		t.Fatal(err)
	}
	reverse := func(b []byte) ([]byte, error) {
		for i := range b {
			b[i] ^= 0xa5
		}
		return b, nil
	}
	guard, err := storage.NewSpaceGuardWithProbe(root, 1, func() (int64, error) { return 30, nil })
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewSpillManager(SpillConfig{Dir: root, SpaceGuard: guard, RequireEncryption: true, Encrypt: reverse, Decrypt: reverse})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err = os.Stat(stale); !os.IsNotExist(err) || m.Metrics().RemovedStale != 1 {
		t.Fatalf("GC %v %+v", err, m.Metrics())
	}
	f, err := m.Create(context.Background(), "ok")
	if err != nil {
		t.Fatal(err)
	}
	plain := []byte("sensitive")
	if _, err = f.Write(plain); err != nil {
		t.Fatal(err)
	}
	if string(plain) != "sensitive" {
		t.Fatal("encryption modified the caller buffer")
	}
	onDisk, err := os.ReadFile(f.path)
	if err != nil || bytes.Contains(onDisk, plain) {
		t.Fatalf("plaintext on disk or read error: %v", err)
	}
	var result bytes.Buffer
	if _, err = f.WriteTo(&result); err != nil || !bytes.Equal(result.Bytes(), plain) {
		t.Fatalf("encrypted spill readback %v", err)
	}
	full, err := m.Create(context.Background(), "diskfull")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = full.Write([]byte(strings.Repeat("x", 40))); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("disk-full %v", err)
	}
	if _, err = os.Stat(full.path); !os.IsNotExist(err) {
		t.Fatalf("failed spill remains %v", err)
	}
}
