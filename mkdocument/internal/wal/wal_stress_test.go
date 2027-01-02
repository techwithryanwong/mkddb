package wal

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// TestWALConcurrentAppendersStress exercises 10 concurrent appenders writing
// 100k records each through a rotating WAL, then simulates a crash with a torn
// trailing frame and verifies recovery has zero corruption, exact LSN
// continuity, and no lost/duplicated records.
func TestWALConcurrentAppendersStress(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 1M-record WAL stress test in -short mode")
	}
	const (
		appenders = 10
		perApp    = 100000
		total     = appenders * perApp
	)
	root := t.TempDir()
	w, err := Open(root, Options{SegmentBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, appenders)
	for a := 0; a < appenders; a++ {
		wg.Add(1)
		go func(app int) {
			defer wg.Done()
			payload := make([]byte, 16)
			for seq := 0; seq < perApp; seq++ {
				binary.LittleEndian.PutUint64(payload[0:8], uint64(app))
				binary.LittleEndian.PutUint64(payload[8:16], uint64(seq))
				payloadCopy := append([]byte(nil), payload...)
				if _, err := w.Append(&Record{
					CollectionID: core.CollectionID(app + 1),
					Type:         RecInsert,
					Payload:      payloadCopy,
				}); err != nil {
					errCh <- fmt.Errorf("appender %d seq %d: %w", app, seq, err)
					return
				}
			}
		}(a)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if got := w.LastLSN(); got != core.LSN(total) {
		t.Fatalf("LastLSN = %d, want %d", got, total)
	}
	if got := w.SizeBytes(); got <= 0 {
		t.Fatalf("SizeBytes = %d", got)
	}
	// Simulate a crash: do not call Sync/Close; append a torn trailing frame to
	// the active segment and recover from raw files.
	dir := filepath.Join(root, "wal")
	ids, err := ListSegments(dir)
	if err != nil || len(ids) == 0 {
		t.Fatalf("list segments: %v %v", ids, err)
	}
	if err := w.active.Close(); err != nil {
		t.Fatal(err)
	}
	activePath := segmentPath(dir, ids[len(ids)-1])
	f, err := os.OpenFile(activePath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0x7f, 0, 0, 0, 0xde, 0xad}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	seen := make([]byte, total)
	var expectedLSN core.LSN = 1
	var previous core.LSN
	report, err := Recover(dir, 0, func(r *Record) error {
		if r.LSN != expectedLSN {
			return fmt.Errorf("LSN discontinuity: got %d want %d", r.LSN, expectedLSN)
		}
		if r.LSN <= previous {
			return fmt.Errorf("LSN out of order: %d after %d", r.LSN, previous)
		}
		previous = r.LSN
		expectedLSN++
		if len(r.Payload) != 16 {
			return fmt.Errorf("record %d payload len %d", r.LSN, len(r.Payload))
		}
		app := binary.LittleEndian.Uint64(r.Payload[0:8])
		seq := binary.LittleEndian.Uint64(r.Payload[8:16])
		if app >= appenders || seq >= perApp {
			return fmt.Errorf("record %d invalid payload app=%d seq=%d", r.LSN, app, seq)
		}
		idx := int(app)*perApp + int(seq)
		if seen[idx] != 0 {
			return fmt.Errorf("duplicate record app=%d seq=%d", app, seq)
		}
		seen[idx] = 1
		return nil
	})
	if err != nil {
		t.Fatalf("recover after crash: %v", err)
	}
	if report.ReplayedRecords != total {
		t.Fatalf("replayed %d records, want %d", report.ReplayedRecords, total)
	}
	if report.FirstLSN != 1 || report.LastLSN != core.LSN(total) {
		t.Fatalf("recovery LSN range %d..%d, want 1..%d", report.FirstLSN, report.LastLSN, total)
	}
	if report.TruncatedTailBytes == 0 {
		t.Fatalf("expected torn tail to be truncated")
	}
	for i, ok := range seen {
		if ok == 0 {
			t.Fatalf("missing record index %d", i)
		}
	}
	// Reopen and verify LSN continuity continues exactly from the recovered tail.
	w2, err := Open(root, Options{SegmentBytes: 8 << 20})
	if err != nil {
		t.Fatalf("reopen after recovery: %v", err)
	}
	lsn, err := w2.Append(&Record{CollectionID: 1, Type: RecDelete})
	if err != nil || lsn != core.LSN(total+1) {
		_ = w2.Close()
		t.Fatalf("append after recovery lsn=%d err=%v, want %d", lsn, err, total+1)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
}
