package security

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func mustAppend(t *testing.T, log *AuditLog, principal, action, resource, outcome string, details any) *AuditEntry {
	t.Helper()
	e := &AuditEntry{Principal: principal, SourceIP: "127.0.0.1", Action: action, Resource: resource, Outcome: outcome, Details: details}
	if err := log.Append(e); err != nil {
		t.Fatalf("append: %v", err)
	}
	return e
}

func TestAuditLogChainVerifyAndSearch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	log, err := OpenAuditLog(path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	var seqs []uint64
	for i := 0; i < 5; i++ {
		e := mustAppend(t, log, "alice", "auth", "users", "success", map[string]any{"attempt": i})
		seqs = append(seqs, e.Seq)
		if e.Hash == ([32]byte{}) {
			t.Fatal("hash not set")
		}
	}
	if e := mustAppend(t, log, "bob", "ddl", "app.coll", "success", "plain-detail"); e.Seq != 5 {
		t.Fatalf("seq = %d want 5", e.Seq)
	}
	for i := 1; i < len(seqs); i++ {
		if seqs[i] != seqs[i-1]+1 {
			t.Fatalf("seq not monotonic: %v", seqs)
		}
	}
	ok, err := log.Verify()
	if err != nil || !ok {
		t.Fatalf("Verify = %v, %v want true,nil", ok, err)
	}
	// Reopen and verify persisted chain.
	log2, err := OpenAuditLog(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer log2.Close()
	if ok, err := log2.Verify(); err != nil || !ok {
		t.Fatalf("reopen Verify = %v,%v", ok, err)
	}
	if log2.Len() != 6 {
		t.Fatalf("reopened Len = %d want 6", log2.Len())
	}
	// Append after reopen continues the chain.
	if e := mustAppend(t, log2, "alice", "admin", "backup", "success", nil); e.Seq != 6 || e.PrevHash == ([32]byte{}) {
		t.Fatalf("append after reopen seq=%d", e.Seq)
	}
	if ok, err := log2.Verify(); err != nil || !ok {
		t.Fatalf("Verify after continued append = %v,%v", ok, err)
	}
	// Search filters.
	results, err := log2.Search(AuditFilter{Principal: "alice", Action: "auth"})
	if err != nil || len(results) != 5 {
		t.Fatalf("search alice/auth = %d err=%v", len(results), err)
	}
	results, _ = log2.Search(AuditFilter{Action: "ddl", Outcome: "success"})
	if len(results) != 1 || results[0].Principal != "bob" {
		t.Fatalf("search ddl = %+v", results)
	}
	results, _ = log2.Search(AuditFilter{Limit: 2})
	if len(results) != 2 || results[0].Seq != 0 || results[1].Seq != 1 {
		t.Fatalf("search limit = %+v", results)
	}
	results, _ = log2.Search(AuditFilter{HasRange: true, FromSeq: 2, ToSeq: 4})
	if len(results) != 3 || results[0].Seq != 2 || results[2].Seq != 4 {
		t.Fatalf("search range = %+v", results)
	}
	// Emit helper path.
	if err := log2.EmitAuth("carol", "10.0.0.1", "failure", map[string]string{"reason": "bad_password"}); err != nil {
		t.Fatal(err)
	}
	if ok, _ := log2.Verify(); !ok {
		t.Fatal("verify after emit failed")
	}
}

func TestAuditLogTamperDetectionEditDeleteReorder(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	log, err := OpenAuditLog(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	for i := 0; i < 4; i++ {
		mustAppend(t, log, "alice", "auth", "login", "success", map[string]int{"i": i})
	}
	orig, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(orig)), "\n")
	if len(lines) != 4 {
		t.Fatalf("lines=%d", len(lines))
	}
	// Edit a field value preserving JSON validity.
	edited := strings.Replace(string(orig), `"alice"`, `"mallory"`, 1)
	if err := os.WriteFile(path, []byte(edited), 0o600); err != nil {
		t.Fatal(err)
	}
	if ok, err := log.Verify(); ok || err != nil {
		t.Fatalf("edited file Verify = %v,%v want false,nil", ok, err)
	}
	// Reorder lines.
	reordered := lines[1] + "\n" + lines[0] + "\n" + lines[2] + "\n" + lines[3] + "\n"
	_ = os.WriteFile(path, []byte(reordered), 0o600)
	if ok, _ := log.Verify(); ok {
		t.Fatal("reordered file verified")
	}
	// Delete a middle line.
	deleted := lines[0] + "\n" + lines[2] + "\n" + lines[3] + "\n"
	_ = os.WriteFile(path, []byte(deleted), 0o600)
	if ok, _ := log.Verify(); ok {
		t.Fatal("deleted-line file verified")
	}
	// Malformed JSON is detected (not a crash).
	_ = os.WriteFile(path, []byte("{bad json\n"), 0o600)
	if ok, _ := log.Verify(); ok {
		t.Fatal("malformed file verified")
	}
	// Restore valid file; Verify passes again.
	_ = os.WriteFile(path, orig, 0o600)
	if ok, _ := log.Verify(); !ok {
		t.Fatal("restored file did not verify")
	}
}

func TestAuditLogAnchorCatchesTruncation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	anchorPath := filepath.Join(dir, "audit.anchor")
	log, err := NewAuditLog(AuditConfig{Path: path, AnchorPath: anchorPath})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	for i := 0; i < 4; i++ {
		mustAppend(t, log, "alice", "admin", "config", "success", i)
	}
	if _, err := os.Stat(anchorPath); err != nil {
		t.Fatalf("anchor not written: %v", err)
	}
	if ok, err := log.Verify(); !ok || err != nil {
		t.Fatalf("Verify anchored = %v,%v", ok, err)
	}
	orig, _ := os.ReadFile(path)
	lines := strings.Split(strings.TrimSpace(string(orig)), "\n")
	// Truncate last line: internal chain still valid, anchor must catch it.
	_ = os.WriteFile(path, []byte(strings.Join(lines[:3], "\n")+"\n"), 0o600)
	if ok, _ := log.Verify(); ok {
		t.Fatal("anchor did not catch truncation")
	}
	// Restore then tamper anchor hash -> detected.
	_ = os.WriteFile(path, orig, 0o600)
	anchorData, _ := os.ReadFile(anchorPath)
	badAnchor := bytes.Replace(anchorData, []byte(`"seq":3`), []byte(`"seq":2`), 1)
	_ = os.WriteFile(anchorPath, badAnchor, 0o600)
	if ok, _ := log.Verify(); ok {
		t.Fatal("tampered/mismatched anchor verified")
	}
	// VerifyFromAnchor against explicit path works.
	_ = os.WriteFile(anchorPath, anchorData, 0o600)
	if ok, err := log.VerifyFromAnchor(anchorPath); !ok || err != nil {
		t.Fatalf("VerifyFromAnchor = %v,%v", ok, err)
	}
	// External WriteAnchor API.
	extAnchor := filepath.Join(dir, "ext.anchor")
	if err := log.WriteAnchor(extAnchor); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(extAnchor); err != nil {
		t.Fatal(err)
	}
}

func TestAuditLogConcurrentAppendOrdering(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	log, err := NewAuditLog(AuditConfig{Path: path, Fsync: false})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				e := &AuditEntry{Principal: "worker", Action: "op", Resource: "x", Outcome: "success", Details: map[string]int{"g": g, "i": i}}
				if err := log.Append(e); err != nil {
					t.Errorf("append: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if log.Len() != 120 {
		t.Fatalf("Len=%d want 120", log.Len())
	}
	if ok, err := log.Verify(); !ok || err != nil {
		t.Fatalf("concurrent Verify=%v,%v", ok, err)
	}
	entries := log.Entries()
	for i, e := range entries {
		if e.Seq != uint64(i) {
			t.Fatalf("entry %d has seq %d", i, e.Seq)
		}
	}
}

func TestAuditLogRetentionAndArchive(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	archive := filepath.Join(dir, "audit.archive")
	anchor := filepath.Join(dir, "audit.anchor")
	cfg := AuditConfig{Path: path, ArchivePath: archive, AnchorPath: anchor, RetentionEntries: 3}
	log, err := NewAuditLog(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		mustAppend(t, log, "alice", "op", "res", "success", i)
	}
	if log.Len() != 3 {
		t.Fatalf("active entries = %d want 3 (retention)", log.Len())
	}
	if ok, err := log.Verify(); !ok || err != nil {
		t.Fatalf("Verify after retention = %v,%v", ok, err)
	}
	// Archive contains the 7 pruned entries.
	af, err := os.Open(archive)
	if err != nil {
		t.Fatalf("archive: %v", err)
	}
	sc := bufio.NewScanner(af)
	archived := 0
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) != "" {
			archived++
		}
	}
	_ = af.Close()
	if archived != 7 {
		t.Fatalf("archived entries = %d want 7", archived)
	}
	entries := log.Entries()
	if len(entries) != 3 || entries[0].Seq != 7 || entries[2].Seq != 9 {
		t.Fatalf("active entries = %+v", entries)
	}
	// Anchor still points at the latest head and verifies.
	if ok, err := log.Verify(); !ok || err != nil {
		t.Fatalf("Verify anchor after retention = %v,%v", ok, err)
	}
	// Reopen with same config verifies baseline + active.
	log2, err := NewAuditLog(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer log2.Close()
	if log2.Len() != 3 {
		t.Fatalf("reopened Len=%d want 3", log2.Len())
	}
	if ok, err := log2.Verify(); !ok || err != nil {
		t.Fatalf("reopened Verify=%v,%v", ok, err)
	}
	// Appending continues seq at 10.
	e := mustAppend(t, log2, "alice", "op", "res", "success", 10)
	if e.Seq != 10 {
		t.Fatalf("post-retention seq = %d want 10", e.Seq)
	}
	if ok, _ := log2.Verify(); !ok {
		t.Fatal("verify after post-retention append failed")
	}
	// Tampering active file after retention still detected.
	orig, _ := os.ReadFile(path)
	_ = os.WriteFile(path, bytes.Replace(orig, []byte(`"seq":10`), []byte(`"seq":11`), 1), 0o600)
	if ok, _ := log2.Verify(); ok {
		t.Fatal("tampered post-retention file verified")
	}
}

func TestMemoryAuditLog(t *testing.T) {
	log := NewMemoryAuditLog()
	if ok, err := log.Verify(); !ok || err != nil {
		t.Fatalf("empty memory verify = %v,%v", ok, err)
	}
	details := map[string]any{"b": 2, "a": 1, "nested": map[string]string{"z": "last", "a": "first"}}
	e := mustAppend(t, log, "p", "auth", "r", "success", details)
	if e.Seq != 0 || e.Hash == ([32]byte{}) {
		t.Fatalf("memory append = %+v", e)
	}
	if ok, err := log.Verify(); !ok || err != nil {
		t.Fatalf("memory verify = %v,%v", ok, err)
	}
	if got, _ := log.Search(AuditFilter{Principal: "p"}); len(got) != 1 {
		t.Fatalf("memory search = %+v", got)
	}
	// Anchor on memory log.
	anchorPath := filepath.Join(t.TempDir(), "mem.anchor")
	if err := log.WriteAnchor(anchorPath); err != nil {
		t.Fatal(err)
	}
	if ok, err := log.VerifyFromAnchor(anchorPath); !ok || err != nil {
		t.Fatalf("memory anchored verify = %v,%v", ok, err)
	}
	if err := log.Anchor(); err == nil {
		t.Fatal("Anchor without AnchorPath should error")
	}
}
