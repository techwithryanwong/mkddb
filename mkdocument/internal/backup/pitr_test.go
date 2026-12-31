package backup

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

func openTestEngine(t *testing.T, dir string) *storage.DiskEngine {
	t.Helper()
	cfg := core.DefaultConfig()
	cfg.DataDir = dir
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	eng, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		t.Fatalf("open engine %s: %v", dir, err)
	}
	return eng
}

func walRecord(lsn core.LSN, collID core.CollectionID, typ wal.RecordType, payload wal.Payload) *wal.Record {
	return &wal.Record{LSN: lsn, CollectionID: collID, Type: typ, Payload: payload.EncodePayload()}
}

func appendWALEntries(t *testing.T, dataDir string, collID core.CollectionID, entries []struct {
	typ  wal.RecordType
	data []byte
	doc  core.DocID
	ver  uint64
}) {
	t.Helper()
	w, err := wal.Open(dataDir, wal.Options{})
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}
	defer w.Close()
	for _, e := range entries {
		var p wal.Payload
		switch e.typ {
		case wal.RecInsert:
			p = wal.InsertPayload{DocID: e.doc, Version: e.ver, Data: e.data}
		case wal.RecUpdate:
			p = wal.UpdatePayload{DocID: e.doc, Version: e.ver, PostImage: e.data}
		case wal.RecDelete:
			p = wal.DeletePayload{DocID: e.doc, Version: e.ver}
		default:
			t.Fatalf("unsupported record type %d", e.typ)
		}
		if _, err := w.Append(walRecord(0, collID, p.RecordType(), p)); err != nil {
			t.Fatalf("append WAL: %v", err)
		}
	}
	if err := w.Sync(); err != nil {
		t.Fatalf("sync WAL: %v", err)
	}
}

type docState struct {
	data    []byte
	version uint64
	deleted bool
}

func snapshotState(t *testing.T, dir, coll string) map[core.DocID]docState {
	t.Helper()
	eng := openTestEngine(t, dir)
	defer eng.Close()
	out := map[core.DocID]docState{}
	if err := eng.ScanDocs(coll, storage.SnapshotTS(^uint64(0)), func(r storage.DocRecord) error {
		out[r.DocID] = docState{data: append([]byte(nil), r.Bytes...), version: r.Version}
		return nil
	}); err != nil {
		t.Fatalf("scan %s: %v", dir, err)
	}
	// Also inspect tombstones for deleted docs by scanning IDs we expect.
	for id := core.DocID(1); id <= 8; id++ {
		rec, ok, err := eng.GetDoc(coll, id, storage.SnapshotTS(^uint64(0)))
		if err != nil {
			t.Fatal(err)
		}
		if ok && rec.Deleted {
			out[id] = docState{version: rec.Version, deleted: true}
		}
	}
	return out
}

func TestBackupRestoreVerifyAndPITR(t *testing.T) {
	dataDir := t.TempDir()
	backupDir := t.TempDir()
	coll := "docs"

	eng := openTestEngine(t, dataDir)
	if err := eng.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
		t.Fatal(err)
	}
	id1, err := eng.PutDoc(coll, nil, []byte("v100-a"), 100)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := eng.PutDoc(coll, nil, []byte("x100"), 100)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := storage.LoadManifest(filepath.Join(dataDir, "default", coll))
	if err != nil {
		t.Fatal(err)
	}
	collID := core.CollectionID(manifest.CollectionID)

	// WAL at backup time (version 100).
	appendWALEntries(t, dataDir, collID, []struct {
		typ  wal.RecordType
		data []byte
		doc  core.DocID
		ver  uint64
	}{
		{wal.RecInsert, []byte("v100-a"), id1, 100},
		{wal.RecInsert, []byte("x100"), id2, 100},
	})

	m, err := Create(dataDir, backupDir, false, false)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if m.ClusterTime != 100 {
		t.Fatalf("backup cluster time = %d want 100", m.ClusterTime)
	}
	if err := Verify(backupDir); err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if len(m.Files) == 0 {
		t.Fatal("backup copied no files")
	}

	// Post-backup writes only in WAL: version 200 (update id1, insert id3,
	// delete id2), version 250 (update id1), version 300 (update id1, insert id4).
	appendWALEntries(t, dataDir, collID, []struct {
		typ  wal.RecordType
		data []byte
		doc  core.DocID
		ver  uint64
	}{
		{wal.RecUpdate, []byte("v200"), id1, 200},
		{wal.RecInsert, []byte("z200"), 3, 200},
		{wal.RecDelete, nil, id2, 200},
		{wal.RecUpdate, []byte("v250"), id1, 250},
		{wal.RecUpdate, []byte("v300"), id1, 300},
		{wal.RecInsert, []byte("w300"), 4, 300},
	})
	// Operators can also append/copy newer WAL segments directly into
	// <backupDir>/wal; PITR discovers that archive without wal-archive.
	copyLiveWAL := func() {
		entries, err := os.ReadDir(filepath.Join(dataDir, "wal"))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			data, err := os.ReadFile(filepath.Join(dataDir, "wal", e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(backupDir, "wal", e.Name()), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	copyLiveWAL()
	mirrorOut := filepath.Join(t.TempDir(), "mirror260")
	if err := PointInTime(backupDir, mirrorOut, 260); err != nil {
		t.Fatalf("PITR via backupDir/wal mirror: %v", err)
	}
	mirrorState := snapshotState(t, mirrorOut, coll)
	if string(mirrorState[id1].data) != "v250" || !mirrorState[id2].deleted {
		t.Fatalf("mirror PITR state = %+v", mirrorState)
	}
	if err := ArchiveWAL(backupDir, filepath.Join(dataDir, "wal")); err != nil {
		t.Fatalf("ArchiveWAL: %v", err)
	}

	// Target before backup errors.
	beforeDir := filepath.Join(t.TempDir(), "before")
	if err := PointInTime(backupDir, beforeDir, 50); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("target before backup error = %v", err)
	}
	if _, err := os.Stat(beforeDir); !os.IsNotExist(err) {
		t.Fatalf("PITR should not create output on out-of-range error")
	}
	// Target beyond available log errors.
	beyondDir := filepath.Join(t.TempDir(), "beyond")
	if err := PointInTime(backupDir, beyondDir, 400); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("target beyond WAL error = %v", err)
	}
	if _, err := os.Stat(beyondDir); !os.IsNotExist(err) {
		t.Fatalf("PITR should not create output on beyond-log error")
	}

	// PITR to arbitrary time 260 (after 200 and 250, before 300).
	outDir := filepath.Join(t.TempDir(), "pitr260")
	if err := PointInTime(backupDir, outDir, 260); err != nil {
		t.Fatalf("PITR 260: %v", err)
	}
	state := snapshotState(t, outDir, coll)
	if string(state[id1].data) != "v250" || state[id1].version != 250 {
		t.Fatalf("id1@260 = %+v", state[id1])
	}
	if !state[id2].deleted || state[id2].version != 200 {
		t.Fatalf("id2@260 = %+v", state[id2])
	}
	if string(state[3].data) != "z200" || state[3].version != 200 {
		t.Fatalf("id3@260 = %+v", state[3])
	}
	if _, ok := state[4]; ok {
		t.Fatalf("id4 should not exist at 260: %+v", state[4])
	}
	// Byte-equivalent to a reference state at 200/250.
	refDir := t.TempDir()
	refEng := openTestEngine(t, refDir)
	if err := refEng.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
		t.Fatal(err)
	}
	rid1, err := refEng.PutDoc(coll, nil, []byte("v100-a"), 100)
	if err != nil {
		t.Fatal(err)
	}
	rid2, err := refEng.PutDoc(coll, nil, []byte("x100"), 100)
	if err != nil {
		t.Fatal(err)
	}
	if rid1 != id1 || rid2 != id2 {
		t.Fatalf("reference ids %d,%d want %d,%d", rid1, rid2, id1, id2)
	}
	if _, err := refEng.PutDoc(coll, &rid1, []byte("v200"), 200); err != nil {
		t.Fatal(err)
	}
	rid3, err := refEng.PutDoc(coll, nil, []byte("z200"), 200)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := refEng.DeleteDoc(coll, rid2, 200); err != nil {
		t.Fatal(err)
	}
	if _, err := refEng.PutDoc(coll, &rid1, []byte("v250"), 250); err != nil {
		t.Fatal(err)
	}
	if rid3 != 3 {
		t.Fatalf("reference id3 = %d", rid3)
	}
	if err := refEng.Flush(); err != nil {
		t.Fatal(err)
	}
	refEng.Close()
	gotScan := snapshotState(t, outDir, coll)
	refScan := snapshotState(t, refDir, coll)
	if len(gotScan) != len(refScan) {
		t.Fatalf("state sizes differ: got %v ref %v", gotScan, refScan)
	}
	for id, want := range refScan {
		got := gotScan[id]
		if got.version != want.version || got.deleted != want.deleted || string(got.data) != string(want.data) {
			t.Fatalf("doc %d state got %+v want %+v", id, got, want)
		}
	}

	// PITR at target 300 includes id4.
	out300 := filepath.Join(t.TempDir(), "pitr300")
	if err := PointInTime(backupDir, out300, 300); err != nil {
		t.Fatalf("PITR 300: %v", err)
	}
	st300 := snapshotState(t, out300, coll)
	if string(st300[id1].data) != "v300" || string(st300[4].data) != "w300" {
		t.Fatalf("target 300 state = %v", st300)
	}

	// Idempotent replay twice on the same data directory.
	if err := ReplayWAL(out300, filepath.Join(backupDir, "wal-archive", "wal"), 0, 300); err != nil {
		t.Fatalf("second replay: %v", err)
	}
	stAgain := snapshotState(t, out300, coll)
	if len(stAgain) != len(st300) {
		t.Fatalf("idempotent replay changed state: %v -> %v", st300, stAgain)
	}
	for id, want := range st300 {
		got := stAgain[id]
		if got.version != want.version || got.deleted != want.deleted || string(got.data) != string(want.data) {
			t.Fatalf("idempotent doc %d got %+v want %+v", id, got, want)
		}
	}

	// Purge survival: purge id3 after backup; PITR still cannot resurrect it.
	if err := AppendPurgeRecord(backupDir, PurgeRecord{Collection: coll, DocID: 3, AtMS: 260, Reason: "gdpr"}); err != nil {
		t.Fatal(err)
	}
	purgedDir := filepath.Join(t.TempDir(), "pitr-purge")
	hookCalls := 0
	if err := PointInTimeWithOptions(backupDir, purgedDir, 260, RestoreOptions{PurgeReplay: func(rec PurgeRecord) error {
		hookCalls++
		return nil
	}}); err != nil {
		t.Fatalf("PITR purge: %v", err)
	}
	pstate := snapshotState(t, purgedDir, coll)
	if !pstate[3].deleted {
		t.Fatalf("purged id3 resurrected: %+v", pstate[3])
	}
	if hookCalls == 0 {
		t.Fatal("purge replay hook not called")
	}
	// Subsequent WAL replay up to 300 must not resurrect purged id3 either.
	if err := ReplayWAL(purgedDir, filepath.Join(backupDir, "wal-archive", "wal"), 0, 300); err != nil {
		t.Fatal(err)
	}
	pstate2 := snapshotState(t, purgedDir, coll)
	if !pstate2[3].deleted {
		t.Fatalf("purged id3 resurrected by replay: %+v", pstate2[3])
	}

	// Restore/Verify behavior: corrupt payload refuses restore; overwrite
	// protection; force restore; encrypted backup round trip.
	corruptBackup := t.TempDir()
	if _, err := Create(dataDir, corruptBackup, false, false); err != nil {
		t.Fatal(err)
	}
	if err := Verify(corruptBackup); err != nil {
		t.Fatal(err)
	}
	// Corrupt one file.
	var targetFile string
	filepath.WalkDir(filepath.Join(corruptBackup, "files"), func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && targetFile == "" {
			targetFile = path
		}
		return nil
	})
	if targetFile == "" {
		t.Fatal("no backed up file to corrupt")
	}
	f, err := os.OpenFile(targetFile, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte("corrupt"))
	f.Close()
	if err := Verify(corruptBackup); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt Verify error = %v", err)
	}
	nonEmpty := t.TempDir()
	if err := os.WriteFile(filepath.Join(nonEmpty, "keep"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Restore(backupDir, nonEmpty); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("restore over non-empty error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(nonEmpty, "keep")); err != nil {
		t.Fatal("restore over non-empty modified destination")
	}
	if err := RestoreWithOptions(backupDir, nonEmpty, RestoreOptions{Force: true}); err != nil {
		t.Fatalf("force restore: %v", err)
	}
	// Restored state at backup time is initial state.
	restored := snapshotState(t, nonEmpty, coll)
	if string(restored[id1].data) != "v100-a" || string(restored[id2].data) != "x100" {
		t.Fatalf("restored backup state = %+v", restored)
	}
	// Encrypted backup.
	encDir := t.TempDir()
	key := []byte("test-backup-encryption-key")
	if _, err := CreateWithOptions(dataDir, encDir, CreateOptions{Key: key}); err != nil {
		t.Fatalf("encrypted create: %v", err)
	}
	if err := Verify(encDir); err != nil {
		t.Fatalf("encrypted verify: %v", err)
	}
	encOut := filepath.Join(t.TempDir(), "enc-out")
	if err := Restore(encDir, encOut); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("encrypted restore without key error = %v", err)
	}
	if err := RestoreWithOptions(encDir, encOut, RestoreOptions{Key: key}); err != nil {
		t.Fatalf("encrypted restore: %v", err)
	}
	if got := snapshotState(t, encOut, coll); string(got[id1].data) != "v100-a" {
		t.Fatalf("encrypted restored state = %+v", got)
	}
	if err := RestoreWithOptions(encDir, filepath.Join(t.TempDir(), "bad-key"), RestoreOptions{Key: []byte("wrong")}); err == nil {
		t.Fatal("wrong key restore should fail")
	}
}

func TestPITROplogArchive(t *testing.T) {
	dataDir := t.TempDir()
	backupDir := t.TempDir()
	coll := "items"
	eng := openTestEngine(t, dataDir)
	if err := eng.CreateCollection(storage.DefaultCollectionOptions(coll)); err != nil {
		t.Fatal(err)
	}
	id1, err := eng.PutDoc(coll, nil, []byte("base"), 100)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	eng.Close()
	if _, err := Create(dataDir, backupDir, false, false); err != nil {
		t.Fatal(err)
	}
	// Oplog archive with records at 200 and 300.
	f, err := os.Create(filepath.Join(backupDir, "oplog.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	enc := json.NewEncoder(f)
	if err := enc.Encode(OplogFileRecord{Collection: coll, DocID: id1, Version: 200, ClusterTime: 200, Op: "update", PostImage: []byte("at200")}); err != nil {
		t.Fatal(err)
	}
	if err := enc.Encode(OplogFileRecord{Collection: coll, DocID: id1, Version: 300, ClusterTime: 300, Op: "update", PostImage: []byte("at300")}); err != nil {
		t.Fatal(err)
	}
	f.Close()
	outDir := filepath.Join(t.TempDir(), "oplog-out")
	if err := PointInTime(backupDir, outDir, 250); err != nil {
		t.Fatalf("oplog PITR: %v", err)
	}
	state := snapshotState(t, outDir, coll)
	if string(state[id1].data) != "at200" || state[id1].version != 200 {
		t.Fatalf("oplog state at 250 = %+v", state[id1])
	}
	if err := PointInTime(backupDir, filepath.Join(t.TempDir(), "oplog-beyond"), 400); err == nil {
		t.Fatal("oplog target beyond archive should error")
	}
}
