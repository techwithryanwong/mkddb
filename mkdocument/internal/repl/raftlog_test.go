package repl

import (
	"bytes"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestRaftLogAppendTruncateReopenModel(t *testing.T) {
	dir := t.TempDir()
	l, err := OpenRaftLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	model := []RaftEntry{}
	verify := func(log *RaftLog, m []RaftEntry) {
		t.Helper()
		if got := log.LastIndex(); len(m) == 0 {
			if got != log.BaseIndex() {
				t.Fatalf("lastIndex=%d want base %d", got, log.BaseIndex())
			}
		} else if got != m[len(m)-1].Index {
			t.Fatalf("lastIndex=%d want %d", got, m[len(m)-1].Index)
		}
		if len(m) > 0 {
			if got := log.LastTerm(); got != m[len(m)-1].Term {
				t.Fatalf("lastTerm=%d want %d", got, m[len(m)-1].Term)
			}
		}
		gotEntries, err := log.EntriesFrom(1, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(gotEntries) != len(m) {
			t.Fatalf("entries len=%d want %d", len(gotEntries), len(m))
		}
		for i := range m {
			if gotEntries[i].Index != m[i].Index || gotEntries[i].Term != m[i].Term || !bytes.Equal(gotEntries[i].Command, m[i].Command) {
				t.Fatalf("entry %d = %+v want %+v", i, gotEntries[i], m[i])
			}
			e, ok, err := log.Entry(m[i].Index)
			if err != nil || !ok || e.Term != m[i].Term || !bytes.Equal(e.Command, m[i].Command) {
				t.Fatalf("Entry(%d)=%+v ok=%v err=%v", m[i].Index, e, ok, err)
			}
			term, ok := log.TermAt(m[i].Index)
			if !ok || term != m[i].Term {
				t.Fatalf("TermAt(%d)=%d,%v want %d", m[i].Index, term, ok, m[i].Term)
			}
		}
		// Entry past last is absent.
		if _, ok, err := log.Entry(log.LastIndex() + 1); err != nil || ok {
			t.Fatalf("past-last Entry: ok=%v err=%v", ok, err)
		}
	}
	rng := rand.New(rand.NewSource(3))
	for step := 0; step < 200; step++ {
		switch rng.Intn(5) {
		case 0, 1, 2:
			n := rng.Intn(4) + 1
			batch := make([]RaftEntry, n)
			term := Term(step%7 + 1)
			nextIdx := l.LastIndex() + 1
			for i := range batch {
				cmd := make([]byte, rng.Intn(40))
				rng.Read(cmd)
				batch[i] = RaftEntry{Index: nextIdx + LogIndex(i), Term: term, Command: cmd}
			}
			if err := l.Append(batch); err != nil {
				t.Fatalf("Append: %v", err)
			}
			model = append(model, batch...)
		case 3:
			if len(model) > 0 {
				from := model[rng.Intn(len(model))].Index
				if err := l.TruncateSuffix(from); err != nil {
					t.Fatalf("TruncateSuffix(%d): %v", from, err)
				}
				cut := int(from - 1)
				if cut < 0 {
					cut = 0
				}
				if cut > len(model) {
					cut = len(model)
				}
				model = model[:cut]
			}
		case 4:
			// Reopen and verify persistence.
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			l, err = OpenRaftLog(dir)
			if err != nil {
				t.Fatal(err)
			}
		}
		verify(l, model)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, err := OpenRaftLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	verify(l2, model)
}

func TestRaftLogAppendEntriesConflictSuffixOnlyOnConflict(t *testing.T) {
	dir := t.TempDir()
	l, err := OpenRaftLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	base := []RaftEntry{
		{Index: 1, Term: 1, Command: []byte("a")},
		{Index: 2, Term: 1, Command: []byte("b")},
		{Index: 3, Term: 1, Command: []byte("c")},
		{Index: 4, Term: 1, Command: []byte("d")},
	}
	if err := l.Append(base); err != nil {
		t.Fatal(err)
	}
	// Matching prefix with no conflict must not truncate or change anything.
	sizeBefore := l.segs[len(l.segs)-1].size
	if err := l.AppendEntries([]RaftEntry{{Index: 1, Term: 1, Command: []byte("different-but-same-term")}, {Index: 2, Term: 1, Command: []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	if l.LastIndex() != 4 || l.segs[len(l.segs)-1].size != sizeBefore {
		t.Fatal("matching prefix caused truncation or writes")
	}
	e, _, _ := l.Entry(1)
	if string(e.Command) != "a" {
		t.Fatalf("matching append overwrote command: %q", e.Command)
	}
	// Conflict at index 3 with term 2 truncates suffix 3..4 and appends 3..6.
	conflict := []RaftEntry{
		{Index: 2, Term: 1, Command: []byte("b")},
		{Index: 3, Term: 2, Command: []byte("C")},
		{Index: 4, Term: 2, Command: []byte("D")},
		{Index: 5, Term: 2, Command: []byte("E")},
		{Index: 6, Term: 2, Command: []byte("F")},
	}
	if err := l.AppendEntries(conflict); err != nil {
		t.Fatal(err)
	}
	got, err := l.EntriesFrom(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []RaftEntry{
		{Index: 1, Term: 1, Command: []byte("a")},
		{Index: 2, Term: 1, Command: []byte("b")},
		{Index: 3, Term: 2, Command: []byte("C")},
		{Index: 4, Term: 2, Command: []byte("D")},
		{Index: 5, Term: 2, Command: []byte("E")},
		{Index: 6, Term: 2, Command: []byte("F")},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d entries want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Index != want[i].Index || got[i].Term != want[i].Term || !bytes.Equal(got[i].Command, want[i].Command) {
			t.Fatalf("entry %d = %+v want %+v", i, got[i], want[i])
		}
	}
	// Gap rejected.
	if err := l.AppendEntries([]RaftEntry{{Index: 9, Term: 2, Command: []byte("X")}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("gap AppendEntries err=%v", err)
	}
	// Reopen retains conflict-resolved log.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, err := OpenRaftLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	got2, err := l2.EntriesFrom(1, 0)
	if err != nil || len(got2) != len(want) || got2[3].Term != 2 {
		t.Fatalf("reopen entries=%+v err=%v", got2, err)
	}
}

func TestRaftLogSnapshotCompactionAndTruncation(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultRaftLogConfig(dir)
	cfg.SegmentBytes = 128 // force rotation
	l, err := OpenRaftLogWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 10; i++ {
		e := RaftEntry{Index: LogIndex(i), Term: Term((i-1)/3 + 1), Command: []byte{byte(i), 1, 2, 3}}
		if err := l.Append([]RaftEntry{e}); err != nil {
			t.Fatal(err)
		}
	}
	if len(l.segs) < 2 {
		t.Fatalf("expected segment rotation, got %d segments", len(l.segs))
	}
	// Compact at index 5.
	term5, ok := l.TermAt(5)
	if !ok {
		t.Fatal("TermAt(5) missing")
	}
	if err := l.Compact(5, term5); err != nil {
		t.Fatal(err)
	}
	if l.BaseIndex() != 5 || l.BaseTerm() != term5 || l.LastIndex() != 10 {
		t.Fatalf("after compact base=%d/%d last=%d", l.BaseIndex(), l.BaseTerm(), l.LastIndex())
	}
	if _, ok, err := l.Entry(5); err != nil || ok {
		t.Fatalf("entry 5 still present after compact: ok=%v err=%v", ok, err)
	}
	if _, ok, _ := l.Entry(6); !ok {
		t.Fatal("entry 6 lost after compact")
	}
	// Out-of-order / mismatched snapshot terms rejected.
	if err := l.Compact(4, term5); err == nil {
		t.Fatal("compaction below base accepted")
	}
	if err := l.Compact(8, term5+100); err == nil {
		t.Fatal("wrong snapshot term accepted")
	}
	if err := l.Compact(11, term5); err == nil {
		t.Fatal("compaction beyond last accepted")
	}
	if err := l.TruncateSuffix(5); err == nil {
		t.Fatal("truncate at base accepted")
	}
	// Reopen retains compacted base and remaining entries.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, err := OpenRaftLogWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if l2.BaseIndex() != 5 || l2.BaseTerm() != term5 || l2.LastIndex() != 10 {
		t.Fatalf("reopen base=%d/%d last=%d", l2.BaseIndex(), l2.BaseTerm(), l2.LastIndex())
	}
	from, err := l2.EntriesFrom(1, 0)
	if err != nil || len(from) != 5 || from[0].Index != 6 {
		t.Fatalf("EntriesFrom after compact: len=%d err=%v", len(from), err)
	}
	// Append after compaction continues at 11.
	if err := l2.Append([]RaftEntry{{Index: 11, Term: 5, Command: []byte("k")}}); err != nil {
		t.Fatal(err)
	}
	// Delta compaction to last entry empties log but preserves base.
	e11, _, _ := l2.Entry(11)
	if err := l2.Compact(11, e11.Term); err != nil {
		t.Fatal(err)
	}
	if l2.LastIndex() != 11 || l2.LastTerm() != e11.Term || len(l2.segs) != 0 {
		t.Fatalf("after empty compact last=%d/%d segs=%d", l2.LastIndex(), l2.LastTerm(), len(l2.segs))
	}
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}
	l3, err := OpenRaftLogWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if l3.BaseIndex() != 11 || l3.LastIndex() != 11 || l3.LastTerm() != e11.Term {
		t.Fatalf("reopen empty compact base=%d last=%d/%d", l3.BaseIndex(), l3.LastIndex(), l3.LastTerm())
	}
	if err := l3.Append([]RaftEntry{{Index: 12, Term: 6, Command: []byte("x")}}); err != nil {
		t.Fatal(err)
	}
	if l3.LastIndex() != 12 {
		t.Fatalf("append after empty compact last=%d", l3.LastIndex())
	}
	defer l3.Close()
	// Truncate suffix across segments and reopen.
	if err := l3.Append([]RaftEntry{
		{Index: 13, Term: 6, Command: []byte("y")},
		{Index: 14, Term: 6, Command: []byte("z")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := l3.TruncateSuffix(13); err != nil {
		t.Fatal(err)
	}
	if l3.LastIndex() != 12 {
		t.Fatalf("after suffix truncate last=%d", l3.LastIndex())
	}
	if err := l3.Close(); err != nil {
		t.Fatal(err)
	}
	l4, err := OpenRaftLogWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l4.Close()
	if l4.LastIndex() != 12 || l4.BaseIndex() != 11 {
		t.Fatalf("reopen after truncate last=%d base=%d", l4.LastIndex(), l4.BaseIndex())
	}
}

func TestRaftLogPersistentStateAndFsyncOrdering(t *testing.T) {
	dir := t.TempDir()
	l, err := OpenRaftLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if st, _ := l.State(); st.CurrentTerm != 0 || st.VotedFor != 0 {
		t.Fatalf("initial state %+v", st)
	}
	if err := l.SaveState(RaftState{CurrentTerm: 1, VotedFor: 2}); err != nil {
		t.Fatal(err)
	}
	// Term decrease and changing an existing vote rejected.
	if err := l.SaveState(RaftState{CurrentTerm: 0, VotedFor: 0}); err == nil {
		t.Fatal("term decrease accepted")
	}
	if err := l.SaveState(RaftState{CurrentTerm: 1, VotedFor: 3}); err == nil {
		t.Fatal("changed vote in same term accepted")
	}
	if err := l.SaveState(RaftState{CurrentTerm: 1, VotedFor: 2}); err != nil {
		t.Fatalf("idempotent vote save failed: %v", err)
	}
	// Idempotent overwrite: rawWriteBytes helper to save state.
	events := []string{}
	oldFsync := raftFsyncFile
	oldRename := raftRenameFile
	raftFsyncFile = func(f *os.File) error {
		events = append(events, "fsync:"+filepath.Base(f.Name()))
		return f.Sync()
	}
	raftRenameFile = func(oldPath, newPath string) error {
		events = append(events, "rename:"+filepath.Base(newPath))
		return os.Rename(oldPath, newPath)
	}
	defer func() { raftFsyncFile = oldFsync; raftRenameFile = oldRename }()
	// SaveState must fsync the temp file before rename.
	events = nil
	if err := l.SaveTermAndVote(2, 0); err != nil {
		t.Fatal(err)
	}
	fsyncIdx, renameIdx := -1, -1
	for i, ev := range events {
		if ev == "fsync:raft.meta.tmp" && fsyncIdx < 0 {
			fsyncIdx = i
		}
		if ev == "rename:raft.meta" && renameIdx < 0 {
			renameIdx = i
		}
	}
	if fsyncIdx < 0 || renameIdx < fsyncIdx {
		t.Fatalf("meta fsync ordering wrong: %v", events)
	}
	// Append must fsync the segment before returning.
	events = nil
	if err := l.Append([]RaftEntry{{Index: 1, Term: 2, Command: []byte("cmd")}}); err != nil {
		t.Fatal(err)
	}
	foundSegFsync := false
	for _, ev := range events {
		if len(ev) > 6 && ev[:6] == "fsync:" && ev != "fsync:raft.meta.tmp" && ev != "fsync:"+filepath.Base(dir) {
			// Directory fsync is allowed too; require a .seg fsync.
			if filepath.Ext(ev) == ".seg" {
				foundSegFsync = true
			}
		}
	}
	if !foundSegFsync {
		t.Fatalf("append did not fsync segment: %v", events)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	raftFsyncFile = oldFsync
	raftRenameFile = oldRename
	l2, err := OpenRaftLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	st, err := l2.State()
	if err != nil || st.CurrentTerm != 2 || st.VotedFor != 0 {
		t.Fatalf("reopen state=%+v err=%v", st, err)
	}
	// Append failure (fsync injection) must not advance LastIndex.
	raftFsyncFile = func(f *os.File) error {
		if filepath.Ext(f.Name()) == ".seg" {
			return os.ErrInvalid
		}
		return f.Sync()
	}
	err = l2.Append([]RaftEntry{{Index: 2, Term: 2, Command: []byte("fail")}})
	raftFsyncFile = oldFsync
	if err == nil {
		t.Fatal("fsync failure ignored")
	}
	if l2.LastIndex() != 1 {
		t.Fatalf("LastIndex advanced after failed append: %d", l2.LastIndex())
	}
	// A subsequent successful append still works.
	if err := l2.Append([]RaftEntry{{Index: 2, Term: 2, Command: []byte("ok")}}); err != nil {
		t.Fatalf("append after rollback: %v", err)
	}
	if e, ok, err := l2.Entry(2); err != nil || !ok || string(e.Command) != "ok" {
		t.Fatalf("entry 2 after recovery: %+v ok=%v err=%v", e, ok, err)
	}
}

func TestRaftLogTornTailAndCorruption(t *testing.T) {
	dir := t.TempDir()
	l, err := OpenRaftLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append([]RaftEntry{
		{Index: 1, Term: 1, Command: []byte("one")},
		{Index: 2, Term: 1, Command: []byte("two")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(dir, raftSegmentName(1))
	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	// Torn tail: drop last 3 bytes of the second record.
	if err := os.WriteFile(segPath, raw[:len(raw)-3], 0o644); err != nil {
		t.Fatal(err)
	}
	l2, err := OpenRaftLog(dir)
	if err != nil {
		t.Fatalf("open with torn tail: %v", err)
	}
	if l2.LastIndex() != 1 {
		t.Fatalf("torn tail should drop second entry, last=%d", l2.LastIndex())
	}
	if err := l2.Append([]RaftEntry{{Index: 2, Term: 2, Command: []byte("new")}}); err != nil {
		t.Fatal(err)
	}
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}
	// Corrupt a record byte -> KindCorrupt.
	raw, _ = os.ReadFile(segPath)
	raw[raftSegmentHeaderSize+8] ^= 0xff // index byte inside record
	if err := os.WriteFile(segPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRaftLog(dir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("record corruption err=%v want KindCorrupt", err)
	}
	// Corrupt header magic -> KindCorrupt.
	raw[0] = 'X'
	if err := os.WriteFile(segPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRaftLog(dir); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("header corruption err=%v want KindCorrupt", err)
	}
	// Corrupt meta -> KindCorrupt.
	dir2 := t.TempDir()
	l3, _ := OpenRaftLog(dir2)
	_ = l3.SaveTermAndVote(3, 1)
	_ = l3.Close()
	metaRaw, err := os.ReadFile(filepath.Join(dir2, "raft.meta"))
	if err != nil {
		t.Fatal(err)
	}
	metaRaw[20] ^= 0xff
	if err := os.WriteFile(filepath.Join(dir2, "raft.meta"), metaRaw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRaftLog(dir2); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("meta corruption err=%v want KindCorrupt", err)
	}
}

func TestRaftLogAppendValidation(t *testing.T) {
	l, err := OpenRaftLog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	// Non-contiguous index rejected.
	if err := l.Append([]RaftEntry{{Index: 2, Term: 1, Command: []byte("x")}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("non-contiguous append err=%v", err)
	}
	if l.LastIndex() != 0 {
		t.Fatal("failed append advanced last index")
	}
	if err := l.Append(nil); err != nil {
		t.Fatal(err)
	}
	// Non-contiguous batch rejected before writing anything.
	if err := l.Append([]RaftEntry{{Index: 1, Term: 1}, {Index: 3, Term: 1}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("batch gap err=%v", err)
	}
	if l.LastIndex() != 0 || len(l.segs) != 0 {
		t.Fatal("invalid batch partially written")
	}
	// Clone commands returned by Entry are independent copies.
	if err := l.Append([]RaftEntry{{Index: 1, Term: 1, Command: []byte("orig")}}); err != nil {
		t.Fatal(err)
	}
	e, _, _ := l.Entry(1)
	e.Command[0] = 'X'
	e2, _, _ := l.Entry(1)
	if string(e2.Command) != "orig" {
		t.Fatalf("Entry returned aliased command: %q", e2.Command)
	}
}

func FuzzOpenRaftLog(f *testing.F) {
	dir := f.TempDir()
	l, err := OpenRaftLog(dir)
	if err == nil {
		_ = l.Append([]RaftEntry{{Index: 1, Term: 1, Command: []byte("seed")}})
		_ = l.Close()
	}
	if raw, err := os.ReadFile(filepath.Join(dir, raftSegmentName(1))); err == nil {
		f.Add(raw)
	}
	f.Add([]byte("garbage"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			return
		}
		d := t.TempDir()
		if err := os.WriteFile(filepath.Join(d, raftSegmentName(1)), data, 0o644); err != nil {
			t.Fatal(err)
		}
		l, err := OpenRaftLog(d)
		if err != nil {
			return
		}
		_ = l.LastIndex()
		_, _ = l.EntriesFrom(1, 10)
		if err := l.Append([]RaftEntry{{Index: l.LastIndex() + 1, Term: 1, Command: []byte("x")}}); err == nil {
			if _, _, err := l.Entry(l.LastIndex()); err != nil {
				t.Fatalf("entry read failed: %v", err)
			}
		}
		_ = l.Close()
		_ = d
	})
}

func TestRaftLogRepresentsRandomModel(t *testing.T) {
	// Additional random model covering AppendEntries/compact interleavings.
	dir := t.TempDir()
	l, err := OpenRaftLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	rng := rand.New(rand.NewSource(99))
	model := []RaftEntry{}
	for i := 0; i < 100; i++ {
		if rng.Intn(3) == 0 && len(model) > 0 {
			cut := rng.Intn(len(model))
			from := model[cut].Index
			if from > l.BaseIndex() {
				if err := l.TruncateSuffix(from); err != nil {
					t.Fatal(err)
				}
				model = model[:cut]
			}
		}
		if rng.Intn(4) == 0 && len(model) > 0 {
			// conflict append from random position.
			pos := rng.Intn(len(model))
			from := model[pos].Index
			if from <= l.BaseIndex() {
				continue
			}
			newTerm := model[pos].Term + 1
			batch := []RaftEntry{}
			for j := from; j <= from+2; j++ {
				batch = append(batch, RaftEntry{Index: j, Term: newTerm, Command: []byte{byte(j)}})
			}
			if err := l.AppendEntries(batch); err != nil {
				t.Fatal(err)
			}
			model = append(model[:pos], batch...)
		} else {
			idx := l.LastIndex() + 1
			e := RaftEntry{Index: idx, Term: Term(rng.Intn(5) + 1), Command: []byte{byte(idx)}}
			if err := l.Append([]RaftEntry{e}); err != nil {
				t.Fatal(err)
			}
			model = append(model, e)
		}
		got, err := l.EntriesFrom(1, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(model) {
			t.Fatalf("step %d: len %d != model %d", i, len(got), len(model))
		}
		for j := range model {
			if !reflect.DeepEqual(got[j].Index, model[j].Index) || got[j].Term != model[j].Term || !bytes.Equal(got[j].Command, model[j].Command) {
				t.Fatalf("step %d entry %d mismatch: %+v vs %+v", i, j, got[j], model[j])
			}
		}
	}
}
