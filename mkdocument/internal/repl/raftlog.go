package repl

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Dedicated Raft log + persistent state (task M8-01).
//
// Design decision D15: the Raft log is SEPARATE from the storage WAL. Entries
// are (index, term, command) and support append + conflict-suffix truncation;
// the persistent state stores currentTerm/votedFor plus snapshot base index/term.
//
// On-disk layout in <dir>:
//   - raft.meta (48 bytes, written atomically: tmp + fsync + rename + dir fsync):
//       magic "MKRFTMD1" (8) | version u32 | currentTerm u64 | votedFor u64 |
//       baseIndex u64 | baseTerm u64 | crc32c u32 (over bytes 0..44)
//   - raftlog.NNNNNN.seg (append-only segments, rotated at SegmentBytes):
//       header (32 bytes): magic "MKDRAFT1" (8) | version u32 | seq u64 |
//       startIndex u64 | headerCRC32C u32 (over bytes 0..28)
//       records: len:u32 | crc32c:u32 | index:u64 | term:u64 | command[len]
//       (crc covers index||term||command; len is command length, max 64 MiB).
//
// Every Append/SaveState/Truncate/Compact fsyncs all written files before
// returning (so an RPC reply is never sent before the entry is durable). A
// torn trailing record in the last segment is truncated on open; a complete
// record with a bad CRC or a malformed header is KindCorrupt.
//
// Compaction updates raft.meta (base index/term) durably BEFORE rewriting or
// deleting segments; on reopen entries at or below the base index are ignored.

const (
	raftLogMagic            = "MKDRAFT1"
	raftMetaMagic           = "MKRFTMD1"
	raftMetaVersion         = uint32(1)
	raftLogVersion          = uint32(1)
	raftSegmentHeaderSize   = 32
	raftRecordHeaderSize    = 4 + 4 + 8 + 8             // len + crc + index + term
	raftMetaSize            = 8 + 4 + 8 + 8 + 8 + 8 + 4 // 48 bytes
	maxRaftCommandBytes     = 64 * 1024 * 1024
	defaultRaftSegmentBytes = 8 * 1024 * 1024
)

// RaftState is the persistent Raft metadata (currentTerm/votedFor).
type RaftState struct {
	CurrentTerm Term
	VotedFor    NodeID
}

// RaftEntry is one Raft log entry.
type RaftEntry struct {
	Index   LogIndex
	Term    Term
	Command []byte
}

// RaftLogConfig configures a RaftLog.
type RaftLogConfig struct {
	Dir          string
	SegmentBytes int64
}

// DefaultRaftLogConfig returns defaults for dir.
func DefaultRaftLogConfig(dir string) RaftLogConfig {
	return RaftLogConfig{Dir: dir, SegmentBytes: defaultRaftSegmentBytes}
}

// Package-level fault-injection hooks used by crash/fsync-order tests.
var (
	raftFsyncFile  = func(f *os.File) error { return f.Sync() }
	raftRenameFile = os.Rename
	raftWriteRaw   = func(f *os.File, p []byte, off int64) (int, error) { return f.WriteAt(p, off) }
)

type raftSegment struct {
	seq        uint64
	path       string
	startIndex LogIndex // index of first accepted record (may differ from header after cleanup)
	file       *os.File
	size       int64
	records    []raftRecordMeta
}

type raftRecordMeta struct {
	index   LogIndex
	term    Term
	offset  int64
	recSize int64
}

// RaftLog is the durable Raft log and persistent state store for one node.
type RaftLog struct {
	dir          string
	segmentBytes int64

	mu      sync.Mutex
	closed  bool
	state   RaftState
	baseIdx LogIndex
	baseTrm Term
	segs    []*raftSegment
	lastIdx LogIndex
	lastTrm Term
	nextSeq uint64
}

// OpenRaftLog opens or creates a Raft log in dir with default config.
func OpenRaftLog(dir string) (*RaftLog, error) {
	return OpenRaftLogWithConfig(DefaultRaftLogConfig(dir))
}

// OpenRaftLogWithConfig opens/creates a Raft log.
func OpenRaftLogWithConfig(cfg RaftLogConfig) (*RaftLog, error) {
	if cfg.Dir == "" {
		return nil, core.Newf(core.KindValidation, "raft log directory must not be empty")
	}
	if cfg.SegmentBytes <= 0 {
		cfg.SegmentBytes = defaultRaftSegmentBytes
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create raft log directory %q", cfg.Dir)
	}
	l := &RaftLog{
		dir:          cfg.Dir,
		segmentBytes: cfg.SegmentBytes,
		nextSeq:      1,
	}
	if err := l.load(); err != nil {
		return nil, err
	}
	return l, nil
}

func encodeRaftMeta(state RaftState, baseIdx LogIndex, baseTrm Term) []byte {
	b := make([]byte, raftMetaSize)
	copy(b[0:8], raftMetaMagic)
	binary.LittleEndian.PutUint32(b[8:12], raftMetaVersion)
	binary.LittleEndian.PutUint64(b[12:20], uint64(state.CurrentTerm))
	binary.LittleEndian.PutUint64(b[20:28], uint64(state.VotedFor))
	binary.LittleEndian.PutUint64(b[28:36], uint64(baseIdx))
	binary.LittleEndian.PutUint64(b[36:44], uint64(baseTrm))
	binary.LittleEndian.PutUint32(b[44:48], checksumRaft(b[0:44]))
	return b
}

func decodeRaftMeta(b []byte) (RaftState, LogIndex, Term, error) {
	if len(b) != raftMetaSize {
		return RaftState{}, 0, 0, core.Newf(core.KindCorrupt, "raft meta has invalid length %d", len(b))
	}
	if string(b[0:8]) != raftMetaMagic {
		return RaftState{}, 0, 0, core.Newf(core.KindCorrupt, "raft meta magic invalid")
	}
	if v := binary.LittleEndian.Uint32(b[8:12]); v != raftMetaVersion {
		return RaftState{}, 0, 0, core.Newf(core.KindValidation, "unsupported raft meta version %d", v)
	}
	if got, want := checksumRaft(b[0:44]), binary.LittleEndian.Uint32(b[44:48]); got != want {
		return RaftState{}, 0, 0, core.Newf(core.KindCorrupt, "raft meta checksum mismatch")
	}
	state := RaftState{
		CurrentTerm: Term(binary.LittleEndian.Uint64(b[12:20])),
		VotedFor:    NodeID(binary.LittleEndian.Uint64(b[20:28])),
	}
	baseIdx := LogIndex(binary.LittleEndian.Uint64(b[28:36]))
	baseTrm := Term(binary.LittleEndian.Uint64(b[36:44]))
	return state, baseIdx, baseTrm, nil
}

func checksumRaft(b []byte) uint32 { return coreChecksum(b) }

// coreChecksum duplicates storage.Checksum (CRC32C Castagnoli) locally to avoid
// importing storage from repl for a tiny helper.
func coreChecksum(b []byte) uint32 { return crc32cChecksum(b) }

var raftCRCTable = crc32.MakeTable(crc32.Castagnoli)

func crc32cChecksum(b []byte) uint32 { return crc32.Checksum(b, raftCRCTable) }

func encodeRaftSegmentHeader(seq uint64, startIndex LogIndex) []byte {
	b := make([]byte, raftSegmentHeaderSize)
	copy(b[0:8], raftLogMagic)
	binary.LittleEndian.PutUint32(b[8:12], raftLogVersion)
	binary.LittleEndian.PutUint64(b[12:20], seq)
	binary.LittleEndian.PutUint64(b[20:28], uint64(startIndex))
	binary.LittleEndian.PutUint32(b[28:32], coreChecksum(b[0:28]))
	return b
}

func decodeRaftSegmentHeader(b []byte) (seq uint64, startIndex LogIndex, err error) {
	if len(b) < raftSegmentHeaderSize {
		return 0, 0, core.Newf(core.KindCorrupt, "raft segment header truncated")
	}
	if string(b[0:8]) != raftLogMagic {
		return 0, 0, core.Newf(core.KindCorrupt, "raft segment magic invalid")
	}
	if v := binary.LittleEndian.Uint32(b[8:12]); v != raftLogVersion {
		return 0, 0, core.Newf(core.KindValidation, "unsupported raft segment version %d", v)
	}
	if got, want := coreChecksum(b[0:28]), binary.LittleEndian.Uint32(b[28:32]); got != want {
		return 0, 0, core.Newf(core.KindCorrupt, "raft segment header checksum mismatch")
	}
	seq = binary.LittleEndian.Uint64(b[12:20])
	startIndex = LogIndex(binary.LittleEndian.Uint64(b[20:28]))
	if seq == 0 {
		return 0, 0, core.Newf(core.KindCorrupt, "raft segment has seq 0")
	}
	return seq, startIndex, nil
}

func encodeRaftRecord(e RaftEntry) []byte {
	b := make([]byte, raftRecordHeaderSize+len(e.Command))
	binary.LittleEndian.PutUint32(b[0:4], uint32(len(e.Command)))
	binary.LittleEndian.PutUint64(b[8:16], uint64(e.Index))
	binary.LittleEndian.PutUint64(b[16:24], uint64(e.Term))
	copy(b[24:], e.Command)
	binary.LittleEndian.PutUint32(b[4:8], coreChecksum(b[8:]))
	return b
}

func decodeRaftRecord(b []byte) (RaftEntry, int, error) {
	if len(b) < raftRecordHeaderSize {
		return RaftEntry{}, 0, core.Newf(core.KindCorrupt, "raft record header truncated")
	}
	cmdLen := binary.LittleEndian.Uint32(b[0:4])
	if cmdLen > maxRaftCommandBytes {
		return RaftEntry{}, 0, core.Newf(core.KindCorrupt, "raft command length %d exceeds limit", cmdLen)
	}
	total := raftRecordHeaderSize + int(cmdLen)
	if len(b) < total {
		return RaftEntry{}, 0, io.ErrUnexpectedEOF
	}
	if got, want := coreChecksum(b[8:total]), binary.LittleEndian.Uint32(b[4:8]); got != want {
		return RaftEntry{}, 0, core.Newf(core.KindCorrupt, "raft record checksum mismatch")
	}
	e := RaftEntry{
		Index:   LogIndex(binary.LittleEndian.Uint64(b[8:16])),
		Term:    Term(binary.LittleEndian.Uint64(b[16:24])),
		Command: append([]byte(nil), b[24:total]...),
	}
	return e, total, nil
}

func raftSegmentName(seq uint64) string {
	return fmt.Sprintf("raftlog.%06d.seg", seq)
}

func parseRaftSegmentName(name string) (uint64, bool) {
	if !strings.HasPrefix(name, "raftlog.") || !strings.HasSuffix(name, ".seg") {
		return 0, false
	}
	mid := name[len("raftlog.") : len(name)-len(".seg")]
	if len(mid) != 6 {
		return 0, false
	}
	seq, err := strconv.ParseUint(mid, 10, 64)
	if err != nil || seq == 0 {
		return 0, false
	}
	return seq, true
}

func raftReadFullAt(f *os.File, buf []byte, off int64) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := f.ReadAt(buf[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			if err == io.EOF {
				return total, io.EOF
			}
			return total, err
		}
		if n == 0 {
			return total, io.ErrUnexpectedEOF
		}
	}
	return total, nil
}

func raftWriteFullAt(f *os.File, buf []byte, off int64) error {
	total := 0
	for total < len(buf) {
		n, err := raftWriteRaw(f, buf[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func raftSyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	serr := raftFsyncFile(d)
	cerr := d.Close()
	if serr != nil {
		return serr
	}
	return cerr
}

func (l *RaftLog) metaPath() string { return filepath.Join(l.dir, "raft.meta") }

func (l *RaftLog) writeMetaLocked(state RaftState, baseIdx LogIndex, baseTrm Term) error {
	data := encodeRaftMeta(state, baseIdx, baseTrm)
	tmpPath := l.metaPath() + ".tmp"
	finalPath := l.metaPath()
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return core.Wrap(core.KindIO, err, "create raft meta temp")
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmpPath)
	}
	if err := raftWriteFullAt(f, data, 0); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "write raft meta temp")
	}
	if err := raftFsyncFile(f); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "fsync raft meta temp")
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "close raft meta temp")
	}
	if err := raftRenameFile(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "rename raft meta")
	}
	if err := raftSyncDir(l.dir); err != nil {
		return core.Wrap(core.KindIO, err, "sync raft log dir")
	}
	return nil
}

func (l *RaftLog) load() error {
	// Load metadata first (base index/term matters when scanning segments).
	if data, err := os.ReadFile(l.metaPath()); err == nil {
		state, baseIdx, baseTrm, derr := decodeRaftMeta(data)
		if derr != nil {
			return derr
		}
		l.state = state
		l.baseIdx = baseIdx
		l.baseTrm = baseTrm
	} else if !os.IsNotExist(err) {
		return core.Wrap(core.KindIO, err, "read raft meta")
	}
	l.lastIdx = l.baseIdx
	l.lastTrm = l.baseTrm

	entries, err := os.ReadDir(l.dir)
	if err != nil {
		return core.Wrap(core.KindIO, err, "read raft log dir")
	}
	type segName struct {
		seq  uint64
		name string
	}
	var names []segName
	maxSeq := uint64(0)
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		seq, ok := parseRaftSegmentName(de.Name())
		if !ok {
			continue
		}
		names = append(names, segName{seq: seq, name: de.Name()})
		if seq > maxSeq {
			maxSeq = seq
		}
	}
	sort.Slice(names, func(i, j int) bool { return names[i].seq < names[j].seq })
	l.nextSeq = maxSeq + 1
	if l.nextSeq == 0 {
		l.nextSeq = 1
	}

	var expectedNext LogIndex
	if l.baseIdx > 0 || l.lastIdx > 0 {
		expectedNext = l.baseIdx + 1
	}
	if expectedNext == 0 {
		expectedNext = 1
	}
	for idx, sn := range names {
		path := filepath.Join(l.dir, sn.name)
		seg, serr := l.scanSegment(path, sn.seq, expectedNext, idx == len(names)-1)
		if serr != nil {
			l.closeSegmentsLocked()
			return serr
		}
		if seg == nil {
			// Segment contained only entries at/below the compacted base.
			_ = os.Remove(path)
			continue
		}
		if len(seg.records) > 0 {
			if seg.records[0].index != expectedNext {
				seg.file.Close()
				l.closeSegmentsLocked()
				return core.Newf(core.KindCorrupt, "raft log gap: expected index %d, segment %d starts at %d", expectedNext, seg.seq, seg.records[0].index)
			}
			expectedNext = seg.records[len(seg.records)-1].index + 1
		}
		seg.startIndex = seg.records[0].index
		l.segs = append(l.segs, seg)
		last := seg.records[len(seg.records)-1]
		l.lastIdx = last.index
		l.lastTrm = last.term
	}
	if len(l.segs) == 0 {
		l.lastIdx = l.baseIdx
		l.lastTrm = l.baseTrm
	}
	return nil
}

func (l *RaftLog) scanSegment(path string, seq uint64, expectedStart LogIndex, isLast bool) (*raftSegment, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "open raft segment %q", path)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, core.Wrap(core.KindIO, err, "stat raft segment %q", path)
	}
	size := fi.Size()
	hdr := make([]byte, raftSegmentHeaderSize)
	n, rerr := raftReadFullAt(f, hdr, 0)
	if rerr != nil || n < raftSegmentHeaderSize {
		_ = f.Close()
		return nil, core.Newf(core.KindCorrupt, "raft segment %q has truncated header", path)
	}
	hseq, startIdx, derr := decodeRaftSegmentHeader(hdr)
	if derr != nil {
		_ = f.Close()
		return nil, derr
	}
	if hseq != seq {
		_ = f.Close()
		return nil, core.Newf(core.KindCorrupt, "raft segment %q header seq %d != filename seq %d", path, hseq, seq)
	}
	seg := &raftSegment{seq: seq, path: path, file: f, size: size, startIndex: startIdx}
	off := int64(raftSegmentHeaderSize)
	nextExpected := startIdx
	accepted := make([]raftRecordMeta, 0, 16)
	hdrBuf := make([]byte, raftRecordHeaderSize)
	for off < size {
		n, rerr := raftReadFullAt(f, hdrBuf, off)
		if rerr == io.EOF && n < raftRecordHeaderSize {
			if !isLast {
				_ = f.Close()
				return nil, core.Newf(core.KindCorrupt, "raft segment %q has torn record before later segments", path)
			}
			if terr := f.Truncate(off); terr != nil {
				_ = f.Close()
				return nil, core.Wrap(core.KindIO, terr, "truncate raft segment torn tail %q", path)
			}
			if serr := raftFsyncFile(f); serr != nil {
				_ = f.Close()
				return nil, core.Wrap(core.KindIO, serr, "fsync raft segment after truncate")
			}
			size = off
			break
		}
		if rerr != nil {
			_ = f.Close()
			return nil, core.Wrap(core.KindIO, rerr, "read raft record header %q at %d", path, off)
		}
		cmdLen := binary.LittleEndian.Uint32(hdrBuf[0:4])
		if cmdLen > maxRaftCommandBytes {
			_ = f.Close()
			return nil, core.Newf(core.KindCorrupt, "raft command length %d exceeds limit", cmdLen)
		}
		recSize := int64(raftRecordHeaderSize) + int64(cmdLen)
		if off+recSize > size {
			if !isLast {
				_ = f.Close()
				return nil, core.Newf(core.KindCorrupt, "raft segment %q has torn record before later segments", path)
			}
			if terr := f.Truncate(off); terr != nil {
				_ = f.Close()
				return nil, core.Wrap(core.KindIO, terr, "truncate raft segment torn tail %q", path)
			}
			if serr := raftFsyncFile(f); serr != nil {
				_ = f.Close()
				return nil, core.Wrap(core.KindIO, serr, "fsync raft segment after truncate")
			}
			size = off
			break
		}
		raw := make([]byte, recSize)
		if _, rerr := raftReadFullAt(f, raw, off); rerr != nil {
			_ = f.Close()
			return nil, core.Wrap(core.KindIO, rerr, "read raft record %q at %d", path, off)
		}
		rec, _, derr := decodeRaftRecord(raw)
		if derr != nil {
			_ = f.Close()
			return nil, derr
		}
		if rec.Index != nextExpected {
			_ = f.Close()
			return nil, core.Newf(core.KindCorrupt, "raft segment %q record index %d, expected %d", path, rec.Index, nextExpected)
		}
		nextExpected++
		if rec.Index > l.baseIdx {
			accepted = append(accepted, raftRecordMeta{
				index:   rec.Index,
				term:    rec.Term,
				offset:  off,
				recSize: recSize,
			})
		}
		off += recSize
	}
	seg.size = off
	seg.records = accepted
	if len(accepted) == 0 {
		_ = f.Close()
		return nil, nil
	}
	// Keep the file open for later reads/appends; check contiguity of accepted
	// records (they must start at base+1 or continue the previous segment).
	if accepted[0].index != expectedStart {
		_ = f.Close()
		return nil, core.Newf(core.KindCorrupt, "raft segment %q accepted entries start at %d, expected %d", path, accepted[0].index, expectedStart)
	}
	for i := 1; i < len(accepted); i++ {
		if accepted[i].index != accepted[i-1].index+1 {
			_ = f.Close()
			return nil, core.Newf(core.KindCorrupt, "raft segment %q has non-contiguous entries", path)
		}
	}
	return seg, nil
}

func (l *RaftLog) closeSegmentsLocked() {
	for _, seg := range l.segs {
		_ = seg.file.Close()
	}
	l.segs = nil
}

// Append appends contiguous entries starting at LastIndex()+1 and fsyncs the
// affected segment(s) before returning.
func (l *RaftLog) Append(entries []RaftEntry) error {
	if l == nil {
		return core.Newf(core.KindInternal, "male nil raft log")
	}
	if len(entries) == 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return core.Newf(core.KindIO, "raft log is closed")
	}
	// Validate the whole batch before touching disk.
	expected := l.lastIdx + 1
	for i := range entries {
		if entries[i].Index != expected {
			return core.Newf(core.KindValidation, "raft entry index %d not contiguous (expected %d)", entries[i].Index, expected)
		}
		if len(entries[i].Command) > maxRaftCommandBytes {
			return core.Newf(core.KindValidation, "raft command length %d exceeds limit", len(entries[i].Command))
		}
		expected++
	}
	// Encode records up front so encoding errors cannot leave partial writes.
	encoded := make([][]byte, len(entries))
	for i := range entries {
		encoded[i] = encodeRaftRecord(entries[i])
	}
	startIdx := l.lastIdx
	startTrm := l.lastTrm
	var created *raftSegment
	if err := l.appendEncodedLocked(entries, encoded, &created); err != nil {
		// Best-effort rollback of any state/segment created by this call.
		if created != nil {
			_ = created.file.Close()
			_ = os.Remove(created.path)
			if len(l.segs) > 0 && l.segs[len(l.segs)-1] == created {
				l.segs = l.segs[:len(l.segs)-1]
			}
		}
		l.lastIdx = startIdx
		l.lastTrm = startTrm
		return err
	}
	l.lastIdx = entries[len(entries)-1].Index
	l.lastTrm = entries[len(entries)-1].Term
	return nil
}

func (l *RaftLog) appendEncodedLocked(entries []RaftEntry, encoded [][]byte, created **raftSegment) error {
	type snap struct {
		size int64
		nrec int
	}
	snaps := make(map[*raftSegment]snap)
	rollback := func() {
		for seg, s := range snaps {
			_ = seg.file.Truncate(s.size)
			seg.size = s.size
			seg.records = seg.records[:s.nrec]
		}
	}
	var touched []*raftSegment
	var cur *raftSegment
	if len(l.segs) > 0 {
		cur = l.segs[len(l.segs)-1]
	}
	for i := range entries {
		rec := encoded[i]
		needNew := cur == nil
		if cur != nil && cur.size > raftSegmentHeaderSize && cur.size+int64(len(rec)) > l.segmentBytes {
			needNew = true
		}
		if needNew {
			seg, err := l.createSegmentLocked(l.nextSeq, entries[i].Index)
			if err != nil {
				rollback()
				return err
			}
			*created = seg
			l.nextSeq++
			cur = seg
		}
		if _, ok := snaps[cur]; !ok {
			snaps[cur] = snap{size: cur.size, nrec: len(cur.records)}
		}
		if err := raftWriteFullAt(cur.file, rec, cur.size); err != nil {
			rollback()
			return core.Wrap(core.KindIO, err, "write raft record to %q", cur.path)
		}
		oldLen := cur.size
		cur.size += int64(len(rec))
		cur.records = append(cur.records, raftRecordMeta{
			index:   entries[i].Index,
			term:    entries[i].Term,
			offset:  oldLen,
			recSize: int64(len(rec)),
		})
		touched = append(touched, cur)
	}
	// Fsync every touched segment before returning.
	seen := make(map[*raftSegment]bool)
	for _, seg := range touched {
		if seen[seg] {
			continue
		}
		seen[seg] = true
		if err := raftFsyncFile(seg.file); err != nil {
			rollback()
			return core.Wrap(core.KindIO, err, "fsync raft segment %q", seg.path)
		}
	}
	return nil
}

func (l *RaftLog) createSegmentLocked(seq uint64, startIndex LogIndex) (*raftSegment, error) {
	path := filepath.Join(l.dir, raftSegmentName(seq))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "create raft segment %q", path)
	}
	hdr := encodeRaftSegmentHeader(seq, startIndex)
	if err := raftWriteFullAt(f, hdr, 0); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, core.Wrap(core.KindIO, err, "write raft segment header %q", path)
	}
	if err := raftFsyncFile(f); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, core.Wrap(core.KindIO, err, "fsync new raft segment %q", path)
	}
	if err := raftSyncDir(l.dir); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, core.Wrap(core.KindIO, err, "sync raft segment directory")
	}
	seg := &raftSegment{seq: seq, path: path, file: f, size: raftSegmentHeaderSize, startIndex: startIndex}
	l.segs = append(l.segs, seg)
	return seg, nil
}

// LastIndex returns the last log index (or the snapshot base index when empty).
func (l *RaftLog) LastIndex() LogIndex {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lastIdx
}

// LastTerm returns the term of the last log entry (or base term when empty).
func (l *RaftLog) LastTerm() Term {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lastTrm
}

// BaseIndex returns the snapshot base index (entries <= base are compacted).
func (l *RaftLog) BaseIndex() LogIndex {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.baseIdx
}

// BaseTerm returns the snapshot base term.
func (l *RaftLog) BaseTerm() Term {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.baseTrm
}

func (l *RaftLog) findRecordLocked(index LogIndex) (*raftSegment, *raftRecordMeta) {
	for _, seg := range l.segs {
		if len(seg.records) == 0 {
			continue
		}
		if index < seg.records[0].index || index > seg.records[len(seg.records)-1].index {
			continue
		}
		pos := int(index - seg.records[0].index)
		if pos >= 0 && pos < len(seg.records) && seg.records[pos].index == index {
			return seg, &seg.records[pos]
		}
		return nil, nil
	}
	return nil, nil
}

// Entry returns the entry at index, if present, with a copied command.
func (l *RaftLog) Entry(index LogIndex) (RaftEntry, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return RaftEntry{}, false, core.Newf(core.KindIO, "raft log is closed")
	}
	if index <= l.baseIdx || index > l.lastIdx {
		return RaftEntry{}, false, nil
	}
	seg, meta := l.findRecordLocked(index)
	if meta == nil {
		return RaftEntry{}, false, core.Newf(core.KindCorrupt, "raft entry %d missing from log", index)
	}
	raw := make([]byte, meta.recSize)
	if _, err := raftReadFullAt(seg.file, raw, meta.offset); err != nil {
		return RaftEntry{}, false, core.Wrap(core.KindIO, err, "read raft entry %d", index)
	}
	e, _, err := decodeRaftRecord(raw)
	if err != nil {
		return RaftEntry{}, false, err
	}
	if e.Index != index || e.Term != meta.term {
		return RaftEntry{}, false, core.Newf(core.KindCorrupt, "raft entry %d metadata mismatch", index)
	}
	return e, true, nil
}

// TermAt returns the term of the entry at index; index == base returns the
// snapshot base term.
func (l *RaftLog) TermAt(index LogIndex) (Term, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if index == l.baseIdx && l.baseIdx > 0 {
		return l.baseTrm, true
	}
	if index <= l.baseIdx || index > l.lastIdx {
		return 0, false
	}
	_, meta := l.findRecordLocked(index)
	if meta == nil {
		return 0, false
	}
	return meta.term, true
}

// EntriesFrom returns up to maxN entries starting at index (inclusive). If
// index <= base it clamps to base+1. A maxN <= 0 means no limit.
func (l *RaftLog) EntriesFrom(index LogIndex, maxN int) ([]RaftEntry, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, core.Newf(core.KindIO, "raft log is closed")
	}
	if index <= l.baseIdx {
		index = l.baseIdx + 1
	}
	if index > l.lastIdx {
		return nil, nil
	}
	var out []RaftEntry
	for i := index; i <= l.lastIdx; i++ {
		if maxN > 0 && len(out) >= maxN {
			break
		}
		seg, meta := l.findRecordLocked(i)
		if meta == nil {
			return nil, core.Newf(core.KindCorrupt, "raft entry %d missing from log", i)
		}
		raw := make([]byte, meta.recSize)
		if _, err := raftReadFullAt(seg.file, raw, meta.offset); err != nil {
			return nil, core.Wrap(core.KindIO, err, "read raft entry %d", i)
		}
		e, _, err := decodeRaftRecord(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

// AppendEntries implements the Raft log matching rule: matching prefixes are
// skipped, a conflicting index truncates the conflicting suffix (only on a
// term conflict), and new entries are appended. All writes are fsynced before
// returning.
func (l *RaftLog) AppendEntries(entries []RaftEntry) error {
	if l == nil {
		return core.Newf(core.KindInternal, "nil raft log")
	}
	if len(entries) == 0 {
		return nil
	}
	for i := range entries {
		if len(entries[i].Command) > maxRaftCommandBytes {
			return core.Newf(core.KindValidation, "raft command length %d exceeds limit", len(entries[i].Command))
		}
		if i > 0 && entries[i].Index != entries[i-1].Index+1 {
			return core.Newf(core.KindValidation, "AppendEntries batch is not contiguous")
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return core.Newf(core.KindIO, "raft log is closed")
	}
	start := 0
	for start < len(entries) && entries[start].Index <= l.baseIdx {
		start++
	}
	entries = entries[start:]
	if len(entries) == 0 {
		return nil
	}
	if entries[0].Index > l.lastIdx+1 {
		return core.Newf(core.KindValidation, "AppendEntries gap: first index %d, log last %d", entries[0].Index, l.lastIdx)
	}
	// Walk existing entries; detect term conflict.
	appendFrom := len(entries)
	for i := 0; i < len(entries); i++ {
		e := entries[i]
		if e.Index > l.lastIdx {
			appendFrom = i
			break
		}
		existingTerm, ok := l.TermAtLocked(e.Index)
		if !ok {
			return core.Newf(core.KindCorrupt, "raft log missing entry %d", e.Index)
		}
		if existingTerm != e.Term {
			// Conflict: truncate suffix from this index.
			if err := l.truncateSuffixLocked(e.Index); err != nil {
				return err
			}
			appendFrom = i
			break
		}
		// Same index+term: matching entry, skip.
	}
	if appendFrom >= len(entries) {
		return nil
	}
	toAppend := entries[appendFrom:]
	encoded := make([][]byte, len(toAppend))
	for i := range toAppend {
		encoded[i] = encodeRaftRecord(toAppend[i])
	}
	var created *raftSegment
	if err := l.appendEncodedLocked(toAppend, encoded, &created); err != nil {
		if created != nil {
			_ = created.file.Close()
			_ = os.Remove(created.path)
			if len(l.segs) > 0 && l.segs[len(l.segs)-1] == created {
				l.segs = l.segs[:len(l.segs)-1]
			}
		}
		return err
	}
	l.lastIdx = toAppend[len(toAppend)-1].Index
	l.lastTrm = toAppend[len(toAppend)-1].Term
	return nil
}

func (l *RaftLog) TermAtLocked(index LogIndex) (Term, bool) {
	if index == l.baseIdx && l.baseIdx > 0 {
		return l.baseTrm, true
	}
	if index <= l.baseIdx || index > l.lastIdx {
		return 0, false
	}
	_, meta := l.findRecordLocked(index)
	if meta == nil {
		return 0, false
	}
	return meta.term, true
}

// TruncateSuffix removes entries with index >= from (suffix truncation) and
// fsyncs the rewritten segment(s). Truncating into the compacted snapshot base
// is rejected.
func (l *RaftLog) TruncateSuffix(from LogIndex) error {
	if l == nil {
		return core.Newf(core.KindInternal, "nil raft log")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return core.Newf(core.KindIO, "raft log is closed")
	}
	return l.truncateSuffixLocked(from)
}

func (l *RaftLog) truncateSuffixLocked(from LogIndex) error {
	if from <= l.baseIdx {
		return core.Newf(core.KindValidation, "cannot truncate raft log at or below snapshot base %d (from=%d)", l.baseIdx, from)
	}
	if from > l.lastIdx {
		return nil
	}
	// Find first segment containing index >= from.
	affected := -1
	for i, seg := range l.segs {
		if len(seg.records) == 0 {
			continue
		}
		if seg.records[len(seg.records)-1].index >= from {
			affected = i
			break
		}
	}
	if affected < 0 {
		return nil
	}
	seg := l.segs[affected]
	keepCount := 0
	for keepCount < len(seg.records) && seg.records[keepCount].index < from {
		keepCount++
	}
	// Remove later segments entirely.
	for i := len(l.segs) - 1; i > affected; i-- {
		s := l.segs[i]
		_ = s.file.Close()
		_ = os.Remove(s.path)
	}
	l.segs = l.segs[:affected+1]
	if keepCount == 0 {
		// Entire affected segment is truncated.
		_ = seg.file.Close()
		_ = os.Remove(seg.path)
		l.segs = l.segs[:affected]
	} else if keepCount < len(seg.records) {
		if err := l.rewriteSegmentRecordsLocked(seg, seg.records[:keepCount]); err != nil {
			return err
		}
	}
	_ = raftSyncDir(l.dir)
	if len(l.segs) == 0 {
		l.lastIdx = l.baseIdx
		l.lastTrm = l.baseTrm
	} else {
		lastSeg := l.segs[len(l.segs)-1]
		lastRec := lastSeg.records[len(lastSeg.records)-1]
		l.lastIdx = lastRec.index
		l.lastTrm = lastRec.term
	}
	return nil
}

// rewriteSegmentRecordsLocked rewrites seg keeping only keep records
// atomically (tmp + fsync + rename + dir fsync), preserving seq.
func (l *RaftLog) rewriteSegmentRecordsLocked(seg *raftSegment, keep []raftRecordMeta) error {
	if len(keep) == 0 {
		return core.Newf(core.KindInternal, "cannot rewrite raft segment %q to empty", seg.path)
	}
	tmpPath := filepath.Join(l.dir, fmt.Sprintf(".%s.tmp", filepath.Base(seg.path)))
	tf, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return core.Wrap(core.KindIO, err, "create raft segment temp %q", tmpPath)
	}
	cleanup := func() {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
	}
	hdr := encodeRaftSegmentHeader(seg.seq, keep[0].index)
	if err := raftWriteFullAt(tf, hdr, 0); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "write raft segment header temp")
	}
	// Copy raw record bytes from the old file (preserves CRC bytes exactly).
	var newOffset int64 = raftSegmentHeaderSize
	newRecords := make([]raftRecordMeta, 0, len(keep))
	for _, rec := range keep {
		raw := make([]byte, rec.recSize)
		if _, rerr := raftReadFullAt(seg.file, raw, rec.offset); rerr != nil {
			cleanup()
			return core.Wrap(core.KindIO, rerr, "read raft record during rewrite")
		}
		if err := raftWriteFullAt(tf, raw, newOffset); err != nil {
			cleanup()
			return core.Wrap(core.KindIO, err, "write raft record temp")
		}
		newRecords = append(newRecords, raftRecordMeta{
			index:   rec.index,
			term:    rec.term,
			offset:  newOffset,
			recSize: rec.recSize,
		})
		newOffset += rec.recSize
	}
	if err := raftFsyncFile(tf); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "fsync raft segment temp")
	}
	if err := tf.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "close raft segment temp")
	}
	if err := raftRenameFile(tmpPath, seg.path); err != nil {
		_ = os.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "rename raft segment temp")
	}
	if err := raftSyncDir(l.dir); err != nil {
		return core.Wrap(core.KindIO, err, "sync raft log dir")
	}
	_ = seg.file.Close()
	nf, err := os.OpenFile(seg.path, os.O_RDWR, 0o644)
	if err != nil {
		return core.Wrap(core.KindIO, err, "reopen raft segment %q", seg.path)
	}
	seg.file = nf
	seg.size = newOffset
	seg.records = newRecords
	seg.startIndex = newRecords[0].index
	return nil
}

// State returns persisted currentTerm/votedFor.
func (l *RaftLog) State() (RaftState, error) {
	if l == nil {
		return RaftState{}, core.Newf(core.KindInternal, "nil raft log")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state, nil
}

// SaveState atomically persists currentTerm/votedFor. Terms cannot decrease and
// a vote already cast in the same term cannot be changed to a different node.
func (l *RaftLog) SaveState(state RaftState) error {
	if l == nil {
		return core.Newf(core.KindInternal, "nil raft log")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return core.Newf(core.KindIO, "raft log is closed")
	}
	if state.CurrentTerm < l.state.CurrentTerm {
		return core.Newf(core.KindValidation, "raft term cannot decrease from %d to %d", l.state.CurrentTerm, state.CurrentTerm)
	}
	if state.CurrentTerm == l.state.CurrentTerm && l.state.VotedFor != 0 && state.VotedFor != l.state.VotedFor {
		return core.Newf(core.KindValidation, "raft vote for term %d already cast for node %d", state.CurrentTerm, l.state.VotedFor)
	}
	if err := l.writeMetaLocked(state, l.baseIdx, l.baseTrm); err != nil {
		return err
	}
	l.state = state
	return nil
}

// SaveTermAndVote is a convenience wrapper around SaveState.
func (l *RaftLog) SaveTermAndVote(term Term, votedFor NodeID) error {
	return l.SaveState(RaftState{CurrentTerm: term, VotedFor: votedFor})
}

// CurrentTerm returns the persisted current term.
func (l *RaftLog) CurrentTerm() Term {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state.CurrentTerm
}

// VotedFor returns the persisted vote for the current term (0 = none).
func (l *RaftLog) VotedFor() NodeID {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state.VotedFor
}

// Compact atomically advances the snapshot base to snapshotIndex/snapshotTerm
// and removes log entries at or below it. snapshotTerm must match the stored
// entry term at snapshotIndex.
func (l *RaftLog) Compact(snapshotIndex LogIndex, snapshotTerm Term) error {
	if l == nil {
		return core.Newf(core.KindInternal, "nil raft log")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return core.Newf(core.KindIO, "raft log is closed")
	}
	if snapshotIndex > l.lastIdx {
		return core.Newf(core.KindValidation, "snapshot index %d exceeds last log index %d", snapshotIndex, l.lastIdx)
	}
	if snapshotIndex < l.baseIdx {
		return core.Newf(core.KindValidation, "snapshot index %d older than base %d", snapshotIndex, l.baseIdx)
	}
	if snapshotIndex == l.baseIdx {
		if snapshotTerm != l.baseTrm {
			return core.Newf(core.KindValidation, "snapshot term %d does not match base term %d", snapshotTerm, l.baseTrm)
		}
		return nil
	}
	termAt, ok := l.TermAtLocked(snapshotIndex)
	if !ok || termAt != snapshotTerm {
		return core.Newf(core.KindValidation, "snapshot term %d does not match log term %d at index %d", snapshotTerm, termAt, snapshotIndex)
	}
	// Persist the new base first (safe: entries > snapshotIndex still on disk).
	if err := l.writeMetaLocked(l.state, snapshotIndex, snapshotTerm); err != nil {
		return err
	}
	l.baseIdx = snapshotIndex
	l.baseTrm = snapshotTerm
	// Rewrite/remove segments at or below the new base.
	keepSegs := make([]*raftSegment, 0, len(l.segs))
	for i, seg := range l.segs {
		if len(seg.records) == 0 {
			_ = seg.file.Close()
			_ = os.Remove(seg.path)
			continue
		}
		last := seg.records[len(seg.records)-1].index
		first := seg.records[0].index
		if last <= snapshotIndex {
			_ = seg.file.Close()
			_ = os.Remove(seg.path)
			continue
		}
		if first <= snapshotIndex {
			keepCount := 0
			for keepCount < len(seg.records) && seg.records[keepCount].index <= snapshotIndex {
				keepCount++
			}
			if keepCount < len(seg.records) {
				if err := l.rewriteSegmentRecordsLocked(seg, seg.records[keepCount:]); err != nil {
					_ = i
					keepSegs = append(keepSegs, seg)
					l.segs = append(keepSegs, l.segs[i+1:]...)
					return err
				}
			}
		}
		keepSegs = append(keepSegs, seg)
	}
	l.segs = keepSegs
	_ = raftSyncDir(l.dir)
	if len(l.segs) == 0 {
		l.lastIdx = l.baseIdx
		l.lastTrm = l.baseTrm
	} else {
		lastSeg := l.segs[len(l.segs)-1]
		lastRec := lastSeg.records[len(lastSeg.records)-1]
		l.lastIdx = lastRec.index
		l.lastTrm = lastRec.term
	}
	return nil
}

// Sync fsyncs all segment files.
func (l *RaftLog) Sync() error {
	if l == nil {
		return core.Newf(core.KindInternal, "nil raft log")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return core.Newf(core.KindIO, "raft log is closed")
	}
	for _, seg := range l.segs {
		if err := raftFsyncFile(seg.file); err != nil {
			return core.Wrap(core.KindIO, err, "fsync raft segment %q", seg.path)
		}
	}
	return nil
}

// Close syncs and closes the log files.
func (l *RaftLog) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	var firstErr error
	for _, seg := range l.segs {
		if err := seg.file.Sync(); err != nil && firstErr == nil {
			firstErr = core.Wrap(core.KindIO, err, "sync raft segment %q", seg.path)
		}
		if err := seg.file.Close(); err != nil && firstErr == nil {
			firstErr = core.Wrap(core.KindIO, err, "close raft segment %q", seg.path)
		}
	}
	l.segs = nil
	return firstErr
}
