package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Hard purge support (M11-09 right-to-be-forgotten): removes the live copy /
// tombstone slot, the locator entry, and every MVCC history record for a DocID.
// It is intentionally stronger than DeleteDoc (which leaves a tombstone and
// history for MVCC readers) and is only reachable through admin purge.

// PurgeDoc removes all storage traces of docID in coll: the hot slot (or warm
// block reference), the locator record and every history record. After a
// successful purge GetDoc returns (found=false) even at max snapshot and
// ReadVersion returns nil.
func (d *DiskEngine) PurgeDoc(coll string, id core.DocID) error {
	if id == 0 {
		return core.Newf(core.KindValidation, "purge DocID must be >= 1").WithCollection(coll)
	}
	cp, err := d.getCollection(coll)
	if err != nil {
		return err
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	if cp.closed {
		return core.Newf(core.KindNotFound, "collection %q is closed", coll).WithCollection(coll)
	}
	loc, ok, err := cp.locator.Lookup(id)
	if err != nil {
		return err
	}
	if ok {
		switch loc.Tier {
		case TierHot:
			if tier := cp.hot[loc.ClassBytes]; tier != nil {
				if header, herr := tier.ReadSlotHeader(loc.Slot); herr == nil {
					switch header.Status {
					case SlotLive:
						if _, derr := tier.DeleteSlot(loc.Slot); derr != nil {
							return derr
						}
					case SlotTombstone, SlotMovedToWarm:
						// fall through to reclaim
					case SlotEmpty:
						// already vacant
					default:
						return core.Newf(core.KindCorrupt, "collection %q slot %d has invalid status %d", coll, loc.Slot, header.Status).WithCollection(coll)
					}
					if h2, herr2 := tier.ReadSlotHeader(loc.Slot); herr2 == nil &&
						(h2.Status == SlotTombstone || h2.Status == SlotMovedToWarm) {
						if rerr := tier.ReclaimSlot(loc.Slot); rerr != nil {
							return rerr
						}
					}
				}
			}
		case TierWarm:
			if cp.warm != nil {
				cp.warm.RemoveDoc(uint64(id))
			}
		}
		if err := cp.locator.Remove(id); err != nil {
			return err
		}
		if err := cp.locator.Sync(); err != nil {
			return err
		}
	}
	if cp.history != nil {
		if _, err := cp.history.PurgeDoc(id); err != nil {
			return err
		}
		if err := cp.history.Sync(); err != nil {
			return err
		}
		cp.manifest.HistoryStartVersion = cp.history.HistoryStartVersion()
	}
	if err := cp.flushLocked(nil); err != nil {
		return err
	}
	return nil
}

// FindDocID resolves a user-facing _id value to its stable DocID. It searches
// live documents first and then falls back to history pre-images so a deleted
// document (tombstone) can still be located for a right-to-be-forgotten purge.
func (d *DiskEngine) FindDocID(coll string, idValue core.Value) (core.DocID, bool, error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return 0, false, err
	}
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if cp.closed {
		return 0, false, core.Newf(core.KindNotFound, "collection %q is closed", coll).WithCollection(coll)
	}
	if cp.locator == nil {
		return 0, false, nil
	}
	slots := cp.locator.Slots()
	for id := uint64(1); id <= slots; id++ {
		rec, ok, gerr := d.getDocLocked(cp, core.DocID(id), SnapshotTS(math.MaxUint64))
		if gerr != nil {
			return 0, false, gerr
		}
		if !ok {
			continue
		}
		if !rec.Deleted {
			if matchDocIDBytes(rec.Bytes, idValue) {
				return core.DocID(id), true, nil
			}
			continue
		}
		// Tombstone: inspect the newest history pre-image for the user _id.
		if cp.history != nil {
			hrec, herr := cp.history.ReadVersion(core.DocID(id), math.MaxUint64)
			if herr != nil {
				return 0, false, herr
			}
			if hrec != nil && len(hrec.PreImage) > 0 && matchDocIDBytes(hrec.PreImage, idValue) {
				return core.DocID(id), true, nil
			}
		}
	}
	return 0, false, nil
}

// DocIDField reads one top-level field from the document (live or tombstone
// pre-image history) stored at docID.
func (d *DiskEngine) DocIDField(coll string, id core.DocID, field string) (core.Value, bool, error) {
	if id == 0 {
		return core.Value{}, false, nil
	}
	cp, err := d.getCollection(coll)
	if err != nil {
		return core.Value{}, false, err
	}
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if cp.closed {
		return core.Value{}, false, core.Newf(core.KindNotFound, "collection %q is closed", coll).WithCollection(coll)
	}
	rec, ok, err := d.getDocLocked(cp, id, SnapshotTS(math.MaxUint64))
	if err != nil || !ok {
		return core.Value{}, false, err
	}
	raw := rec.Bytes
	if rec.Deleted || len(raw) == 0 {
		if cp.history == nil {
			return core.Value{}, false, nil
		}
		hrec, herr := cp.history.ReadVersion(id, math.MaxUint64)
		if herr != nil {
			return core.Value{}, false, herr
		}
		if hrec == nil || len(hrec.PreImage) == 0 {
			return core.Value{}, false, nil
		}
		raw = hrec.PreImage
	}
	doc, derr := codec.DecodeBSON(raw)
	if derr != nil {
		return core.Value{}, false, nil
	}
	v, has := codec.Get(doc, field)
	if !has {
		return core.Value{}, false, nil
	}
	return v.Clone(), true, nil
}

func matchDocIDBytes(raw []byte, idValue core.Value) bool {
	if len(raw) == 0 {
		return false
	}
	doc, err := codec.DecodeBSON(raw)
	if err != nil {
		return false
	}
	v, ok := codec.Get(doc, "_id")
	if !ok {
		return false
	}
	return core.EqualBSON(v, idValue)
}

// RemoveDoc removes a DocID from the warm tier's lookup map so point reads no
// longer resolve it after a hard purge.
func (w *WarmTier) RemoveDoc(docID uint64) bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.docs[docID]; !ok {
		return false
	}
	delete(w.docs, docID)
	return true
}

// PurgeDoc removes every MVCC history record for docID and rewrites history
// segments without them. It returns the bytes reclaimed.
func (h *HistoryLog) PurgeDoc(docID core.DocID) (uint64, error) {
	if h == nil {
		return 0, core.Newf(core.KindInternal, "nil history log")
	}
	if docID == 0 {
		return 0, core.Newf(core.KindValidation, "history DocID must be >= 1")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return 0, core.Newf(core.KindIO, "history log %q is closed", h.dir)
	}
	if _, exists := h.index[docID]; !exists {
		return 0, nil
	}
	delete(h.index, docID)

	type keepItem struct {
		docID core.DocID
		e     historyIndexEntry
	}
	var kept []keepItem
	for id, list := range h.index {
		for i := range list {
			kept = append(kept, keepItem{docID: id, e: list[i]})
		}
	}
	sort.Slice(kept, func(i, j int) bool {
		if kept[i].e.seg.seq != kept[j].e.seg.seq {
			return kept[i].e.seg.seq < kept[j].e.seg.seq
		}
		return kept[i].e.offset < kept[j].e.offset
	})

	oldTotal := h.total
	newSeq := h.nextSeq
	tmpPath := filepath.Join(h.dir, fmt.Sprintf(".history.purge.%06d.tmp", newSeq))
	finalPath := filepath.Join(h.dir, historySegmentName(newSeq))
	tf, err := h.vfs.Open(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, core.Wrap(core.KindIO, err, "create history purge temp %q", tmpPath)
	}
	cleanup := func() {
		_ = tf.Close()
		_ = h.vfs.Remove(tmpPath)
	}
	newIndex := make(map[core.DocID][]historyIndexEntry)
	newTotal := int64(0)
	newStart := uint64(0)
	for _, item := range kept {
		e := item.e
		raw := make([]byte, e.recSize)
		if _, rerr := readFullAt(e.seg.file, raw, e.offset); rerr != nil {
			cleanup()
			return 0, core.Wrap(core.KindIO, rerr, "read history record during purge")
		}
		plen, crc, version, rid, _, delta, derr := decodeHistoryHeader(raw)
		if derr != nil {
			cleanup()
			return 0, derr
		}
		if Checksum(raw[8:]) != crc {
			cleanup()
			return 0, core.Newf(core.KindCorrupt, "history record checksum mismatch during purge")
		}
		if int64(HistoryHeaderSize)+int64(plen) != e.recSize {
			cleanup()
			return 0, core.Newf(core.KindCorrupt, "history record length mismatch during purge")
		}
		if err := writeFullAt(tf, raw, newTotal); err != nil {
			cleanup()
			return 0, MapStorageError(core.Wrap(core.KindIO, err, "write history purge temp"))
		}
		ne := historyIndexEntry{
			version: version,
			offset:  newTotal,
			recSize: e.recSize,
			deleted: e.deleted,
			delta:   delta,
		}
		// Preserve the decoded document id from the record header (authoritative).
		newIndex[rid] = append(newIndex[rid], ne)
		newTotal += e.recSize
		if newStart == 0 || version < newStart {
			newStart = version
		}
	}
	if err := tf.Sync(); err != nil {
		cleanup()
		return 0, MapStorageError(core.Wrap(core.KindIO, err, "sync history purge temp"))
	}
	if err := tf.Close(); err != nil {
		_ = h.vfs.Remove(tmpPath)
		return 0, core.Wrap(core.KindIO, err, "close history purge temp")
	}
	if err := h.vfs.Rename(tmpPath, finalPath); err != nil {
		_ = h.vfs.Remove(tmpPath)
		return 0, core.Wrap(core.KindIO, err, "rename history purge segment")
	}
	if err := h.vfs.SyncDir(h.dir); err != nil {
		return 0, core.Wrap(core.KindIO, err, "sync history dir after purge rename")
	}
	nf, err := h.vfs.Open(finalPath, os.O_RDWR, 0o644)
	if err != nil {
		return 0, core.Wrap(core.KindIO, err, "open purged history segment")
	}
	oldSegs := h.segments
	newSeg := &historySegment{seq: newSeq, path: finalPath, file: nf, size: newTotal}
	for _, seg := range oldSegs {
		_ = seg.file.Close()
		_ = h.vfs.Remove(seg.path)
	}
	_ = h.vfs.SyncDir(h.dir)
	for id, entries := range newIndex {
		for i := range entries {
			entries[i].seg = newSeg
		}
		newIndex[id] = entries
	}
	h.segments = []*historySegment{newSeg}
	h.current = newSeg
	h.nextSeq = newSeq + 1
	h.index = newIndex
	h.total = newTotal
	h.startVer = newStart
	if oldTotal > newTotal {
		return uint64(oldTotal - newTotal), nil
	}
	return 0, nil
}

var (
	_ = binary.LittleEndian
	_ = errors.Is
	_ = io.EOF
)
