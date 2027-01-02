package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// DocStore implementation for DiskEngine (task M1-20).
//
// MVCC layout:
//   - The hot slot header carries the version of the state currently stored in
//     the slot (Version) plus the offset of the newest pre-image record in the
//     collection history log (HistoryOffset).
//   - Before changing an existing document state, its previous state is
//     appended to HistoryLog as a pre-image keyed by (DocID, oldVersion):
//     live states store the previous payload, tombstone states set Deleted.
//   - A snapshot read at V returns the current slot when slot.Version <= V;
//     otherwise it reads the newest history record for the DocID with
//     record.Version <= V. A visible tombstone is returned as a DocRecord with
//     Deleted=true and found=true; never-existed/no-visible-version is found=false.
//   - Updates that fit the current slot overwrite it in place after appending
//     the pre-image. Growth allocates a new slot in the right size class,
//     appends the pre-image, updates LocatorTable (DocID unchanged), and
//     tombstones the old slot.
//   - DeleteDoc appends the live pre-image and writes a tombstone slot at the
//     explicit version; the locator stays until vacuum/compaction (M1-22).
//
// DocStore never writes WAL records: TxnManager drives the node-level WAL via
// the Committer seam and calls these methods with explicit versions in commit
// order.

var putSlotBufPool = sync.Pool{New: func() any { b := make([]byte, 32768); return &b }}

// GetDoc returns the version of id visible at snapshot.
func (d *DiskEngine) GetDoc(coll string, id core.DocID, snapshot SnapshotTS) (DocRecord, bool, error) {
	start := time.Now()
	if d.metrics != nil {
		defer func() {
			labels := []core.Label{{Key: "collection", Value: coll}}
			d.metrics.CounterAdd("mkdocument_storage_gets_total", labels, 1)
			d.metrics.HistogramRecord("mkdocument_storage_get_seconds", labels, time.Since(start).Seconds())
		}()
	}
	cp, err := d.getCollection(coll)
	if err != nil {
		return DocRecord{}, false, err
	}
	if id == 0 {
		return DocRecord{}, false, nil
	}
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if cp.closed {
		return DocRecord{}, false, core.Newf(core.KindNotFound, "collection %q is closed", coll).WithCollection(coll)
	}
	return d.getDocLocked(cp, id, snapshot)
}

// GetDocInto reads a document using caller-owned buffers where possible. The
// returned record's Bytes alias dst until the next call with that buffer.
func (d *DiskEngine) GetDocInto(coll string, id core.DocID, snapshot SnapshotTS, dst, scratch []byte) (DocRecord, bool, error) {
	if id == 0 {
		return DocRecord{}, false, nil
	}
	cp, err := d.getCollection(coll)
	if err != nil {
		return DocRecord{}, false, err
	}
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if cp.closed {
		return DocRecord{}, false, core.Newf(core.KindNotFound, "collection %q is closed", coll).WithCollection(coll)
	}
	if cp.locator == nil || cp.history == nil {
		return DocRecord{}, false, core.Newf(core.KindInternal, "collection %q handle is not initialized", cp.name).WithCollection(cp.name)
	}
	loc, ok, err := cp.locator.Lookup(id)
	if err != nil {
		return DocRecord{}, false, err
	}
	if !ok || loc.Tier != TierHot {
		rec, found, herr := d.getDocLocked(cp, id, snapshot)
		return rec, found, herr
	}
	cp.hotMu.RLock()
	tier, ok := cp.hot[loc.ClassBytes]
	cp.hotMu.RUnlock()
	if !ok {
		rec, found, herr := d.getDocLocked(cp, id, snapshot)
		return rec, found, herr
	}
	header, n, live, err := tier.ReadSlotIntoWithHeader(loc.Slot, dst, scratch)
	if err != nil {
		return DocRecord{}, false, err
	}
	switch header.Status {
	case SlotLive:
		if header.Version <= uint64(snapshot) && live {
			return DocRecord{DocID: id, Version: header.Version, Bytes: dst[:n]}, true, nil
		}
	case SlotTombstone:
		if header.Version <= uint64(snapshot) {
			return DocRecord{DocID: id, Version: header.Version, Deleted: true}, true, nil
		}
	case SlotEmpty, SlotMovedToWarm:
		// Fall back to history/warm handling below.
	default:
		return DocRecord{}, false, core.Newf(core.KindCorrupt, "collection %q slot %d has invalid status %d", cp.name, loc.Slot, header.Status).WithCollection(cp.name)
	}
	rec, found, herr := d.getDocLocked(cp, id, snapshot)
	return rec, found, herr
}

// getDocLocked requires cp.mu to be held (read or write).
func (d *DiskEngine) getDocLocked(cp *diskCollection, id core.DocID, snapshot SnapshotTS) (DocRecord, bool, error) {
	if id == 0 {
		return DocRecord{}, false, nil
	}
	if cp.locator == nil || cp.history == nil {
		return DocRecord{}, false, core.Newf(core.KindInternal, "collection %q handle is not initialized", cp.name).WithCollection(cp.name)
	}
	loc, ok, err := cp.locator.Lookup(id)
	if err != nil {
		return DocRecord{}, false, err
	}
	if !ok {
		// A vacuumed tombstone may have detached its locator while its MVCC
		// history remains authoritative for old/new snapshots.
		return docHistory(cp, id, snapshot)
	}
	if loc.Tier == TierWarm {
		cp.warmMu.RLock()
		warm := cp.warm
		if warm == nil {
			cp.warmMu.RUnlock()
			return DocRecord{}, false, core.Newf(core.KindCorrupt, "collection %q warm tier missing", cp.name)
		}
		version, err := cp.warmVersion(loc.Slot)
		if err != nil {
			cp.warmMu.RUnlock()
			return DocRecord{}, false, err
		}
		if version > uint64(snapshot) {
			cp.warmMu.RUnlock()
			return docHistory(cp, id, snapshot)
		}
		data, err := cp.readWarm(loc.Slot, id)
		cp.warmMu.RUnlock()
		return DocRecord{DocID: id, Version: version, Bytes: data}, err == nil, err
	}
	if loc.Tier != TierHot {
		if loc.Tier == TierWarm || loc.Tier == TierCold {
			return DocRecord{}, false, core.Newf(core.KindUnsupported, "collection %q document %d is in tier %d, which is not available yet", cp.name, id, loc.Tier).WithCollection(cp.name)
		}
		return DocRecord{}, false, core.Newf(core.KindCorrupt, "collection %q document %d has invalid tier %d", cp.name, id, loc.Tier).WithCollection(cp.name)
	}
	tier, err := d.hotTierLocked(cp, loc.ClassBytes, false)
	if err != nil {
		return DocRecord{}, false, err
	}
	header, data, err := tier.ReadSlotRecord(loc.Slot)
	if err != nil {
		return DocRecord{}, false, err
	}
	switch header.Status {
	case SlotEmpty:
		// The locator may point at a reclaimed tombstone slot after vacuum.
		// Resolve the visible version from MVCC history instead of treating
		// older snapshots as missing.
		return docHistory(cp, id, snapshot)
	case SlotMovedToWarm:
		return DocRecord{}, false, core.Newf(core.KindUnsupported, "collection %q document %d was moved to warm tier, which is not available yet", cp.name, id).WithCollection(cp.name)
	case SlotLive, SlotTombstone:
	default:
		return DocRecord{}, false, core.Newf(core.KindCorrupt, "collection %q slot %d has invalid status %d", cp.name, loc.Slot, header.Status).WithCollection(cp.name)
	}

	if header.Version <= uint64(snapshot) {
		if header.Status == SlotTombstone {
			return DocRecord{DocID: id, Version: header.Version, Deleted: true}, true, nil
		}
		if data == nil {
			return DocRecord{}, false, nil
		}
		return DocRecord{DocID: id, Version: header.Version, Bytes: data}, true, nil
	}

	return docHistory(cp, id, snapshot)
}

func docHistory(cp *diskCollection, id core.DocID, snapshot SnapshotTS) (DocRecord, bool, error) {
	rec, err := cp.history.ReadVersion(id, uint64(snapshot))
	if err != nil {
		return DocRecord{}, false, err
	}
	if rec == nil {
		return DocRecord{}, false, nil
	}
	if rec.Deleted {
		return DocRecord{DocID: id, Version: rec.Version, Deleted: true}, true, nil
	}
	return DocRecord{DocID: id, Version: rec.Version, Bytes: rec.PreImage}, true, nil
}

// PutDoc inserts (id == nil -> allocate next DocID) or replaces a document at
// the explicit commit version.
func (d *DiskEngine) PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error) {
	d.markDirty(coll)
	start := time.Now()
	if d.metrics != nil {
		defer func() {
			labels := []core.Label{{Key: "collection", Value: coll}}
			d.metrics.CounterAdd("mkdocument_storage_puts_total", labels, 1)
			d.metrics.HistogramRecord("mkdocument_storage_put_seconds", labels, time.Since(start).Seconds())
		}()
	}
	cp, err := d.getCollection(coll)
	if err != nil {
		return 0, err
	}
	cp.noteVersion(version)
	if id != nil && *id == 0 {
		return 0, core.Newf(core.KindValidation, "DocID must be >= 1").WithCollection(coll)
	}
	if len(data) > cp.opts.DocMaxBytes {
		return 0, core.Newf(core.KindValidation, "document size %d exceeds doc_max_bytes %d", len(data), cp.opts.DocMaxBytes)
	}
	_, fits := SizeClassForLen(len(data))
	warm := len(data) > cp.opts.HotMaxBytes || !fits
	if warm && !cp.opts.AllowWarmTier {
		return 0, core.Newf(core.KindValidation, "document exceeds hot tier with warm tier disabled")
	}

	useExclusive := warm
	if !useExclusive && id != nil && cp.locator != nil {
		if loc, ok, lerr := cp.locator.Lookup(*id); lerr == nil && ok && loc.Tier == TierWarm {
			useExclusive = true
		}
	}
	if useExclusive {
		cp.mu.Lock()
		defer cp.mu.Unlock()
	} else {
		cp.mu.RLock()
		defer cp.mu.RUnlock()
	}
	if cp.closed {
		return 0, core.Newf(core.KindNotFound, "collection %q is closed", coll).WithCollection(coll)
	}

	if warm {
		return d.putAcrossTiersLocked(cp, id, data, version, true)
	}
	if id != nil {
		loc, ok, err := cp.locator.Lookup(*id)
		if err != nil {
			return 0, err
		}
		if ok && loc.Tier == TierWarm {
			return d.putAcrossTiersLocked(cp, id, data, version, false)
		}
	}

	var docID core.DocID
	if id != nil {
		docID = *id
	}

	var (
		hasOld    bool
		oldLoc    Locator
		oldTier   *HotTier
		oldHeader SlotHeader
		oldBytes  []byte
	)
	if id != nil {
		loc, ok, err := cp.locator.Lookup(docID)
		if err != nil {
			return 0, err
		}
		if ok {
			hasOld = true
			oldLoc = loc
			if oldLoc.Tier != TierHot {
				if oldLoc.Tier == TierWarm || oldLoc.Tier == TierCold {
					return 0, core.Newf(core.KindUnsupported, "collection %q document %d is in tier %d, which is not available yet", coll, docID, oldLoc.Tier).WithCollection(coll)
				}
				return 0, core.Newf(core.KindCorrupt, "collection %q document %d has invalid tier %d", coll, docID, oldLoc.Tier).WithCollection(coll)
			}
			oldTier, err = d.hotTierLocked(cp, oldLoc.ClassBytes, false)
			if err != nil {
				return 0, err
			}
			var scratch [PageSize]byte
			bufp := putSlotBufPool.Get().(*[]byte)
			defer putSlotBufPool.Put(bufp)
			var live bool
			var n int
			oldHeader, n, live, err = oldTier.ReadSlotIntoWithHeader(oldLoc.Slot, *bufp, scratch[:])
			switch oldHeader.Status {
			case SlotLive:
				if err != nil {
					return 0, err
				}
				if !live {
					return 0, core.Newf(core.KindCorrupt, "collection %q slot %d reported live but is unreadable", coll, oldLoc.Slot).WithCollection(coll)
				}
				oldBytes = (*bufp)[:n]
			case SlotTombstone, SlotEmpty:
			case SlotMovedToWarm:
				return 0, core.Newf(core.KindUnsupported, "collection %q slot %d was moved to warm tier, which is not available yet", coll, oldLoc.Slot).WithCollection(coll)
			default:
				return 0, core.Newf(core.KindCorrupt, "collection %q slot %d has invalid status %d", coll, oldLoc.Slot, oldHeader.Status).WithCollection(coll)
			}
			if err != nil {
				return 0, err
			}
		}
	}

	if hasOld && (oldHeader.Status == SlotLive || oldHeader.Status == SlotTombstone) && version < oldHeader.Version {
		return 0, core.Newf(core.KindValidation, "version %d is older than current version %d", version, oldHeader.Version).WithCollection(coll)
	}
	if hasOld && oldHeader.Status == SlotLive && oldHeader.Version == version && bytes.Equal(oldBytes, data) {
		return docID, nil // idempotent replay
	}

	est := int64(len(data)) + SlotHeaderBytes + PageSize + LocatorRecordSize
	if class, ok := SizeClassForLen(len(data)); ok {
		// Reserve the physical slot width plus headroom for a newly created tier
		// file header/page and derived sidecars.
		est = int64(class.Width) + PageSize + LocatorRecordSize
	}
	if hasOld && oldHeader.Status == SlotLive {
		est += int64(len(oldBytes)) + HistoryHeaderSize
	} else if hasOld {
		est += HistoryHeaderSize
	}
	release, err := d.reserve(est)
	if err != nil {
		return 0, err
	}
	defer release()

	if !hasOld {
		if id == nil {
			docID, err = cp.locator.NextDocID()
			if err != nil {
				return 0, err
			}
		}
		if err := d.insertNewLocked(cp, docID, data, version); err != nil {
			return 0, err
		}
		return docID, nil
	}

	switch oldHeader.Status {
	case SlotLive:
		cp.historyDirty.Store(true)
		off, err := cp.history.Append(HistoryRecord{DocID: docID, Version: oldHeader.Version, PreImage: oldBytes})
		if err != nil {
			return 0, err
		}
		if len(data) <= oldLoc.ClassBytes-SlotHeaderBytes {
			header := SlotHeader{Status: SlotLive, Flags: oldHeader.Flags, Version: version, HistoryOffset: off}
			if _, err := oldTier.WriteSlotWithHeaderExisting(oldLoc.Slot, header, data); err != nil {
				return 0, err
			}
			return docID, nil
		}
		if err := d.relocatePutLocked(cp, docID, data, version, off, oldLoc, oldTier, true); err != nil {
			return 0, err
		}
		return docID, nil

	case SlotTombstone:
		cp.historyDirty.Store(true)
		off, err := cp.history.Append(HistoryRecord{DocID: docID, Version: oldHeader.Version, Deleted: true})
		if err != nil {
			return 0, err
		}
		if len(data) <= oldLoc.ClassBytes-SlotHeaderBytes {
			header := SlotHeader{Status: SlotLive, Flags: oldHeader.Flags, Version: version, HistoryOffset: off}
			if _, err := oldTier.WriteSlotWithHeaderExisting(oldLoc.Slot, header, data); err != nil {
				return 0, err
			}
			return docID, nil
		}
		if err := d.relocatePutLocked(cp, docID, data, version, off, oldLoc, oldTier, false); err != nil {
			return 0, err
		}
		return docID, nil

	case SlotEmpty:
		// Stale locator to a reclaimed slot: treat as a fresh insert at docID.
		if err := d.insertNewLocked(cp, docID, data, version); err != nil {
			return 0, err
		}
		return docID, nil
	}
	return 0, core.Newf(core.KindInternal, "unreachable slot state for collection %q", coll)
}

func (d *DiskEngine) insertNewLocked(cp *diskCollection, docID core.DocID, data []byte, version uint64) error {
	class, ok := SizeClassForLen(len(data))
	if !ok {
		return oversizeError(len(data), cp.opts.HotMaxBytes)
	}
	tier, err := d.hotTierLocked(cp, class.Width, true)
	if err != nil {
		return err
	}
	slot, err := tier.WriteSlotWithHeader(nil, SlotHeader{Status: SlotLive, Version: version}, data)
	if err != nil {
		return err
	}
	loc := Locator{Tier: TierHot, ClassBytes: class.Width, Slot: slot}
	if err := cp.locator.Put(docID, loc); err != nil {
		return err
	}
	return nil
}

func (d *DiskEngine) relocatePutLocked(cp *diskCollection, docID core.DocID, data []byte, version, historyOffset uint64, oldLoc Locator, oldTier *HotTier, oldWasLive bool) error {
	class, ok := SizeClassForLen(len(data))
	if !ok {
		return oversizeError(len(data), cp.opts.HotMaxBytes)
	}
	target, err := d.hotTierLocked(cp, class.Width, true)
	if err != nil {
		return err
	}
	newSlot, err := target.WriteSlotWithHeader(nil, SlotHeader{
		Status:        SlotLive,
		Version:       version,
		HistoryOffset: historyOffset,
	}, data)
	if err != nil {
		return err
	}
	// Publish the new locator before retiring the old slot; a crash before this
	// point leaves the previous slot live (orphaning the new slot), and a crash
	// after it leaves an orphaned old slot while readers resolve the new one.
	if err := cp.locator.Put(docID, Locator{Tier: TierHot, ClassBytes: class.Width, Slot: newSlot}); err != nil {
		return err
	}
	if oldWasLive {
		// Best-effort tombstone of the old slot; the DocID now resolves to the
		// new slot so a cleanup failure cannot lose or duplicate the document.
		_, _ = oldTier.DeleteSlot(oldLoc.Slot)
	}
	return nil
}

// DeleteDoc writes a tombstone at version, returning whether a live document
// existed at the latest version.
func (d *DiskEngine) DeleteDoc(coll string, id core.DocID, version uint64) (bool, error) {
	d.markDirty(coll)
	start := time.Now()
	if d.metrics != nil {
		defer func() {
			labels := []core.Label{{Key: "collection", Value: coll}}
			d.metrics.CounterAdd("mkdocument_storage_deletes_total", labels, 1)
			d.metrics.HistogramRecord("mkdocument_storage_delete_seconds", labels, time.Since(start).Seconds())
		}()
	}
	cp, err := d.getCollection(coll)
	if err != nil {
		return false, err
	}
	cp.noteVersion(version)
	if id == 0 {
		return false, core.Newf(core.KindValidation, "DocID must be >= 1").WithCollection(coll)
	}
	// Warm-tier deletions take the exclusive collection lock because they can
	// update tier metadata; hot deletes proceed concurrently under RLock.
	if loc, ok, lerr := cp.locator.Lookup(id); lerr == nil && ok && loc.Tier == TierWarm {
		cp.mu.Lock()
		defer cp.mu.Unlock()
	} else {
		cp.mu.RLock()
		defer cp.mu.RUnlock()
	}
	if cp.closed {
		return false, core.Newf(core.KindNotFound, "collection %q is closed", coll).WithCollection(coll)
	}
	loc, ok, err := cp.locator.Lookup(id)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	if loc.Tier == TierWarm {
		if cp.warm == nil {
			return false, core.Newf(core.KindCorrupt, "collection %q warm tier missing", cp.name)
		}
		previous, _, err := d.getDocLocked(cp, id, SnapshotTS(math.MaxUint64))
		if err != nil {
			return false, err
		}
		if version < previous.Version {
			return false, core.Newf(core.KindValidation, "stale document version")
		}
		release, err := d.reserve(int64(len(previous.Bytes)) + HistoryHeaderSize + PageSize + LocatorRecordSize)
		if err != nil {
			return false, err
		}
		defer release()
		cp.historyDirty.Store(true)
		off, err := cp.history.Append(HistoryRecord{DocID: id, Version: previous.Version, PreImage: previous.Bytes})
		if err != nil {
			return false, err
		}
		class, _ := SizeClassForLen(0)
		tier, err := d.hotTierLocked(cp, class.Width, true)
		if err != nil {
			return false, err
		}
		slot, err := tier.WriteSlotWithHeader(nil, SlotHeader{Status: SlotLive, Version: version, HistoryOffset: off}, nil)
		if err == nil {
			err = tier.write(slot, SlotHeader{Status: SlotTombstone, Version: version, HistoryOffset: off}, nil)
		}
		if err != nil {
			return false, err
		}
		if err = errors.Join(tier.Sync(), cp.history.Sync()); err != nil {
			return false, err
		}
		if err = cp.locator.Put(id, Locator{Tier: TierHot, ClassBytes: class.Width, Slot: slot}); err != nil {
			return false, err
		}
		err = cp.locator.Sync()
		return err == nil, err
	}
	if loc.Tier != TierHot {
		if loc.Tier == TierWarm || loc.Tier == TierCold {
			return false, core.Newf(core.KindUnsupported, "collection %q document %d is in tier %d, which is not available yet", coll, id, loc.Tier).WithCollection(coll)
		}
		return false, core.Newf(core.KindCorrupt, "collection %q document %d has invalid tier %d", coll, id, loc.Tier).WithCollection(coll)
	}
	tier, err := d.hotTierLocked(cp, loc.ClassBytes, false)
	if err != nil {
		return false, err
	}
	header, err := tier.ReadSlotHeader(loc.Slot)
	if err != nil {
		return false, err
	}
	if header.Status == SlotTombstone || header.Status == SlotEmpty {
		return false, nil
	}
	if header.Status != SlotLive {
		return false, core.Newf(core.KindUnsupported, "collection %q slot %d has status %d", coll, loc.Slot, header.Status).WithCollection(coll)
	}
	if version < header.Version {
		return false, core.Newf(core.KindValidation, "version %d is older than current version %d", version, header.Version).WithCollection(coll)
	}
	oldBytes, live, err := tier.ReadSlot(loc.Slot)
	if err != nil {
		return false, err
	}
	if !live {
		return false, core.Newf(core.KindCorrupt, "collection %q slot %d reported live but is unreadable", coll, loc.Slot).WithCollection(coll)
	}
	release, err := d.reserve(int64(len(oldBytes)) + HistoryHeaderSize + SlotHeaderBytes + PageSize)
	if err != nil {
		return false, err
	}
	defer release()

	cp.historyDirty.Store(true)
	off, err := cp.history.Append(HistoryRecord{DocID: id, Version: header.Version, PreImage: oldBytes})
	if err != nil {
		return false, err
	}
	tomb := SlotHeader{
		Status:        SlotTombstone,
		Flags:         header.Flags,
		Version:       version,
		HistoryOffset: off,
	}
	if err := tier.write(loc.Slot, tomb, nil); err != nil {
		return false, err
	}
	return true, nil
}

// DocLocator returns the current physical locator for id (including a locator
// pointing at a tombstone slot until vacuum/compaction reclaims it).
func (d *DiskEngine) DocLocator(coll string, id core.DocID) (Locator, bool, error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return Locator{}, false, err
	}
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if cp.closed {
		return Locator{}, false, core.Newf(core.KindNotFound, "collection %q is closed", coll).WithCollection(coll)
	}
	if id == 0 {
		return Locator{}, false, nil
	}
	return cp.locator.Lookup(id)
}

func validateLocator(loc Locator) error {
	if loc.Tier > TierCold {
		return core.Newf(core.KindValidation, "invalid locator tier %d", loc.Tier)
	}
	if loc.ClassBytes < 0 || loc.ClassBytes > 0xFFFF {
		return core.Newf(core.KindValidation, "locator class bytes %d out of range", loc.ClassBytes)
	}
	if loc.Tier == TierHot && !validSizeClassWidth(loc.ClassBytes) {
		return core.Newf(core.KindValidation, "invalid hot tier class width %d", loc.ClassBytes)
	}
	if loc.Tier != TierHot && loc.ClassBytes != 0 {
		return core.Newf(core.KindValidation, "non-hot locator must have ClassBytes 0, got %d", loc.ClassBytes)
	}
	return nil
}

// MoveDoc updates the locator after a relocation/tier change.
func (d *DiskEngine) MoveDoc(coll string, id core.DocID, loc Locator) error {
	if id == 0 {
		return core.Newf(core.KindValidation, "DocID must be >= 1").WithCollection(coll)
	}
	if err := validateLocator(loc); err != nil {
		if ce, ok := core.AsError(err); ok {
			return ce.WithCollection(coll)
		}
		return err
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
	if _, ok, err := cp.locator.Lookup(id); err != nil {
		return err
	} else if !ok {
		return core.Newf(core.KindNotFound, "collection %q document %d not found", coll, id).WithCollection(coll)
	}
	release, err := d.reserve(LocatorRecordSize)
	if err != nil {
		return err
	}
	defer release()
	return cp.locator.Put(id, loc)
}

// ScanDocs invokes fn for every live document visible at snapshot in ascending
// DocID order. The callback runs after the collection read lock is released so
// it may call back into the engine (for example to fetch more data).
func (d *DiskEngine) ScanDocs(coll string, snapshot SnapshotTS, fn func(DocRecord) error) error {
	if fn == nil {
		return nil
	}
	next, err := d.DocIterator(coll, snapshot)
	if err != nil {
		return err
	}
	for {
		rec, err := next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := fn(rec); err != nil {
			return err
		}
	}
}

// DocIterator captures the DocID high-water mark and reads a version at a time.
// The caller owns the snapshot lease for the iterator's lifetime.
func (d *DiskEngine) DocIterator(coll string, snapshot SnapshotTS) (func() (DocRecord, error), error) {
	return d.DocIteratorAfter(coll, snapshot, 0)
}

func (d *DiskEngine) DocIteratorAfter(coll string, snapshot SnapshotTS, after core.DocID) (func() (DocRecord, error), error) {
	return d.DocIteratorRange(coll, snapshot, after, core.DocID(math.MaxUint64))
}

// DocIteratorRange visits live DocIDs in the interval (after, through].
func (d *DiskEngine) DocIteratorRange(coll string, snapshot SnapshotTS, after, through core.DocID) (func() (DocRecord, error), error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return nil, err
	}
	cp.mu.RLock()
	if cp.closed {
		cp.mu.RUnlock()
		return nil, os.ErrClosed
	}
	end := min(cp.locator.Slots(), uint64(through))
	cp.mu.RUnlock()
	pos := uint64(after)
	return func() (DocRecord, error) {
		for pos < end {
			pos++
			cp.mu.RLock()
			if cp.closed {
				cp.mu.RUnlock()
				return DocRecord{}, os.ErrClosed
			}
			rec, ok, err := d.getDocLocked(cp, core.DocID(pos), snapshot)
			cp.mu.RUnlock()
			if err != nil {
				return DocRecord{}, err
			}
			if ok && !rec.Deleted {
				return rec, nil
			}
		}
		return DocRecord{}, io.EOF
	}, nil
}

func (cp *diskCollection) openWarmLocked() error {
	cp.warmMu.Lock()
	defer cp.warmMu.Unlock()
	if cp.warm != nil {
		return nil
	}
	tier, err := OpenWarmTier(filepath.Join(cp.dir, "warm"), WarmOptions{VFS: cp.engine.vfs, Cache: cp.engine.warmCache, Encryption: cp.engine.encryption})
	if err == nil {
		cp.warm = tier
	}
	return err
}

func (cp *diskCollection) warmVersionPath(block uint64) string {
	return cp.warm.blockPath(block) + ".version"
}

func (cp *diskCollection) warmVersion(block uint64) (uint64, error) {
	file, err := cp.engine.vfs.Open(cp.warmVersionPath(block), os.O_RDONLY, 0)
	if err != nil {
		return 0, MapStorageError(err)
	}
	defer file.Close()
	var data [12]byte
	if err := warmRead(file, data[:], 0); err != nil {
		return 0, err
	}
	if Checksum(data[:8]) != binary.LittleEndian.Uint32(data[8:]) {
		return 0, core.Newf(core.KindCorrupt, "invalid warm version checksum")
	}
	return binary.LittleEndian.Uint64(data[:]), nil
}

func (cp *diskCollection) readWarm(blockID uint64, id core.DocID) ([]byte, error) {
	w := cp.warm
	w.mu.RLock()
	defer w.mu.RUnlock()
	i := sort.Search(len(w.blocks), func(i int) bool { return w.blocks[i].meta.BlockID >= blockID })
	if i == len(w.blocks) || w.blocks[i].meta.BlockID != blockID {
		return nil, core.Newf(core.KindCorrupt, "missing warm block %d", blockID)
	}
	block := w.blocks[i]
	if len(block.entries) != 1 || block.entries[0].id != uint64(id) {
		return nil, core.Newf(core.KindCorrupt, "invalid warm locator for document %d", id)
	}
	raw, err := w.rawBlock(block)
	if err != nil {
		return nil, err
	}
	data, err := block.doc(raw, 0)
	return bytes.Clone(data), err
}

func (d *DiskEngine) putAcrossTiersLocked(cp *diskCollection, id *core.DocID, data []byte, version uint64, warm bool) (core.DocID, error) {
	var docID core.DocID
	var previous DocRecord
	var hadPrevious bool
	var old Locator
	var err error
	if id != nil {
		docID = *id
		previous, hadPrevious, err = d.getDocLocked(cp, docID, SnapshotTS(math.MaxUint64))
		if err != nil {
			return 0, err
		}
		if hadPrevious {
			if version < previous.Version {
				return 0, core.Newf(core.KindValidation, "stale document version")
			}
			if previous.Version == version && !previous.Deleted && bytes.Equal(previous.Bytes, data) {
				return docID, nil
			}
			old, _, err = cp.locator.Lookup(docID)
			if err != nil {
				return 0, err
			}
		}
	}
	release, err := d.reserve(int64(len(data)+len(previous.Bytes)) + 2*PageSize + HistoryHeaderSize)
	if err != nil {
		return 0, err
	}
	defer release()
	if id == nil {
		docID, err = cp.locator.NextDocID()
		if err != nil {
			return 0, err
		}
	}
	var off uint64
	if hadPrevious {
		off, err = cp.history.Append(HistoryRecord{DocID: docID, Version: previous.Version, Deleted: previous.Deleted, PreImage: previous.Bytes})
		if err != nil {
			return 0, err
		}
		if err = cp.history.Sync(); err != nil {
			return 0, err
		}
	}
	var loc Locator
	if warm {
		if err := cp.openWarmLocked(); err != nil {
			return 0, err
		}
		cp.warmMu.RLock()
		warmTier := cp.warm
		cp.warmMu.RUnlock()
		meta, err := warmTier.WriteBlock([]SlotDoc{{Slot: SlotID(docID), Bytes: data}})
		if err != nil {
			return 0, err
		}
		file, err := d.vfs.Open(warmTier.blockPath(meta.BlockID)+".version", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return 0, MapStorageError(err)
		}
		var stamp [12]byte
		binary.LittleEndian.PutUint64(stamp[:], version)
		binary.LittleEndian.PutUint32(stamp[8:], Checksum(stamp[:8]))
		err = warmWrite(file, stamp[:], 0)
		if err == nil {
			err = MapStorageError(file.Sync())
		}
		if err = errors.Join(err, file.Close()); err != nil {
			return 0, err
		}
		if err = d.vfs.SyncDir(filepath.Join(cp.dir, "warm")); err != nil {
			return 0, MapStorageError(err)
		}
		loc = Locator{Tier: TierWarm, Slot: meta.BlockID}
	} else {
		class, _ := SizeClassForLen(len(data))
		target, err := d.hotTierLocked(cp, class.Width, true)
		if err != nil {
			return 0, err
		}
		slot, err := target.WriteSlotWithHeader(nil, SlotHeader{Status: SlotLive, Version: version, HistoryOffset: off}, data)
		if err != nil {
			return 0, err
		}
		if err = target.Sync(); err != nil {
			return 0, err
		}
		loc = Locator{Tier: TierHot, ClassBytes: class.Width, Slot: slot}
	}
	if err := cp.locator.Put(docID, loc); err != nil {
		return 0, err
	}
	if err := cp.locator.Sync(); err != nil {
		return 0, err
	}
	if hadPrevious && !previous.Deleted && old.Tier == TierHot {
		if tier := cp.hot[old.ClassBytes]; tier != nil {
			_, _ = tier.DeleteSlot(old.Slot)
		}
	}
	return docID, nil
}

var _ DocStore = (*DiskEngine)(nil)

// AllocateDocID allocates the next stable DocID for a collection without
// inserting a document. It is used by transaction commit paths that assign
// DocIDs before the node-level WAL batch is encoded.
func (d *DiskEngine) AllocateDocID(coll string) (core.DocID, error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return 0, err
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	if cp.closed {
		return 0, core.Newf(core.KindNotFound, "collection %q is closed", coll).WithCollection(coll)
	}
	return cp.locator.NextDocID()
}

// Context-aware DocStore wrappers: the DocStore interface stays frozen, but
// transaction/commit callers can pass cancellation/deadline context.

func (d *DiskEngine) GetDocCtx(ctx context.Context, coll string, id core.DocID, snapshot SnapshotTS) (DocRecord, bool, error) {
	if err := ctxErr(ctx); err != nil {
		return DocRecord{}, false, err
	}
	return d.GetDoc(coll, id, snapshot)
}

func (d *DiskEngine) PutDocCtx(ctx context.Context, coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error) {
	if err := ctxErr(ctx); err != nil {
		return 0, err
	}
	return d.PutDoc(coll, id, data, version)
}

func (d *DiskEngine) DeleteDocCtx(ctx context.Context, coll string, id core.DocID, version uint64) (bool, error) {
	if err := ctxErr(ctx); err != nil {
		return false, err
	}
	return d.DeleteDoc(coll, id, version)
}

func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return core.Wrap(core.KindTimeout, ctx.Err(), "storage operation canceled")
	default:
		return nil
	}
}

func (d *DiskEngine) DocIDHighWater(coll string) (core.DocID, error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return 0, err
	}
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if cp.closed {
		return 0, os.ErrClosed
	}
	return core.DocID(cp.locator.Slots()), nil
}

// CompactWarm reclaims blocks no longer referenced by a committed locator.
// Older snapshots read their pre-images from history. The highest block is
// retained as an allocation watermark across reopen.
func (d *DiskEngine) CompactWarm(coll string) (int, error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return 0, err
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	if cp.closed {
		return 0, os.ErrClosed
	}
	w := cp.warm
	if w == nil {
		return 0, nil
	}
	if err = cp.flushLocked(nil); err != nil {
		return 0, err
	}
	live := make(map[uint64]bool)
	for slot := uint64(1); slot <= cp.locator.Slots(); slot++ {
		loc, ok, err := cp.locator.Lookup(core.DocID(slot))
		if err != nil {
			return 0, err
		}
		if ok && loc.Tier == TierWarm {
			live[loc.Slot] = true
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	removed := 0
	for i := 0; i < len(w.blocks)-1; {
		block := w.blocks[i]
		id := block.meta.BlockID
		if live[id] {
			i++
			continue
		}
		if err = removeIfExists(d.vfs, w.blockPath(id)); err != nil {
			return removed, err
		}
		w.blocks = append(w.blocks[:i], w.blocks[i+1:]...)
		for _, entry := range block.entries {
			if location := w.docs[entry.id]; location.block == block {
				delete(w.docs, entry.id)
			}
		}
		removed++
		if err = removeIfExists(d.vfs, cp.warmVersionPath(id)); err != nil {
			return removed, err
		}
	}
	return removed, errors.Join(MapStorageError(d.vfs.SyncDir(w.dir)), cp.flushLocked(nil))
}

// DocVersionHighWater includes tombstones so a reopened collection can pin
// its current read timestamp without resurrecting deleted documents.
func (d *DiskEngine) DocVersionHighWater(coll string) (uint64, error) {
	cp, err := d.getCollection(coll)
	if err != nil {
		return 0, err
	}
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if cp.closed {
		return 0, os.ErrClosed
	}
	if high := cp.versionHighWater.Load(); high > 0 {
		return high, nil
	}
	var high uint64
	for pos := uint64(1); pos <= cp.locator.Slots(); pos++ {
		loc, ok, err := cp.locator.Lookup(core.DocID(pos))
		if err != nil {
			return 0, err
		}
		if !ok {
			continue
		}
		switch loc.Tier {
		case TierWarm:
			if cp.warm == nil {
				return 0, core.Newf(core.KindCorrupt, "missing warm tier")
			}
			version, err := cp.warmVersion(loc.Slot)
			if err != nil {
				return 0, err
			}
			high = max(high, version)
		case TierHot:
			tier, err := d.hotTierLocked(cp, loc.ClassBytes, false)
			if err != nil {
				return 0, err
			}
			header, err := tier.ReadSlotHeader(loc.Slot)
			if err != nil {
				return 0, err
			}
			high = max(high, header.Version)
		}
	}
	if high > 0 {
		cp.versionHighWater.Store(high)
	}
	return high, nil
}
