package index

import "sort"

// IndexEntry carries (Key, DocID, Version) per M3-09 normative model.
type IndexEntry struct {
	Key     IndexKey
	DocID   uint64
	Version uint64
}

// VisibleAt reports whether an index entry at version is visible to snapshot.
func VisibleAt(version, snapshot uint64) bool {
	return version <= snapshot
}

// VisibleEntries filters entries to those visible at snapshot, deduped to the
// newest visible entry per DocID. The result is ordered by DocID then Version.
func VisibleEntries(entries []IndexEntry, snapshot uint64) []IndexEntry {
	best := make(map[uint64]IndexEntry, len(entries))
	for _, e := range entries {
		if !VisibleAt(e.Version, snapshot) {
			continue
		}
		if cur, ok := best[e.DocID]; !ok || e.Version > cur.Version ||
			(e.Version == cur.Version && string(e.Key.Bytes) < string(cur.Key.Bytes)) {
			best[e.DocID] = e
		}
	}
	out := make([]IndexEntry, 0, len(best))
	for _, e := range best {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DocID != out[j].DocID {
			return out[i].DocID < out[j].DocID
		}
		if out[i].Version != out[j].Version {
			return out[i].Version < out[j].Version
		}
		return string(out[i].Key.Bytes) < string(out[j].Key.Bytes)
	})
	return out
}

// GCEntries removes obsolete entries below the safe watermark while preserving
// snapshot visibility at safeTS: each DocID keeps every entry with version >=
// safeTS, plus the newest older entry when there is no entry visible at safeTS.
// The result is ordered by DocID then Version.
func GCEntries(entries []IndexEntry, safeTS uint64) []IndexEntry {
	byDoc := make(map[uint64][]IndexEntry)
	for _, e := range entries {
		byDoc[e.DocID] = append(byDoc[e.DocID], e)
	}
	out := make([]IndexEntry, 0, len(entries))
	for _, list := range byDoc {
		visibleAtSafe := false
		var newestOlder *IndexEntry
		for i := range list {
			e := list[i]
			if e.Version < safeTS {
				if newestOlder == nil || e.Version > newestOlder.Version ||
					(e.Version == newestOlder.Version && string(e.Key.Bytes) < string(newestOlder.Key.Bytes)) {
					cp := e
					newestOlder = &cp
				}
				continue
			}
			out = append(out, e)
			if e.Version == safeTS {
				visibleAtSafe = true
			}
		}
		if newestOlder != nil && !visibleAtSafe {
			out = append(out, *newestOlder)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DocID != out[j].DocID {
			return out[i].DocID < out[j].DocID
		}
		if out[i].Version != out[j].Version {
			return out[i].Version < out[j].Version
		}
		return string(out[i].Key.Bytes) < string(out[j].Key.Bytes)
	})
	return out
}
