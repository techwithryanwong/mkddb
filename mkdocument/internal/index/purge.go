package index

import (
	"sort"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// RemoveDocument removes every index entry referencing docID (all versions,
// live or pending removal) from every index in the manager. It is used by
// right-to-be-forgotten purges after the document has been hard-removed from
// storage so derived indexes hold no residue. Call Checkpoint afterwards to
// persist the updated snapshots.
func (m *Manager) RemoveDocument(docID core.DocID) error {
	if m == nil {
		return core.Newf(core.KindInternal, "nil index manager")
	}
	if docID == 0 {
		return core.Newf(core.KindValidation, "index DocID must be >= 1")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, idx := range m.indexes {
		for key, refs := range idx.entries {
			kept := refs[:0]
			for _, v := range refs {
				if v.ref.DocID == uint64(docID) {
					continue
				}
				kept = append(kept, v)
			}
			if len(kept) == 0 {
				delete(idx.entries, key)
			} else {
				idx.entries[key] = kept
			}
		}
		keys := idx.keys[:0]
		for _, k := range idx.keys {
			if len(idx.entries[k]) > 0 {
				keys = append(keys, k)
			}
		}
		clear(idx.keys[len(keys):])
		idx.keys = keys
		// Drop pending keys that now have no entries; recompute stats.
		if len(idx.pending) > 0 {
			pending := idx.pending[:0]
			for _, k := range idx.pending {
				if len(idx.entries[k]) > 0 {
					pending = append(pending, k)
				}
			}
			idx.pending = pending
		}
		var entries uint64
		var bytes uint64
		keysList := make([]string, 0, len(idx.entries))
		for k, refs := range idx.entries {
			if len(refs) == 0 {
				continue
			}
			keysList = append(keysList, k)
			for _, v := range refs {
				if v.removed == 0 {
					entries++
					bytes += uint64(len(k)) + 24
				}
			}
		}
		sort.Strings(keysList)
		// Keep ordered key list deterministic; for hash indexes ordering is
		// irrelevant but deterministic is fine.
		idx.keys = keysList
		idx.stats.Entries = entries
		idx.stats.Bytes = bytes
	}
	return nil
}
