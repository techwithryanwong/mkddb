package kv

import (
	"sort"
	"strings"
)

// In-memory listpack ownership: small hashes and sets are kept as a single
// compact listpack-style byte buffer, converting to full hash tables once they
// exceed Redis-compatible thresholds (128 entries / 64-byte values).
const (
	listpackMaxEntries = 128
	listpackMaxValue   = 64
)

func parsePackedHash(pack []byte) (map[string][]byte, int, bool) {
	if len(pack) == 0 {
		return map[string][]byte{}, 0, true
	}
	if !isCompactCollection(pack) {
		return nil, 0, false
	}
	n, off, ok := readCompactUvarint(pack, 1)
	if !ok || n > 1<<24 {
		return nil, 0, false
	}
	out := make(map[string][]byte, n)
	for i := uint64(0); i < n; i++ {
		f, nf, okf := readCompactStr(pack, off)
		if !okf {
			return nil, 0, false
		}
		off = nf
		v, nv, okv := readCompactStr(pack, off)
		if !okv {
			return nil, 0, false
		}
		off = nv
		out[string(f)] = v
	}
	return out, int(n), true
}

func packHashMap(m map[string][]byte) []byte {
	fields := make([]string, 0, len(m))
	for f := range m {
		fields = append(fields, f)
	}
	sort.Strings(fields)
	buf := []byte{compactCollMarker}
	buf = appendCompactUvarint(buf, uint64(len(fields)))
	for _, f := range fields {
		buf = appendCompactStr(buf, []byte(f))
		buf = appendCompactStr(buf, m[f])
	}
	return buf
}

func packSetMembers(m map[string]struct{}) []byte {
	members := make([]string, 0, len(m))
	for mm := range m {
		members = append(members, mm)
	}
	sort.Strings(members)
	buf := []byte{compactCollMarker}
	buf = appendCompactUvarint(buf, uint64(len(members)))
	for _, mm := range members {
		buf = appendCompactStr(buf, []byte(mm))
	}
	return buf
}

func parsePackedSet(pack []byte) (map[string]struct{}, int, bool) {
	if len(pack) == 0 {
		return map[string]struct{}{}, 0, true
	}
	if !isCompactCollection(pack) {
		return nil, 0, false
	}
	n, off, ok := readCompactUvarint(pack, 1)
	if !ok || n > 1<<24 {
		return nil, 0, false
	}
	out := make(map[string]struct{}, n)
	for i := uint64(0); i < n; i++ {
		m, nm, okm := readCompactStr(pack, off)
		if !okm {
			return nil, 0, false
		}
		off = nm
		out[string(m)] = struct{}{}
	}
	return out, int(n), true
}

// compactHash is either a packed listpack buffer or a Go map once large.
type compactHash struct {
	packed bool
	pack   []byte
	packN  int
	m      map[string][]byte
}

func newCompactHash() *compactHash {
	return &compactHash{packed: true}
}

func newCompactHashFromMap(m map[string][]byte) *compactHash {
	h := &compactHash{}
	if len(m) <= listpackMaxEntries {
		small := true
		for f, v := range m {
			if len(f) > listpackMaxValue || len(v) > listpackMaxValue {
				small = false
				break
			}
		}
		if small {
			h.packed = true
			h.pack = packHashMap(m)
			h.packN = len(m)
			return h
		}
	}
	h.m = make(map[string][]byte, len(m))
	for k, v := range m {
		h.m[k] = v
	}
	return h
}

func (h *compactHash) unpack() map[string][]byte {
	if h == nil {
		return map[string][]byte{}
	}
	if !h.packed {
		if h.m == nil {
			h.m = map[string][]byte{}
		}
		return h.m
	}
	m, _, _ := parsePackedHash(h.pack)
	if m == nil {
		m = map[string][]byte{}
	}
	h.m = m
	h.packed = false
	h.pack = nil
	h.packN = 0
	return m
}

func (h *compactHash) maybeRepack() {
	if h.packed {
		return
	}
	if len(h.m) <= listpackMaxEntries {
		small := true
		for f, v := range h.m {
			if len(f) > listpackMaxValue || len(v) > listpackMaxValue {
				small = false
				break
			}
		}
		if small {
			h.pack = packHashMap(h.m)
			h.packN = len(h.m)
			h.packed = true
			h.m = nil
		}
	}
}

func (h *compactHash) Len() int {
	if h == nil {
		return 0
	}
	if h.packed {
		return h.packN
	}
	return len(h.m)
}

func (h *compactHash) Get(field string) ([]byte, bool) {
	if h == nil {
		return nil, false
	}
	if !h.packed {
		v, ok := h.m[field]
		return v, ok
	}
	m, _, _ := parsePackedHash(h.pack)
	v, ok := m[field]
	return v, ok
}

func (h *compactHash) Set(field string, val []byte) ([]byte, bool) {
	m := h.unpack()
	old, existed := m[field]
	m[field] = val
	h.maybeRepack()
	return old, existed
}

func (h *compactHash) Delete(field string) ([]byte, bool) {
	if h == nil {
		return nil, false
	}
	m := h.unpack()
	old, existed := m[field]
	if !existed {
		// Keep representation unchanged if field was missing.
		if h.Len() <= listpackMaxEntries {
			h.maybeRepack()
		}
		return nil, false
	}
	delete(m, field)
	h.maybeRepack()
	return old, true
}

func (h *compactHash) ForEach(fn func(field string, val []byte) bool) {
	if h == nil {
		return
	}
	if h.packed {
		m, _, _ := parsePackedHash(h.pack)
		for f, v := range m {
			if !fn(f, v) {
				return
			}
		}
		return
	}
	for f, v := range h.m {
		if !fn(f, v) {
			return
		}
	}
}

func (h *compactHash) Clone() *compactHash {
	if h == nil {
		return nil
	}
	if h.packed {
		cp := &compactHash{packed: true, packN: h.packN}
		if h.pack != nil {
			cp.pack = append([]byte(nil), h.pack...)
		}
		return cp
	}
	cp := &compactHash{m: make(map[string][]byte, len(h.m))}
	for k, v := range h.m {
		cp.m[k] = cloneBytes(v)
	}
	return cp
}

func (h *compactHash) isPacked() bool { return h != nil && h.packed }

// compactSet is either a packed listpack buffer or a Go set once large.
type compactSet struct {
	packed bool
	pack   []byte
	packN  int
	m      map[string]struct{}
}

func newCompactSet() *compactSet {
	return &compactSet{packed: true}
}

func newCompactSetFromMap(m map[string]struct{}) *compactSet {
	set := &compactSet{}
	if len(m) <= listpackMaxEntries {
		small := true
		for member := range m {
			if len(member) > listpackMaxValue {
				small = false
				break
			}
		}
		if small {
			set.packed = true
			set.pack = packSetMembers(m)
			set.packN = len(m)
			return set
		}
	}
	set.m = make(map[string]struct{}, len(m))
	for k := range m {
		set.m[k] = struct{}{}
	}
	return set
}

func (set *compactSet) unpack() map[string]struct{} {
	if set == nil {
		return map[string]struct{}{}
	}
	if !set.packed {
		if set.m == nil {
			set.m = map[string]struct{}{}
		}
		return set.m
	}
	m, _, _ := parsePackedSet(set.pack)
	if m == nil {
		m = map[string]struct{}{}
	}
	set.m = m
	set.packed = false
	set.pack = nil
	set.packN = 0
	return m
}

func (set *compactSet) maybeRepack() {
	if set.packed {
		return
	}
	if len(set.m) <= listpackMaxEntries {
		small := true
		for member := range set.m {
			if len(member) > listpackMaxValue {
				small = false
				break
			}
		}
		if small {
			set.pack = packSetMembers(set.m)
			set.packN = len(set.m)
			set.packed = true
			set.m = nil
		}
	}
}

func (set *compactSet) Len() int {
	if set == nil {
		return 0
	}
	if set.packed {
		return set.packN
	}
	return len(set.m)
}

func (set *compactSet) Contains(member string) bool {
	if set == nil {
		return false
	}
	if !set.packed {
		_, ok := set.m[member]
		return ok
	}
	m, _, _ := parsePackedSet(set.pack)
	_, ok := m[member]
	return ok
}

func (set *compactSet) Add(member string) bool {
	m := set.unpack()
	if _, ok := m[member]; ok {
		set.maybeRepack()
		return false
	}
	m[member] = struct{}{}
	set.maybeRepack()
	return true
}

func (set *compactSet) Remove(member string) bool {
	if set == nil {
		return false
	}
	m := set.unpack()
	if _, ok := m[member]; !ok {
		set.maybeRepack()
		return false
	}
	delete(m, member)
	set.maybeRepack()
	return true
}

func (set *compactSet) ForEach(fn func(member string) bool) {
	if set == nil {
		return
	}
	if set.packed {
		m, _, _ := parsePackedSet(set.pack)
		for mm := range m {
			if !fn(mm) {
				return
			}
		}
		return
	}
	for mm := range set.m {
		if !fn(mm) {
			return
		}
	}
}

func (set *compactSet) Clone() *compactSet {
	if set == nil {
		return nil
	}
	if set.packed {
		cp := &compactSet{packed: true, packN: set.packN}
		if set.pack != nil {
			cp.pack = append([]byte(nil), set.pack...)
		}
		return cp
	}
	cp := &compactSet{m: make(map[string]struct{}, len(set.m))}
	for k := range set.m {
		cp.m[k] = struct{}{}
	}
	return cp
}

func (set *compactSet) isPacked() bool { return set != nil && set.packed }

// stringsContainsFoldless helper used by listpack-related tests.
var _ = strings.Compare
