package edge

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// CRDT types for conflict-free merges across offline clients and regions
// (task M11-02). Every merge is associative, commutative and idempotent.
//
// Integration: server-side per-field conflict resolution in cross-region
// replication (M8) and offline sync (M11, docs/OFFLINE_SYNC.md §7) reuses these
// types; the sync protocol carries version vectors / HLC timestamps.

// VersionVector maps nodeID -> logical counter.
type VersionVector struct {
	Clocks map[uint64]uint64
}

// Merge merges other into v (pointwise max).
func (v *VersionVector) Merge(other VersionVector) {
	if v.Clocks == nil {
		v.Clocks = make(map[uint64]uint64)
	}
	for node, clk := range other.Clocks {
		if clk > v.Clocks[node] {
			v.Clocks[node] = clk
		}
	}
}

// Increment advances the local counter for node and returns the new value.
func (v *VersionVector) Increment(node uint64) uint64 {
	if v.Clocks == nil {
		v.Clocks = make(map[uint64]uint64)
	}
	v.Clocks[node]++
	return v.Clocks[node]
}

// Get returns the counter for node.
func (v VersionVector) Get(node uint64) uint64 { return v.Clocks[node] }

// Clone returns a deep copy.
func (v VersionVector) Clone() VersionVector {
	out := VersionVector{Clocks: make(map[uint64]uint64, len(v.Clocks))}
	for k, c := range v.Clocks {
		out.Clocks[k] = c
	}
	return out
}

// Equal reports whether two version vectors have identical clocks.
func (v VersionVector) Equal(other VersionVector) bool {
	if len(v.Clocks) != len(other.Clocks) {
		return false
	}
	for k, c := range v.Clocks {
		if other.Clocks[k] != c {
			return false
		}
	}
	return true
}

func sortedUint64MapKeys(m map[uint64]uint64) []uint64 {
	keys := make([]uint64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}

func sortedStringKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedTagList(m map[uint64]struct{}) []uint64 {
	out := make([]uint64, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// MarshalBinary encodes the version vector deterministically.
func (v VersionVector) MarshalBinary() ([]byte, error) {
	keys := sortedUint64MapKeys(v.Clocks)
	buf := make([]byte, 4+len(keys)*16)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(keys)))
	off := 4
	for _, k := range keys {
		binary.LittleEndian.PutUint64(buf[off:off+8], k)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], v.Clocks[k])
		off += 16
	}
	return buf, nil
}

// UnmarshalBinary decodes a version vector.
func (v *VersionVector) UnmarshalBinary(b []byte) error {
	if len(b) < 4 {
		return core.Newf(core.KindCorrupt, "version vector truncated")
	}
	n := int(binary.LittleEndian.Uint32(b[0:4]))
	if n < 0 || 4+n*16 > len(b) || 4+n*16 < 4 {
		return core.Newf(core.KindCorrupt, "version vector length invalid")
	}
	v.Clocks = make(map[uint64]uint64, n)
	off := 4
	for i := 0; i < n; i++ {
		node := binary.LittleEndian.Uint64(b[off : off+8])
		clk := binary.LittleEndian.Uint64(b[off+8 : off+16])
		v.Clocks[node] = clk
		off += 16
	}
	return nil
}

// MarshalJSON encodes the map with sorted keys (encoding/json sorts maps).
func (v VersionVector) MarshalJSON() ([]byte, error) {
	m := v.Clocks
	if m == nil {
		m = map[uint64]uint64{}
	}
	return json.Marshal(m)
}

// UnmarshalJSON decodes a version vector.
func (v *VersionVector) UnmarshalJSON(b []byte) error {
	var m map[uint64]uint64
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	v.Clocks = m
	return nil
}

// LWWRegister is a last-writer-wins register.
type LWWRegister struct {
	TS      uint64 // hybrid logical clock wall ms
	Logical uint32
	Node    uint64
	Value   []byte
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

// Compare orders registers by (TS, Logical, Node), falling back to Value bytes
// so equal timestamps from misbehaving writers still converge deterministically.
func (r LWWRegister) Compare(other LWWRegister) int {
	if r.TS != other.TS {
		if r.TS < other.TS {
			return -1
		}
		return 1
	}
	if r.Logical != other.Logical {
		if r.Logical < other.Logical {
			return -1
		}
		return 1
	}
	if r.Node != other.Node {
		if r.Node < other.Node {
			return -1
		}
		return 1
	}
	return bytes.Compare(r.Value, other.Value)
}

// Merge returns the deterministic winner by (TS, Logical, Node, Value).
func (r LWWRegister) Merge(other LWWRegister) LWWRegister {
	if r.Compare(other) >= 0 {
		out := r
		out.Value = cloneBytes(r.Value)
		return out
	}
	out := other
	out.Value = cloneBytes(other.Value)
	return out
}

// MarshalBinary encodes the register deterministically.
func (r LWWRegister) MarshalBinary() ([]byte, error) {
	buf := make([]byte, 8+4+8+4+len(r.Value))
	binary.LittleEndian.PutUint64(buf[0:8], r.TS)
	binary.LittleEndian.PutUint32(buf[8:12], r.Logical)
	binary.LittleEndian.PutUint64(buf[12:20], r.Node)
	binary.LittleEndian.PutUint32(buf[20:24], uint32(len(r.Value)))
	copy(buf[24:], r.Value)
	return buf, nil
}

// UnmarshalBinary decodes a register.
func (r *LWWRegister) UnmarshalBinary(b []byte) error {
	if len(b) < 24 {
		return core.Newf(core.KindCorrupt, "LWWRegister truncated")
	}
	r.TS = binary.LittleEndian.Uint64(b[0:8])
	r.Logical = binary.LittleEndian.Uint32(b[8:12])
	r.Node = binary.LittleEndian.Uint64(b[12:20])
	n := int(binary.LittleEndian.Uint32(b[20:24]))
	if n < 0 || 24+n > len(b) {
		return core.Newf(core.KindCorrupt, "LWWRegister value length invalid")
	}
	r.Value = append([]byte(nil), b[24:24+n]...)
	return nil
}

func (r LWWRegister) MarshalJSON() ([]byte, error) {
	type wire struct {
		TS      uint64 `json:"ts"`
		Logical uint32 `json:"logical"`
		Node    uint64 `json:"node"`
		Value   []byte `json:"value,omitempty"`
	}
	return json.Marshal(wire{TS: r.TS, Logical: r.Logical, Node: r.Node, Value: r.Value})
}

func (r *LWWRegister) UnmarshalJSON(b []byte) error {
	var w struct {
		TS      uint64 `json:"ts"`
		Logical uint32 `json:"logical"`
		Node    uint64 `json:"node"`
		Value   []byte `json:"value,omitempty"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	r.TS, r.Logical, r.Node, r.Value = w.TS, w.Logical, w.Node, w.Value
	return nil
}

// GCounter is a grow-only counter (merge = pointwise max; value = sum).
type GCounter struct {
	Counts map[uint64]uint64
}

// Increment adds one for node.
func (g *GCounter) Increment(node uint64) {
	if g.Counts == nil {
		g.Counts = make(map[uint64]uint64)
	}
	g.Counts[node]++
}

// IncrementBy adds delta for node.
func (g *GCounter) IncrementBy(node, delta uint64) {
	if g.Counts == nil {
		g.Counts = make(map[uint64]uint64)
	}
	g.Counts[node] += delta
}

// Value returns the sum of all per-node counters.
func (g GCounter) Value() uint64 {
	var total uint64
	for _, c := range g.Counts {
		total += c
	}
	return total
}

// Merge merges other into g (pointwise max).
func (g *GCounter) Merge(other GCounter) {
	if g.Counts == nil {
		g.Counts = make(map[uint64]uint64)
	}
	for node, c := range other.Counts {
		if c > g.Counts[node] {
			g.Counts[node] = c
		}
	}
}

// Clone returns a deep copy.
func (g GCounter) Clone() GCounter {
	out := GCounter{Counts: make(map[uint64]uint64, len(g.Counts))}
	for k, c := range g.Counts {
		out.Counts[k] = c
	}
	return out
}

// MarshalBinary encodes the counter deterministically.
func (g GCounter) MarshalBinary() ([]byte, error) {
	keys := sortedUint64MapKeys(g.Counts)
	buf := make([]byte, 4+len(keys)*16)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(keys)))
	off := 4
	for _, k := range keys {
		binary.LittleEndian.PutUint64(buf[off:off+8], k)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], g.Counts[k])
		off += 16
	}
	return buf, nil
}

// UnmarshalBinary decodes a GCounter.
func (g *GCounter) UnmarshalBinary(b []byte) error {
	if len(b) < 4 {
		return core.Newf(core.KindCorrupt, "GCounter truncated")
	}
	n := int(binary.LittleEndian.Uint32(b[0:4]))
	if n < 0 || 4+n*16 > len(b) {
		return core.Newf(core.KindCorrupt, "GCounter length invalid")
	}
	g.Counts = make(map[uint64]uint64, n)
	off := 4
	for i := 0; i < n; i++ {
		node := binary.LittleEndian.Uint64(b[off : off+8])
		c := binary.LittleEndian.Uint64(b[off+8 : off+16])
		g.Counts[node] = c
		off += 16
	}
	return nil
}

func (g GCounter) MarshalJSON() ([]byte, error) {
	if g.Counts == nil {
		return []byte("{}"), nil
	}
	return json.Marshal(g.Counts)
}

func (g *GCounter) UnmarshalJSON(b []byte) error {
	var m map[uint64]uint64
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	g.Counts = m
	return nil
}

// PNCounter is a positive-negative counter (per-node inc/dec counts).
type PNCounter struct {
	Pos map[uint64]uint64
	Neg map[uint64]uint64
}

// Increment records +1 by node.
func (c *PNCounter) Increment(node uint64) {
	if c.Pos == nil {
		c.Pos = make(map[uint64]uint64)
	}
	c.Pos[node]++
}

// Decrement records -1 by node.
func (c *PNCounter) Decrement(node uint64) {
	if c.Neg == nil {
		c.Neg = make(map[uint64]uint64)
	}
	c.Neg[node]++
}

// Value returns the signed total (pos - neg) as int64.
func (c PNCounter) Value() int64 {
	var pos, neg uint64
	for _, v := range c.Pos {
		pos += v
	}
	for _, v := range c.Neg {
		neg += v
	}
	return int64(pos - neg)
}

// Merge merges other into c (pointwise max on both halves).
func (c *PNCounter) Merge(other PNCounter) {
	if c.Pos == nil {
		c.Pos = make(map[uint64]uint64)
	}
	if c.Neg == nil {
		c.Neg = make(map[uint64]uint64)
	}
	for node, v := range other.Pos {
		if v > c.Pos[node] {
			c.Pos[node] = v
		}
	}
	for node, v := range other.Neg {
		if v > c.Neg[node] {
			c.Neg[node] = v
		}
	}
}

// Clone returns a deep copy.
func (c PNCounter) Clone() PNCounter {
	out := PNCounter{Pos: make(map[uint64]uint64, len(c.Pos)), Neg: make(map[uint64]uint64, len(c.Neg))}
	for k, v := range c.Pos {
		out.Pos[k] = v
	}
	for k, v := range c.Neg {
		out.Neg[k] = v
	}
	return out
}

// MarshalBinary encodes the counter deterministically.
func (c PNCounter) MarshalBinary() ([]byte, error) {
	pk := sortedUint64MapKeys(c.Pos)
	nk := sortedUint64MapKeys(c.Neg)
	buf := make([]byte, 8+len(pk)*16+len(nk)*16)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(pk)))
	off := 4
	for _, k := range pk {
		binary.LittleEndian.PutUint64(buf[off:off+8], k)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], c.Pos[k])
		off += 16
	}
	binary.LittleEndian.PutUint32(buf[off:off+4], uint32(len(nk)))
	off += 4
	for _, k := range nk {
		binary.LittleEndian.PutUint64(buf[off:off+8], k)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], c.Neg[k])
		off += 16
	}
	return buf, nil
}

// UnmarshalBinary decodes a PNCounter.
func (c *PNCounter) UnmarshalBinary(b []byte) error {
	if len(b) < 4 {
		return core.Newf(core.KindCorrupt, "PNCounter truncated")
	}
	pn := int(binary.LittleEndian.Uint32(b[0:4]))
	need := 4 + pn*16 + 4
	if pn < 0 || need > len(b) {
		return core.Newf(core.KindCorrupt, "PNCounter pos length invalid")
	}
	c.Pos = make(map[uint64]uint64, pn)
	off := 4
	for i := 0; i < pn; i++ {
		k := binary.LittleEndian.Uint64(b[off : off+8])
		c.Pos[k] = binary.LittleEndian.Uint64(b[off+8 : off+16])
		off += 16
	}
	nn := int(binary.LittleEndian.Uint32(b[off : off+4]))
	off += 4
	if nn < 0 || off+nn*16 > len(b) {
		return core.Newf(core.KindCorrupt, "PNCounter neg length invalid")
	}
	c.Neg = make(map[uint64]uint64, nn)
	for i := 0; i < nn; i++ {
		k := binary.LittleEndian.Uint64(b[off : off+8])
		c.Neg[k] = binary.LittleEndian.Uint64(b[off+8 : off+16])
		off += 16
	}
	return nil
}

type pnJSON struct {
	Pos map[uint64]uint64 `json:"pos"`
	Neg map[uint64]uint64 `json:"neg"`
}

func (c PNCounter) MarshalJSON() ([]byte, error) {
	return json.Marshal(pnJSON{Pos: orEmpty(c.Pos), Neg: orEmpty(c.Neg)})
}

func (c *PNCounter) UnmarshalJSON(b []byte) error {
	var w pnJSON
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	c.Pos, c.Neg = w.Pos, w.Neg
	return nil
}

func orEmpty(m map[uint64]uint64) map[uint64]uint64 {
	if m == nil {
		return map[uint64]uint64{}
	}
	return m
}

// ORSet is an observed-remove set; add/remove carry unique per-node tags.
type ORSet struct {
	AddTags map[string]map[uint64]struct{} // element -> node tag set
	RemTags map[string]map[uint64]struct{} // observed tags to remove
}

func (s *ORSet) ensure() {
	if s.AddTags == nil {
		s.AddTags = make(map[string]map[uint64]struct{})
	}
	if s.RemTags == nil {
		s.RemTags = make(map[string]map[uint64]struct{})
	}
}

func tagUsedForElement(s *ORSet, element string, tag uint64) bool {
	if m := s.AddTags[element]; m != nil {
		if _, ok := m[tag]; ok {
			return true
		}
	}
	if m := s.RemTags[element]; m != nil {
		if _, ok := m[tag]; ok {
			return true
		}
	}
	return false
}

func tagBelongsToNode(tag, node uint64) bool {
	if tag>>63 != 0 {
		return ((tag >> 32) & 0x7fffffff) == (node & 0x7fffffff)
	}
	return tag == node
}

func (s *ORSet) hasLiveNodeTag(element string, node uint64) bool {
	for tag := range s.AddTags[element] {
		if _, removed := s.RemTags[element][tag]; removed {
			continue
		}
		if tagBelongsToNode(tag, node) {
			return true
		}
	}
	return false
}

// Add adds element with a unique per-node tag. Repeated Add by the same node
// while the element is already present is idempotent; adding after remove
// allocates a fresh unique tag.
func (s *ORSet) Add(element string, node uint64) {
	s.ensure()
	if s.hasLiveNodeTag(element, node) {
		return
	}
	tag := node
	if tagUsedForElement(s, element, tag) {
		base := uint64(1)<<63 | (node&0x7fffffff)<<32
		var seq uint64 = 1
		for {
			tag = base | seq
			if !tagUsedForElement(s, element, tag) {
				break
			}
			seq++
		}
	}
	if s.AddTags[element] == nil {
		s.AddTags[element] = make(map[uint64]struct{})
	}
	s.AddTags[element][tag] = struct{}{}
}

// Remove removes element observing the given tags (nil means all currently
// observed tags for the element).
func (s *ORSet) Remove(element string, observed map[uint64]struct{}) {
	s.ensure()
	if observed == nil {
		observed = s.AddTags[element]
	}
	if len(observed) == 0 {
		return
	}
	if s.RemTags[element] == nil {
		s.RemTags[element] = make(map[uint64]struct{})
	}
	for tag := range observed {
		s.RemTags[element][tag] = struct{}{}
	}
}

// Contains reports whether element is in the set.
func (s *ORSet) Contains(element string) bool {
	for tag := range s.AddTags[element] {
		if _, removed := s.RemTags[element][tag]; !removed {
			return true
		}
	}
	return false
}

// Elements returns live elements sorted lexicographically.
func (s *ORSet) Elements() []string {
	var out []string
	for elem := range s.AddTags {
		if s.Contains(elem) {
			out = append(out, elem)
		}
	}
	sort.Strings(out)
	return out
}

// Tags returns a copy of the add-tag set for element (use as Remove observed).
func (s *ORSet) Tags(element string) map[uint64]struct{} {
	out := make(map[uint64]struct{}, len(s.AddTags[element]))
	for tag := range s.AddTags[element] {
		out[tag] = struct{}{}
	}
	return out
}

// Merge merges other into s (union of add and remove tag sets).
func (s *ORSet) Merge(other ORSet) {
	s.ensure()
	for elem, tags := range other.AddTags {
		if s.AddTags[elem] == nil {
			s.AddTags[elem] = make(map[uint64]struct{})
		}
		for tag := range tags {
			s.AddTags[elem][tag] = struct{}{}
		}
	}
	for elem, tags := range other.RemTags {
		if s.RemTags[elem] == nil {
			s.RemTags[elem] = make(map[uint64]struct{})
		}
		for tag := range tags {
			s.RemTags[elem][tag] = struct{}{}
		}
	}
}

// Clone returns a deep copy.
func (s ORSet) Clone() ORSet {
	out := ORSet{}
	out.Merge(s)
	return out
}

// MarshalBinary encodes the ORSet deterministically.
func (s ORSet) MarshalBinary() ([]byte, error) {
	var buf bytes.Buffer
	var tmp [8]byte
	writeSet := func(m map[string]map[uint64]struct{}) {
		keys := sortedStringKeys(m)
		binary.LittleEndian.PutUint32(tmp[:4], uint32(len(keys)))
		buf.Write(tmp[:4])
		for _, k := range keys {
			binary.LittleEndian.PutUint32(tmp[:4], uint32(len(k)))
			buf.Write(tmp[:4])
			buf.WriteString(k)
			tags := sortedTagList(m[k])
			binary.LittleEndian.PutUint32(tmp[:4], uint32(len(tags)))
			buf.Write(tmp[:4])
			for _, t := range tags {
				binary.LittleEndian.PutUint64(tmp[:8], t)
				buf.Write(tmp[:8])
			}
		}
	}
	writeSet(s.AddTags)
	writeSet(s.RemTags)
	return buf.Bytes(), nil
}

// UnmarshalBinary decodes an ORSet.
func (s *ORSet) UnmarshalBinary(b []byte) error {
	pos := 0
	readSet := func() (map[string]map[uint64]struct{}, error) {
		if pos+4 > len(b) {
			return nil, core.Newf(core.KindCorrupt, "ORSet truncated")
		}
		n := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		out := make(map[string]map[uint64]struct{}, n)
		for i := 0; i < n; i++ {
			if pos+4 > len(b) {
				return nil, core.Newf(core.KindCorrupt, "ORSet key length truncated")
			}
			kl := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
			pos += 4
			if kl < 0 || pos+kl > len(b) {
				return nil, core.Newf(core.KindCorrupt, "ORSet key truncated")
			}
			key := string(b[pos : pos+kl])
			pos += kl
			if pos+4 > len(b) {
				return nil, core.Newf(core.KindCorrupt, "ORSet tag count truncated")
			}
			tn := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
			pos += 4
			if tn < 0 || pos+tn*8 > len(b) {
				return nil, core.Newf(core.KindCorrupt, "ORSet tags truncated")
			}
			tags := make(map[uint64]struct{}, tn)
			for j := 0; j < tn; j++ {
				tags[binary.LittleEndian.Uint64(b[pos:pos+8])] = struct{}{}
				pos += 8
			}
			out[key] = tags
		}
		return out, nil
	}
	add, err := readSet()
	if err != nil {
		return err
	}
	rem, err := readSet()
	if err != nil {
		return err
	}
	s.AddTags, s.RemTags = add, rem
	return nil
}

type orSetJSON struct {
	AddTags map[string][]uint64 `json:"addTags"`
	RemTags map[string][]uint64 `json:"remTags"`
}

func (s ORSet) MarshalJSON() ([]byte, error) {
	convert := func(m map[string]map[uint64]struct{}) map[string][]uint64 {
		out := make(map[string][]uint64, len(m))
		for k, tags := range m {
			out[k] = sortedTagList(tags)
		}
		return out
	}
	return json.Marshal(orSetJSON{AddTags: convert(s.AddTags), RemTags: convert(s.RemTags)})
}

func (s *ORSet) UnmarshalJSON(b []byte) error {
	var w orSetJSON
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	convert := func(m map[string][]uint64) map[string]map[uint64]struct{} {
		out := make(map[string]map[uint64]struct{}, len(m))
		for k, tags := range m {
			tm := make(map[uint64]struct{}, len(tags))
			for _, t := range tags {
				tm[t] = struct{}{}
			}
			out[k] = tm
		}
		return out
	}
	s.AddTags = convert(w.AddTags)
	s.RemTags = convert(w.RemTags)
	return nil
}

// LWWMap is a map of per-key LWW registers.
type LWWMap struct {
	Entries map[string]LWWRegister
}

// Set inserts or replaces the register for key using an LWW merge with any
// existing register.
func (m *LWWMap) Set(key string, reg LWWRegister) {
	if m.Entries == nil {
		m.Entries = make(map[string]LWWRegister)
	}
	if existing, ok := m.Entries[key]; ok {
		m.Entries[key] = existing.Merge(reg)
	} else {
		m.Entries[key] = reg.Merge(reg)
	}
}

// Get returns the register for key.
func (m LWWMap) Get(key string) (LWWRegister, bool) {
	r, ok := m.Entries[key]
	if !ok {
		return LWWRegister{}, false
	}
	r.Value = cloneBytes(r.Value)
	return r, true
}

// Merge merges other into m per key.
func (m *LWWMap) Merge(other LWWMap) {
	if m.Entries == nil {
		m.Entries = make(map[string]LWWRegister)
	}
	for k, r := range other.Entries {
		if cur, ok := m.Entries[k]; ok {
			m.Entries[k] = cur.Merge(r)
		} else {
			m.Entries[k] = r.Merge(r)
		}
	}
}

// Clone returns a deep copy.
func (m LWWMap) Clone() LWWMap {
	out := LWWMap{Entries: make(map[string]LWWRegister, len(m.Entries))}
	for k, r := range m.Entries {
		out.Entries[k] = r.Merge(r)
	}
	return out
}

// MarshalBinary encodes the map deterministically.
func (m LWWMap) MarshalBinary() ([]byte, error) {
	var buf bytes.Buffer
	keys := sortedStringKeys(m.Entries)
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], uint32(len(keys)))
	buf.Write(tmp[:])
	for _, k := range keys {
		binary.LittleEndian.PutUint32(tmp[:], uint32(len(k)))
		buf.Write(tmp[:])
		buf.WriteString(k)
		rb, err := m.Entries[k].MarshalBinary()
		if err != nil {
			return nil, err
		}
		binary.LittleEndian.PutUint32(tmp[:], uint32(len(rb)))
		buf.Write(tmp[:])
		buf.Write(rb)
	}
	return buf.Bytes(), nil
}

// UnmarshalBinary decodes an LWWMap.
func (m *LWWMap) UnmarshalBinary(b []byte) error {
	if len(b) < 4 {
		return core.Newf(core.KindCorrupt, "LWWMap truncated")
	}
	n := int(binary.LittleEndian.Uint32(b[0:4]))
	pos := 4
	m.Entries = make(map[string]LWWRegister, n)
	for i := 0; i < n; i++ {
		if pos+4 > len(b) {
			return core.Newf(core.KindCorrupt, "LWWMap key length truncated")
		}
		kl := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if kl < 0 || pos+kl > len(b) {
			return core.Newf(core.KindCorrupt, "LWWMap key truncated")
		}
		key := string(b[pos : pos+kl])
		pos += kl
		if pos+4 > len(b) {
			return core.Newf(core.KindCorrupt, "LWWMap value length truncated")
		}
		vl := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if vl < 0 || pos+vl > len(b) {
			return core.Newf(core.KindCorrupt, "LWWMap value truncated")
		}
		var reg LWWRegister
		if err := reg.UnmarshalBinary(b[pos : pos+vl]); err != nil {
			return err
		}
		pos += vl
		m.Entries[key] = reg
	}
	if pos != len(b) {
		return core.Newf(core.KindCorrupt, "LWWMap trailing bytes")
	}
	return nil
}

func (m LWWMap) MarshalJSON() ([]byte, error) {
	if m.Entries == nil {
		return []byte("{}"), nil
	}
	return json.Marshal(m.Entries)
}

func (m *LWWMap) UnmarshalJSON(b []byte) error {
	var e map[string]LWWRegister
	if err := json.Unmarshal(b, &e); err != nil {
		return err
	}
	m.Entries = e
	return nil
}

// TextOp is one RGA text operation (insert after ParentID with a unique ID).
type TextOp struct {
	ID       string
	ParentID string
	Node     uint64
	Char     rune
	Deleted  bool
}

// RGAText is a replicated growable array for collaborative text.
type RGAText struct {
	Ops []TextOp
}

// Apply inserts an operation (idempotent by ID).
func (t *RGAText) Apply(op TextOp) {
	for i := range t.Ops {
		if t.Ops[i].ID == op.ID {
			t.Ops[i] = mergeTextOps(t.Ops[i], op)
			t.sortOps()
			return
		}
	}
	t.Ops = append(t.Ops, op)
	t.sortOps()
}

func (t *RGAText) sortOps() {
	sort.SliceStable(t.Ops, func(i, j int) bool { return t.Ops[i].ID < t.Ops[j].ID })
}

// InsertAfter appends a new character after parentID for node and returns the
// generated operation. IDs are deterministic per node and local sequence.
func (t *RGAText) InsertAfter(parentID string, char rune, node uint64) TextOp {
	seq := 0
	prefix := fmt.Sprintf("%016x:", node)
	for _, op := range t.Ops {
		if strings.HasPrefix(op.ID, prefix) {
			seq++
		}
	}
	id := fmt.Sprintf("%016x:%08x", node, seq+1)
	op := TextOp{ID: id, ParentID: parentID, Node: node, Char: char}
	t.Apply(op)
	return op
}

// Delete marks the character with id as a tombstone.
func (t *RGAText) Delete(id string) bool {
	for i := range t.Ops {
		if t.Ops[i].ID == id {
			t.Ops[i].Deleted = true
			return true
		}
	}
	return false
}

func mergeTextOps(a, b TextOp) TextOp {
	out := a
	out.Deleted = a.Deleted || b.Deleted
	if a.ParentID != b.ParentID {
		if b.ParentID < a.ParentID {
			out.ParentID = b.ParentID
		}
	}
	if a.Node != b.Node && b.Node < a.Node {
		out.Node = b.Node
	}
	if a.Char != b.Char && b.Char < a.Char {
		out.Char = b.Char
	}
	return out
}

// Merge merges other into t. Duplicate IDs are unified with tombstone-wins
// semantics; resulting ops are sorted deterministically by ID.
func (t *RGAText) Merge(other RGAText) {
	byID := make(map[string]TextOp, len(t.Ops)+len(other.Ops))
	for _, op := range t.Ops {
		byID[op.ID] = op
	}
	for _, op := range other.Ops {
		if cur, ok := byID[op.ID]; ok {
			byID[op.ID] = mergeTextOps(cur, op)
		} else {
			byID[op.ID] = op
		}
	}
	t.Ops = t.Ops[:0]
	for _, op := range byID {
		t.Ops = append(t.Ops, op)
	}
	t.sortOps()
}

// String renders the visible text in deterministic RGA order.
func (t RGAText) String() string {
	children := make(map[string][]TextOp)
	ids := make(map[string]bool, len(t.Ops))
	for _, op := range t.Ops {
		ids[op.ID] = true
	}
	for _, op := range t.Ops {
		parent := op.ParentID
		if parent != "" && !ids[parent] {
			parent = ""
		}
		children[parent] = append(children[parent], op)
	}
	for k := range children {
		ops := children[k]
		sort.Slice(ops, func(i, j int) bool { return ops[i].ID < ops[j].ID })
	}
	var b strings.Builder
	visited := make(map[string]bool, len(t.Ops))
	var walk func(parent string)
	walk = func(parent string) {
		for _, op := range children[parent] {
			if visited[op.ID] {
				continue
			}
			visited[op.ID] = true
			if !op.Deleted {
				b.WriteRune(op.Char)
			}
			walk(op.ID)
		}
	}
	walk("")
	return b.String()
}

// Clone returns a deep copy.
func (t RGAText) Clone() RGAText {
	return RGAText{Ops: append([]TextOp(nil), t.Ops...)}
}

// MarshalBinary encodes the RGA ops deterministically.
func (t RGAText) MarshalBinary() ([]byte, error) {
	ops := append([]TextOp(nil), t.Ops...)
	sort.Slice(ops, func(i, j int) bool { return ops[i].ID < ops[j].ID })
	var buf bytes.Buffer
	var tmp [8]byte
	binary.LittleEndian.PutUint32(tmp[:4], uint32(len(ops)))
	buf.Write(tmp[:4])
	writeStr := func(s string) {
		binary.LittleEndian.PutUint32(tmp[:4], uint32(len(s)))
		buf.Write(tmp[:4])
		buf.WriteString(s)
	}
	for _, op := range ops {
		writeStr(op.ID)
		writeStr(op.ParentID)
		binary.LittleEndian.PutUint64(tmp[:8], op.Node)
		buf.Write(tmp[:8])
		binary.LittleEndian.PutUint32(tmp[:4], uint32(op.Char))
		buf.Write(tmp[:4])
		if op.Deleted {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
	}
	return buf.Bytes(), nil
}

// UnmarshalBinary decodes an RGAText.
func (t *RGAText) UnmarshalBinary(b []byte) error {
	if len(b) < 4 {
		return core.Newf(core.KindCorrupt, "RGAText truncated")
	}
	n := int(binary.LittleEndian.Uint32(b[0:4]))
	pos := 4
	readStr := func() (string, error) {
		if pos+4 > len(b) {
			return "", core.Newf(core.KindCorrupt, "RGAText string length truncated")
		}
		l := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if l < 0 || pos+l > len(b) {
			return "", core.Newf(core.KindCorrupt, "RGAText string truncated")
		}
		s := string(b[pos : pos+l])
		pos += l
		return s, nil
	}
	ops := make([]TextOp, 0, n)
	for i := 0; i < n; i++ {
		id, err := readStr()
		if err != nil {
			return err
		}
		parent, err := readStr()
		if err != nil {
			return err
		}
		if pos+8+4+1 > len(b) {
			return core.Newf(core.KindCorrupt, "RGAText op truncated")
		}
		node := binary.LittleEndian.Uint64(b[pos : pos+8])
		pos += 8
		ch := rune(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		del := b[pos] != 0
		pos++
		ops = append(ops, TextOp{ID: id, ParentID: parent, Node: node, Char: ch, Deleted: del})
	}
	if pos != len(b) {
		return core.Newf(core.KindCorrupt, "RGAText trailing bytes")
	}
	t.Ops = ops
	return nil
}

func (t RGAText) MarshalJSON() ([]byte, error) {
	ops := append([]TextOp(nil), t.Ops...)
	sort.Slice(ops, func(i, j int) bool { return ops[i].ID < ops[j].ID })
	type opJSON struct {
		ID       string `json:"id"`
		ParentID string `json:"parentId"`
		Node     uint64 `json:"node"`
		Char     string `json:"char"`
		Deleted  bool   `json:"deleted,omitempty"`
	}
	out := make([]opJSON, len(ops))
	for i, op := range ops {
		out[i] = opJSON{ID: op.ID, ParentID: op.ParentID, Node: op.Node, Char: string(op.Char), Deleted: op.Deleted}
	}
	return json.Marshal(out)
}

func (t *RGAText) UnmarshalJSON(b []byte) error {
	var raw []struct {
		ID       string `json:"id"`
		ParentID string `json:"parentId"`
		Node     uint64 `json:"node"`
		Char     string `json:"char"`
		Deleted  bool   `json:"deleted,omitempty"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	t.Ops = make([]TextOp, len(raw))
	for i, r := range raw {
		ch := rune(0)
		if r.Char != "" {
			cr := []rune(r.Char)
			if len(cr) != 1 {
				return core.Newf(core.KindValidation, "RGAText char must be one rune")
			}
			ch = cr[0]
		}
		t.Ops[i] = TextOp{ID: r.ID, ParentID: r.ParentID, Node: r.Node, Char: ch, Deleted: r.Deleted}
	}
	return nil
}

// CRDTType names a field's CRDT merge strategy for MergeDoc.
type CRDTType string

const (
	CRDTLWWRegister CRDTType = "lww_register"
	CRDTGCounter    CRDTType = "g_counter"
	CRDTPNCounter   CRDTType = "pn_counter"
	CRDTORSet       CRDTType = "or_set"
	CRDTLWWMap      CRDTType = "lww_map"
	CRDTRGAText     CRDTType = "rga_text"
)

// CRDTSchema maps document field paths/names to CRDT types.
type CRDTSchema map[string]CRDTType

func validCRDTType(t CRDTType) bool {
	switch t {
	case CRDTLWWRegister, CRDTGCounter, CRDTPNCounter, CRDTORSet, CRDTLWWMap, CRDTRGAText:
		return true
	}
	return false
}

type binaryCRDT interface {
	MarshalBinary() ([]byte, error)
	UnmarshalBinary([]byte) error
	mergeBinary(binaryCRDT)
}

// mergeEncodedCRDT decodes two binary CRDT payloads, merges them and re-encodes.
func mergeEncodedCRDT(typ CRDTType, a, b []byte) ([]byte, error) {
	var ma, mb binaryCRDT
	switch typ {
	case CRDTLWWRegister:
		ma, mb = &LWWRegister{}, &LWWRegister{}
	case CRDTGCounter:
		ma, mb = &GCounter{}, &GCounter{}
	case CRDTPNCounter:
		ma, mb = &PNCounter{}, &PNCounter{}
	case CRDTORSet:
		ma, mb = &ORSet{}, &ORSet{}
	case CRDTLWWMap:
		ma, mb = &LWWMap{}, &LWWMap{}
	case CRDTRGAText:
		ma, mb = &RGAText{}, &RGAText{}
	default:
		return nil, core.Newf(core.KindValidation, "unknown CRDT type %q", typ)
	}
	if err := ma.UnmarshalBinary(a); err != nil {
		return nil, err
	}
	if err := mb.UnmarshalBinary(b); err != nil {
		return nil, err
	}
	ma.mergeBinary(mb)
	return ma.MarshalBinary()
}

// MergeLWWRegisters merges two registers; etc. implement binaryCRDT adapters.
func (r *LWWRegister) mergeBinary(other binaryCRDT) {
	if o, ok := other.(*LWWRegister); ok {
		*r = r.Merge(*o)
	}
}
func (g *GCounter) mergeBinary(other binaryCRDT) {
	if o, ok := other.(*GCounter); ok {
		g.Merge(*o)
	}
}
func (c *PNCounter) mergeBinary(other binaryCRDT) {
	if o, ok := other.(*PNCounter); ok {
		c.Merge(*o)
	}
}
func (s *ORSet) mergeBinary(other binaryCRDT) {
	if o, ok := other.(*ORSet); ok {
		s.Merge(*o)
	}
}
func (m *LWWMap) mergeBinary(other binaryCRDT) {
	if o, ok := other.(*LWWMap); ok {
		m.Merge(*o)
	}
}
func (t *RGAText) mergeBinary(other binaryCRDT) {
	if o, ok := other.(*RGAText); ok {
		t.Merge(*o)
	}
}

func valueTieKey(v core.Value, b *strings.Builder) {
	b.WriteByte(byte(v.Kind))
	switch v.Kind {
	case core.KindBool:
		if v.Bool {
			b.WriteByte(1)
		} else {
			b.WriteByte(0)
		}
	case core.KindInt32:
		fmt.Fprintf(b, "%d", v.Int32)
	case core.KindInt64:
		fmt.Fprintf(b, "%d", v.Int64)
	case core.KindDouble:
		fmt.Fprintf(b, "%016x", math.Float64bits(v.Double))
	case core.KindDecimal128:
		b.Write(v.Decimal[:])
	case core.KindString:
		fmt.Fprintf(b, "%d:%s", len(v.Str), v.Str)
	case core.KindBinary:
		fmt.Fprintf(b, "%02x%d:", v.Subtype, len(v.Bytes))
		b.Write(v.Bytes)
	case core.KindObjectIDValue:
		b.Write(v.OID[:])
	case core.KindDateTime:
		fmt.Fprintf(b, "%d", v.TimeMs)
	case core.KindTimestamp:
		fmt.Fprintf(b, "%d", v.Timestamp)
	case core.KindRegex:
		fmt.Fprintf(b, "%d:%s%d:%s", len(v.Regex), v.Regex, len(v.RegexOptions), v.RegexOptions)
	case core.KindArray:
		fmt.Fprintf(b, "%d[", len(v.Array))
		for _, e := range v.Array {
			valueTieKey(e, b)
		}
		b.WriteByte(']')
	case core.KindDocument:
		fmt.Fprintf(b, "%d{", len(v.Doc))
		for _, f := range v.Doc {
			fmt.Fprintf(b, "%d:%s", len(f.Key), f.Key)
			valueTieKey(f.Value, b)
		}
		b.WriteByte('}')
	}
}

// compareValueDeterministic gives a total order consistent with CompareBSON,
// breaking ties between different representations of equal values (1 int32 vs
// int64, -0 vs 0, equal NaNs) by canonical value kind/bytes.
func compareValueDeterministic(a, b core.Value) int {
	if c := core.CompareBSON(a, b); c != 0 {
		return c
	}
	var sa, sb strings.Builder
	valueTieKey(a, &sa)
	valueTieKey(b, &sb)
	return strings.Compare(sa.String(), sb.String())
}

// MergeDoc merges two documents field-by-field. Fields listed in schema hold
// binary-encoded CRDT states (core.KindBinary) and are merged with their CRDT
// type; fields absent from schema use deterministic max-by-BSON-value (a
// commutative/idempotent LWW fallback). Output fields are sorted by key.
func MergeDoc(schema CRDTSchema, a, b core.Document) (core.Document, error) {
	for field, typ := range schema {
		if !validCRDTType(typ) {
			return nil, core.Newf(core.KindValidation, "unknown CRDT type %q for field %q", typ, field)
		}
	}
	fieldMapA := make(map[string]core.Value, len(a))
	fieldMapB := make(map[string]core.Value, len(b))
	keysSet := make(map[string]struct{}, len(a)+len(b))
	for _, f := range a {
		fieldMapA[f.Key] = f.Value
		keysSet[f.Key] = struct{}{}
	}
	for _, f := range b {
		fieldMapB[f.Key] = f.Value
		keysSet[f.Key] = struct{}{}
	}
	keys := make([]string, 0, len(keysSet))
	for k := range keysSet {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make(core.Document, 0, len(keys))
	for _, key := range keys {
		va, oka := fieldMapA[key]
		vb, okb := fieldMapB[key]
		typ, inSchema := schema[key]
		var merged core.Value
		switch {
		case oka && !okb:
			merged = va.Clone()
		case !oka && okb:
			merged = vb.Clone()
		case inSchema:
			if va.Kind != core.KindBinary || vb.Kind != core.KindBinary || va.Subtype != vb.Subtype {
				return nil, core.Newf(core.KindValidation, "field %q CRDT values must be binary-encoded", key)
			}
			raw, err := mergeEncodedCRDT(typ, va.Bytes, vb.Bytes)
			if err != nil {
				return nil, err
			}
			merged = core.Value{Kind: core.KindBinary, Subtype: va.Subtype, Bytes: raw}
		default:
			if compareValueDeterministic(va, vb) >= 0 {
				merged = va.Clone()
			} else {
				merged = vb.Clone()
			}
		}
		out = append(out, core.Field{Key: key, Value: merged})
	}
	return out, nil
}

// EncodeCRDTField encodes a CRDT value into a binary core.Value for MergeDoc.
func EncodeCRDTField(v any) (core.Value, error) {
	m, ok := v.(interface{ MarshalBinary() ([]byte, error) })
	if !ok {
		return core.Value{}, core.Newf(core.KindValidation, "value is not a CRDT")
	}
	raw, err := m.MarshalBinary()
	if err != nil {
		return core.Value{}, err
	}
	return core.Value{Kind: core.KindBinary, Subtype: 0, Bytes: raw}, nil
}
