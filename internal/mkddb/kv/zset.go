package kv

import (
	"encoding/binary"
	"errors"
	"math"
	"sort"
)

type ZItem struct {
	Member string
	Score  float64
}

func encodeZSet(e *Entry) []byte {
	members := make([]string, 0, e.ZSet.Len())
	if e.ZSet != nil {
		for _, it := range e.ZSet.Items() {
			members = append(members, it.Member)
		}
	}
	sort.Strings(members)
	buf := []byte{compactCollMarker}
	buf = appendCompactUvarint(buf, uint64(len(members)))
	for _, m := range members {
		buf = appendCompactStr(buf, []byte(m))
		sc, _ := e.ZSet.Get(m)
		var scb [8]byte
		binary.LittleEndian.PutUint64(scb[:], math.Float64bits(sc))
		buf = append(buf, scb[:]...)
	}
	return buf
}

func decodeZSetMap(val []byte) (map[string]float64, int, error) {
	if isCompactCollection(val) {
		n, off, ok := readCompactUvarint(val, 1)
		if !ok || n > 1<<24 {
			return nil, 0, errors.New("corrupt compact zset count")
		}
		out := make(map[string]float64, n)
		for i := uint64(0); i < n; i++ {
			m, nm, okm := readCompactStr(val, off)
			if !okm || nm+8 > len(val) {
				return nil, 0, errors.New("corrupt compact zset member")
			}
			off = nm
			sc := math.Float64frombits(binary.LittleEndian.Uint64(val[off : off+8]))
			off += 8
			out[string(m)] = sc
		}
		return out, len(val), nil
	}
	if len(val) < 4 {
		return nil, 0, errors.New("corrupt zset value")
	}
	n := int(binary.LittleEndian.Uint32(val[0:4]))
	off := 4
	out := make(map[string]float64, n)
	for i := 0; i < n; i++ {
		if off+4 > len(val) {
			return nil, 0, errors.New("corrupt zset member length")
		}
		l := int(binary.LittleEndian.Uint32(val[off : off+4]))
		off += 4
		if l < 0 || off+l+8 > len(val) {
			return nil, 0, errors.New("corrupt zset member")
		}
		m := string(val[off : off+l])
		off += l
		sc := math.Float64frombits(binary.LittleEndian.Uint64(val[off : off+8]))
		off += 8
		out[m] = sc
	}
	return out, 4 + zsetEncodedSize(out), nil
}

func decodeZSet(val []byte) (map[string]float64, int, error) {
	return decodeZSetMap(val)
}

func decodeZSetSkiplist(val []byte) (*ZSet, int, error) {
	m, size, err := decodeZSetMap(val)
	if err != nil {
		return nil, 0, err
	}
	z := newZSet()
	for member, sc := range m {
		z.Put(member, sc)
	}
	return z, size, nil
}

func zsetEncodedSize(m map[string]float64) int {
	n := 4
	for k := range m {
		n += 4 + len(k) + 8
	}
	return n
}

func (s *Store) zsetEntryLocked(sh *kvShard, key []byte, create bool) (*Entry, error) {
	if err := s.checkKey(key); err != nil {
		return nil, err
	}
	k := string(key)
	e := s.liveLocked(sh, k)
	if e == nil {
		if !create {
			return nil, nil
		}
		e = &Entry{Type: TypeZSet, ZSet: newZSet(), collSize: 4}
		sh.entries.Set(k, e)
		return e, nil
	}
	if e.Type != TypeZSet {
		return nil, ErrWrongType
	}
	return e, nil
}

type ZAddOptions struct {
	NX bool
	XX bool
	GT bool
	LT bool
}

// ZAdd adds/updates members and returns added/changed counts.
func (s *Store) ZAdd(key []byte, members []string, scores []float64, opts ZAddOptions) (int64, int64, error) {
	if len(members) == 0 || len(members) != len(scores) {
		return 0, 0, nil
	}
	for _, sc := range scores {
		if math.IsNaN(sc) {
			return 0, 0, errors.New("value is not a valid float")
		}
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	_, before := sh.entries.Get(string(key))
	e, err := s.zsetEntryLocked(sh, key, true)
	if err != nil {
		return 0, 0, err
	}
	created := false
	if !before || e.ZSet == nil {
		created = true
	}
	startSize := e.collSize
	var added, changed int64
	type undo struct {
		member  string
		existed bool
		old     float64
	}
	undoList := make([]undo, 0, len(members))
	seen := map[string]bool{}
	for i, m := range members {
		if seen[m] {
			continue
		}
		seen[m] = true
		sc := scores[i]
		old, exists := e.ZSet.Get(m)
		if opts.NX && exists {
			continue
		}
		if opts.XX && !exists {
			continue
		}
		if exists && opts.GT && !(sc > old) {
			continue
		}
		if exists && opts.LT && !(sc < old) {
			continue
		}
		if exists {
			if sc == old {
				continue
			}
			e.ZSet.Put(m, sc)
			undoList = append(undoList, undo{member: m, existed: true, old: old})
			changed++
			continue
		}
		delta := 4 + len(m) + 8
		if e.collSize+delta > MaxCollectionBytes {
			for _, u := range undoList {
				if u.existed {
					e.ZSet.Put(u.member, u.old)
				} else {
					e.ZSet.Delete(u.member)
				}
			}
			e.collSize = startSize
			if created && e.ZSet.Len() == 0 {
				sh.entries.Delete(string(key))
			}
			return 0, 0, ErrValueTooLarge
		}
		e.ZSet.Put(m, sc)
		e.collSize += delta
		undoList = append(undoList, undo{member: m, existed: false})
		added++
		changed++
	}
	return added, changed, nil
}

func (s *Store) ZRem(key []byte, members [][]byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.zsetEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, err
	}
	var n int64
	for _, m := range members {
		mk := string(m)
		if e.ZSet.Delete(mk) {
			e.collSize -= 4 + len(mk) + 8
			n++
		}
	}
	if e.ZSet.Len() == 0 {
		sh.entries.Delete(string(key))
	}
	return n, nil
}

func (s *Store) ZScore(key, member []byte) (float64, bool, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.zsetEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, false, err
	}
	sc, ok := e.ZSet.Get(string(member))
	return sc, ok, nil
}

func (s *Store) ZCard(key []byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.zsetEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, err
	}
	return int64(e.ZSet.Len()), nil
}

func (s *Store) ZIncrBy(key, member []byte, delta float64) (float64, error) {
	if math.IsNaN(delta) {
		return 0, errors.New("value is not a valid float")
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	created := false
	_, before := sh.entries.Get(string(key))
	e, err := s.zsetEntryLocked(sh, key, true)
	if err != nil {
		return 0, err
	}
	if !before {
		created = true
	}
	mk := string(member)
	old, exists := e.ZSet.Get(mk)
	nv := old + delta
	if math.IsNaN(nv) {
		if created {
			sh.entries.Delete(string(key))
		}
		return 0, errors.New("resulting score is not a number")
	}
	if exists {
		e.ZSet.Put(mk, nv)
		return nv, nil
	}
	deltaSize := 4 + len(mk) + 8
	if e.collSize+deltaSize > MaxCollectionBytes {
		if created {
			sh.entries.Delete(string(key))
		}
		return 0, ErrValueTooLarge
	}
	e.ZSet.Put(mk, nv)
	e.collSize += deltaSize
	return nv, nil
}

func (s *Store) zsetSortedLocked(e *Entry, rev bool) []ZItem {
	items := e.ZSet.Items()
	if rev {
		for i, j := 0, len(items)-1; i < j; i, j = i+1, j-1 {
			items[i], items[j] = items[j], items[i]
		}
	}
	return items
}

func (s *Store) ZRange(key []byte, start, stop int64, rev bool) ([]ZItem, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.zsetEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return nil, err
	}
	return e.ZSet.RangeByRank(start, stop, rev), nil
}

func (s *Store) ZRank(key, member []byte, rev bool) (int64, bool, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.zsetEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, false, err
	}
	rank, found := e.ZSet.Rank(string(member), rev)
	return rank, found, nil
}

func (s *Store) ZCount(key []byte, min, max float64) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.zsetEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, err
	}
	return e.ZSet.Count(min, max), nil
}
