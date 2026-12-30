package kv

import "errors"

var ErrNoSuchKey = errors.New("no such key")

func (s *Store) ListIndex(key []byte, idx int64) ([]byte, bool, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.listEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return nil, false, err
	}
	n := int64(e.List.len())
	if idx < 0 {
		idx = n + idx
	}
	if idx < 0 || idx >= n {
		return nil, false, nil
	}
	return cloneBytes(e.List.at(int(idx))), true, nil
}

func (s *Store) ListSet(key []byte, idx int64, val []byte) error {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.listEntryLocked(sh, key, false)
	if err != nil {
		return err
	}
	if e == nil {
		return ErrNoSuchKey
	}
	n := int64(e.List.len())
	if idx < 0 {
		idx = n + idx
	}
	if idx < 0 || idx >= n {
		return errors.New("index out of range")
	}
	old := e.List.at(int(idx))
	if e.collSize-len(old)+len(val) > MaxCollectionBytes {
		return ErrValueTooLarge
	}
	e.collSize += len(val) - len(old)
	e.List.setAt(int(idx), cloneBytes(val))
	return nil
}

func (s *Store) ListRem(key []byte, count int64, val []byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.listEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, err
	}
	items := make([][]byte, e.List.len())
	for i := 0; i < len(items); i++ {
		items[i] = e.List.at(i)
	}
	var removed int64
	out := make([][]byte, 0, len(items))
	if count >= 0 {
		for _, it := range items {
			if equalBytes(it, val) && (count == 0 || removed < count) {
				removed++
				e.collSize -= 4 + len(it)
				continue
			}
			out = append(out, it)
		}
	} else {
		limit := -count
		keep := make([]bool, len(items))
		for i := len(items) - 1; i >= 0; i-- {
			if equalBytes(items[i], val) && removed < limit {
				removed++
				e.collSize -= 4 + len(items[i])
				continue
			}
			keep[i] = true
		}
		out = out[:0]
		for i, it := range items {
			if keep[i] {
				out = append(out, it)
			}
		}
	}
	if removed == 0 {
		return 0, nil
	}
	if len(out) == 0 {
		sh.entries.Delete(string(key))
		return removed, nil
	}
	e.List = listDeque{}
	for _, it := range out {
		e.List.pushBack(it)
	}
	return removed, nil
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (s *Store) ListTrim(key []byte, start, stop int64) error {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.listEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return err
	}
	n := int64(e.List.len())
	if start < 0 {
		start = n + start
	}
	if stop < 0 {
		stop = n + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n || stop < 0 {
		sh.entries.Delete(string(key))
		return nil
	}
	out := make([][]byte, 0, stop-start+1)
	for i := start; i <= stop; i++ {
		out = append(out, e.List.at(int(i)))
	}
	e.List = listDeque{}
	for _, it := range out {
		e.List.pushBack(it)
	}
	return nil
}

func (s *Store) ListInsert(key []byte, before bool, pivot, val []byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.listEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, err
	}
	items := make([][]byte, e.List.len())
	pos := -1
	for i := 0; i < len(items); i++ {
		items[i] = e.List.at(i)
		if pos < 0 && equalBytes(items[i], pivot) {
			pos = i
		}
	}
	if pos < 0 {
		return -1, nil
	}
	if e.collSize+4+len(val) > MaxCollectionBytes {
		return 0, ErrValueTooLarge
	}
	at := pos
	if !before {
		at = pos + 1
	}
	out := make([][]byte, 0, len(items)+1)
	out = append(out, items[:at]...)
	out = append(out, cloneBytes(val))
	out = append(out, items[at:]...)
	e.collSize += 4 + len(val)
	e.List = listDeque{}
	for _, it := range out {
		e.List.pushBack(it)
	}
	return int64(e.List.len()), nil
}

// ListMove pops from src and pushes to dst atomically. Empty source keys are
// deleted; destination is created as a list when absent.
func (s *Store) ListMove(src, dst []byte, fromLeft, toLeft bool) ([]byte, bool, error) {
	unlock := s.lockTwoKeys(src, dst)
	defer unlock()
	if err := s.checkKey(src); err != nil {
		return nil, false, err
	}
	if err := s.checkKey(dst); err != nil {
		return nil, false, err
	}
	shSrc := s.shardForBytesUnlocked(src)
	shDst := s.shardForBytesUnlocked(dst)
	se, err := s.listEntryLocked(shSrc, src, false)
	if err != nil || se == nil {
		return nil, false, err
	}
	same := string(src) == string(dst)
	var val []byte
	var ok bool
	if fromLeft {
		val, ok = se.List.popFront()
	} else {
		val, ok = se.List.popBack()
	}
	if !ok {
		return nil, false, nil
	}
	se.collSize -= 4 + len(val)
	if same {
		if toLeft {
			se.List.pushFront(val)
		} else {
			se.List.pushBack(val)
		}
		return val, true, nil
	}
	if se.List.len() == 0 {
		shSrc.entries.Delete(string(src))
	}
	de, err := s.listEntryLocked(shDst, dst, true)
	if err != nil {
		if fromLeft {
			se.List.pushFront(val)
		} else {
			se.List.pushBack(val)
		}
		se.collSize += 4 + len(val)
		return nil, false, err
	}
	if de.collSize+4+len(val) > MaxCollectionBytes {
		if de.List.len() == 0 {
			shDst.entries.Delete(string(dst))
		}
		if fromLeft {
			se.List.pushFront(val)
		} else {
			se.List.pushBack(val)
		}
		se.collSize += 4 + len(val)
		return nil, false, ErrValueTooLarge
	}
	if toLeft {
		de.List.pushFront(val)
	} else {
		de.List.pushBack(val)
	}
	de.collSize += 4 + len(val)
	return val, true, nil
}
