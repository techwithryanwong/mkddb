package kv

import "errors"

func cloneStream(s *Stream) *Stream {
	if s == nil {
		return nil
	}
	out := &Stream{LastID: s.LastID, Entries: make([]StreamEntry, len(s.Entries))}
	for i, e := range s.Entries {
		fields := make([][2][]byte, len(e.Fields))
		for j, f := range e.Fields {
			fields[j] = [2][]byte{cloneBytes(f[0]), cloneBytes(f[1])}
		}
		out.Entries[i] = StreamEntry{ID: e.ID, Fields: fields}
	}
	if len(s.Groups) > 0 {
		out.Groups = make(map[string]*ConsumerGroup, len(s.Groups))
		for name, g := range s.Groups {
			ng := &ConsumerGroup{Name: g.Name, LastDeliveredID: g.LastDeliveredID,
				Pending: map[string]*StreamPendingEntry{}, Consumers: map[string]*StreamConsumer{}}
			for k, p := range g.Pending {
				cp := *p
				ng.Pending[k] = &cp
			}
			for k, c := range g.Consumers {
				cp := *c
				ng.Consumers[k] = &cp
			}
			out.Groups[name] = ng
		}
	}
	return out
}

func cloneEntry(e *Entry) *Entry {
	if e == nil {
		return nil
	}
	ne := &Entry{Type: e.Type, ExpireAt: e.ExpireAt, collSize: e.collSize, lastUse: e.lastUse, freq: e.freq}
	if e.Str != nil {
		ne.Str = cloneBytes(e.Str)
	}
	if e.Hash != nil {
		ne.Hash = e.Hash.Clone()
	}
	if e.List.len() > 0 {
		for i := 0; i < e.List.len(); i++ {
			ne.List.pushBack(cloneBytes(e.List.at(i)))
		}
	}
	if e.Set != nil {
		ne.Set = e.Set.Clone()
	}
	if e.ZSet != nil {
		ne.ZSet = e.ZSet.Clone()
	}
	if e.Stream != nil {
		ne.Stream = cloneStream(e.Stream)
	}
	return ne
}

func (s *Store) RenameNX(oldKey, newKey []byte) (bool, error) {
	if err := s.checkKey(oldKey); err != nil {
		return false, err
	}
	if err := s.checkKey(newKey); err != nil {
		return false, err
	}
	unlock := s.lockTwoKeys(oldKey, newKey)
	defer unlock()
	ok, nk := string(oldKey), string(newKey)
	shOld := s.shardForBytesUnlocked(oldKey)
	shNew := s.shardForBytesUnlocked(newKey)
	e := s.liveLocked(shOld, ok)
	if e == nil {
		return false, errors.New("no such key")
	}
	if ok == nk {
		return false, nil
	}
	if s.liveLocked(shNew, nk) != nil {
		return false, nil
	}
	shOld.entries.Delete(ok)
	shNew.entries.Set(nk, e)
	return true, nil
}

func (s *Store) CopyKey(src, dst []byte, replace bool) (bool, error) {
	if err := s.checkKey(src); err != nil {
		return false, err
	}
	if err := s.checkKey(dst); err != nil {
		return false, err
	}
	unlock := s.lockTwoKeys(src, dst)
	defer unlock()
	sk, dk := string(src), string(dst)
	if sk == dk {
		return false, errors.New("source and destination objects are the same")
	}
	shSrc := s.shardForBytesUnlocked(src)
	shDst := s.shardForBytesUnlocked(dst)
	e := s.liveLocked(shSrc, sk)
	if e == nil {
		return false, nil
	}
	if s.liveLocked(shDst, dk) != nil && !replace {
		return false, nil
	}
	shDst.entries.Set(dk, cloneEntry(e))
	return true, nil
}

func (s *Store) ExistsKey(key []byte) (bool, error) {
	if err := s.checkKey(key); err != nil {
		return false, err
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return s.liveLocked(sh, string(key)) != nil, nil
}
