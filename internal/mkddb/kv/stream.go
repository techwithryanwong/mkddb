package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
)

// StreamID is a Redis stream entry ID (milliseconds-sequence).
type StreamID struct {
	Ms  uint64
	Seq uint64
}

func (id StreamID) String() string { return fmt.Sprintf("%d-%d", id.Ms, id.Seq) }

func (id StreamID) less(other StreamID) bool {
	return id.Ms < other.Ms || (id.Ms == other.Ms && id.Seq < other.Seq)
}

func (id StreamID) lessEq(other StreamID) bool { return id.less(other) || id == other }

// StreamEntry is one stream record with ordered field/value pairs.
type StreamEntry struct {
	ID     StreamID
	Fields [][2][]byte
}

// StreamPendingEntry is one entry in a consumer group PEL.
type StreamPendingEntry struct {
	ID            StreamID
	Consumer      string
	DeliveryTime  int64
	DeliveryCount int64
}

// StreamConsumer tracks delivery state for one consumer in a group.
type StreamConsumer struct {
	Name         string
	SeenTime     int64
	ActiveTime   int64
	PendingCount int64
}

// ConsumerGroup is a Redis stream consumer group.
type ConsumerGroup struct {
	Name            string
	LastDeliveredID StreamID
	Pending         map[string]*StreamPendingEntry
	Consumers       map[string]*StreamConsumer
}

// Stream is the value stored for a TypeStream key.
type Stream struct {
	Entries []StreamEntry
	LastID  StreamID
	Groups  map[string]*ConsumerGroup
}

func parseStreamIDStrict(spec string) (StreamID, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return StreamID{}, errors.New("ERR Invalid stream ID specified as stream command argument")
	}
	msPart, seqPart := spec, "0"
	if i := strings.IndexByte(spec, '-'); i >= 0 {
		msPart, seqPart = spec[:i], spec[i+1:]
	}
	ms, err1 := strconv.ParseUint(msPart, 10, 64)
	seq, err2 := strconv.ParseUint(seqPart, 10, 64)
	if err1 != nil || err2 != nil {
		return StreamID{}, errors.New("ERR Invalid stream ID specified as stream command argument")
	}
	return StreamID{Ms: ms, Seq: seq}, nil
}

func parseStreamRangeBound(spec string, isStart bool) (StreamID, error) {
	switch spec {
	case "-":
		return StreamID{0, 0}, nil
	case "+":
		return StreamID{math.MaxUint64, math.MaxUint64}, nil
	}
	msPart, seqPart := spec, ""
	if i := strings.IndexByte(spec, '-'); i >= 0 {
		msPart, seqPart = spec[:i], spec[i+1:]
	}
	ms, err := strconv.ParseUint(strings.TrimSpace(msPart), 10, 64)
	if err != nil {
		return StreamID{}, errors.New("ERR Invalid stream ID specified as stream command argument")
	}
	if seqPart == "" {
		if isStart {
			return StreamID{Ms: ms, Seq: 0}, nil
		}
		return StreamID{Ms: ms, Seq: math.MaxUint64}, nil
	}
	seq, err := strconv.ParseUint(seqPart, 10, 64)
	if err != nil {
		return StreamID{}, errors.New("ERR Invalid stream ID specified as stream command argument")
	}
	return StreamID{Ms: ms, Seq: seq}, nil
}

func (s *Store) streamEntryLocked(sh *kvShard, key []byte, create bool) (*Entry, error) {
	if err := s.checkKey(key); err != nil {
		return nil, err
	}
	k := string(key)
	e := s.liveLocked(sh, k)
	if e == nil {
		if !create {
			return nil, nil
		}
		st := &Stream{}
		e = &Entry{Type: TypeStream, Stream: st, collSize: 8}
		s.touchNewEntry(e)
		sh.entries.Set(k, e)
		return e, nil
	}
	if e.Type != TypeStream {
		return nil, ErrWrongType
	}
	if e.Stream == nil {
		e.Stream = &Stream{}
	}
	return e, nil
}

func streamEntriesSize(entries []StreamEntry) int {
	n := 16
	for _, en := range entries {
		n += 18
		for _, f := range en.Fields {
			n += 8 + len(f[0]) + len(f[1])
		}
	}
	return n
}

// XAdd appends an entry to key's stream. idSpec may be "*", "ms-*", "ms-seq",
// or "ms"; fields must have at least one pair. Returns the assigned ID string.
func (s *Store) XAdd(key []byte, idSpec string, fields [][2][]byte) (string, error) {
	if len(fields) == 0 || len(fields)%1 != 0 {
		return "", errors.New("ERR wrong number of arguments for 'xadd' command")
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, true)
	if err != nil {
		return "", err
	}
	if e.Stream == nil {
		e.Stream = &Stream{}
	}
	last := e.Stream.LastID
	var id StreamID
	switch {
	case idSpec == "*":
		now := uint64(s.nowMs())
		if now > last.Ms {
			id = StreamID{Ms: now, Seq: 0}
		} else {
			id = StreamID{Ms: last.Ms, Seq: last.Seq + 1}
		}
	case strings.HasSuffix(idSpec, "-*"):
		msPart := strings.TrimSuffix(idSpec, "-*")
		ms, perr := strconv.ParseUint(msPart, 10, 64)
		if perr != nil {
			return "", errors.New("ERR Invalid stream ID specified as stream command argument")
		}
		if ms < last.Ms {
			return "", errors.New("ERR The ID specified in XADD is equal or smaller than the target stream top item")
		}
		seq := uint64(0)
		if ms == last.Ms {
			seq = last.Seq + 1
		}
		id = StreamID{Ms: ms, Seq: seq}
	default:
		parsed, perr := parseStreamIDStrict(idSpec)
		if perr != nil {
			return "", perr
		}
		id = parsed
	}
	if id.Ms == 0 && id.Seq == 0 {
		return "", errors.New("ERR The ID specified in XADD must be greater than 0-0")
	}
	if !last.less(id) {
		return "", errors.New("ERR The ID specified in XADD is equal or smaller than the target stream top item")
	}
	cloned := make([][2][]byte, len(fields))
	for i, f := range fields {
		cloned[i] = [2][]byte{cloneBytes(f[0]), cloneBytes(f[1])}
	}
	cost := 18
	for _, f := range cloned {
		cost += 8 + len(f[0]) + len(f[1])
	}
	if e.collSize+cost > MaxCollectionBytes {
		return "", fmt.Errorf("%w: stream exceeds collection size limit", ErrValueTooLarge)
	}
	e.Stream.Entries = append(e.Stream.Entries, StreamEntry{ID: id, Fields: cloned})
	e.Stream.LastID = id
	e.collSize += cost
	return id.String(), nil
}

// XLen returns the number of entries in the stream (0 for missing key).
func (s *Store) XLen(key []byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return 0, err
	}
	if e == nil {
		return 0, nil
	}
	return int64(len(e.Stream.Entries)), nil
}

// XRange returns entries within [start, end] in ascending order (or descending
// when rev is true), limited to count entries when count >= 0.
func (s *Store) XRange(key []byte, start, end string, count int64, rev bool) ([]StreamEntry, error) {
	var lo, hi StreamID
	var err error
	if rev {
		hi, err = parseStreamRangeBound(start, false)
		if err != nil {
			return nil, err
		}
		lo, err = parseStreamRangeBound(end, true)
		if err != nil {
			return nil, err
		}
	} else {
		lo, err = parseStreamRangeBound(start, true)
		if err != nil {
			return nil, err
		}
		hi, err = parseStreamRangeBound(end, false)
		if err != nil {
			return nil, err
		}
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return nil, err
	}
	if e == nil || e.Stream == nil {
		return nil, nil
	}
	entries := e.Stream.Entries
	cloneEntry := func(en StreamEntry) StreamEntry {
		out := StreamEntry{ID: en.ID, Fields: make([][2][]byte, len(en.Fields))}
		for i, f := range en.Fields {
			out.Fields[i] = [2][]byte{cloneBytes(f[0]), cloneBytes(f[1])}
		}
		return out
	}
	var out []StreamEntry
	if rev {
		for i := len(entries) - 1; i >= 0; i-- {
			en := entries[i]
			if en.ID.less(lo) || hi.less(en.ID) {
				continue
			}
			out = append(out, cloneEntry(en))
			if count >= 0 && int64(len(out)) >= count {
				break
			}
		}
	} else {
		for _, en := range entries {
			if en.ID.less(lo) || hi.less(en.ID) {
				continue
			}
			out = append(out, cloneEntry(en))
			if count >= 0 && int64(len(out)) >= count {
				break
			}
		}
	}
	return out, nil
}

// XDel removes entries with the given IDs, returning the number deleted.
func (s *Store) XDel(key []byte, ids []string) (int64, error) {
	targets := make(map[StreamID]bool, len(ids))
	for _, raw := range ids {
		id, err := parseStreamIDStrict(raw)
		if err != nil {
			return 0, err
		}
		targets[id] = true
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return 0, err
	}
	if e == nil || e.Stream == nil {
		return 0, nil
	}
	var kept []StreamEntry
	var deleted int64
	for _, en := range e.Stream.Entries {
		if targets[en.ID] {
			deleted++
			continue
		}
		kept = append(kept, en)
	}
	e.Stream.Entries = kept
	e.collSize = 16 + streamEntriesSize(kept)
	return deleted, nil
}

// XTrimMaxLen keeps at most maxLen newest entries, returning entries removed.
func (s *Store) XTrimMaxLen(key []byte, maxLen int64) (int64, error) {
	if maxLen < 0 {
		return 0, errors.New("ERR value is out of range, must be positive")
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return 0, err
	}
	if e == nil || e.Stream == nil {
		return 0, nil
	}
	if int64(len(e.Stream.Entries)) <= maxLen {
		return 0, nil
	}
	drop := int64(len(e.Stream.Entries)) - maxLen
	e.Stream.Entries = append([]StreamEntry(nil), e.Stream.Entries[drop:]...)
	e.collSize = 16 + streamEntriesSize(e.Stream.Entries)
	return drop, nil
}

// XTrimMinID removes entries with IDs lower than minID.
func (s *Store) XTrimMinID(key []byte, minID string) (int64, error) {
	cut, err := parseStreamRangeBound(minID, true)
	if err != nil {
		return 0, err
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return 0, err
	}
	if e == nil || e.Stream == nil {
		return 0, nil
	}
	var kept []StreamEntry
	var removed int64
	for _, en := range e.Stream.Entries {
		if en.ID.less(cut) {
			removed++
			continue
		}
		kept = append(kept, en)
	}
	e.Stream.Entries = kept
	e.collSize = 16 + streamEntriesSize(kept)
	return removed, nil
}

// XRead returns entries with ID greater than the per-key supplied ID. A nil
// slice for a key means no new entries.
func (s *Store) XRead(keys [][]byte, ids []string, count int64) ([][]StreamEntry, error) {
	if len(keys) != len(ids) {
		return nil, errors.New("ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified")
	}
	unlock := s.lockAllShards()
	defer unlock()
	out := make([][]StreamEntry, len(keys))
	for i, key := range keys {
		sh := s.shardForBytesUnlocked(key)
		var after StreamID
		if ids[i] == "$" {
			e, err := s.streamEntryLocked(sh, key, false)
			if err != nil {
				return nil, err
			}
			if e != nil && e.Stream != nil {
				after = e.Stream.LastID
			}
		} else {
			id, err := parseStreamIDStrict(ids[i])
			if err != nil {
				return nil, err
			}
			after = id
		}
		e, err := s.streamEntryLocked(sh, key, false)
		if err != nil {
			return nil, err
		}
		if e == nil || e.Stream == nil {
			continue
		}
		var got []StreamEntry
		for _, en := range e.Stream.Entries {
			if en.ID.lessEq(after) {
				continue
			}
			ce := StreamEntry{ID: en.ID, Fields: make([][2][]byte, len(en.Fields))}
			for j, f := range en.Fields {
				ce.Fields[j] = [2][]byte{cloneBytes(f[0]), cloneBytes(f[1])}
			}
			got = append(got, ce)
			if count >= 0 && int64(len(got)) >= count {
				break
			}
		}
		out[i] = got
	}
	return out, nil
}

// StreamInfo returns length, last ID and first/last entries for XINFO STREAM.
func (s *Store) StreamInfo(key []byte) (length int64, lastID string, first, last *StreamEntry, err error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil || e == nil || e.Stream == nil {
		return 0, "", nil, nil, err
	}
	length = int64(len(e.Stream.Entries))
	lastID = e.Stream.LastID.String()
	if len(e.Stream.Entries) > 0 {
		f := e.Stream.Entries[0]
		l := e.Stream.Entries[len(e.Stream.Entries)-1]
		cp := func(en StreamEntry) *StreamEntry {
			out := &StreamEntry{ID: en.ID, Fields: make([][2][]byte, len(en.Fields))}
			for i, fl := range en.Fields {
				out.Fields[i] = [2][]byte{cloneBytes(fl[0]), cloneBytes(fl[1])}
			}
			return out
		}
		first = cp(f)
		last = cp(l)
	}
	return length, lastID, first, last, nil
}

// ---- compact stream value encoding ----

func encodeStream(e *Entry) []byte {
	st := e.Stream
	buf := []byte{compactCollMarker}
	if st == nil {
		return appendCompactUvarint(buf, 0)
	}
	buf = appendCompactUvarint(buf, uint64(len(st.Entries)))
	buf = appendCompactUvarint(buf, st.LastID.Ms)
	buf = appendCompactUvarint(buf, st.LastID.Seq)
	for _, en := range st.Entries {
		buf = appendCompactUvarint(buf, en.ID.Ms)
		buf = appendCompactUvarint(buf, en.ID.Seq)
		buf = appendCompactUvarint(buf, uint64(len(en.Fields)))
		for _, f := range en.Fields {
			buf = appendCompactStr(buf, f[0])
			buf = appendCompactStr(buf, f[1])
		}
	}
	buf = appendCompactUvarint(buf, uint64(len(st.Groups)))
	groupNames := make([]string, 0, len(st.Groups))
	for name := range st.Groups {
		groupNames = append(groupNames, name)
	}
	sort.Strings(groupNames)
	for _, name := range groupNames {
		g := st.Groups[name]
		buf = appendCompactStr(buf, []byte(g.Name))
		buf = appendCompactUvarint(buf, g.LastDeliveredID.Ms)
		buf = appendCompactUvarint(buf, g.LastDeliveredID.Seq)
		consumerNames := make([]string, 0, len(g.Consumers))
		for cn := range g.Consumers {
			consumerNames = append(consumerNames, cn)
		}
		sort.Strings(consumerNames)
		buf = appendCompactUvarint(buf, uint64(len(consumerNames)))
		for _, cn := range consumerNames {
			buf = appendCompactStr(buf, []byte(cn))
		}
		buf = appendCompactUvarint(buf, uint64(len(g.Pending)))
		pendingIDs := make([]string, 0, len(g.Pending))
		for id := range g.Pending {
			pendingIDs = append(pendingIDs, id)
		}
		sort.Strings(pendingIDs)
		for _, id := range pendingIDs {
			pe := g.Pending[id]
			buf = appendCompactUvarint(buf, pe.ID.Ms)
			buf = appendCompactUvarint(buf, pe.ID.Seq)
			buf = appendCompactStr(buf, []byte(pe.Consumer))
			buf = appendCompactUvarint(buf, uint64(pe.DeliveryTime))
			buf = appendCompactUvarint(buf, uint64(pe.DeliveryCount))
		}
	}
	return buf
}

func decodeStream(val []byte) (*Stream, int, error) {
	if !isCompactCollection(val) {
		return nil, 0, errors.New("corrupt stream value")
	}
	off := 1
	count, off, ok := readCompactUvarint(val, off)
	if !ok {
		return nil, 0, errors.New("corrupt stream count")
	}
	lastMs, off, ok := readCompactUvarint(val, off)
	if !ok {
		return nil, 0, errors.New("corrupt stream last id")
	}
	lastSeq, off, ok := readCompactUvarint(val, off)
	if !ok {
		return nil, 0, errors.New("corrupt stream last id")
	}
	st := &Stream{LastID: StreamID{Ms: lastMs, Seq: lastSeq}}
	if count > 1<<20 {
		return nil, 0, errors.New("corrupt stream entry count")
	}
	st.Entries = make([]StreamEntry, 0, count)
	for i := uint64(0); i < count; i++ {
		ms, n1, ok1 := readCompactUvarint(val, off)
		off = n1
		seq, n2, ok2 := readCompactUvarint(val, off)
		off = n2
		fc, n3, ok3 := readCompactUvarint(val, off)
		off = n3
		if !ok1 || !ok2 || !ok3 || fc > 1<<20 {
			return nil, 0, errors.New("corrupt stream entry header")
		}
		en := StreamEntry{ID: StreamID{Ms: ms, Seq: seq}}
		en.Fields = make([][2][]byte, 0, fc)
		for j := uint64(0); j < fc; j++ {
			f, nf, okf := readCompactStr(val, off)
			if !okf {
				return nil, 0, errors.New("corrupt stream field")
			}
			off = nf
			v, nv, okv := readCompactStr(val, off)
			if !okv {
				return nil, 0, errors.New("corrupt stream value")
			}
			off = nv
			en.Fields = append(en.Fields, [2][]byte{f, v})
		}
		st.Entries = append(st.Entries, en)
	}
	if off < len(val) {
		gc, n1, ok1 := readCompactUvarint(val, off)
		off = n1
		if !ok1 || gc > 1<<20 {
			return nil, 0, errors.New("corrupt stream group count")
		}
		if gc > 0 {
			st.Groups = make(map[string]*ConsumerGroup, gc)
		}
		for gi := uint64(0); gi < gc; gi++ {
			gb, n2, ok2 := readCompactStr(val, off)
			off = n2
			if !ok2 {
				return nil, 0, errors.New("corrupt stream group name")
			}
			gms, n3, ok3 := readCompactUvarint(val, off)
			off = n3
			gseq, n4, ok4 := readCompactUvarint(val, off)
			off = n4
			if !ok3 || !ok4 {
				return nil, 0, errors.New("corrupt stream group id")
			}
			g := &ConsumerGroup{Name: string(gb), LastDeliveredID: StreamID{Ms: gms, Seq: gseq}, Pending: map[string]*StreamPendingEntry{}, Consumers: map[string]*StreamConsumer{}}
			cc, n5, ok5 := readCompactUvarint(val, off)
			off = n5
			if !ok5 || cc > 1<<20 {
				return nil, 0, errors.New("corrupt stream consumer count")
			}
			for ci := uint64(0); ci < cc; ci++ {
				cb, n6, ok6 := readCompactStr(val, off)
				off = n6
				if !ok6 {
					return nil, 0, errors.New("corrupt stream consumer")
				}
				cn := string(cb)
				g.Consumers[cn] = &StreamConsumer{Name: cn}
			}
			pc, n7, ok7 := readCompactUvarint(val, off)
			off = n7
			if !ok7 || pc > 1<<22 {
				return nil, 0, errors.New("corrupt stream pending count")
			}
			for pi := uint64(0); pi < pc; pi++ {
				pms, n8, ok8 := readCompactUvarint(val, off)
				off = n8
				pseq, n9, ok9 := readCompactUvarint(val, off)
				off = n9
				pcb, n10, ok10 := readCompactStr(val, off)
				off = n10
				pt, n11, ok11 := readCompactUvarint(val, off)
				off = n11
				pdc, n12, ok12 := readCompactUvarint(val, off)
				off = n12
				if !ok8 || !ok9 || !ok10 || !ok11 || !ok12 {
					return nil, 0, errors.New("corrupt stream pending entry")
				}
				pe := &StreamPendingEntry{ID: StreamID{Ms: pms, Seq: pseq}, Consumer: string(pcb), DeliveryTime: int64(pt), DeliveryCount: int64(pdc)}
				g.Pending[pe.ID.String()] = pe
				consumer := g.Consumers[pe.Consumer]
				if consumer == nil {
					consumer = &StreamConsumer{Name: pe.Consumer}
					g.Consumers[pe.Consumer] = consumer
				}
				consumer.PendingCount++
			}
			st.Groups[g.Name] = g
		}
	}
	return st, off, nil
}

// StreamLastID returns the last generated stream ID for key.
func (s *Store) StreamLastID(key []byte) (string, bool, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil || e == nil || e.Stream == nil {
		return "", false, err
	}
	return e.Stream.LastID.String(), true, nil
}

// sortStreamIDs is used by tests to order parsed IDs.
func sortStreamIDs(ids []StreamID) {
	sort.Slice(ids, func(i, j int) bool { return ids[i].less(ids[j]) })
}

var _ = binary.LittleEndian

// ---- consumer groups ----

func parseGroupIDSpec(spec string, last StreamID) (StreamID, error) {
	switch spec {
	case "$":
		return last, nil
	case "0", "0-0":
		return StreamID{0, 0}, nil
	}
	return parseStreamIDStrict(spec)
}

func (s *Store) ensureGroupConsumerLocked(g *ConsumerGroup, name string) *StreamConsumer {
	if g.Consumers == nil {
		g.Consumers = map[string]*StreamConsumer{}
	}
	if g.Pending == nil {
		g.Pending = map[string]*StreamPendingEntry{}
	}
	c := g.Consumers[name]
	if c == nil {
		now := s.nowMs()
		c = &StreamConsumer{Name: name, SeenTime: now, ActiveTime: now}
		g.Consumers[name] = c
	}
	return c
}

// XGroupCreate creates a consumer group on key, optionally creating the stream.
func (s *Store) XGroupCreate(key []byte, group, idSpec string, mkstream bool) error {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, mkstream)
	if err != nil {
		return err
	}
	if e == nil {
		return fmt.Errorf("ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.")
	}
	if e.Stream.Groups == nil {
		e.Stream.Groups = map[string]*ConsumerGroup{}
	}
	if _, exists := e.Stream.Groups[group]; exists {
		return errors.New("BUSYGROUP Consumer Group name already exists")
	}
	id, err := parseGroupIDSpec(idSpec, e.Stream.LastID)
	if err != nil {
		return err
	}
	now := s.nowMs()
	e.Stream.Groups[group] = &ConsumerGroup{
		Name:            group,
		LastDeliveredID: id,
		Pending:         map[string]*StreamPendingEntry{},
		Consumers:       map[string]*StreamConsumer{},
	}
	_ = now
	return nil
}

// XGroupDestroy removes a consumer group, returning 1 if it existed.
func (s *Store) XGroupDestroy(key []byte, group string) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return 0, err
	}
	if e == nil || e.Stream == nil {
		return 0, nil
	}
	if _, ok := e.Stream.Groups[group]; !ok {
		return 0, nil
	}
	delete(e.Stream.Groups, group)
	return 1, nil
}

// XGroupSetID resets a group's last-delivered ID.
func (s *Store) XGroupSetID(key []byte, group, idSpec string) error {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return err
	}
	if e == nil || e.Stream == nil || e.Stream.Groups[group] == nil {
		return fmt.Errorf("NOGROUP No such key '%s' or consumer group '%s'", string(key), group)
	}
	id, err := parseGroupIDSpec(idSpec, e.Stream.LastID)
	if err != nil {
		return err
	}
	e.Stream.Groups[group].LastDeliveredID = id
	return nil
}

// XGroupCreateConsumer creates a consumer in a group.
func (s *Store) XGroupCreateConsumer(key []byte, group, consumer string) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return 0, err
	}
	if e == nil || e.Stream == nil || e.Stream.Groups[group] == nil {
		return 0, fmt.Errorf("NOGROUP No such key '%s' or consumer group '%s'", string(key), group)
	}
	g := e.Stream.Groups[group]
	if g.Consumers[consumer] != nil {
		return 0, nil
	}
	s.ensureGroupConsumerLocked(g, consumer)
	return 1, nil
}

// XGroupDelConsumer removes a consumer and returns its pending count.
func (s *Store) XGroupDelConsumer(key []byte, group, consumer string) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return 0, err
	}
	if e == nil || e.Stream == nil || e.Stream.Groups[group] == nil {
		return 0, fmt.Errorf("NOGROUP No such key '%s' or consumer group '%s'", string(key), group)
	}
	g := e.Stream.Groups[group]
	if g.Consumers[consumer] == nil {
		return 0, nil
	}
	var removed int64
	for id, pe := range g.Pending {
		if pe.Consumer == consumer {
			delete(g.Pending, id)
			removed++
		}
	}
	delete(g.Consumers, consumer)
	return removed, nil
}

func cloneStreamEntry(en StreamEntry) StreamEntry {
	ce := StreamEntry{ID: en.ID, Fields: make([][2][]byte, len(en.Fields))}
	for j, f := range en.Fields {
		ce.Fields[j] = [2][]byte{cloneBytes(f[0]), cloneBytes(f[1])}
	}
	return ce
}

// XReadGroup reads new or pending messages for a consumer group.
func (s *Store) XReadGroup(group, consumer string, keys [][]byte, ids []string, count int64, noack bool) ([][]StreamEntry, error) {
	if len(keys) != len(ids) {
		return nil, errors.New("ERR Unbalanced 'xreadgroup' list of streams")
	}
	unlock := s.lockAllShards()
	defer unlock()
	out := make([][]StreamEntry, len(keys))
	now := s.nowMs()
	for i, key := range keys {
		sh := s.shardForBytesUnlocked(key)
		e, err := s.streamEntryLocked(sh, key, false)
		if err != nil {
			return nil, err
		}
		if e == nil || e.Stream == nil {
			return nil, fmt.Errorf("NOGROUP No such key '%s' or consumer group '%s' in XREADGROUP with GROUP option", string(key), group)
		}
		if e.Stream.Groups == nil {
			return nil, fmt.Errorf("NOGROUP No such key '%s' or consumer group '%s' in XREADGROUP with GROUP option", string(key), group)
		}
		g := e.Stream.Groups[group]
		if g == nil {
			return nil, fmt.Errorf("NOGROUP No such key '%s' or consumer group '%s' in XREADGROUP with GROUP option", string(key), group)
		}
		c := s.ensureGroupConsumerLocked(g, consumer)
		c.SeenTime = now
		c.ActiveTime = now
		if ids[i] == ">" {
			startID := g.LastDeliveredID
			for _, en := range e.Stream.Entries {
				if en.ID.lessEq(startID) {
					continue
				}
				out[i] = append(out[i], cloneStreamEntry(en))
				g.LastDeliveredID = en.ID
				if !noack {
					pe := &StreamPendingEntry{ID: en.ID, Consumer: consumer, DeliveryTime: now, DeliveryCount: 1}
					g.Pending[en.ID.String()] = pe
				}
				if count >= 0 && int64(len(out[i])) >= count {
					break
				}
			}
		} else {
			after, err := parseGroupIDSpec(ids[i], e.Stream.LastID)
			if err != nil {
				return nil, err
			}
			type pair struct {
				id StreamID
				en StreamEntry
			}
			var pending []pair
			for _, en := range e.Stream.Entries {
				pe := g.Pending[en.ID.String()]
				if pe == nil || pe.Consumer != consumer {
					continue
				}
				if !after.less(en.ID) {
					continue
				}
				pending = append(pending, pair{id: en.ID, en: cloneStreamEntry(en)})
			}
			sort.Slice(pending, func(a, b int) bool { return pending[a].id.less(pending[b].id) })
			for _, p := range pending {
				out[i] = append(out[i], p.en)
				if count >= 0 && int64(len(out[i])) >= count {
					break
				}
			}
		}
		for _, cons := range g.Consumers {
			cons.PendingCount = 0
		}
		for _, pe := range g.Pending {
			if cons := g.Consumers[pe.Consumer]; cons != nil {
				cons.PendingCount++
			}
		}
	}
	return out, nil
}

// XAck removes delivered IDs from the group PEL, returning the count removed.
func (s *Store) XAck(key []byte, group string, ids []string) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return 0, err
	}
	if e == nil || e.Stream == nil || e.Stream.Groups[group] == nil {
		return 0, nil
	}
	g := e.Stream.Groups[group]
	var n int64
	for _, raw := range ids {
		id, err := parseStreamIDStrict(raw)
		if err != nil {
			return 0, err
		}
		ks := id.String()
		if pe, ok := g.Pending[ks]; ok {
			delete(g.Pending, ks)
			if cons := g.Consumers[pe.Consumer]; cons != nil && cons.PendingCount > 0 {
				cons.PendingCount--
			}
			n++
		}
	}
	return n, nil
}

// StreamPendingSummary describes XPENDING summary output.
type StreamPendingSummary struct {
	Total     int64
	MinID     string
	MaxID     string
	Consumers [][2]any
}

// XPendingSummary returns pending summary for a group.
func (s *Store) XPendingSummary(key []byte, group string) (*StreamPendingSummary, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return nil, err
	}
	if e == nil || e.Stream == nil || e.Stream.Groups[group] == nil {
		return nil, fmt.Errorf("NOGROUP No such key '%s' or consumer group '%s'", string(key), group)
	}
	g := e.Stream.Groups[group]
	sum := &StreamPendingSummary{}
	ids := make([]StreamPendingEntry, 0, len(g.Pending))
	for _, pe := range g.Pending {
		ids = append(ids, *pe)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].ID.less(ids[j].ID) })
	sum.Total = int64(len(ids))
	if len(ids) > 0 {
		sum.MinID = ids[0].ID.String()
		sum.MaxID = ids[len(ids)-1].ID.String()
	}
	counts := map[string]int64{}
	for _, pe := range ids {
		counts[pe.Consumer]++
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		sum.Consumers = append(sum.Consumers, [2]any{name, counts[name]})
	}
	return sum, nil
}

// XPendingRange returns pending entries in [start,end], optionally for a consumer.
func (s *Store) XPendingRange(key []byte, group, start, end string, count int64, consumer string, now int64) ([]StreamPendingEntry, error) {
	lo, err := parseStreamRangeBound(start, true)
	if err != nil {
		return nil, err
	}
	hi, err := parseStreamRangeBound(end, false)
	if err != nil {
		return nil, err
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return nil, err
	}
	if e == nil || e.Stream == nil || e.Stream.Groups[group] == nil {
		return nil, fmt.Errorf("NOGROUP No such key '%s' or consumer group '%s'", string(key), group)
	}
	g := e.Stream.Groups[group]
	var all []StreamPendingEntry
	for _, pe := range g.Pending {
		if pe.ID.less(lo) || hi.less(pe.ID) {
			continue
		}
		if consumer != "" && pe.Consumer != consumer {
			continue
		}
		all = append(all, *pe)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].ID.less(all[j].ID) })
	if count >= 0 && int64(len(all)) > count {
		all = all[:count]
	}
	_ = now
	return all, nil
}

// StreamClaimOptions controls XCLAIM behavior.
type StreamClaimOptions struct {
	IdleMs     int64
	TimeMs     int64
	HasIdle    bool
	HasTime    bool
	RetryCount int64
	HasRetry   bool
	Force      bool
	JustID     bool
}

// XClaim transfers pending entries to a consumer, returning claimed entries
// (or IDs when JustID is set).
func (s *Store) XClaim(key []byte, group, consumer string, minIdle int64, ids []string, opts StreamClaimOptions) ([]StreamEntry, []string, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return nil, nil, err
	}
	if e == nil || e.Stream == nil || e.Stream.Groups[group] == nil {
		return nil, nil, fmt.Errorf("NOGROUP No such key '%s' or consumer group '%s'", string(key), group)
	}
	g := e.Stream.Groups[group]
	s.ensureGroupConsumerLocked(g, consumer)
	now := s.nowMs()
	byID := map[string]StreamEntry{}
	for _, en := range e.Stream.Entries {
		byID[en.ID.String()] = en
	}
	var entries []StreamEntry
	var idList []string
	for _, raw := range ids {
		id, err := parseStreamIDStrict(raw)
		if err != nil {
			return nil, nil, err
		}
		ks := id.String()
		pe := g.Pending[ks]
		en, entryExists := byID[ks]
		if pe == nil {
			if !opts.Force || !entryExists {
				continue
			}
			pe = &StreamPendingEntry{ID: id, Consumer: consumer, DeliveryTime: now, DeliveryCount: 0}
			g.Pending[ks] = pe
		}
		if !entryExists {
			delete(g.Pending, ks)
			continue
		}
		idle := now - pe.DeliveryTime
		if !opts.Force && idle < minIdle {
			continue
		}
		if pe.Consumer != consumer {
			if old := g.Consumers[pe.Consumer]; old != nil && old.PendingCount > 0 {
				old.PendingCount--
			}
			pe.Consumer = consumer
			g.Consumers[consumer].PendingCount++
		}
		if opts.HasIdle {
			pe.DeliveryTime = now - opts.IdleMs
		} else if opts.HasTime {
			pe.DeliveryTime = opts.TimeMs
		} else {
			pe.DeliveryTime = now
		}
		if opts.HasRetry {
			pe.DeliveryCount = opts.RetryCount
		} else {
			pe.DeliveryCount++
		}
		idList = append(idList, ks)
		entries = append(entries, cloneStreamEntry(en))
	}
	if opts.JustID {
		return nil, idList, nil
	}
	return entries, idList, nil
}

// StreamGroupInfo is XINFO GROUPS data.
type StreamGroupInfo struct {
	Name            string
	Consumers       int64
	Pending         int64
	LastDeliveredID string
}

// StreamConsumerInfo is XINFO CONSUMERS data.
type StreamConsumerInfo struct {
	Name    string
	Pending int64
	IdleMs  int64
}

// XInfoGroups returns consumer group info for a stream.
func (s *Store) XInfoGroups(key []byte) ([]StreamGroupInfo, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return nil, err
	}
	if e == nil || e.Stream == nil {
		return nil, errors.New("ERR no such key")
	}
	names := make([]string, 0, len(e.Stream.Groups))
	for name := range e.Stream.Groups {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]StreamGroupInfo, 0, len(names))
	for _, name := range names {
		g := e.Stream.Groups[name]
		out = append(out, StreamGroupInfo{Name: name, Consumers: int64(len(g.Consumers)), Pending: int64(len(g.Pending)), LastDeliveredID: g.LastDeliveredID.String()})
	}
	return out, nil
}

// XInfoConsumers returns consumer info for a group.
func (s *Store) XInfoConsumers(key []byte, group string) ([]StreamConsumerInfo, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.streamEntryLocked(sh, key, false)
	if err != nil {
		return nil, err
	}
	if e == nil || e.Stream == nil || e.Stream.Groups[group] == nil {
		return nil, fmt.Errorf("NOGROUP No such key '%s' or consumer group '%s'", string(key), group)
	}
	g := e.Stream.Groups[group]
	now := s.nowMs()
	names := make([]string, 0, len(g.Consumers))
	for name := range g.Consumers {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]StreamConsumerInfo, 0, len(names))
	for _, name := range names {
		c := g.Consumers[name]
		idle := now - c.SeenTime
		if idle < 0 {
			idle = 0
		}
		out = append(out, StreamConsumerInfo{Name: name, Pending: c.PendingCount, IdleMs: idle})
	}
	return out, nil
}

// SnapshotBytes writes a point-in-time fixed-width snapshot and returns its
// raw bytes (used by master/replica full resync).
func (s *Store) SnapshotBytes() ([]byte, error) {
	if err := s.Save(); err != nil {
		return nil, err
	}
	return os.ReadFile(s.snapshotPath())
}

// ImportSnapshotBytes replaces the store contents with a snapshot payload
// (used by replicas applying a full resync).
func (s *Store) ImportSnapshotBytes(data []byte) error {
	if len(data) < headerSize || string(data[:4]) != snapshotMagic {
		return errors.New("invalid replica snapshot payload")
	}
	tmp := s.snapshotPath() + ".repl.tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.snapshotPath()); err != nil {
		return err
	}
	unlock := s.lockAllShards()
	defer unlock()
	for _, sh := range s.shards {
		sh.entries.Clear()
	}
	if err := s.load(); err != nil {
		return err
	}
	s.bumpEpoch()
	return nil
}
