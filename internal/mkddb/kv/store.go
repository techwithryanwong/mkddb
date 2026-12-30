// Package kv implements mkddb's Redis-compatible key-value engine.
//
// Data lives in memory for Redis-class operation latencies and is persisted as
// a fixed-width slot snapshot: every live key occupies one fixed-size slot
// (slot header + KeyWidth key bytes + ValueWidth value bytes). There is no
// variable-length on-disk storage; keys/values and serialized collection
// payloads that do not fit the configured slot widths are rejected.
package kv

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	DefaultKeyWidth    = 128
	DefaultValueWidth  = 1024
	headerSize         = 4096
	slotHeaderSize     = 24
	snapshotMagic      = "MKV1"
	snapshotVersion    = uint32(2)
	MaxKeyWidth        = 1 << 20
	MaxValueWidth      = 64 << 20
	MaxCollectionBytes = 64 << 20
	MaxSaveInterval    = 24 * time.Hour
)

const (
	snapStatusOffset = 0
	snapTypeOffset   = 1
	snapExpireOffset = 4
	snapKeyLenOffset = 12
	snapValLenOffset = 16
	snapNextOffset   = 20
	noNextSlot       = uint32(0xffffffff)
)

type ValueType uint8

const (
	TypeString ValueType = 1
	TypeHash   ValueType = 2
	TypeList   ValueType = 3
	TypeSet    ValueType = 4
	TypeChunk  ValueType = 5
	TypeZSet   ValueType = 6
	TypeStream ValueType = 7
)

var (
	ErrWrongType     = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	ErrKeyTooLarge   = errors.New("fixed-width key limit exceeded")
	ErrValueTooLarge = errors.New("fixed-width value limit exceeded")
	ErrNotInteger    = errors.New("value is not an integer or out of range")
	ErrOverflow      = errors.New("increment or decrement would overflow")
	ErrInvalidTTL    = errors.New("invalid expire time")
)

type Entry struct {
	Type     ValueType
	ExpireAt int64 // unix milliseconds; 0 means no expiry
	Str      []byte
	Hash     *compactHash
	List     listDeque
	Set      *compactSet
	ZSet     *ZSet
	Stream   *Stream
	collSize int
	lastUse  uint64
	freq     uint64
}

// listDeque stores either a compact in-memory listpack buffer (small lists) or
// an unpacked circular deque for large lists.
type listDeque struct {
	buf    [][]byte
	head   int
	n      int
	pack   []byte
	packed bool
	packN  int
}

func listPackEncodeStrings(elems [][]byte) []byte {
	buf := []byte{compactCollMarker}
	buf = appendCompactUvarint(buf, uint64(len(elems)))
	for _, el := range elems {
		buf = appendCompactStr(buf, el)
	}
	return buf
}

func listPackDecodeStrings(pack []byte) ([][]byte, bool) {
	if len(pack) == 0 {
		return nil, true
	}
	if !isCompactCollection(pack) {
		return nil, false
	}
	n, off, ok := readCompactUvarint(pack, 1)
	if !ok || n > 1<<24 {
		return nil, false
	}
	out := make([][]byte, 0, n)
	for i := uint64(0); i < n; i++ {
		el, no, okv := readCompactStr(pack, off)
		if !okv {
			return nil, false
		}
		off = no
		out = append(out, el)
	}
	return out, true
}

func (d *listDeque) len() int {
	if d.packed {
		return d.packN
	}
	return d.n
}

func (d *listDeque) ensureUnpacked() {
	if !d.packed {
		return
	}
	elems, _ := listPackDecodeStrings(d.pack)
	d.buf = make([][]byte, 0, len(elems)+4)
	d.buf = append(d.buf, elems...)
	d.head = 0
	d.n = len(elems)
	d.pack = nil
	d.packed = false
	d.packN = 0
}

func (d *listDeque) packFromSlice(elems [][]byte) {
	d.pack = listPackEncodeStrings(elems)
	d.packN = len(elems)
	d.packed = true
	d.buf = nil
	d.head = 0
	d.n = 0
}

func (d *listDeque) canPackValue(v []byte) bool {
	return len(v) <= listpackMaxValue
}

func (d *listDeque) grow() {
	newCap := len(d.buf) * 2
	if newCap < 4 {
		newCap = 4
	}
	nb := make([][]byte, newCap)
	for i := 0; i < d.n; i++ {
		nb[i] = d.at(i)
	}
	d.buf = nb
	d.head = 0
}

func (d *listDeque) at(i int) []byte {
	if d.packed {
		elems, _ := listPackDecodeStrings(d.pack)
		if i < 0 || i >= len(elems) {
			return nil
		}
		return elems[i]
	}
	if len(d.buf) == 0 {
		return nil
	}
	return d.buf[(d.head+i)%len(d.buf)]
}

func (d *listDeque) setAt(i int, v []byte) bool {
	if d.packed {
		elems, _ := listPackDecodeStrings(d.pack)
		if i < 0 || i >= len(elems) {
			return false
		}
		elems[i] = v
		if len(elems) <= listpackMaxEntries && d.canPackValue(v) {
			d.packFromSlice(elems)
		} else {
			d.ensureUnpacked()
			d.buf[(d.head+i)%len(d.buf)] = v
		}
		return true
	}
	if i < 0 || i >= d.n || len(d.buf) == 0 {
		return false
	}
	d.buf[(d.head+i)%len(d.buf)] = v
	return true
}

func (d *listDeque) pushFront(v []byte) {
	if (d.packed || (d.n == 0 && len(d.buf) == 0)) && d.len() < listpackMaxEntries && d.canPackValue(v) {
		elems, _ := listPackDecodeStrings(d.pack)
		ne := make([][]byte, 0, len(elems)+1)
		ne = append(ne, v)
		ne = append(ne, elems...)
		d.packFromSlice(ne)
		return
	}
	d.ensureUnpacked()
	if d.n == len(d.buf) {
		d.grow()
	}
	if len(d.buf) == 0 {
		d.buf = make([][]byte, 4)
	}
	d.head = (d.head - 1 + len(d.buf)) % len(d.buf)
	d.buf[d.head] = v
	d.n++
}

func (d *listDeque) pushBack(v []byte) {
	if (d.packed || (d.n == 0 && len(d.buf) == 0)) && d.len() < listpackMaxEntries && d.canPackValue(v) {
		elems, _ := listPackDecodeStrings(d.pack)
		ne := make([][]byte, 0, len(elems)+1)
		ne = append(ne, elems...)
		ne = append(ne, v)
		d.packFromSlice(ne)
		return
	}
	d.ensureUnpacked()
	if d.n == len(d.buf) {
		d.grow()
	}
	if len(d.buf) == 0 {
		d.buf = make([][]byte, 4)
	}
	d.buf[(d.head+d.n)%len(d.buf)] = v
	d.n++
}

func (d *listDeque) popFront() ([]byte, bool) {
	if d.packed {
		elems, _ := listPackDecodeStrings(d.pack)
		if len(elems) == 0 {
			return nil, false
		}
		v := elems[0]
		elems = elems[1:]
		d.packFromSlice(elems)
		return v, true
	}
	if d.n == 0 {
		return nil, false
	}
	v := d.buf[d.head]
	d.buf[d.head] = nil
	d.head = (d.head + 1) % len(d.buf)
	d.n--
	if d.n == 0 {
		d.buf = nil
		d.head = 0
	}
	return v, true
}

func (d *listDeque) popBack() ([]byte, bool) {
	if d.packed {
		elems, _ := listPackDecodeStrings(d.pack)
		if len(elems) == 0 {
			return nil, false
		}
		v := elems[len(elems)-1]
		elems = elems[:len(elems)-1]
		d.packFromSlice(elems)
		return v, true
	}
	if d.n == 0 {
		return nil, false
	}
	idx := (d.head + d.n - 1) % len(d.buf)
	v := d.buf[idx]
	d.buf[idx] = nil
	d.n--
	if d.n == 0 {
		d.buf = nil
		d.head = 0
	}
	return v, true
}

type Options struct {
	Dir                  string
	KeyWidth             int
	ValueWidth           int
	SaveInterval         time.Duration
	ActiveExpireInterval time.Duration
	MaxMemoryBytes       int64
	MaxMemoryPolicy      string
	AppendOnly           bool
	AOFSync              string
	AOFRewriteBytes      int64
	Shards               int
	aofSyncInterval      time.Duration
}

type Store struct {
	mu              sync.Mutex
	dir             string
	keyWidth        int
	valueWidth      int
	slotWidth       int
	shards          []*kvShard
	shardCount      int
	lockFile        *os.File
	now             atomic.Pointer[func() int64]
	stopCh          chan struct{}
	wg              sync.WaitGroup
	closed          bool
	maxMemory       int64
	maxMemoryPolicy string
	accessSeq       atomic.Uint64
	aofEnabled      bool
	aofSync         string
	aofFile         *os.File
	aofMu           sync.Mutex
	aofDirty        bool
	aofBytes        int64
	aofRewriteBytes int64
	epoch           atomic.Uint64
}

func Open(opts Options) (*Store, error) {
	if opts.Dir == "" {
		opts.Dir = "mkddb.db"
	}
	if opts.KeyWidth == 0 {
		opts.KeyWidth = DefaultKeyWidth
	}
	if opts.ValueWidth == 0 {
		opts.ValueWidth = DefaultValueWidth
	}
	if opts.KeyWidth < 0 || opts.KeyWidth > MaxKeyWidth {
		return nil, fmt.Errorf("key width %d out of range 0..%d", opts.KeyWidth, MaxKeyWidth)
	}
	if opts.ValueWidth <= 0 || opts.ValueWidth > MaxValueWidth {
		return nil, fmt.Errorf("value width %d out of range 1..%d", opts.ValueWidth, MaxValueWidth)
	}
	if opts.SaveInterval < 0 || opts.SaveInterval > MaxSaveInterval {
		return nil, fmt.Errorf("save interval %s out of range", opts.SaveInterval)
	}
	if opts.ActiveExpireInterval < 0 {
		return nil, fmt.Errorf("active expire interval must be >= 0")
	}
	if opts.MaxMemoryBytes < 0 {
		return nil, fmt.Errorf("max memory bytes must be >= 0")
	}
	evictPolicy := strings.ToLower(opts.MaxMemoryPolicy)
	if evictPolicy == "" {
		evictPolicy = "lru"
	}
	if evictPolicy != "lru" && evictPolicy != "lfu" {
		return nil, fmt.Errorf("max memory policy must be lru or lfu")
	}
	aofSync := opts.AOFSync
	if aofSync == "" {
		aofSync = "full"
	}
	if aofSync != "full" && aofSync != "everysec" && aofSync != "no" {
		return nil, fmt.Errorf("aof sync policy must be full, everysec, or no")
	}
	if opts.AOFRewriteBytes < 0 {
		return nil, fmt.Errorf("aof rewrite threshold must be >= 0")
	}
	if opts.aofSyncInterval <= 0 {
		opts.aofSyncInterval = time.Second
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("create kv dir: %w", err)
	}
	lockPath := filepath.Join(opts.Dir, "kv.lock")
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open kv lock: %w", err)
	}
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lf.Close()
		return nil, fmt.Errorf("kv store %s is already open: %w", opts.Dir, err)
	}
	shardCount := opts.Shards
	if shardCount <= 0 {
		shardCount = defaultKVShardCount
	}
	if shardCount > 1024 {
		shardCount = 1024
	}
	st := &Store{
		dir:             opts.Dir,
		keyWidth:        opts.KeyWidth,
		valueWidth:      opts.ValueWidth,
		slotWidth:       slotHeaderSize + opts.KeyWidth + opts.ValueWidth,
		shardCount:      shardCount,
		shards:          make([]*kvShard, shardCount),
		lockFile:        lf,
		stopCh:          make(chan struct{}),
		maxMemory:       opts.MaxMemoryBytes,
		maxMemoryPolicy: evictPolicy,
		aofEnabled:      opts.AppendOnly,
		aofSync:         aofSync,
		aofRewriteBytes: opts.AOFRewriteBytes,
	}
	for i := range st.shards {
		st.shards[i] = &kvShard{}
	}
	st.setNow(func() int64 { return time.Now().UnixMilli() })
	if err := st.load(); err != nil {
		_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
		_ = lf.Close()
		return nil, err
	}
	if st.aofEnabled {
		if err := st.openAOF(); err != nil {
			_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
			_ = lf.Close()
			return nil, err
		}
		if st.aofSync == "everysec" {
			st.wg.Add(1)
			go func() {
				defer st.wg.Done()
				t := time.NewTicker(opts.aofSyncInterval)
				defer t.Stop()
				for {
					select {
					case <-st.stopCh:
						return
					case <-t.C:
						_ = st.SyncAOF()
					}
				}
			}()
		}
	}
	if opts.SaveInterval > 0 {
		st.wg.Add(1)
		go func() {
			defer st.wg.Done()
			t := time.NewTicker(opts.SaveInterval)
			defer t.Stop()
			for {
				select {
				case <-st.stopCh:
					return
				case <-t.C:
					_ = st.Save()
				}
			}
		}()
	}
	if opts.ActiveExpireInterval > 0 {
		st.wg.Add(1)
		go func() {
			defer st.wg.Done()
			t := time.NewTicker(opts.ActiveExpireInterval)
			defer t.Stop()
			for {
				select {
				case <-st.stopCh:
					return
				case <-t.C:
					st.sweepExpired()
				}
			}
		}()
	}
	return st, nil
}

func (s *Store) Dir() string          { return s.dir }
func (s *Store) KeyWidth() int        { return s.keyWidth }
func (s *Store) ValueWidth() int      { return s.valueWidth }
func (s *Store) SlotWidth() int       { return s.slotWidth }
func (s *Store) snapshotPath() string { return filepath.Join(s.dir, "kv.snap") }

func (s *Store) checkKey(key []byte) error {
	if len(key) > s.keyWidth {
		return fmt.Errorf("%w: key is %d bytes, slot allows %d", ErrKeyTooLarge, len(key), s.keyWidth)
	}
	return nil
}

func (s *Store) setNow(fn func() int64) {
	if fn == nil {
		fn = func() int64 { return time.Now().UnixMilli() }
	}
	s.now.Store(&fn)
}

func (s *Store) nowMs() int64 {
	if fn := s.now.Load(); fn != nil {
		return (*fn)()
	}
	return time.Now().UnixMilli()
}

func expired(e *Entry, now int64) bool {
	return e != nil && e.ExpireAt != 0 && e.ExpireAt <= now
}

// liveLocked returns the live entry, deleting it first if its TTL elapsed.
func (s *Store) liveLocked(sh *kvShard, key string) *Entry {
	e, ok := sh.entries.Get(key)
	if !ok {
		return nil
	}
	if expired(e, s.nowMs()) {
		sh.entries.Delete(key)
		return nil
	}
	seq := s.nextAccessSeq()
	e.lastUse = seq
	e.freq++
	return e
}

func (s *Store) touchNewEntry(e *Entry) {
	seq := s.nextAccessSeq()
	e.lastUse = seq
	e.freq = 1
}

func (s *Store) sweepExpired() {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	now := s.nowMs()
	for _, sh := range s.shards {
		sh.mu.Lock()
		var dead []string
		sh.entries.ForEach(func(k string, e *Entry) bool {
			if expired(e, now) {
				dead = append(dead, k)
			}
			return true
		})
		for _, k := range dead {
			sh.entries.Delete(k)
		}
		sh.mu.Unlock()
	}
}

// entryMemoryBytes is deterministic logical byte accounting for a key: fixed
// per-entry/per-member overhead plus actual payload bytes. It is exact against
// the model (not Go runtime allocator RSS).
func entryMemoryBytes(key string, e *Entry) int64 {
	n := int64(64 + len(key))
	switch e.Type {
	case TypeString:
		n += 16 + int64(len(e.Str))
	case TypeHash:
		n += 48
		if e.Hash != nil {
			e.Hash.ForEach(func(f string, v []byte) bool {
				n += int64(len(f)+len(v)) + 16
				return true
			})
		}
	case TypeList:
		n += 24
		for i := 0; i < e.List.len(); i++ {
			n += int64(len(e.List.at(i))) + 16
		}
	case TypeSet:
		n += 48
		if e.Set != nil {
			e.Set.ForEach(func(m string) bool {
				n += int64(len(m)) + 16
				return true
			})
		}
	case TypeZSet:
		n += 48
		if e.ZSet != nil {
			for _, m := range e.ZSet.membersUnsorted() {
				n += int64(len(m)) + 24
			}
		}
	case TypeStream:
		n += 64
		if e.Stream != nil {
			for _, en := range e.Stream.Entries {
				n += 18
				for _, f := range en.Fields {
					n += int64(len(f[0]) + len(f[1]) + 16)
				}
			}
		}
	}
	return n
}

// MemoryUsedBytes returns deterministic logical bytes for all live entries.
func (s *Store) MemoryUsedBytes() int64 {
	var total int64
	for _, sh := range s.shards {
		sh.mu.Lock()
		sh.entries.ForEach(func(k string, e *Entry) bool {
			total += entryMemoryBytes(k, e)
			return true
		})
		sh.mu.Unlock()
	}
	return total
}

// EnforceMemoryLimit evicts keys until logical memory fits MaxMemoryBytes.
// Policy lru picks the smallest last-access sequence; policy lfu picks the
// smallest access frequency, breaking ties by least recent access.
func (s *Store) EnforceMemoryLimit(protectedKey string) int {
	unlock := s.lockAllShards()
	defer unlock()
	if s.maxMemory <= 0 || s.entryCountAllLocked() == 0 {
		return 0
	}
	var total int64
	s.allEntriesForEach(func(sh *kvShard, k string, e *Entry) bool {
		total += entryMemoryBytes(k, e)
		return true
	})
	lfu := s.maxMemoryPolicy == "lfu"
	evicted := 0
	for total > s.maxMemory {
		var victim string
		var victimEntry *Entry
		var victimShard *kvShard
		found := false
		s.allEntriesForEach(func(sh *kvShard, k string, e *Entry) bool {
			if k == protectedKey {
				return true
			}
			better := false
			if !found {
				better = true
			} else if lfu {
				if e.freq < victimEntry.freq || (e.freq == victimEntry.freq && e.lastUse < victimEntry.lastUse) {
					better = true
				}
			} else if e.lastUse < victimEntry.lastUse {
				better = true
			}
			if better {
				victim, victimEntry, victimShard, found = k, e, sh, true
			}
			return true
		})
		if !found {
			break
		}
		total -= entryMemoryBytes(victim, victimEntry)
		victimShard.entries.Delete(victim)
		evicted++
	}
	return evicted
}

func (s *Store) MaxMemoryBytes() int64 { return s.maxMemory }

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func encodeHash(e *Entry) []byte {
	if e.Hash == nil {
		return []byte{compactCollMarker, 0}
	}
	if e.Hash.isPacked() && len(e.Hash.pack) > 0 {
		return append([]byte(nil), e.Hash.pack...)
	}
	fields := make([]string, 0, e.Hash.Len())
	vals := make(map[string][]byte, e.Hash.Len())
	e.Hash.ForEach(func(f string, v []byte) bool {
		fields = append(fields, f)
		vals[f] = v
		return true
	})
	sort.Strings(fields)
	buf := []byte{compactCollMarker}
	buf = appendCompactUvarint(buf, uint64(len(fields)))
	for _, f := range fields {
		buf = appendCompactStr(buf, []byte(f))
		buf = appendCompactStr(buf, vals[f])
	}
	return buf
}

func encodeList(e *Entry) []byte {
	if e.List.packed {
		if len(e.List.pack) > 0 {
			return append([]byte(nil), e.List.pack...)
		}
		return listPackEncodeStrings(nil)
	}
	buf := []byte{compactCollMarker}
	buf = appendCompactUvarint(buf, uint64(e.List.len()))
	for i := 0; i < e.List.len(); i++ {
		buf = appendCompactStr(buf, e.List.at(i))
	}
	return buf
}

func encodeSet(e *Entry) []byte {
	if e.Set == nil {
		return []byte{compactCollMarker, 0}
	}
	if e.Set.isPacked() && len(e.Set.pack) > 0 {
		return append([]byte(nil), e.Set.pack...)
	}
	members := make([]string, 0, e.Set.Len())
	e.Set.ForEach(func(m string) bool {
		members = append(members, m)
		return true
	})
	sort.Strings(members)
	buf := []byte{compactCollMarker}
	buf = appendCompactUvarint(buf, uint64(len(members)))
	for _, m := range members {
		buf = appendCompactStr(buf, []byte(m))
	}
	return buf
}

func (s *Store) encodeEntryValue(e *Entry) ([]byte, error) {
	var val []byte
	switch e.Type {
	case TypeString:
		val = e.Str
	case TypeHash:
		val = encodeHash(e)
	case TypeList:
		val = encodeList(e)
	case TypeSet:
		val = encodeSet(e)
	case TypeZSet:
		val = encodeZSet(e)
	case TypeStream:
		val = encodeStream(e)
	default:
		return nil, fmt.Errorf("unknown value type %d", e.Type)
	}
	if e.Type == TypeString {
		if len(val) > s.valueWidth {
			return nil, fmt.Errorf("%w: value is %d bytes, slot allows %d", ErrValueTooLarge, len(val), s.valueWidth)
		}
	} else if len(val) > MaxCollectionBytes {
		return nil, fmt.Errorf("%w: encoded collection is %d bytes, limit is %d", ErrValueTooLarge, len(val), MaxCollectionBytes)
	}
	return val, nil
}

func decodeHash(val []byte) (map[string][]byte, int, error) {
	if isCompactCollection(val) {
		n, off, ok := readCompactUvarint(val, 1)
		if !ok || n > 1<<24 {
			return nil, 0, errors.New("corrupt compact hash count")
		}
		out := make(map[string][]byte, n)
		for i := uint64(0); i < n; i++ {
			f, nf, okf := readCompactStr(val, off)
			if !okf {
				return nil, 0, errors.New("corrupt compact hash field")
			}
			off = nf
			v, nv, okv := readCompactStr(val, off)
			if !okv {
				return nil, 0, errors.New("corrupt compact hash value")
			}
			off = nv
			out[string(f)] = v
		}
		return out, len(val), nil
	}
	if len(val) < 4 {
		return nil, 0, errors.New("corrupt hash value")
	}
	n := int(binary.LittleEndian.Uint32(val[0:4]))
	off := 4
	out := make(map[string][]byte, n)
	for i := 0; i < n; i++ {
		if off+4 > len(val) {
			return nil, 0, errors.New("corrupt hash field length")
		}
		fl := int(binary.LittleEndian.Uint32(val[off : off+4]))
		off += 4
		if fl < 0 || off+fl+4 > len(val) {
			return nil, 0, errors.New("corrupt hash field")
		}
		f := string(val[off : off+fl])
		off += fl
		vl := int(binary.LittleEndian.Uint32(val[off : off+4]))
		off += 4
		if vl < 0 || off+vl > len(val) {
			return nil, 0, errors.New("corrupt hash value field")
		}
		out[f] = cloneBytes(val[off : off+vl])
		off += vl
	}
	return out, 4 + hashEncodedSize(out), nil
}

func decodeHashCompact(val []byte) (*compactHash, int, error) {
	m, size, err := decodeHash(val)
	if err != nil {
		return nil, 0, err
	}
	return newCompactHashFromMap(m), size, nil
}

func decodeList(val []byte) (listDeque, int, error) {
	var out listDeque
	if isCompactCollection(val) {
		n, _, ok := readCompactUvarint(val, 1)
		if !ok || n > 1<<24 {
			return out, 0, errors.New("corrupt compact list count")
		}
		if _, ok := listPackDecodeStrings(val); !ok {
			return out, 0, errors.New("corrupt compact list element")
		}
		out.pack = append([]byte(nil), val...)
		out.packed = true
		out.packN = int(n)
		return out, len(val), nil
	}
	if len(val) < 4 {
		return out, 0, errors.New("corrupt list value")
	}
	n := int(binary.LittleEndian.Uint32(val[0:4]))
	off := 4
	size := 4
	for i := 0; i < n; i++ {
		if off+4 > len(val) {
			return out, 0, errors.New("corrupt list element length")
		}
		l := int(binary.LittleEndian.Uint32(val[off : off+4]))
		off += 4
		if l < 0 || off+l > len(val) {
			return out, 0, errors.New("corrupt list element")
		}
		out.pushBack(cloneBytes(val[off : off+l]))
		off += l
		size += 4 + l
	}
	return out, size, nil
}
func decodeSet(val []byte) (map[string]struct{}, int, error) {
	if isCompactCollection(val) {
		n, off, ok := readCompactUvarint(val, 1)
		if !ok || n > 1<<24 {
			return nil, 0, errors.New("corrupt compact set count")
		}
		out := make(map[string]struct{}, n)
		for i := uint64(0); i < n; i++ {
			m, nm, okm := readCompactStr(val, off)
			if !okm {
				return nil, 0, errors.New("corrupt compact set member")
			}
			off = nm
			out[string(m)] = struct{}{}
		}
		return out, len(val), nil
	}
	if len(val) < 4 {
		return nil, 0, errors.New("corrupt set value")
	}
	n := int(binary.LittleEndian.Uint32(val[0:4]))
	off := 4
	out := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		if off+4 > len(val) {
			return nil, 0, errors.New("corrupt set member length")
		}
		l := int(binary.LittleEndian.Uint32(val[off : off+4]))
		off += 4
		if l < 0 || off+l > len(val) {
			return nil, 0, errors.New("corrupt set member")
		}
		out[string(val[off:off+l])] = struct{}{}
		off += l
	}
	return out, 4 + setEncodedSize(out), nil
}

func decodeSetCompact(val []byte) (*compactSet, int, error) {
	m, size, err := decodeSet(val)
	if err != nil {
		return nil, 0, err
	}
	return newCompactSetFromMap(m), size, nil
}

func hashEncodedSize(m map[string][]byte) int {
	n := 4
	for f, v := range m {
		n += 4 + len(f) + 4 + len(v)
	}
	return n
}

func listEncodedSize(list [][]byte) int {
	n := 4
	for _, v := range list {
		n += 4 + len(v)
	}
	return n
}

func setEncodedSize(m map[string]struct{}) int {
	n := 4
	for v := range m {
		n += 4 + len(v)
	}
	return n
}

// Save writes a point-in-time fixed-width snapshot atomically. Collection
// payloads larger than one value slot are chained across multiple fixed-width
// slots (TypeChunk) linked by next-slot indices, so every on-disk record keeps
// the configured fixed slot geometry.
func (s *Store) Save() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("kv store closed")
	}
	s.mu.Unlock()
	return s.saveInternal()
}

func (s *Store) saveInternal() error {
	if s.aofEnabled {
		s.aofMu.Lock()
		defer s.aofMu.Unlock()
		if err := s.saveSnapshot(); err != nil {
			return err
		}
		if s.aofFile != nil {
			if err := resetAOFHeader(s.aofFile, s.keyWidth, s.valueWidth, s.slotWidth); err != nil {
				return err
			}
			s.aofBytes = aofHeaderSize
		}
		return nil
	}
	return s.saveSnapshot()
}

func (s *Store) saveSnapshot() error {
	type snapRow struct {
		key    []byte
		typ    ValueType
		expire int64
		val    []byte
	}
	unlock := s.lockAllShards()
	now := s.nowMs()
	rows := make([]snapRow, 0, s.entryCountAllLocked())
	var encErr error
	s.allEntriesForEach(func(sh *kvShard, k string, e *Entry) bool {
		if expired(e, now) {
			sh.entries.Delete(k)
			return true
		}
		val, err := s.encodeEntryValue(e)
		if err != nil {
			encErr = err
			return false
		}
		rows = append(rows, snapRow{key: []byte(k), typ: e.Type, expire: e.ExpireAt, val: cloneBytes(val)})
		return true
	})
	unlock()
	if encErr != nil {
		return encErr
	}
	sort.Slice(rows, func(i, j int) bool { return string(rows[i].key) < string(rows[j].key) })
	vw := s.valueWidth
	totalSlots := 0
	for _, row := range rows {
		chunks := (len(row.val) + vw - 1) / vw
		if chunks == 0 {
			chunks = 1
		}
		totalSlots += chunks
	}
	tmpPath := s.snapshotPath() + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("create kv snapshot: %w", err)
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	header := make([]byte, headerSize)
	copy(header[0:4], snapshotMagic)
	binary.LittleEndian.PutUint32(header[4:8], snapshotVersion)
	binary.LittleEndian.PutUint32(header[8:12], headerSize)
	binary.LittleEndian.PutUint32(header[12:16], uint32(s.keyWidth))
	binary.LittleEndian.PutUint32(header[16:20], uint32(s.valueWidth))
	binary.LittleEndian.PutUint32(header[20:24], uint32(s.slotWidth))
	binary.LittleEndian.PutUint64(header[24:32], uint64(totalSlots))
	binary.LittleEndian.PutUint64(header[32:40], uint64(now))
	if _, err := bw.Write(header); err != nil {
		_ = f.Close()
		return err
	}
	slot := make([]byte, s.slotWidth)
	slotIndex := uint32(0)
	valOff := slotHeaderSize + s.keyWidth
	writeSlot := func(typ ValueType, key []byte, expire int64, chunk []byte, next uint32) error {
		for i := range slot {
			slot[i] = 0
		}
		slot[snapStatusOffset] = 1
		slot[snapTypeOffset] = byte(typ)
		binary.LittleEndian.PutUint64(slot[snapExpireOffset:snapExpireOffset+8], uint64(expire))
		binary.LittleEndian.PutUint32(slot[snapKeyLenOffset:snapKeyLenOffset+4], uint32(len(key)))
		binary.LittleEndian.PutUint32(slot[snapValLenOffset:snapValLenOffset+4], uint32(len(chunk)))
		binary.LittleEndian.PutUint32(slot[snapNextOffset:snapNextOffset+4], next)
		copy(slot[slotHeaderSize:slotHeaderSize+s.keyWidth], key)
		copy(slot[valOff:], chunk)
		_, err := bw.Write(slot)
		return err
	}
	for _, row := range rows {
		chunks := (len(row.val) + vw - 1) / vw
		if chunks == 0 {
			chunks = 1
		}
		for c := 0; c < chunks; c++ {
			start := c * vw
			end := start + vw
			if end > len(row.val) {
				end = len(row.val)
			}
			next := noNextSlot
			if c+1 < chunks {
				next = slotIndex + 1
			}
			typ := row.typ
			key := row.key
			expire := row.expire
			if c > 0 {
				typ = TypeChunk
				key = nil
				expire = 0
			}
			if err := writeSlot(typ, key, expire, row.val[start:end], next); err != nil {
				_ = f.Close()
				return err
			}
			slotIndex++
		}
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.snapshotPath()); err != nil {
		return err
	}
	if d, err := os.Open(s.dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func (s *Store) load() error {
	path := s.snapshotPath()
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open kv snapshot: %w", err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() < headerSize {
		return errors.New("kv snapshot truncated header")
	}
	header := make([]byte, headerSize)
	if _, err := io.ReadFull(f, header); err != nil {
		return fmt.Errorf("read kv snapshot header: %w", err)
	}
	if string(header[0:4]) != snapshotMagic {
		return errors.New("bad kv snapshot magic")
	}
	if v := binary.LittleEndian.Uint32(header[4:8]); v != snapshotVersion {
		return fmt.Errorf("unsupported kv snapshot version %d", v)
	}
	if hs := binary.LittleEndian.Uint32(header[8:12]); hs != headerSize {
		return fmt.Errorf("unexpected kv snapshot header size %d", hs)
	}
	kw := int(binary.LittleEndian.Uint32(header[12:16]))
	vw := int(binary.LittleEndian.Uint32(header[16:20]))
	sw := int(binary.LittleEndian.Uint32(header[20:24]))
	count := binary.LittleEndian.Uint64(header[24:32])
	if kw != s.keyWidth || vw != s.valueWidth || sw != s.slotWidth {
		return fmt.Errorf("kv snapshot widths (%d,%d,%d) do not match configured (%d,%d,%d); use matching --kv-key-width/--kv-value-width", kw, vw, sw, s.keyWidth, s.valueWidth, s.slotWidth)
	}
	expect := int64(headerSize) + int64(count)*int64(sw)
	if st.Size() != expect {
		return fmt.Errorf("kv snapshot size %d does not match expected %d slots", st.Size(), expect)
	}
	br := bufio.NewReaderSize(f, 1<<20)
	slot := make([]byte, sw)
	cont := make([]byte, sw)
	valOff := slotHeaderSize + s.keyWidth
	now := s.nowMs()
	for i := uint64(0); i < count; i++ {
		if _, err := io.ReadFull(br, slot); err != nil {
			return fmt.Errorf("read kv snapshot slot %d: %w", i, err)
		}
		if slot[snapStatusOffset] == 0 {
			continue
		}
		typ := ValueType(slot[snapTypeOffset])
		if typ == TypeChunk {
			continue // continuation slot consumed via its parent's chain
		}
		expire := int64(binary.LittleEndian.Uint64(slot[snapExpireOffset : snapExpireOffset+8]))
		keyLen := int(binary.LittleEndian.Uint32(slot[snapKeyLenOffset : snapKeyLenOffset+4]))
		valLen := int(binary.LittleEndian.Uint32(slot[snapValLenOffset : snapValLenOffset+4]))
		if keyLen > s.keyWidth || valLen > s.valueWidth {
			return fmt.Errorf("corrupt kv snapshot slot %d lengths", i)
		}
		if expire != 0 && expire <= now {
			continue
		}
		key := string(slot[slotHeaderSize : slotHeaderSize+keyLen])
		val := append([]byte(nil), slot[valOff:valOff+valLen]...)
		next := binary.LittleEndian.Uint32(slot[snapNextOffset : snapNextOffset+4])
		steps := uint64(0)
		for next != noNextSlot {
			if uint64(next) >= count {
				return fmt.Errorf("kv snapshot slot %d has invalid next slot %d", i, next)
			}
			if steps > count {
				return fmt.Errorf("kv snapshot slot %d has cyclic chunk chain", i)
			}
			steps++
			if _, err := f.ReadAt(cont, int64(headerSize)+int64(next)*int64(sw)); err != nil {
				return fmt.Errorf("read kv snapshot chunk %d: %w", next, err)
			}
			if cont[snapStatusOffset] == 0 || ValueType(cont[snapTypeOffset]) != TypeChunk {
				return fmt.Errorf("kv snapshot slot %d chain points to non-chunk slot %d", i, next)
			}
			cl := int(binary.LittleEndian.Uint32(cont[snapValLenOffset : snapValLenOffset+4]))
			if cl > s.valueWidth {
				return fmt.Errorf("corrupt kv snapshot chunk length %d", cl)
			}
			if len(val)+cl > MaxCollectionBytes+MaxValueWidth {
				return errors.New("kv snapshot collection value too large")
			}
			val = append(val, cont[valOff:valOff+cl]...)
			next = binary.LittleEndian.Uint32(cont[snapNextOffset : snapNextOffset+4])
		}
		e := &Entry{Type: typ, ExpireAt: expire}
		switch typ {
		case TypeString:
			if len(val) > s.valueWidth {
				return errors.New("corrupt kv snapshot string value")
			}
			e.Str = val
		case TypeHash:
			h, size, err := decodeHashCompact(val)
			if err != nil {
				return err
			}
			e.Hash, e.collSize = h, size
		case TypeList:
			l, size, err := decodeList(val)
			if err != nil {
				return err
			}
			e.List, e.collSize = l, size
		case TypeSet:
			set, size, err := decodeSetCompact(val)
			if err != nil {
				return err
			}
			e.Set, e.collSize = set, size
		case TypeZSet:
			zs, size, err := decodeZSetSkiplist(val)
			if err != nil {
				return err
			}
			e.ZSet, e.collSize = zs, size
		case TypeStream:
			strm, size, err := decodeStream(val)
			if err != nil {
				return err
			}
			e.Stream, e.collSize = strm, size
		default:
			return fmt.Errorf("unknown kv snapshot value type %d", typ)
		}
		s.shardForKey(key).entries.Set(key, e)
	}
	return nil
}

const (
	aofMagic      = "MKA1"
	aofVersion    = uint32(1)
	aofHeaderSize = headerSize
)

func aofPath(dir string) string { return filepath.Join(dir, "kv.aof") }

func writeAllFile(f *os.File, b []byte) error {
	for len(b) > 0 {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func aofSlot(slotWidth, keyWidth int, typ ValueType, key []byte, expire int64, valTotal int, chunk []byte) []byte {
	slot := make([]byte, slotWidth)
	slot[snapStatusOffset] = 1
	slot[snapTypeOffset] = byte(typ)
	binary.LittleEndian.PutUint64(slot[snapExpireOffset:snapExpireOffset+8], uint64(expire))
	binary.LittleEndian.PutUint32(slot[snapKeyLenOffset:snapKeyLenOffset+4], uint32(len(key)))
	binary.LittleEndian.PutUint32(slot[snapValLenOffset:snapValLenOffset+4], uint32(valTotal))
	if typ != TypeChunk {
		copy(slot[slotHeaderSize:slotHeaderSize+keyWidth], key)
		copy(slot[slotHeaderSize+keyWidth:], chunk)
	} else {
		copy(slot[slotHeaderSize+keyWidth:], chunk)
	}
	return slot
}

func buildAOFRecord(slotWidth, keyWidth, valueWidth int, key []byte, typ ValueType, expire int64, val []byte) []byte {
	out := make([]byte, 0, slotWidth*((len(val)+valueWidth-1)/valueWidth+1))
	out = append(out, aofSlot(slotWidth, keyWidth, typ, key, expire, len(val), nil)...)
	for off := 0; off < len(val); off += valueWidth {
		end := off + valueWidth
		if end > len(val) {
			end = len(val)
		}
		out = append(out, aofSlot(slotWidth, keyWidth, TypeChunk, nil, 0, len(val[off:end]), val[off:end])...)
	}
	return out
}

func resetAOFHeader(f *os.File, keyWidth, valueWidth, slotWidth int) error {
	if err := f.Truncate(0); err != nil {
		return err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	header := makeAOFHeader(keyWidth, valueWidth, slotWidth)
	if err := writeAllFile(f, header); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	_, err := f.Seek(0, io.SeekEnd)
	return err
}

func (s *Store) openAOF() error {
	path := aofPath(s.dir)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("open kv aof: %w", err)
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	if st.Size() == 0 {
		if err := resetAOFHeader(f, s.keyWidth, s.valueWidth, s.slotWidth); err != nil {
			_ = f.Close()
			return err
		}
		s.aofFile = f
		s.aofBytes = aofHeaderSize
		return nil
	}
	if st.Size() < aofHeaderSize {
		_ = f.Close()
		return errors.New("kv aof truncated header")
	}
	header := make([]byte, aofHeaderSize)
	if _, err := io.ReadFull(f, header); err != nil {
		_ = f.Close()
		return fmt.Errorf("read kv aof header: %w", err)
	}
	if string(header[0:4]) != aofMagic {
		_ = f.Close()
		return errors.New("bad kv aof magic")
	}
	if v := binary.LittleEndian.Uint32(header[4:8]); v != aofVersion {
		_ = f.Close()
		return fmt.Errorf("unsupported kv aof version %d", v)
	}
	kw := int(binary.LittleEndian.Uint32(header[12:16]))
	vw := int(binary.LittleEndian.Uint32(header[16:20]))
	sw := int(binary.LittleEndian.Uint32(header[20:24]))
	if kw != s.keyWidth || vw != s.valueWidth || sw != s.slotWidth {
		_ = f.Close()
		return fmt.Errorf("kv aof widths (%d,%d,%d) do not match configured (%d,%d,%d); use matching --kv-key-width/--kv-value-width", kw, vw, sw, s.keyWidth, s.valueWidth, s.slotWidth)
	}
	now := s.nowMs()
	offset := int64(aofHeaderSize)
	size := st.Size()
	slot := make([]byte, sw)
	chunk := make([]byte, sw)
	for offset < size {
		if _, err := f.ReadAt(slot, offset); err != nil {
			break
		}
		if slot[snapStatusOffset] != 1 {
			break
		}
		typ := ValueType(slot[snapTypeOffset])
		if typ > TypeStream {
			break
		}
		expire := int64(binary.LittleEndian.Uint64(slot[snapExpireOffset : snapExpireOffset+8]))
		keyLen := int(binary.LittleEndian.Uint32(slot[snapKeyLenOffset : snapKeyLenOffset+4]))
		valLen := int(binary.LittleEndian.Uint32(slot[snapValLenOffset : snapValLenOffset+4]))
		if keyLen > s.keyWidth || valLen < 0 || valLen > MaxCollectionBytes+MaxValueWidth {
			break
		}
		recEnd := offset + int64(sw)
		key := string(slot[slotHeaderSize : slotHeaderSize+keyLen])
		if typ == 0 {
			if valLen != 0 {
				break
			}
			s.shardForKey(key).entries.Delete(key)
			offset = recEnd
			continue
		}
		chunks := (valLen + s.valueWidth - 1) / s.valueWidth
		val := make([]byte, 0, valLen)
		ok := true
		for c := 0; c < chunks; c++ {
			pos := offset + int64(c+1)*int64(sw)
			if pos+int64(sw) > size {
				ok = false
				break
			}
			if _, err := f.ReadAt(chunk, pos); err != nil {
				ok = false
				break
			}
			if chunk[snapStatusOffset] != 1 || ValueType(chunk[snapTypeOffset]) != TypeChunk {
				ok = false
				break
			}
			cl := int(binary.LittleEndian.Uint32(chunk[snapValLenOffset : snapValLenOffset+4]))
			if cl > s.valueWidth || len(val)+cl > valLen {
				ok = false
				break
			}
			val = append(val, chunk[slotHeaderSize+s.keyWidth:slotHeaderSize+s.keyWidth+cl]...)
			recEnd = pos + int64(sw)
		}
		if !ok || len(val) != valLen {
			break
		}
		if expire == 0 || expire > now {
			e := &Entry{Type: typ, ExpireAt: expire}
			bad := false
			switch typ {
			case TypeString:
				if len(val) > s.valueWidth {
					bad = true
				} else {
					e.Str = val
				}
			case TypeHash:
				h, csize, err := decodeHashCompact(val)
				if err != nil {
					bad = true
				} else {
					e.Hash, e.collSize = h, csize
				}
			case TypeList:
				l, csize, err := decodeList(val)
				if err != nil {
					bad = true
				} else {
					e.List, e.collSize = l, csize
				}
			case TypeSet:
				set, csize, err := decodeSetCompact(val)
				if err != nil {
					bad = true
				} else {
					e.Set, e.collSize = set, csize
				}
			case TypeZSet:
				zs, csize, err := decodeZSetSkiplist(val)
				if err != nil {
					bad = true
				} else {
					e.ZSet, e.collSize = zs, csize
				}
			case TypeStream:
				strm, csize, err := decodeStream(val)
				if err != nil {
					bad = true
				} else {
					e.Stream, e.collSize = strm, csize
				}
			default:
				bad = true
			}
			if bad {
				break
			}
			s.shardForKey(key).entries.Set(key, e)
		}
		offset = recEnd
	}
	if offset < size {
		if err := f.Truncate(offset); err != nil {
			_ = f.Close()
			return err
		}
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		_ = f.Close()
		return err
	}
	s.aofFile = f
	s.aofBytes = offset
	return nil
}

// WatchVersion returns the current mutation epoch and key version used by WATCH.
func (s *Store) WatchVersion(key string) (epoch, version uint64) {
	epoch = s.currentEpoch()
	sh := s.shardForKey(key)
	sh.mu.Lock()
	v, _ := sh.versions.Get(key)
	sh.mu.Unlock()
	return epoch, v
}

// TouchKeys bumps the per-key mutation version after a mutating command.
func (s *Store) TouchKeys(keys []string) {
	if len(keys) == 0 {
		return
	}
	unlock := s.lockShardsForStringKeys(keys)
	defer unlock()
	for _, k := range keys {
		sh := s.shardForKey(k)
		v, _ := sh.versions.Get(k)
		sh.versions.Set(k, v+1)
	}
}

// TouchAll bumps the global epoch (FLUSH/eviction/checkpoint invalidates all watches).
func (s *Store) TouchAll() {
	s.bumpEpoch()
}

func makeAOFHeader(keyWidth, valueWidth, slotWidth int) []byte {
	header := make([]byte, aofHeaderSize)
	copy(header[0:4], aofMagic)
	binary.LittleEndian.PutUint32(header[4:8], aofVersion)
	binary.LittleEndian.PutUint32(header[8:12], aofHeaderSize)
	binary.LittleEndian.PutUint32(header[12:16], uint32(keyWidth))
	binary.LittleEndian.PutUint32(header[16:20], uint32(valueWidth))
	binary.LittleEndian.PutUint32(header[20:24], uint32(slotWidth))
	return header
}

// RewriteAOF compacts the append-only log to one after-image record per live key.
func (s *Store) RewriteAOF() error {
	if !s.aofEnabled {
		return errors.New("append only file is not enabled")
	}
	s.aofMu.Lock()
	defer s.aofMu.Unlock()
	return s.rewriteAOFLocked()
}

func (s *Store) rewriteAOFLocked() error {
	type aofRow struct {
		key    []byte
		typ    ValueType
		expire int64
		val    []byte
	}
	now := s.nowMs()
	unlock := s.lockAllShards()
	rows := make([]aofRow, 0, s.entryCountAllLocked())
	var encErr error
	s.allEntriesForEach(func(sh *kvShard, k string, e *Entry) bool {
		if expired(e, now) {
			return true
		}
		val, err := s.encodeEntryValue(e)
		if err != nil {
			encErr = err
			return false
		}
		rows = append(rows, aofRow{key: []byte(k), typ: e.Type, expire: e.ExpireAt, val: cloneBytes(val)})
		return true
	})
	unlock()
	if encErr != nil {
		return encErr
	}
	sort.Slice(rows, func(i, j int) bool { return string(rows[i].key) < string(rows[j].key) })
	tmp := aofPath(s.dir) + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if err := writeAllFile(f, makeAOFHeader(s.keyWidth, s.valueWidth, s.slotWidth)); err != nil {
		_ = f.Close()
		return err
	}
	written := int64(aofHeaderSize)
	for _, row := range rows {
		rec := buildAOFRecord(s.slotWidth, s.keyWidth, s.valueWidth, row.key, row.typ, row.expire, row.val)
		if err := writeAllFile(f, rec); err != nil {
			_ = f.Close()
			return err
		}
		written += int64(len(rec))
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return err
	}
	if err := os.Rename(tmp, aofPath(s.dir)); err != nil {
		_ = f.Close()
		return err
	}
	if d, err := os.Open(s.dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	old := s.aofFile
	s.aofFile = f
	s.aofBytes = written
	if old != nil {
		_ = old.Close()
	}
	return nil
}

// SyncAOF forces the current AOF file to stable storage. In everysec mode the
// background ticker calls this once per interval, batching all appends since
// the previous sync into one group commit.
func (s *Store) SyncAOF() error {
	if !s.aofEnabled {
		return nil
	}
	s.aofMu.Lock()
	defer s.aofMu.Unlock()
	if s.aofFile == nil {
		return nil
	}
	err := s.aofFile.Sync()
	if err == nil {
		s.aofDirty = false
	}
	return err
}

// AppendAOFKeys appends fixed-width after-image records for the named keys
// (tombstones for absent/expired keys). With full sync policy it fsyncs before
// returning; with everysec/no it batches fsyncs in the background/relies on
// explicit SyncAOF or checkpoint.
func (s *Store) AppendAOFKeys(keys []string) error {
	if !s.aofEnabled || len(keys) == 0 {
		return nil
	}
	s.aofMu.Lock()
	defer s.aofMu.Unlock()
	s.mu.Lock()
	if s.closed || s.aofFile == nil {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	now := s.nowMs()
	seen := make(map[string]struct{}, len(keys))
	var buf []byte
	unlock := s.lockShardsForStringKeys(keys)
	for _, key := range keys {
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		sh := s.shardForKey(key)
		e, ok := sh.entries.Get(key)
		if !ok || expired(e, now) {
			buf = append(buf, buildAOFRecord(s.slotWidth, s.keyWidth, s.valueWidth, []byte(key), 0, 0, nil)...)
			continue
		}
		val, err := s.encodeEntryValue(e)
		if err != nil {
			unlock()
			return err
		}
		buf = append(buf, buildAOFRecord(s.slotWidth, s.keyWidth, s.valueWidth, []byte(key), e.Type, e.ExpireAt, val)...)
	}
	unlock()
	if err := writeAllFile(s.aofFile, buf); err != nil {
		return err
	}
	s.aofBytes += int64(len(buf))
	if s.aofSync == "full" {
		if err := s.aofFile.Sync(); err != nil {
			return err
		}
		s.aofDirty = false
	} else {
		s.aofDirty = true
	}
	if s.aofRewriteBytes > 0 && s.aofBytes > s.aofRewriteBytes {
		if err := s.rewriteAOFLocked(); err != nil {
			return err
		}
		s.aofDirty = true
		if s.aofSync == "full" {
			if err := s.aofFile.Sync(); err != nil {
				return err
			}
			s.aofDirty = false
		}
	}
	return nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.stopCh)
	s.mu.Unlock()
	s.wg.Wait()
	err := s.saveInternal()
	s.aofMu.Lock()
	if s.aofFile != nil {
		_ = s.aofFile.Sync()
		_ = s.aofFile.Close()
		s.aofFile = nil
	}
	s.aofMu.Unlock()
	s.mu.Lock()
	if s.lockFile != nil {
		_ = syscall.Flock(int(s.lockFile.Fd()), syscall.LOCK_UN)
		_ = s.lockFile.Close()
		s.lockFile = nil
	}
	s.mu.Unlock()
	return err
}

// ---- core key commands ----

type SetOptions struct {
	NX         bool
	XX         bool
	GET        bool
	KeepTTL    bool
	HasExpire  bool
	ExpireAtMs int64
}

// Set stores a string value. It returns the previous string value (if GET was
// requested), whether the key existed, and whether the write happened.
func (s *Store) Set(key, val []byte, opts SetOptions) (old []byte, oldOk bool, set bool, err error) {
	if err := s.checkKey(key); err != nil {
		return nil, false, false, err
	}
	if len(val) > s.valueWidth {
		return nil, false, false, fmt.Errorf("%w: value is %d bytes, slot allows %d", ErrValueTooLarge, len(val), s.valueWidth)
	}
	if opts.NX && opts.XX {
		return nil, false, false, errors.New("NX and XX options at the same time are not compatible")
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	k := string(key)
	e := s.liveLocked(sh, k)
	existed := e != nil
	if e != nil && e.Type == TypeString {
		old = e.Str
		oldOk = true
	} else if e != nil && opts.GET {
		// GET option on a non-string key is a type error in Redis.
		return nil, false, false, ErrWrongType
	}
	if opts.NX && existed {
		return old, oldOk, false, nil
	}
	if opts.XX && !existed {
		return old, oldOk, false, nil
	}
	var expire int64
	if opts.KeepTTL && existed {
		expire = e.ExpireAt
	} else if opts.HasExpire {
		expire = opts.ExpireAtMs
	}
	ne := &Entry{Type: TypeString, Str: cloneBytes(val), ExpireAt: expire}
	s.touchNewEntry(ne)
	sh.entries.Set(k, ne)
	return old, oldOk, true, nil
}

func (s *Store) Get(key []byte) ([]byte, bool, error) {
	if err := s.checkKey(key); err != nil {
		return nil, false, err
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, string(key))
	if e == nil {
		return nil, false, nil
	}
	if e.Type != TypeString {
		return nil, false, ErrWrongType
	}
	return e.Str, true, nil
}

func (s *Store) MSet(pairs [][2][]byte) error {
	for _, p := range pairs {
		if err := s.checkKey(p[0]); err != nil {
			return err
		}
		if len(p[1]) > s.valueWidth {
			return fmt.Errorf("%w: value is %d bytes, slot allows %d", ErrValueTooLarge, len(p[1]), s.valueWidth)
		}
	}
	keys := make([][]byte, len(pairs))
	for i := range pairs {
		keys[i] = pairs[i][0]
	}
	unlock := s.lockShardsForByteKeys(keys...)
	defer unlock()
	for _, p := range pairs {
		k := string(p[0])
		sh := s.shardForBytesUnlocked(p[0])
		sh.entries.Set(k, &Entry{Type: TypeString, Str: cloneBytes(p[1])})
	}
	return nil
}

func (s *Store) Del(keys [][]byte) (int64, error) {
	for _, key := range keys {
		if err := s.checkKey(key); err != nil {
			return 0, err
		}
	}
	unlock := s.lockShardsForByteKeys(keys...)
	defer unlock()
	var n int64
	for _, key := range keys {
		k := string(key)
		sh := s.shardForBytesUnlocked(key)
		if s.liveLocked(sh, k) != nil {
			sh.entries.Delete(k)
			n++
		}
	}
	return n, nil
}

func (s *Store) Exists(keys [][]byte) (int64, error) {
	for _, key := range keys {
		if err := s.checkKey(key); err != nil {
			return 0, err
		}
	}
	unlock := s.lockShardsForByteKeys(keys...)
	defer unlock()
	var n int64
	for _, key := range keys {
		sh := s.shardForBytesUnlocked(key)
		if s.liveLocked(sh, string(key)) != nil {
			n++
		}
	}
	return n, nil
}

// ObjectEncoding reports the in-memory encoding of a key for OBJECT ENCODING.
func (s *Store) ObjectEncoding(key []byte) (string, bool, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, string(key))
	if e == nil {
		return "", false, nil
	}
	switch e.Type {
	case TypeString:
		if _, err := strconv.ParseInt(string(e.Str), 10, 64); err == nil && strconv.FormatInt(mustParseInt64(e.Str), 10) == string(e.Str) {
			return "int", true, nil
		}
		if len(e.Str) <= 44 {
			return "embstr", true, nil
		}
		return "raw", true, nil
	case TypeHash:
		if e.Hash.isPacked() {
			return "listpack", true, nil
		}
		return "hashtable", true, nil
	case TypeList:
		if e.List.packed {
			return "listpack", true, nil
		}
		return "quicklist", true, nil
	case TypeSet:
		if e.Set.isPacked() {
			return "listpack", true, nil
		}
		return "hashtable", true, nil
	case TypeZSet:
		return "skiplist", true, nil
	case TypeStream:
		return "stream", true, nil
	}
	return "raw", true, nil
}

func mustParseInt64(b []byte) int64 {
	n, _ := strconv.ParseInt(string(b), 10, 64)
	return n
}

func (s *Store) Type(key []byte) (string, error) {
	if err := s.checkKey(key); err != nil {
		return "", err
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, string(key))
	if e == nil {
		return "none", nil
	}
	switch e.Type {
	case TypeString:
		return "string", nil
	case TypeHash:
		return "hash", nil
	case TypeList:
		return "list", nil
	case TypeSet:
		return "set", nil
	case TypeZSet:
		return "zset", nil
	case TypeStream:
		return "stream", nil
	}
	return "none", nil
}

func parseStrictInt64(b []byte) (int64, error) {
	if len(b) == 0 {
		return 0, ErrNotInteger
	}
	s := string(b)
	if strings.TrimSpace(s) != s {
		return 0, ErrNotInteger
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, ErrNotInteger
	}
	return n, nil
}

func (s *Store) IncrBy(key []byte, delta int64) (int64, error) {
	if err := s.checkKey(key); err != nil {
		return 0, err
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	k := string(key)
	e := s.liveLocked(sh, k)
	var old int64
	if e != nil {
		if e.Type != TypeString {
			return 0, ErrWrongType
		}
		v, err := parseStrictInt64(e.Str)
		if err != nil {
			return 0, err
		}
		old = v
	}
	if (delta > 0 && old > math.MaxInt64-delta) || (delta < 0 && old < math.MinInt64-delta) {
		return 0, ErrOverflow
	}
	n := old + delta
	buf := []byte(strconv.FormatInt(n, 10))
	if len(buf) > s.valueWidth {
		return 0, ErrValueTooLarge
	}
	if e == nil {
		sh.entries.Set(k, &Entry{Type: TypeString, Str: buf})
	} else {
		e.Str = buf
	}
	return n, nil
}

func (s *Store) Expire(key []byte, atMs int64) (bool, error) {
	if err := s.checkKey(key); err != nil {
		return false, err
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	k := string(key)
	e := s.liveLocked(sh, k)
	if e == nil {
		return false, nil
	}
	if atMs <= s.nowMs() {
		sh.entries.Delete(k)
		return true, nil
	}
	e.ExpireAt = atMs
	return true, nil
}

func (s *Store) TTLms(key []byte) (int64, int, error) {
	if err := s.checkKey(key); err != nil {
		return 0, -2, err
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, string(key))
	if e == nil {
		return 0, -2, nil
	}
	if e.ExpireAt == 0 {
		return 0, -1, nil
	}
	rem := e.ExpireAt - s.nowMs()
	if rem < 0 {
		rem = 0
	}
	return rem, 0, nil
}

func (s *Store) Persist(key []byte) (bool, error) {
	if err := s.checkKey(key); err != nil {
		return false, err
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, string(key))
	if e == nil || e.ExpireAt == 0 {
		return false, nil
	}
	e.ExpireAt = 0
	return true, nil
}

// ---- hash commands ----

func (s *Store) hashEntryLocked(sh *kvShard, key []byte, create bool) (*Entry, error) {
	if err := s.checkKey(key); err != nil {
		return nil, err
	}
	k := string(key)
	e := s.liveLocked(sh, k)
	if e == nil {
		if !create {
			return nil, nil
		}
		e = &Entry{Type: TypeHash, Hash: newCompactHash(), collSize: 4}
		sh.entries.Set(k, e)
		return e, nil
	}
	if e.Type != TypeHash {
		return nil, ErrWrongType
	}
	return e, nil
}

func (s *Store) HSet(key []byte, pairs [][2][]byte) (int64, error) {
	if len(pairs) == 0 {
		return 0, nil
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.hashEntryLocked(sh, key, true)
	if err != nil {
		return 0, err
	}
	undoList := make([]hashUndo, 0, len(pairs))
	undoIdx := map[string]int{}
	var added int64
	startSize := e.collSize
	for _, p := range pairs {
		field := string(p[0])
		if _, ok := undoIdx[field]; !ok {
			undoIdx[field] = len(undoList)
			if old, ok := e.Hash.Get(field); ok {
				undoList = append(undoList, hashUndo{field: field, existed: true, old: old})
			} else {
				undoList = append(undoList, hashUndo{field: field, existed: false})
			}
		}
		val := cloneBytes(p[1])
		if old, ok := e.Hash.Get(field); ok {
			delta := len(val) - len(old)
			if e.collSize+delta > MaxCollectionBytes {
				s.rollbackHash(e, undoList, startSize)
				if e.Hash.Len() == 0 {
					sh.entries.Delete(string(key))
				}
				return 0, ErrValueTooLarge
			}
			e.Hash.Set(field, val)
			e.collSize += delta
		} else {
			delta := 4 + len(field) + 4 + len(val)
			if e.collSize+delta > MaxCollectionBytes {
				s.rollbackHash(e, undoList, startSize)
				if e.Hash.Len() == 0 {
					sh.entries.Delete(string(key))
				}
				return 0, ErrValueTooLarge
			}
			e.Hash.Set(field, val)
			e.collSize += delta
			added++
		}
	}
	return added, nil
}

type hashUndo struct {
	field   string
	existed bool
	old     []byte
}

func (s *Store) rollbackHash(e *Entry, undoList []hashUndo, startSize int) {
	for _, u := range undoList {
		if u.existed {
			e.Hash.Set(u.field, u.old)
		} else {
			e.Hash.Delete(u.field)
		}
	}
	e.collSize = startSize
}

func (s *Store) HGet(key, field []byte) ([]byte, bool, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.hashEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return nil, false, err
	}
	v, ok := e.Hash.Get(string(field))
	return v, ok, nil
}

func (s *Store) HDel(key []byte, fields [][]byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.hashEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, err
	}
	var n int64
	for _, f := range fields {
		fk := string(f)
		if old, ok := e.Hash.Delete(fk); ok {
			e.collSize -= 4 + len(fk) + 4 + len(old)
			n++
		}
	}
	if e.Hash.Len() == 0 {
		sh.entries.Delete(string(key))
	}
	return n, nil
}

func (s *Store) HGetAll(key []byte) ([][2][]byte, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.hashEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return nil, err
	}
	fieldMap := make(map[string][]byte, e.Hash.Len())
	fields := make([]string, 0, e.Hash.Len())
	e.Hash.ForEach(func(f string, v []byte) bool {
		fields = append(fields, f)
		fieldMap[f] = v
		return true
	})
	sort.Strings(fields)
	out := make([][2][]byte, 0, len(fields))
	for _, f := range fields {
		out = append(out, [2][]byte{[]byte(f), fieldMap[f]})
	}
	return out, nil
}

func (s *Store) HKeys(key []byte) ([][]byte, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.hashEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return nil, err
	}
	keys := make([]string, 0, e.Hash.Len())
	e.Hash.ForEach(func(f string, _ []byte) bool {
		keys = append(keys, f)
		return true
	})
	sort.Strings(keys)
	out := make([][]byte, len(keys))
	for i, k := range keys {
		out[i] = []byte(k)
	}
	return out, nil
}

func (s *Store) HVals(key []byte) ([][]byte, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.hashEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return nil, err
	}
	valMap := make(map[string][]byte, e.Hash.Len())
	keys := make([]string, 0, e.Hash.Len())
	e.Hash.ForEach(func(f string, v []byte) bool {
		keys = append(keys, f)
		valMap[f] = v
		return true
	})
	sort.Strings(keys)
	out := make([][]byte, len(keys))
	for i, k := range keys {
		out[i] = valMap[k]
	}
	return out, nil
}

func (s *Store) HExists(key, field []byte) (bool, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.hashEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return false, err
	}
	_, ok := e.Hash.Get(string(field))
	return ok, nil
}

func (s *Store) HLen(key []byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.hashEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, err
	}
	return int64(e.Hash.Len()), nil
}

func (s *Store) HIncrBy(key, field []byte, delta int64) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.hashEntryLocked(sh, key, true)
	if err != nil {
		return 0, err
	}
	fk := string(field)
	var old int64
	oldBytes, ok := e.Hash.Get(fk)
	if ok {
		old, err = parseStrictInt64(oldBytes)
		if err != nil {
			return 0, err
		}
	}
	if (delta > 0 && old > math.MaxInt64-delta) || (delta < 0 && old < math.MinInt64-delta) {
		return 0, ErrOverflow
	}
	n := old + delta
	newVal := []byte(strconv.FormatInt(n, 10))
	var deltaSize int
	if ok {
		deltaSize = len(newVal) - len(oldBytes)
	} else {
		deltaSize = 4 + len(fk) + 4 + len(newVal)
	}
	if e.collSize+deltaSize > MaxCollectionBytes {
		if e.Hash.Len() == 0 {
			sh.entries.Delete(string(key))
		}
		return 0, ErrValueTooLarge
	}
	e.Hash.Set(fk, newVal)
	e.collSize += deltaSize
	return n, nil
}

// ---- list commands ----

func (s *Store) listEntryLocked(sh *kvShard, key []byte, create bool) (*Entry, error) {
	if err := s.checkKey(key); err != nil {
		return nil, err
	}
	k := string(key)
	e := s.liveLocked(sh, k)
	if e == nil {
		if !create {
			return nil, nil
		}
		e = &Entry{Type: TypeList, collSize: 4}
		sh.entries.Set(k, e)
		return e, nil
	}
	if e.Type != TypeList {
		return nil, ErrWrongType
	}
	return e, nil
}

func (s *Store) LPush(key []byte, elems [][]byte, left bool) (int64, error) {
	if len(elems) == 0 {
		return 0, nil
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.listEntryLocked(sh, key, true)
	if err != nil {
		return 0, err
	}
	var delta int
	for _, el := range elems {
		delta += 4 + len(el)
	}
	if e.collSize+delta > MaxCollectionBytes {
		if e.List.len() == 0 {
			sh.entries.Delete(string(key))
		}
		return 0, ErrValueTooLarge
	}
	for _, el := range elems {
		c := cloneBytes(el)
		if left {
			e.List.pushFront(c)
		} else {
			e.List.pushBack(c)
		}
	}
	e.collSize += delta
	return int64(e.List.len()), nil
}

func (s *Store) LPop(key []byte, right bool) ([]byte, bool, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.listEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return nil, false, err
	}
	var out []byte
	var ok bool
	if right {
		out, ok = e.List.popBack()
	} else {
		out, ok = e.List.popFront()
	}
	if !ok {
		return nil, false, nil
	}
	e.collSize -= 4 + len(out)
	if e.List.len() == 0 {
		sh.entries.Delete(string(key))
	}
	return out, true, nil
}

func (s *Store) LLen(key []byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.listEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, err
	}
	return int64(e.List.len()), nil
}

func (s *Store) LRange(key []byte, start, stop int64) ([][]byte, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.listEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return nil, err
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
		return nil, nil
	}
	out := make([][]byte, 0, stop-start+1)
	for i := start; i <= stop; i++ {
		out = append(out, e.List.at(int(i)))
	}
	return out, nil
}

// ---- set commands ----

func (s *Store) setEntryLocked(sh *kvShard, key []byte, create bool) (*Entry, error) {
	if err := s.checkKey(key); err != nil {
		return nil, err
	}
	k := string(key)
	e := s.liveLocked(sh, k)
	if e == nil {
		if !create {
			return nil, nil
		}
		e = &Entry{Type: TypeSet, Set: newCompactSet(), collSize: 4}
		sh.entries.Set(k, e)
		return e, nil
	}
	if e.Type != TypeSet {
		return nil, ErrWrongType
	}
	return e, nil
}

func (s *Store) SAdd(key []byte, members [][]byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.setEntryLocked(sh, key, true)
	if err != nil {
		return 0, err
	}
	startSize := e.collSize
	var added int64
	var changed []string
	for _, m := range members {
		mk := string(m)
		if e.Set.Contains(mk) {
			continue
		}
		delta := 4 + len(mk)
		if e.collSize+delta > MaxCollectionBytes {
			for _, c := range changed {
				e.Set.Remove(c)
			}
			e.collSize = startSize
			if e.Set.Len() == 0 {
				sh.entries.Delete(string(key))
			}
			return 0, ErrValueTooLarge
		}
		e.Set.Add(mk)
		e.collSize += delta
		changed = append(changed, mk)
		added++
	}
	return added, nil
}

func (s *Store) SRem(key []byte, members [][]byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.setEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, err
	}
	var n int64
	for _, m := range members {
		mk := string(m)
		if e.Set.Remove(mk) {
			e.collSize -= 4 + len(mk)
			n++
		}
	}
	if e.Set.Len() == 0 {
		sh.entries.Delete(string(key))
	}
	return n, nil
}

func (s *Store) SIsMember(key, member []byte) (bool, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.setEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return false, err
	}
	return e.Set.Contains(string(member)), nil
}

func (s *Store) SMembers(key []byte) ([][]byte, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.setEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return nil, err
	}
	members := make([]string, 0, e.Set.Len())
	e.Set.ForEach(func(m string) bool {
		members = append(members, m)
		return true
	})
	sort.Strings(members)
	out := make([][]byte, len(members))
	for i, m := range members {
		out[i] = []byte(m)
	}
	return out, nil
}

func (s *Store) SCard(key []byte) (int64, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.setEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return 0, err
	}
	return int64(e.Set.Len()), nil
}

// SPop removes and returns one or up to count members from a set.
func (s *Store) SPop(key []byte, count int, hasCount bool) ([][]byte, bool, error) {
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, err := s.setEntryLocked(sh, key, false)
	if err != nil || e == nil {
		return nil, false, err
	}
	if hasCount && count <= 0 {
		return nil, true, nil
	}
	take := 1
	if hasCount {
		take = count
	}
	out := make([][]byte, 0, take)
	var candidates []string
	e.Set.ForEach(func(m string) bool {
		candidates = append(candidates, m)
		return true
	})
	sort.Strings(candidates)
	for _, m := range candidates {
		if len(out) >= take {
			break
		}
		if e.Set.Remove(m) {
			e.collSize -= 4 + len(m)
			out = append(out, []byte(m))
		}
	}
	if e.Set.Len() == 0 {
		sh.entries.Delete(string(key))
	}
	return out, true, nil
}

func (s *Store) Append(key, suffix []byte) (int64, error) {
	if err := s.checkKey(key); err != nil {
		return 0, err
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	k := string(key)
	e := s.liveLocked(sh, k)
	if e != nil && e.Type != TypeString {
		return 0, ErrWrongType
	}
	oldLen := 0
	var expire int64
	if e != nil {
		oldLen = len(e.Str)
		expire = e.ExpireAt
	}
	if oldLen+len(suffix) > s.valueWidth {
		return 0, fmt.Errorf("%w: appended value is %d bytes, slot allows %d", ErrValueTooLarge, oldLen+len(suffix), s.valueWidth)
	}
	nv := make([]byte, oldLen+len(suffix))
	if e != nil {
		copy(nv, e.Str)
	}
	copy(nv[oldLen:], suffix)
	sh.entries.Set(k, &Entry{Type: TypeString, Str: nv, ExpireAt: expire})
	return int64(len(nv)), nil
}

func (s *Store) Rename(oldKey, newKey []byte) error {
	if err := s.checkKey(oldKey); err != nil {
		return err
	}
	if err := s.checkKey(newKey); err != nil {
		return err
	}
	unlock := s.lockTwoKeys(oldKey, newKey)
	defer unlock()
	ok := string(oldKey)
	nk := string(newKey)
	shOld := s.shardForBytesUnlocked(oldKey)
	shNew := s.shardForBytesUnlocked(newKey)
	e := s.liveLocked(shOld, ok)
	if e == nil {
		return errors.New("no such key")
	}
	if ok != nk {
		shOld.entries.Delete(ok)
		shNew.entries.Set(nk, e)
	}
	return nil
}

// ---- database-wide commands ----

func (s *Store) Keys(pattern []byte) [][]byte {
	unlock := s.lockAllShards()
	defer unlock()
	now := s.nowMs()
	keys := make([]string, 0, s.entryCountAllLocked())
	for _, sh := range s.shards {
		var dead []string
		sh.entries.ForEach(func(k string, e *Entry) bool {
			if expired(e, now) {
				dead = append(dead, k)
				return true
			}
			if matchPattern(pattern, []byte(k)) {
				keys = append(keys, k)
			}
			return true
		})
		for _, k := range dead {
			sh.entries.Delete(k)
		}
	}
	sort.Strings(keys)
	out := make([][]byte, len(keys))
	for i, k := range keys {
		out[i] = []byte(k)
	}
	return out
}

func (s *Store) DbSize() int {
	now := s.nowMs()
	n := 0
	for _, sh := range s.shards {
		sh.mu.Lock()
		var dead []string
		sh.entries.ForEach(func(k string, e *Entry) bool {
			if expired(e, now) {
				dead = append(dead, k)
				return true
			}
			n++
			return true
		})
		for _, k := range dead {
			sh.entries.Delete(k)
		}
		sh.mu.Unlock()
	}
	return n
}

func (s *Store) Flush() {
	unlock := s.lockAllShards()
	defer unlock()
	for _, sh := range s.shards {
		sh.entries.Clear()
	}
}

// matchPattern implements Redis glob matching for KEYS/SCAN: *, ?, [abc], [^a], \x.
func MatchPattern(pattern, str []byte) bool { return matchPattern(pattern, str) }

func matchPattern(pattern, str []byte) bool {
	return matchGlob(pattern, str)
}

func matchGlob(p, s []byte) bool {
	pi, si := 0, 0
	starP, starS := -1, -1
	for si < len(s) {
		if pi < len(p) {
			switch p[pi] {
			case '*':
				starP = pi
				starS = si
				pi++
				continue
			case '?':
				pi++
				si++
				continue
			case '\\':
				if pi+1 < len(p) {
					if p[pi+1] == s[si] {
						pi += 2
						si++
						continue
					}
					goto backtrack
				}
				pi++
				continue
			case '[':
				end := pi + 1
				for end < len(p) && p[end] != ']' {
					end++
				}
				if end < len(p) {
					matched := false
					j := pi + 1
					neg := false
					if j < end && p[j] == '^' {
						neg = true
						j++
					}
					for j < end {
						if j+2 < end && p[j+1] == '-' {
							if s[si] >= p[j] && s[si] <= p[j+2] {
								matched = true
							}
							j += 3
							continue
						}
						if p[j] == s[si] {
							matched = true
						}
						j++
					}
					if neg {
						matched = !matched
					}
					if matched {
						pi = end + 1
						si++
						continue
					}
					goto backtrack
				}
				if s[si] == '[' {
					pi++
					si++
					continue
				}
				goto backtrack
			default:
				if p[pi] == s[si] {
					pi++
					si++
					continue
				}
				goto backtrack
			}
		}
	backtrack:
		if starP >= 0 {
			pi = starP + 1
			starS++
			si = starS
			continue
		}
		return false
	}
	for pi < len(p) && p[pi] == '*' {
		pi++
	}
	return pi == len(p)
}
