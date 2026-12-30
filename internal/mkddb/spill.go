package mkddb

import (
	"bufio"
	"container/heap"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
)

// SetQueryMemoryBudget configures the per-query intermediate relation memory
// budget in bytes. When exceeded, sort and hash-join build sides spill to
// temporary files under the database directory. 0 disables spilling.
func (db *DB) SetQueryMemoryBudget(limit int64) {
	if limit < 0 {
		limit = 0
	}
	db.queryMemoryBudget = limit
}

// QueryMemoryBudget returns the configured per-query memory budget.
func (db *DB) QueryMemoryBudget() int64 { return db.queryMemoryBudget }

// QuerySpillStats reports the number of spill run files written and total
// logical bytes spilled since Open.
func (db *DB) QuerySpillStats() (spills int64, bytes int64) {
	if db == nil || db.core == nil {
		return 0, 0
	}
	return db.core.querySpills.Load(), db.core.querySpilledBytes.Load()
}

func approxValueBytes(v any) int64 {
	switch x := v.(type) {
	case nil:
		return 8
	case string:
		return int64(len(x)) + 16
	case []byte:
		return int64(len(x)) + 16
	default:
		_ = x
		return 16
	}
}

func approxRowBytes(row []any) int64 {
	total := int64(24)
	for _, v := range row {
		total += approxValueBytes(v)
	}
	return total
}

func approxRelationBytes(rel *relation) int64 {
	if rel == nil {
		return 0
	}
	var total int64 = 64
	for _, row := range rel.rows {
		total += approxRowBytes(row)
	}
	return total
}

func (db *DB) nextSpillPath() string {
	dir := filepath.Join(db.dir, "tmp", "spill")
	_ = os.MkdirAll(dir, 0o755)
	seq := db.core.spillSeq.Add(1)
	return filepath.Join(dir, fmt.Sprintf("q-%d-%d.spill", db.ownerID, seq))
}

func appendSpillValue(buf []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(buf, 0)
	case int:
		buf = append(buf, 1)
		return binary.LittleEndian.AppendUint64(buf, uint64(int64(x)))
	case int8:
		buf = append(buf, 1)
		return binary.LittleEndian.AppendUint64(buf, uint64(int64(x)))
	case int16:
		buf = append(buf, 1)
		return binary.LittleEndian.AppendUint64(buf, uint64(int64(x)))
	case int32:
		buf = append(buf, 1)
		return binary.LittleEndian.AppendUint64(buf, uint64(int64(x)))
	case int64:
		buf = append(buf, 1)
		return binary.LittleEndian.AppendUint64(buf, uint64(x))
	case uint:
		buf = append(buf, 6)
		return binary.LittleEndian.AppendUint64(buf, uint64(x))
	case uint8:
		buf = append(buf, 6)
		return binary.LittleEndian.AppendUint64(buf, uint64(x))
	case uint16:
		buf = append(buf, 6)
		return binary.LittleEndian.AppendUint64(buf, uint64(x))
	case uint32:
		buf = append(buf, 6)
		return binary.LittleEndian.AppendUint64(buf, uint64(x))
	case uint64:
		buf = append(buf, 6)
		return binary.LittleEndian.AppendUint64(buf, x)
	case float32:
		buf = append(buf, 2)
		return binary.LittleEndian.AppendUint64(buf, mathFloat64bits(float64(x)))
	case float64:
		buf = append(buf, 2)
		return binary.LittleEndian.AppendUint64(buf, mathFloat64bits(x))
	case bool:
		if x {
			return append(buf, 5, 1)
		}
		return append(buf, 5, 0)
	case string:
		buf = append(buf, 3)
		buf = binary.AppendUvarint(buf, uint64(len(x)))
		return append(buf, x...)
	case []byte:
		buf = append(buf, 4)
		buf = binary.AppendUvarint(buf, uint64(len(x)))
		return append(buf, x...)
	default:
		s := fmt.Sprint(x)
		buf = append(buf, 3)
		buf = binary.AppendUvarint(buf, uint64(len(s)))
		return append(buf, s...)
	}
}

func mathFloat64bits(f float64) uint64 { return math.Float64bits(f) }

func decodeSpillValue(b []byte, off int) (any, int, error) {
	if off >= len(b) {
		return nil, off, io.ErrUnexpectedEOF
	}
	tag := b[off]
	off++
	switch tag {
	case 0:
		return nil, off, nil
	case 1:
		if off+8 > len(b) {
			return nil, off, io.ErrUnexpectedEOF
		}
		return int64(binary.LittleEndian.Uint64(b[off:])), off + 8, nil
	case 2:
		if off+8 > len(b) {
			return nil, off, io.ErrUnexpectedEOF
		}
		u := binary.LittleEndian.Uint64(b[off:])
		return math.Float64frombits(u), off + 8, nil
	case 3, 4:
		n, k := binary.Uvarint(b[off:])
		if k <= 0 || off+k+int(n) > len(b) {
			return nil, off, io.ErrUnexpectedEOF
		}
		off += k
		raw := b[off : off+int(n)]
		if tag == 3 {
			return string(raw), off + int(n), nil
		}
		cp := make([]byte, len(raw))
		copy(cp, raw)
		return cp, off + int(n), nil
	case 5:
		if off >= len(b) {
			return nil, off, io.ErrUnexpectedEOF
		}
		v := b[off] != 0
		return v, off + 1, nil
	case 6:
		if off+8 > len(b) {
			return nil, off, io.ErrUnexpectedEOF
		}
		return binary.LittleEndian.Uint64(b[off:]), off + 8, nil
	}
	return nil, off, fmt.Errorf("unknown spill value tag %d", tag)
}

func encodeSpillRow(row []any) []byte {
	buf := make([]byte, 0, len(row)*10+4)
	buf = binary.AppendUvarint(buf, uint64(len(row)))
	for _, v := range row {
		buf = appendSpillValue(buf, v)
	}
	return buf
}

func decodeSpillRow(buf []byte) ([]any, error) {
	n, k := binary.Uvarint(buf)
	if k <= 0 {
		return nil, io.ErrUnexpectedEOF
	}
	off := k
	row := make([]any, 0, n)
	for i := uint64(0); i < n; i++ {
		v, next, err := decodeSpillValue(buf, off)
		if err != nil {
			return nil, err
		}
		row = append(row, v)
		off = next
	}
	return row, nil
}

func writeSpillRecord(w *bufio.Writer, rec []byte) error {
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(rec)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(rec)
	return err
}

func readSpillRecord(r *bufio.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.LittleEndian.Uint32(hdr[:])
	if n > 1<<30 {
		return nil, fmt.Errorf("corrupt spill record size %d", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// spillRowsToFile writes rows to a temporary spill file and returns its path.
func (db *DB) spillRowsToFile(rows [][]any) (string, error) {
	path := db.nextSpillPath()
	f, err := os.Create(path)
	if err != nil {
		return "", err
	}
	bw := bufio.NewWriterSize(f, 64*1024)
	var written int64
	for _, row := range rows {
		rec := encodeSpillRow(row)
		if err := writeSpillRecord(bw, rec); err != nil {
			f.Close()
			os.Remove(path)
			return "", err
		}
		written += int64(len(rec))
	}
	if err := bw.Flush(); err != nil {
		f.Close()
		os.Remove(path)
		return "", err
	}
	if err := f.Close(); err != nil {
		os.Remove(path)
		return "", err
	}
	db.core.querySpills.Add(1)
	db.core.querySpilledBytes.Add(written)
	return path, nil
}

func (db *DB) iterateSpilledRows(path string, fn func(idx int, row []any) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 64*1024)
	idx := 0
	for {
		rec, err := readSpillRecord(br)
		if errorsIsEOF(err) {
			return nil
		}
		if err != nil {
			return err
		}
		row, err := decodeSpillRow(rec)
		if err != nil {
			return err
		}
		if err := fn(idx, row); err != nil {
			return err
		}
		idx++
	}
}

func errorsIsEOF(err error) bool { return err == io.EOF }

func compareSortKeys(ka, kb []any, colls []string, desc []bool) int {
	for i := range desc {
		var a, b any
		if i < len(ka) {
			a = ka[i]
		}
		if i < len(kb) {
			b = kb[i]
		}
		if a == nil && b == nil {
			continue
		}
		if a == nil {
			if desc[i] {
				return 1
			}
			return -1
		}
		if b == nil {
			if desc[i] {
				return -1
			}
			return 1
		}
		coll := "utf8mb4_general_ci"
		if i < len(colls) && colls[i] != "" {
			coll = colls[i]
		}
		cmp, hasNull, err := compareSQLWithCollation(a, b, coll)
		if err != nil {
			return 0
		}
		if hasNull {
			if a == nil && b == nil {
				continue
			}
			if a == nil {
				if desc[i] {
					return 1
				}
				return -1
			}
			if desc[i] {
				return -1
			}
			return 1
		}
		if cmp == 0 {
			continue
		}
		if desc[i] {
			return -cmp
		}
		return cmp
	}
	return 0
}

type extSortRecord struct {
	orig int
	vals []any
	keys []any
}

type extSortRun struct {
	f    *os.File
	br   *bufio.Reader
	rec  extSortRecord
	eof  bool
	run  int
	cols []string
	desc []bool
}

type extSortHeap []*extSortRun

func (h extSortHeap) Len() int { return len(h) }
func (h extSortHeap) Less(i, j int) bool {
	cmp := compareSortKeys(h[i].rec.keys, h[j].rec.keys, h[i].cols, h[i].desc)
	if cmp != 0 {
		return cmp < 0
	}
	return h[i].rec.orig < h[j].rec.orig
}
func (h extSortHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *extSortHeap) Push(x any)   { *h = append(*h, x.(*extSortRun)) }
func (h *extSortHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func readExtSortRecord(run *extSortRun) error {
	rec, err := readSpillRecord(run.br)
	if err == io.EOF {
		run.eof = true
		return nil
	}
	if err != nil {
		return err
	}
	off := 0
	if off >= len(rec) {
		return io.ErrUnexpectedEOF
	}
	orig, k := binary.Uvarint(rec[off:])
	if k <= 0 {
		return io.ErrUnexpectedEOF
	}
	off += k
	run.rec.orig = int(orig)
	if off >= len(rec) {
		return io.ErrUnexpectedEOF
	}
	nv, k := binary.Uvarint(rec[off:])
	if k <= 0 {
		return io.ErrUnexpectedEOF
	}
	off += k
	vals := make([]any, 0, nv)
	for i := uint64(0); i < nv; i++ {
		v, next, err := decodeSpillValue(rec, off)
		if err != nil {
			return err
		}
		off = next
		vals = append(vals, v)
	}
	if off >= len(rec) {
		return io.ErrUnexpectedEOF
	}
	nk, k := binary.Uvarint(rec[off:])
	if k <= 0 {
		return io.ErrUnexpectedEOF
	}
	off += k
	keys := make([]any, 0, nk)
	for i := uint64(0); i < nk; i++ {
		v, next, err := decodeSpillValue(rec, off)
		if err != nil {
			return err
		}
		off = next
		keys = append(keys, v)
	}
	run.rec.vals = vals
	run.rec.keys = keys
	return nil
}

func encodeExtSortRecord(orig int, vals, keys []any) []byte {
	buf := make([]byte, 0, 32)
	buf = binary.AppendUvarint(buf, uint64(orig))
	buf = binary.AppendUvarint(buf, uint64(len(vals)))
	for _, v := range vals {
		buf = appendSpillValue(buf, v)
	}
	buf = binary.AppendUvarint(buf, uint64(len(keys)))
	for _, v := range keys {
		buf = appendSpillValue(buf, v)
	}
	return buf
}

// externalSortRowsOrder performs an external merge sort over projected rows
// when the estimated materialized size exceeds budget.
func (db *DB) externalSortRowsOrder(vals, keys [][]any, colls []string, desc []bool, budget int64) ([][]any, error) {
	n := len(vals)
	if n == 0 || budget <= 0 {
		return vals, nil
	}
	var totalBytes int64
	for i := range vals {
		totalBytes += approxRowBytes(vals[i]) + approxRowBytes(keys[i]) + 32
	}
	avg := totalBytes/int64(n) + 1
	runCap := budget / avg
	if runCap < 8 {
		runCap = 8
	}
	if runCap > int64(n) {
		runCap = int64(n)
	}
	var runPaths []string
	defer func() {
		for _, p := range runPaths {
			_ = os.Remove(p)
		}
	}()
	// Write sorted runs.
	for start := 0; start < n; start += int(runCap) {
		end := start + int(runCap)
		if end > n {
			end = n
		}
		order := make([]int, end-start)
		for i := range order {
			order[i] = start + i
		}
		sort.SliceStable(order, func(i, j int) bool {
			ai, aj := order[i], order[j]
			cmp := compareSortKeys(keys[ai], keys[aj], colls, desc)
			if cmp != 0 {
				return cmp < 0
			}
			return ai < aj
		})
		path := db.nextSpillPath()
		f, err := os.Create(path)
		if err != nil {
			return nil, err
		}
		bw := bufio.NewWriterSize(f, 64*1024)
		var written int64
		for _, idx := range order {
			rec := encodeExtSortRecord(idx, vals[idx], keys[idx])
			if err := writeSpillRecord(bw, rec); err != nil {
				f.Close()
				runPaths = append(runPaths, path)
				return nil, err
			}
			written += int64(len(rec))
		}
		if err := bw.Flush(); err != nil {
			f.Close()
			runPaths = append(runPaths, path)
			return nil, err
		}
		if err := f.Close(); err != nil {
			runPaths = append(runPaths, path)
			return nil, err
		}
		runPaths = append(runPaths, path)
		db.core.querySpills.Add(1)
		db.core.querySpilledBytes.Add(written)
	}
	// K-way merge.
	runs := make([]*extSortRun, 0, len(runPaths))
	h := &extSortHeap{}
	defer func() {
		for _, r := range runs {
			if r.f != nil {
				_ = r.f.Close()
			}
		}
	}()
	for ri, path := range runPaths {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		run := &extSortRun{f: f, br: bufio.NewReaderSize(f, 64*1024), run: ri, cols: colls, desc: desc}
		runs = append(runs, run)
		if err := readExtSortRecord(run); err != nil {
			return nil, err
		}
		if !run.eof {
			*h = append(*h, run)
		}
	}
	heap.Init(h)
	outRows := make([][]any, 0, n)
	for h.Len() > 0 {
		run := heap.Pop(h).(*extSortRun)
		outRows = append(outRows, run.rec.vals)
		if err := readExtSortRecord(run); err != nil {
			return nil, err
		}
		if !run.eof {
			heap.Push(h, run)
		}
	}
	return outRows, nil
}
