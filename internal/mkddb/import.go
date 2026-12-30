package mkddb

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
)

// ImportCSV streams CSV rows (first row is a header) into one WAL transaction.
// The hot path parses simple unquoted lines directly into a reused fixed-width
// row buffer; quoted lines fall back to encoding/csv.
func (db *DB) ImportCSV(tableName string, r io.Reader) (Result, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	t, err := db.table(tableName)
	if err != nil {
		return Result{}, err
	}
	// Hold applyMu across the whole import so WAL frames, row apply and index
	// maintenance share one critical section with other writers.
	t.applyMu.Lock()
	defer t.applyMu.Unlock()
	s := t.Schema
	br := bufio.NewReaderSize(r, 4<<20)
	lr := &csvLineReader{br: br}

	headerLine, err := lr.next()
	if err != nil {
		return Result{}, fmt.Errorf("read CSV header: %w", err)
	}
	headerFields, err := splitCSVLine(headerLine)
	if err != nil {
		return Result{}, fmt.Errorf("parse CSV header: %w", err)
	}
	fieldForCol := make([]int, len(s.Columns))
	for i := range fieldForCol {
		fieldForCol[i] = -1
	}
	for i, h := range headerFields {
		name := strings.ToLower(strings.TrimSpace(string(h)))
		ci := s.ColumnIndex(name)
		if ci < 0 {
			return Result{}, fmt.Errorf("CSV header column %q not in table %s", string(h), s.Name)
		}
		fieldForCol[ci] = i
	}
	for ci, c := range s.Columns {
		if fieldForCol[ci] < 0 && !c.Nullable && !c.AutoIncrement {
			return Result{}, fmt.Errorf("CSV header missing required column %q", c.Name)
		}
	}

	tx, err := t.beginTxnStaged(true)
	if err != nil {
		return Result{}, err
	}
	rollback := func(e error) (Result, error) {
		_ = tx.Rollback()
		return Result{}, e
	}

	baseSlot := t.SlotCount()
	alloc := newSlotAllocator(t, db.effectiveBackfillRow(s))
	indexed := indexedColumns(s)
	var pendingIdx map[string]map[string]bool
	if len(indexed) > 0 {
		pendingIdx = map[string]map[string]bool{}
	}
	type idxAdd struct {
		colName string
		key     []byte
		slot    uint64
	}
	var idxAdds []idxAdd
	var importedSlots []uint64
	type compGroupImport struct {
		group   []string
		cols    []int
		idx     *CompositeHashIndex
		pending map[string]uint64
		adds    []struct {
			key  []byte
			slot uint64
		}
	}
	var compGroups []compGroupImport
	for _, group := range compositeUniqueGroups(s) {
		idx, cerr := db.compositeIndexForLocked(s, group)
		if cerr != nil {
			return rollback(cerr)
		}
		if idx == nil {
			continue
		}
		cols := make([]int, len(group))
		okCols := true
		for i, cn := range group {
			ci := s.ColumnIndex(strings.ToLower(cn))
			if ci < 0 {
				okCols = false
				break
			}
			cols[i] = ci
		}
		if !okCols {
			continue
		}
		compGroups = append(compGroups, compGroupImport{group: group, cols: cols, idx: idx, pending: map[string]uint64{}})
	}
	var count int64
	var lastID int64

	pkColIdx := -1
	if s.PrimaryKey != "" {
		pkColIdx = s.ColumnIndex(s.PrimaryKey)
	}
	row := make([]byte, s.RowWidth)
	fieldsBuf := make([][]byte, 0, 16)

	for rowNum := 1; ; rowNum++ {
		line, err := lr.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return rollback(fmt.Errorf("CSV row %d: read error: %w", rowNum+1, err))
		}
		if len(line) == 0 {
			continue
		}
		fields, err := splitCSVLineInto(line, fieldsBuf[:0])
		if err != nil {
			return rollback(fmt.Errorf("CSV row %d: %w", rowNum+1, err))
		}
		clear(row)
		row[0] = StatusLive

		// Determine slot / primary key assignment.
		var slot uint64
		var assignedID int64
		autoAssigned := false
		if s.PKMode == "rowid" {
			pkName := s.PrimaryKey
			pkCol := &s.Columns[pkColIdx]
			pkField := -1
			if pkColIdx >= 0 {
				pkField = fieldForCol[pkColIdx]
			}
			explicit := false
			if pkField >= 0 && pkField < len(fields) && len(fields[pkField]) > 0 && string(fields[pkField]) != `\N` && string(fields[pkField]) != "NULL" {
				explicit = true
			}
			if explicit {
				id, perr := parseIntBytes(fields[pkField])
				if perr != nil || id < 1 {
					return rollback(fmt.Errorf("CSV row %d: primary key %s must be positive integer", rowNum+1, pkName))
				}
				slot = uint64(id - 1)
				assignedID = id
				if alloc.isReserved(slot) {
					return rollback(fmt.Errorf("CSV row %d: duplicate primary key id %d in import", rowNum+1, id))
				}
				if slot < baseSlot {
					raw, err := t.ReadRow(slot)
					if err != nil {
						return rollback(err)
					}
					if raw[0] == StatusLive {
						return rollback(fmt.Errorf("CSV row %d: duplicate primary key id %d", rowNum+1, id))
					}
				}
				alloc.reserve(slot)
			} else if pkCol.AutoIncrement {
				taken, terr := alloc.take()
				if terr != nil {
					return rollback(terr)
				}
				slot = taken
				assignedID = int64(slot) + 1
				autoAssigned = true
			} else {
				return rollback(fmt.Errorf("CSV row %d: primary key %s required", rowNum+1, pkName))
			}
		} else {
			taken, terr := alloc.take()
			if terr != nil {
				return rollback(terr)
			}
			slot = taken
			if s.PKMode == "index" {
				pkCol := s.ColumnByName(s.PrimaryKey)
				hi := fieldForCol[pkColIdx]
				if hi < 0 || hi >= len(fields) || len(fields[hi]) == 0 || string(fields[hi]) == `\N` {
					return rollback(fmt.Errorf("CSV row %d: primary key %s required", rowNum+1, pkCol.Name))
				}
			}
		}

		// Encode fixed-width fields directly into the reused row buffer.
		for ci := range s.Columns {
			col := &s.Columns[ci]
			if ci == pkColIdx && autoAssigned {
				// Fill the auto-increment primary key value.
				if !col.Type.IsInteger() {
					return rollback(fmt.Errorf("CSV row %d: auto primary key %s is not integer", rowNum+1, col.Name))
				}
				if err := encodeIntInto(col, row, assignedID); err != nil {
					return rollback(fmt.Errorf("CSV row %d column %s: %w", rowNum+1, col.Name, err))
				}
				continue
			}
			hi := fieldForCol[ci]
			if hi < 0 {
				if !col.Nullable && !col.AutoIncrement {
					return rollback(fmt.Errorf("CSV row %d: missing required column %s", rowNum+1, col.Name))
				}
				// Missing nullable column: NULL bit set.
				if col.Nullable {
					row[1+ci/8] |= 1 << uint(ci%8)
				}
				continue
			}
			if hi >= len(fields) {
				return rollback(fmt.Errorf("CSV row %d: missing field for column %s", rowNum+1, col.Name))
			}
			raw := fields[hi]
			isNull := col.Nullable && (len(raw) == 0 || bytes.Equal(raw, []byte(`\N`)) || bytes.Equal(raw, []byte("NULL")))
			if isNull {
				row[1+ci/8] |= 1 << uint(ci%8)
				continue
			}
			if err := encodeCSVField(col, row, raw); err != nil {
				return rollback(fmt.Errorf("CSV row %d column %s: %w", rowNum+1, col.Name, err))
			}
		}

		// Unique/PK hash-index checks using the encoded fixed key bytes.
		if len(indexed) > 0 {
			for _, col := range indexed {
				ci := s.ColumnIndex(col.Name)
				if row[1+ci/8]&(1<<uint(ci%8)) != 0 {
					if col.Primary {
						return rollback(fmt.Errorf("CSV row %d: primary key %s cannot be NULL", rowNum+1, col.Name))
					}
					continue
				}
				key := append([]byte(nil), row[col.Offset:col.Offset+col.Width]...)
				if pendingIdx[col.Name] == nil {
					pendingIdx[col.Name] = map[string]bool{}
				}
				if pendingIdx[col.Name][string(key)] {
					return rollback(fmt.Errorf("CSV row %d: duplicate key for unique column %s", rowNum+1, col.Name))
				}
				if idx, ok := db.indexesForTable(s.Name)[col.Name]; ok {
					if _, found := idx.Find(key); found {
						return rollback(fmt.Errorf("CSV row %d: duplicate key for unique column %s", rowNum+1, col.Name))
					}
				}
				pendingIdx[col.Name][string(key)] = true
				idxAdds = append(idxAdds, idxAdd{colName: col.Name, key: key, slot: slot})
			}
		}

		// Composite PK / UNIQUE constraints (skip rows with a NULL key part,
		// matching MySQL's unique-null semantics).
		for gi := range compGroups {
			cg := &compGroups[gi]
			vals := make(map[string]any, len(cg.group))
			hasNull := false
			for i, ci := range cg.cols {
				v, derr := DecodeColumn(s, ci, row)
				if derr != nil {
					return rollback(derr)
				}
				if v == nil {
					hasNull = true
					break
				}
				vals[strings.ToLower(cg.group[i])] = v
			}
			if hasNull {
				continue
			}
			key, kerr := keyValuesForGroup(s, cg.group, vals)
			if kerr != nil {
				return rollback(kerr)
			}
			if key == nil {
				continue
			}
			if _, dup := cg.pending[string(key)]; dup {
				return rollback(fmt.Errorf("CSV row %d: duplicate key for %s on %s", rowNum+1, compositeUniqueGroupName(s, cg.group), s.Name))
			}
			if _, found := cg.idx.Find(key); found {
				return rollback(fmt.Errorf("CSV row %d: duplicate key for %s on %s", rowNum+1, compositeUniqueGroupName(s, cg.group), s.Name))
			}
			cg.pending[string(key)] = slot
			cg.adds = append(cg.adds, struct {
				key  []byte
				slot uint64
			}{key: key, slot: slot})
		}

		if err := tx.Put(slot, row); err != nil {
			return rollback(err)
		}
		importedSlots = append(importedSlots, slot)
		count++
		if assignedID != 0 {
			lastID = assignedID
		}
	}
	db.assignStatementVersion(tx)
	if err := tx.Commit(); err != nil {
		return Result{}, err
	}
	alloc.commit()
	for _, a := range idxAdds {
		if idx, ok := db.indexesForTable(s.Name)[a.colName]; ok {
			if err := idx.Insert(a.key, a.slot); err != nil {
				return Result{}, fmt.Errorf("index %s after import: %w", a.colName, err)
			}
		}
	}
	for gi := range compGroups {
		cg := &compGroups[gi]
		for _, add := range cg.adds {
			if err := cg.idx.Insert(add.key, add.slot); err != nil {
				return Result{}, fmt.Errorf("composite index %s after import: %w", compositeUniqueGroupName(s, cg.group), err)
			}
		}
	}
	secChanges := make([]secondaryIndexChange, 0, len(importedSlots))
	for _, slot := range importedSlots {
		raw, rerr := t.ReadRow(slot)
		if rerr != nil {
			return Result{}, rerr
		}
		vals, derr := DecodeRow(s, raw)
		if derr != nil {
			return Result{}, derr
		}
		secChanges = append(secChanges, secondaryIndexChange{slot: slot, newVals: vals})
	}
	db.maintainSecondaryIndexesForChangesLocked(s, secChanges)
	db.core.genMu.Lock()
	db.tableGen[t.Schema.Name]++
	db.core.genMu.Unlock()
	return Result{RowsAffected: count, LastInsertID: lastID, Message: fmt.Sprintf("%d row(s) imported", count)}, nil
}

type csvLineReader struct {
	br  *bufio.Reader
	eof bool
}

func (l *csvLineReader) next() ([]byte, error) {
	if l.eof {
		return nil, io.EOF
	}
	line, err := l.br.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		var rest []byte
		rest, err = l.br.ReadBytes('\n')
		line = append(append([]byte(nil), line...), rest...)
	}
	if err == io.EOF {
		l.eof = true
		if len(line) == 0 {
			return nil, io.EOF
		}
	} else if err != nil {
		return nil, err
	}
	line = bytes.TrimSuffix(line, []byte("\n"))
	line = bytes.TrimSuffix(line, []byte("\r"))
	return line, nil
}

func splitCSVLine(line []byte) ([][]byte, error) {
	return splitCSVLineInto(line, make([][]byte, 0, 16))
}

func splitCSVLineInto(line []byte, out [][]byte) ([][]byte, error) {
	if bytes.IndexByte(line, '"') >= 0 {
		cr := csv.NewReader(bytes.NewReader(append(append([]byte(nil), line...), '\n')))
		cr.FieldsPerRecord = -1
		rec, err := cr.Read()
		if err != nil {
			return nil, err
		}
		for _, s := range rec {
			out = append(out, []byte(s))
		}
		return out, nil
	}
	start := 0
	for i := 0; i <= len(line); i++ {
		if i == len(line) || line[i] == ',' {
			out = append(out, line[start:i])
			start = i + 1
		}
	}
	return out, nil
}

func encodeIntInto(col *Column, row []byte, n int64) error {
	off := col.Offset
	switch col.Type.Kind {
	case TypeBool:
		if n != 0 && n != 1 {
			return fmt.Errorf("BOOL must be 0 or 1")
		}
		row[off] = byte(n)
	case TypeTinyInt:
		if n < math.MinInt8 || n > math.MaxInt8 {
			return fmt.Errorf("TINYINT out of range: %d", n)
		}
		row[off] = byte(int8(n))
	case TypeSmallInt:
		if n < math.MinInt16 || n > math.MaxInt16 {
			return fmt.Errorf("SMALLINT out of range: %d", n)
		}
		binary.LittleEndian.PutUint16(row[off:off+2], uint16(int16(n)))
	case TypeInt:
		if n < math.MinInt32 || n > math.MaxInt32 {
			return fmt.Errorf("INT out of range: %d", n)
		}
		binary.LittleEndian.PutUint32(row[off:off+4], uint32(int32(n)))
	case TypeBigInt:
		binary.LittleEndian.PutUint64(row[off:off+8], uint64(n))
	default:
		return fmt.Errorf("unsupported integer type %s", col.Type.String())
	}
	return nil
}

func encodeCSVField(col *Column, row []byte, raw []byte) error {
	off := col.Offset
	switch col.Type.Kind {
	case TypeBool:
		switch string(raw) {
		case "1", "true", "TRUE", "True":
			row[off] = 1
		case "0", "false", "FALSE", "False":
			row[off] = 0
		default:
			return fmt.Errorf("invalid BOOL value %q", string(raw))
		}
	case TypeTinyInt, TypeSmallInt, TypeInt, TypeBigInt:
		n, err := parseIntBytes(raw)
		if err != nil {
			return fmt.Errorf("invalid integer %q", string(raw))
		}
		return encodeIntInto(col, row, n)
	case TypeFloat:
		f, err := strconv.ParseFloat(string(raw), 64)
		if err != nil {
			return fmt.Errorf("invalid FLOAT %q", string(raw))
		}
		binary.LittleEndian.PutUint32(row[off:off+4], math.Float32bits(float32(f)))
	case TypeDouble:
		f, err := strconv.ParseFloat(string(raw), 64)
		if err != nil {
			return fmt.Errorf("invalid DOUBLE %q", string(raw))
		}
		binary.LittleEndian.PutUint64(row[off:off+8], math.Float64bits(f))
	case TypeDecimal:
		f, err := strconv.ParseFloat(string(raw), 64)
		if err != nil {
			return fmt.Errorf("invalid DECIMAL %q", string(raw))
		}
		scaled := math.Round(f * math.Pow10(col.Type.Scale))
		if math.Abs(scaled) > math.Pow10(col.Type.Precision) {
			return fmt.Errorf("DECIMAL(%d,%d) overflow", col.Type.Precision, col.Type.Scale)
		}
		binary.LittleEndian.PutUint64(row[off:off+8], uint64(int64(scaled)))
	case TypeDate:
		tm, err := time.Parse("2006-01-02", string(raw))
		if err != nil {
			return fmt.Errorf("invalid DATE %q", string(raw))
		}
		binary.LittleEndian.PutUint32(row[off:off+4], uint32(int32(tm.UTC().Unix()/86400)))
	case TypeDateTime:
		v, err := EncodeValue(col.Type, string(raw))
		if err != nil {
			return err
		}
		copy(row[off:off+col.Width], v)
	case TypeChar, TypeVarchar, TypeBinary, TypeVarBinary:
		if len(raw) > col.Width {
			return fmt.Errorf("value length %d exceeds %s fixed slot width %d", len(raw), col.Type.String(), col.Width)
		}
		copy(row[off:off+col.Width], raw)
	case TypeText, TypeBlob, TypeJSON, TypeEnum, TypeSet, TypeGeometry:
		var v any = string(raw)
		if col.Type.Kind == TypeBlob {
			v = append([]byte(nil), raw...)
		}
		enc, err := EncodeColumnValue(col, v)
		if err != nil {
			return err
		}
		copy(row[off:off+col.Width], enc)
	default:
		return fmt.Errorf("unsupported column type %s", col.Type.String())
	}
	return nil
}

// parseIntBytes parses an optionally signed base-10 integer without allocation.
func parseIntBytes(b []byte) (int64, error) {
	if len(b) == 0 {
		return 0, fmt.Errorf("empty integer")
	}
	i := 0
	neg := false
	if b[0] == '-' {
		neg = true
		i++
	} else if b[0] == '+' {
		i++
	}
	if i >= len(b) {
		return 0, fmt.Errorf("invalid integer")
	}
	var u uint64
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("invalid integer")
		}
		d := uint64(c - '0')
		if u > (math.MaxUint64-d)/10 {
			return 0, fmt.Errorf("integer overflow")
		}
		u = u*10 + d
	}
	if neg {
		if u > uint64(math.MaxInt64)+1 {
			return 0, fmt.Errorf("integer underflow")
		}
		if u == uint64(math.MaxInt64)+1 {
			return math.MinInt64, nil
		}
		return -int64(u), nil
	}
	if u > math.MaxInt64 {
		return 0, fmt.Errorf("integer overflow")
	}
	return int64(u), nil
}
