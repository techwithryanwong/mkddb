package mkddb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
)

// Row slot status values stored in byte 0 of every fixed row slot.
const (
	StatusEmpty   byte = 0
	StatusLive    byte = 1
	StatusDeleted byte = 2
)

// EncodeRow packs values into a fixed-width row buffer.
// values is indexed by column name; missing values are treated as NULL.
func EncodeRow(s *Schema, values map[string]any, status byte) ([]byte, error) {
	row := make([]byte, s.RowWidth)
	row[0] = status
	for i, col := range s.Columns {
		v, ok := values[col.Name]
		if !ok || v == nil {
			if !col.Nullable {
				if col.AutoIncrement && col.Primary {
					// Allow the executor to fill this later; must be present by now.
				}
				return nil, fmt.Errorf("column %s is NOT NULL", col.Name)
			}
			row[1+i/8] |= 1 << uint(i%8)
			continue
		}
		enc, err := EncodeColumnValue(&col, v)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", col.Name, err)
		}
		copy(row[col.Offset:col.Offset+col.Width], enc)
	}
	return row, nil
}

// DecodeRow unpacks all column values from a fixed-width row.
func DecodeRow(s *Schema, row []byte) (map[string]any, error) {
	status, err := RowStatus(s, row)
	if err != nil {
		return nil, err
	}
	if status != StatusLive {
		return nil, fmt.Errorf("slot not live (status=%d)", status)
	}
	out := make(map[string]any, len(s.Columns))
	for i, col := range s.Columns {
		v, err := DecodeColumn(s, i, row)
		if err != nil {
			return nil, err
		}
		out[col.Name] = v
	}
	return out, nil
}

// DecodeColumn decodes one column value by index.
func DecodeColumn(s *Schema, colIdx int, row []byte) (any, error) {
	if len(row) < s.RowWidth {
		return nil, fmt.Errorf("short row: %d < %d", len(row), s.RowWidth)
	}
	col := s.Columns[colIdx]
	if row[1+colIdx/8]&(1<<uint(colIdx%8)) != 0 {
		return nil, nil
	}
	return DecodeColumnValue(&col, row[col.Offset:col.Offset+col.Width])
}

// RowStatus reads the status byte.
func RowStatus(s *Schema, row []byte) (byte, error) {
	if len(row) < s.RowWidth || len(row) < 1 {
		return 0, fmt.Errorf("short row: %d < %d", len(row), s.RowWidth)
	}
	return row[0], nil
}

// SetNull sets/clears the null bit for a column in a row buffer.
func SetNull(s *Schema, row []byte, colIdx int, isNull bool) {
	if isNull {
		row[1+colIdx/8] |= 1 << uint(colIdx%8)
	} else {
		row[1+colIdx/8] &^= 1 << uint(colIdx%8)
	}
}

// updateValuesEqual compares the encoded column values after assignment and triggers.
func updateValuesEqual(s *Schema, oldVals, newVals map[string]any) (bool, error) {
	equal := true
	for _, col := range s.Columns {
		oldValue, newValue := oldVals[col.Name], newVals[col.Name]
		if oldValue == nil || newValue == nil {
			equal = equal && oldValue == nil && newValue == nil
			continue
		}
		if col.Type.Kind == TypeChar {
			oldValue = strings.TrimRight(stringSQL(oldValue), " ")
			newValue = strings.TrimRight(stringSQL(newValue), " ")
		}
		// Encode both sides so decoded and assigned values compare at storage precision.
		oldBytes, err := EncodeColumnValue(&col, oldValue)
		if err != nil {
			return false, err
		}
		newBytes, err := EncodeColumnValue(&col, newValue)
		if err != nil {
			return false, err
		}
		equal = equal && bytes.Equal(oldBytes, newBytes)
	}
	return equal, nil
}

// updateValuesEqualColumns compares only the selected columns after storage
// encoding. UPDATE uses it when no trigger can mutate unassigned columns.
func updateValuesEqualColumns(s *Schema, oldVals, newVals map[string]any, cols map[string]bool) (bool, error) {
	for i := range s.Columns {
		col := &s.Columns[i]
		if !cols[col.Name] {
			continue
		}
		oldValue, newValue := oldVals[col.Name], newVals[col.Name]
		if oldValue == nil || newValue == nil {
			if oldValue != nil || newValue != nil {
				return false, nil
			}
			continue
		}
		if col.Type.Kind == TypeChar {
			oldValue = strings.TrimRight(stringSQL(oldValue), " ")
			newValue = strings.TrimRight(stringSQL(newValue), " ")
		}
		oldBytes, err := EncodeColumnValue(col, oldValue)
		if err != nil {
			return false, err
		}
		newBytes, err := EncodeColumnValue(col, newValue)
		if err != nil {
			return false, err
		}
		if !bytes.Equal(oldBytes, newBytes) {
			return false, nil
		}
	}
	return true, nil
}

// ---- WP-1 typed zero-boxing column helpers (T07) ----

func columnNull(s *Schema, colIdx int, raw []byte) bool {
	return raw[1+colIdx/8]&(1<<uint(colIdx%8)) != 0
}

// DecodeInt64Column decodes an integer column directly from a raw fixed-width
// row without boxing intermediate values. The boolean result reports NULL.
func DecodeInt64Column(s *Schema, colIdx int, raw []byte) (int64, bool, error) {
	if len(raw) < s.RowWidth {
		return 0, false, fmt.Errorf("short row: %d < %d", len(raw), s.RowWidth)
	}
	if colIdx < 0 || colIdx >= len(s.Columns) {
		return 0, false, fmt.Errorf("column index %d out of range", colIdx)
	}
	if columnNull(s, colIdx, raw) {
		return 0, true, nil
	}
	col := &s.Columns[colIdx]
	b := raw[col.Offset : col.Offset+col.Width]
	switch col.Type.Kind {
	case TypeBool, TypeTinyInt:
		if col.Unsigned {
			return int64(b[0]), false, nil
		}
		return int64(int8(b[0])), false, nil
	case TypeSmallInt:
		if col.Unsigned {
			return int64(binary.LittleEndian.Uint16(b)), false, nil
		}
		return int64(int16(binary.LittleEndian.Uint16(b))), false, nil
	case TypeYear:
		return int64(binary.LittleEndian.Uint16(b)), false, nil
	case TypeMediumInt, TypeInt:
		u := uint64(binary.LittleEndian.Uint32(b))
		if col.Unsigned {
			if u > math.MaxInt64 {
				return 0, false, fmt.Errorf("unsigned integer overflow: %d", u)
			}
			return int64(u), false, nil
		}
		if col.Type.Kind == TypeMediumInt {
			return int64(int32(u)), false, nil
		}
		return int64(int32(u)), false, nil
	case TypeBigInt:
		u := binary.LittleEndian.Uint64(b)
		if col.Unsigned && u > math.MaxInt64 {
			return 0, false, fmt.Errorf("unsigned integer overflow: %d", u)
		}
		return int64(u), false, nil
	}
	v, err := DecodeColumnValue(col, b)
	if err != nil {
		return 0, false, err
	}
	if v == nil {
		return 0, true, nil
	}
	n, err := toInt64(v)
	if err != nil {
		return 0, false, err
	}
	return n, false, nil
}

// DecodeFloat64Column decodes a numeric column directly from a raw row. The
// boolean result reports NULL.
func DecodeFloat64Column(s *Schema, colIdx int, raw []byte) (float64, bool, error) {
	if len(raw) < s.RowWidth {
		return 0, false, fmt.Errorf("short row: %d < %d", len(raw), s.RowWidth)
	}
	if colIdx < 0 || colIdx >= len(s.Columns) {
		return 0, false, fmt.Errorf("column index %d out of range", colIdx)
	}
	if columnNull(s, colIdx, raw) {
		return 0, true, nil
	}
	col := &s.Columns[colIdx]
	b := raw[col.Offset : col.Offset+col.Width]
	switch col.Type.Kind {
	case TypeFloat:
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(b))), false, nil
	case TypeDouble:
		return math.Float64frombits(binary.LittleEndian.Uint64(b)), false, nil
	case TypeDecimal:
		scaled := int64(binary.LittleEndian.Uint64(b))
		return float64(scaled) / math.Pow10(col.Type.Scale), false, nil
	}
	v, err := DecodeColumnValue(col, b)
	if err != nil {
		return 0, false, err
	}
	if v == nil {
		return 0, true, nil
	}
	f, err := toFloat64(v)
	if err != nil {
		return 0, false, err
	}
	return f, false, nil
}

// DecodeStringColumn decodes a character/binary column directly from a raw row
// into dst (reusing its capacity when possible). The boolean result reports
// NULL.
func DecodeStringColumn(s *Schema, colIdx int, raw []byte, dst []byte) ([]byte, bool, error) {
	if len(raw) < s.RowWidth {
		return nil, false, fmt.Errorf("short row: %d < %d", len(raw), s.RowWidth)
	}
	if colIdx < 0 || colIdx >= len(s.Columns) {
		return nil, false, fmt.Errorf("column index %d out of range", colIdx)
	}
	if columnNull(s, colIdx, raw) {
		return nil, true, nil
	}
	col := &s.Columns[colIdx]
	b := raw[col.Offset : col.Offset+col.Width]
	switch col.Type.Kind {
	case TypeChar, TypeVarchar:
		end := len(b)
		for end > 0 && b[end-1] == 0 {
			end--
		}
		return append(dst[:0], b[:end]...), false, nil
	case TypeBinary, TypeVarBinary:
		return append(dst[:0], b...), false, nil
	case TypeText, TypeBlob, TypeJSON, TypeEnum, TypeSet, TypeGeometry:
		data, err := decodeFixedVarSlot(col.Type, b)
		if err != nil {
			return nil, false, err
		}
		return append(dst[:0], data...), false, nil
	}
	v, err := DecodeColumnValue(col, b)
	if err != nil {
		return nil, false, err
	}
	if v == nil {
		return nil, true, nil
	}
	switch x := v.(type) {
	case string:
		return append(dst[:0], x...), false, nil
	case []byte:
		return append(dst[:0], x...), false, nil
	}
	return append(dst[:0], stringSQL(v)...), false, nil
}

// DecodeRowValues decodes all columns into dst (reusing its backing array when
// large enough) without allocating a map. Useful with a pooled []any slice.
func DecodeRowValues(s *Schema, row []byte, dst []any) ([]any, error) {
	status, err := RowStatus(s, row)
	if err != nil {
		return nil, err
	}
	if status != StatusLive {
		return nil, fmt.Errorf("slot not live (status=%d)", status)
	}
	n := len(s.Columns)
	if cap(dst) < n {
		dst = make([]any, n)
	} else {
		dst = dst[:n]
	}
	for i := range dst {
		v, derr := DecodeColumn(s, i, row)
		if derr != nil {
			return nil, derr
		}
		dst[i] = v
	}
	return dst, nil
}
