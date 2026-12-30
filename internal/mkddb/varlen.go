package mkddb

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// canonicalJSONText parses a JSON document and renders it in MySQL's canonical
// formatting (sorted keys by (length, bytes), ", "/": " separators).
func canonicalJSONText(s string) (string, error) {
	dec := json.NewDecoder(strings.NewReader(strings.TrimSpace(s)))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return "", err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return "", fmt.Errorf("multiple JSON values")
		}
		return "", err
	}
	return jsonMarshalMySQL(jsonNormalizeParsed(v)), nil
}

// normalizeEnumValue maps a numeric ENUM index or label to the canonical label.
func normalizeEnumValue(t ColumnType, v any) (string, bool) {
	switch x := v.(type) {
	case int64, int, int32, int16, int8, uint64, uint32, uint16, uint8, bool:
		n, ok := intSQL(x)
		if !ok || n < 1 || int(n) > len(t.Values) {
			return "", false
		}
		return t.Values[n-1], true
	case float64:
		if x != float64(int64(x)) {
			return "", false
		}
		n := int64(x)
		if n < 1 || int(n) > len(t.Values) {
			return "", false
		}
		return t.Values[n-1], true
	}
	s := strings.TrimRight(stringSQL(v), " ")
	for _, val := range t.Values {
		if strings.EqualFold(s, strings.TrimRight(val, " ")) {
			return val, true
		}
	}
	return "", false
}

// normalizeSetValue maps a bitmask or comma-separated label list to the
// canonical comma-separated list ordered by the SET definition.
func normalizeSetValue(t ColumnType, v any) (string, bool) {
	labels := t.Values
	found := make([]bool, len(labels))
	switch x := v.(type) {
	case int64, int, int32, int16, int8, uint64, uint32, uint16, uint8, bool:
		n, ok := intSQL(x)
		if !ok || n < 0 {
			return "", false
		}
		mask := uint64(n)
		for i := range labels {
			if mask&(uint64(1)<<uint(i)) != 0 {
				found[i] = true
			}
		}
		return joinSetLabels(labels, found), true
	}
	s := stringSQL(v)
	if strings.TrimSpace(s) == "" {
		return "", true
	}
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		idx := -1
		for i, lab := range labels {
			if strings.EqualFold(p, lab) {
				idx = i
				break
			}
		}
		if idx < 0 {
			return "", false
		}
		found[idx] = true
	}
	return joinSetLabels(labels, found), true
}

func joinSetLabels(labels []string, found []bool) string {
	parts := make([]string, 0, len(labels))
	for i, lab := range labels {
		if found[i] {
			parts = append(parts, lab)
		}
	}
	return strings.Join(parts, ",")
}

var geometrySubtypeNames = map[string]bool{
	"GEOMETRY": true, "GEOMCOLLECTION": true, "GEOMETRYCOLLECTION": true,
	"POINT": true, "LINESTRING": true, "POLYGON": true,
	"MULTIPOINT": true, "MULTILINESTRING": true, "MULTIPOLYGON": true,
}

// normalizeGeometryValue validates a WKT geometry string (or accepts raw WKB
// bytes) and enforces the declared geometry subtype.
func normalizeGeometryValue(t ColumnType, v any) (string, bool) {
	if b, ok := v.([]byte); ok {
		if len(b) == 0 {
			return "", false
		}
		if isASCIIWKTBytes(b) {
			return normalizeGeometryValue(t, string(b))
		}
		return string(b), true
	}
	s := strings.TrimSpace(stringSQL(v))
	if s == "" {
		return "", false
	}
	if !isASCIIWKTBytes([]byte(s)) {
		// Raw binary geometry (e.g. WKB applied from a replication stream).
		return s, true
	}
	geomSRID, wktPart, okSRID := splitGeometrySRIDPrefix(s)
	if !okSRID {
		return "", false
	}
	s = strings.TrimSpace(wktPart)
	if s == "" {
		return "", false
	}
	up := strings.ToUpper(s)
	head := up
	if i := strings.IndexAny(head, "( "); i >= 0 {
		head = strings.TrimSpace(head[:i])
	} else {
		head = strings.TrimSpace(head)
	}
	if !geometrySubtypeNames[head] {
		return "", false
	}
	st := strings.ToUpper(strings.TrimSpace(t.SubType))
	if st != "" && st != "GEOMETRY" && st != "GEOMCOLLECTION" && st != "GEOMETRYCOLLECTION" && st != head {
		return "", false
	}
	if !strings.Contains(up, "EMPTY") && !strings.Contains(up, "(") {
		return "", false
	}
	return makeGeometryValue(geomSRID, s), true
}

func isASCIIWKTBytes(b []byte) bool {
	limit := len(b)
	if limit > 64 {
		limit = 64
	}
	for i := 0; i < limit; i++ {
		c := b[i]
		if c == 0 || c > 0x7f {
			return false
		}
	}
	return true
}

// varValueBytes converts a Go value into the canonical payload bytes for a
// fixed-width TEXT/BLOB/JSON/ENUM/SET/GEOMETRY column. The payload is stored
// inline (zero-padded) in the column's fixed row slot.
func varValueBytes(t ColumnType, v any) ([]byte, error) {
	switch t.Kind {
	case TypeText:
		return []byte(stringSQL(v)), nil
	case TypeBlob:
		b := byteSQL(v)
		out := make([]byte, len(b))
		copy(out, b)
		return out, nil
	case TypeJSON:
		s, err := canonicalJSONText(stringSQL(v))
		if err != nil {
			return nil, fmt.Errorf("invalid JSON text: %w", err)
		}
		return []byte(s), nil
	case TypeEnum:
		// The empty string is the ENUM error value (index 0) stored when a
		// non-strict insert could not match a member.
		if s, ok := v.(string); ok && s == "" {
			return []byte{}, nil
		}
		s, ok := normalizeEnumValue(t, v)
		if !ok {
			return nil, fmt.Errorf("invalid ENUM value %v", v)
		}
		return []byte(s), nil
	case TypeSet:
		s, ok := normalizeSetValue(t, v)
		if !ok {
			return nil, fmt.Errorf("invalid SET value %v", v)
		}
		return []byte(s), nil
	case TypeGeometry:
		s, ok := normalizeGeometryValue(t, v)
		if !ok {
			return nil, fmt.Errorf("invalid geometry value")
		}
		return []byte(s), nil
	}
	return nil, fmt.Errorf("type %s is not a fixed-width text-family type", t.String())
}

// encodeFixedVarSlot copies canonical payload bytes inline into a fixed-width
// row slot, zero-padding the remainder. Oversized payloads are rejected.
func encodeFixedVarSlot(t ColumnType, data []byte) ([]byte, error) {
	width := t.Width()
	if width <= 0 {
		return nil, fmt.Errorf("%s has invalid fixed width %d", t.String(), width)
	}
	if len(data) > width {
		return nil, fmt.Errorf("value length %d exceeds %s fixed slot width %d", len(data), t.String(), width)
	}
	out := make([]byte, width)
	copy(out, data)
	return out, nil
}

// decodeFixedVarSlot reads inline payload bytes from a fixed-width row slot and
// trims the zero padding.
func decodeFixedVarSlot(t ColumnType, b []byte) ([]byte, error) {
	width := t.Width()
	if len(b) < width {
		return nil, fmt.Errorf("short field buffer for %s: %d < %d", t.String(), len(b), width)
	}
	end := width
	for end > 0 && b[end-1] == 0 {
		end--
	}
	out := make([]byte, end)
	copy(out, b[:end])
	return out, nil
}

func varValueFromBytes(t ColumnType, data []byte) any {
	if t.Kind == TypeBlob {
		out := make([]byte, len(data))
		copy(out, data)
		return out
	}
	return string(data)
}
