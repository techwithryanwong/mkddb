package mkddb

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
)

const (
	jbSmallObject = 0x00
	jbLargeObject = 0x01
	jbSmallArray  = 0x02
	jbLargeArray  = 0x03
	jbLiteral     = 0x04
	jbInt16       = 0x05
	jbUint16      = 0x06
	jbInt32       = 0x07
	jbUint32      = 0x08
	jbInt64       = 0x09
	jbUint64      = 0x0A
	jbDouble      = 0x0B
	jbString      = 0x0C
	jbOpaque      = 0x0F

	jbNullLiteral  = 0x00
	jbTrueLiteral  = 0x01
	jbFalseLiteral = 0x02

	jbSmallOffset = 2
	jbLargeOffset = 4

	jbMaxSmall = 0xFFFF
)

var errJSONTooBig = fmt.Errorf("json value too big for small format")

type jbEncoder struct {
	dest []byte
}

func jbAppendInt16(dst []byte, v int16) []byte {
	var b [2]byte
	binary.LittleEndian.PutUint16(b[:], uint16(v))
	return append(dst, b[:]...)
}

func jbAppendInt32(dst []byte, v int32) []byte {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], uint32(v))
	return append(dst, b[:]...)
}

func jbAppendInt64(dst []byte, v int64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(v))
	return append(dst, b[:]...)
}

func jbAppendOffset(dst []byte, v uint64, large bool) []byte {
	if large {
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], uint32(v))
		return append(dst, b[:]...)
	}
	var b [2]byte
	binary.LittleEndian.PutUint16(b[:], uint16(v))
	return append(dst, b[:]...)
}

func jbPutOffset(dst []byte, pos int, v uint64, large bool) {
	if large {
		binary.LittleEndian.PutUint32(dst[pos:], uint32(v))
		return
	}
	binary.LittleEndian.PutUint16(dst[pos:], uint16(v))
}

func jbAppendVarLen(dst []byte, n uint64) []byte {
	for {
		b := byte(n & 0x7f)
		n >>= 7
		if n != 0 {
			b |= 0x80
		}
		dst = append(dst, b)
		if n == 0 {
			return dst
		}
	}
}

func jbNormalizeValue(v any) (any, error) {
	switch x := v.(type) {
	case nil, bool, string:
		return x, nil
	case json.Number:
		s := x.String()
		if strings.ContainsAny(s, ".eE") {
			f, err := strconv.ParseFloat(s, 64)
			if err != nil {
				return nil, err
			}
			return f, nil
		}
		if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
			// Keep small non-negative integers as unsigned when they exceed
			// the signed 16/32-bit ranges, mirroring MySQL's JSON DOM.
			if iv >= 0 && iv <= math.MaxInt64 {
				return iv, nil
			}
			return iv, nil
		}
		if uv, err := strconv.ParseUint(s, 10, 64); err == nil {
			return uv, nil
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, err
		}
		return f, nil
	case float64, int64, uint64, int:
		return x, nil
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			nv, err := jbNormalizeValue(e)
			if err != nil {
				return nil, err
			}
			out[i] = nv
		}
		return out, nil
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			nv, err := jbNormalizeValue(e)
			if err != nil {
				return nil, err
			}
			out[k] = nv
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported JSON value type %T", v)
	}
}

func jsonTextToMySQLBinary(s string) ([]byte, error) {
	dec := json.NewDecoder(strings.NewReader(strings.TrimSpace(s)))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("multiple JSON values")
		}
		return nil, err
	}
	v, err := jbNormalizeValue(raw)
	if err != nil {
		return nil, err
	}
	enc := &jbEncoder{dest: []byte{0}}
	if _, err := enc.serializeValue(v, 0, 0, false); err != nil {
		return nil, err
	}
	return enc.dest, nil
}

func (e *jbEncoder) serializeValue(v any, typePos int, depth int, smallParent bool) (int, error) {
	if depth > 100 {
		return 0, fmt.Errorf("JSON document exceeds maximum depth")
	}
	start := len(e.dest)
	switch x := v.(type) {
	case []any:
		e.dest[typePos] = jbSmallArray
		err := e.serializeArray(x, false, depth+1)
		if err == errJSONTooBig {
			if smallParent {
				return 0, err
			}
			e.dest = e.dest[:start]
			e.dest[typePos] = jbLargeArray
			err = e.serializeArray(x, true, depth+1)
		}
		if err != nil {
			return 0, err
		}
	case map[string]any:
		e.dest[typePos] = jbSmallObject
		err := e.serializeObject(x, false, depth+1)
		if err == errJSONTooBig {
			if smallParent {
				return 0, err
			}
			e.dest = e.dest[:start]
			e.dest[typePos] = jbLargeObject
			err = e.serializeObject(x, true, depth+1)
		}
		if err != nil {
			return 0, err
		}
	case string:
		e.dest = jbAppendVarLen(e.dest, uint64(len(x)))
		e.dest = append(e.dest, x...)
		e.dest[typePos] = jbString
	case int:
		e.appendInt(int64(x), typePos)
	case int64:
		e.appendInt(x, typePos)
	case uint64:
		e.appendUint(x, typePos)
	case float64:
		e.dest = jbAppendInt64(e.dest, int64(math.Float64bits(x)))
		e.dest[typePos] = jbDouble
	case bool:
		if x {
			e.dest = append(e.dest, jbTrueLiteral)
		} else {
			e.dest = append(e.dest, jbFalseLiteral)
		}
		e.dest[typePos] = jbLiteral
	case nil:
		e.dest = append(e.dest, jbNullLiteral)
		e.dest[typePos] = jbLiteral
	default:
		return 0, fmt.Errorf("unsupported JSON node %T", v)
	}
	return len(e.dest) - start, nil
}

func (e *jbEncoder) appendInt(v int64, typePos int) {
	switch {
	case v >= math.MinInt16 && v <= math.MaxInt16:
		e.dest = jbAppendInt16(e.dest, int16(v))
		e.dest[typePos] = jbInt16
	case v >= math.MinInt32 && v <= math.MaxInt32:
		e.dest = jbAppendInt32(e.dest, int32(v))
		e.dest[typePos] = jbInt32
	default:
		e.dest = jbAppendInt64(e.dest, v)
		e.dest[typePos] = jbInt64
	}
}

func (e *jbEncoder) appendUint(v uint64, typePos int) {
	switch {
	case v <= math.MaxInt16:
		e.dest = jbAppendInt16(e.dest, int16(v))
		e.dest[typePos] = jbInt16
	case v <= math.MaxUint16:
		e.dest = jbAppendInt16(e.dest, int16(v))
		e.dest[typePos] = jbUint16
	case v <= math.MaxInt32:
		e.dest = jbAppendInt32(e.dest, int32(v))
		e.dest[typePos] = jbInt32
	case v <= math.MaxUint32:
		e.dest = jbAppendInt32(e.dest, int32(v))
		e.dest[typePos] = jbUint32
	default:
		e.dest = jbAppendInt64(e.dest, int64(v))
		e.dest[typePos] = jbUint64
	}
}

func jbInlinedType(v any, large bool) (byte, int64, bool) {
	switch x := v.(type) {
	case nil:
		return jbLiteral, jbNullLiteral, true
	case bool:
		if x {
			return jbLiteral, jbTrueLiteral, true
		}
		return jbLiteral, jbFalseLiteral, true
	case int64:
		if x >= math.MinInt16 && x <= math.MaxInt16 {
			return jbInt16, x, true
		}
		if large && x >= math.MinInt32 && x <= math.MaxInt32 {
			return jbInt32, x, true
		}
	case int:
		return jbInlinedType(int64(x), large)
	case uint64:
		if x <= math.MaxUint16 {
			if x <= math.MaxInt16 {
				return jbInt16, int64(x), true
			}
			return jbUint16, int64(x), true
		}
		if large && x <= math.MaxUint32 {
			if x <= math.MaxInt32 {
				return jbInt32, int64(x), true
			}
			return jbUint32, int64(x), true
		}
	}
	return 0, 0, false
}

func (e *jbEncoder) writeEntryInline(entryPos int, typ byte, val int64, large bool) {
	e.dest[entryPos] = typ
	if large {
		binary.LittleEndian.PutUint32(e.dest[entryPos+1:], uint32(int32(val)))
	} else {
		binary.LittleEndian.PutUint16(e.dest[entryPos+1:], uint16(int16(val)))
	}
}

func (e *jbEncoder) serializeArray(arr []any, large bool, depth int) error {
	start := len(e.dest)
	count := uint64(len(arr))
	if !large && count > jbMaxSmall {
		return errJSONTooBig
	}
	e.dest = jbAppendOffset(e.dest, count, large)
	sizePos := len(e.dest)
	e.dest = jbAppendOffset(e.dest, 0, large)
	entryStart := len(e.dest)
	entrySize := 1 + jbLargeOffset
	if !large {
		entrySize = 1 + jbSmallOffset
	} else {
		entrySize = 1 + jbLargeOffset
	}
	e.dest = append(e.dest, make([]byte, int(count)*entrySize)...)
	entryPos := entryStart
	for _, elt := range arr {
		if typ, val, ok := jbInlinedType(elt, large); ok {
			e.writeEntryInline(entryPos, typ, val, large)
		} else {
			offset := uint64(len(e.dest) - start)
			if !large && offset > jbMaxSmall {
				return errJSONTooBig
			}
			jbPutOffset(e.dest, entryPos+1, offset, large)
			if _, err := e.serializeValue(elt, entryPos, depth, !large); err != nil {
				return err
			}
		}
		entryPos += entrySize
	}
	bytes := uint64(len(e.dest) - start)
	if !large && bytes > jbMaxSmall {
		return errJSONTooBig
	}
	jbPutOffset(e.dest, sizePos, bytes, large)
	return nil
}

func (e *jbEncoder) serializeObject(obj map[string]any, large bool, depth int) error {
	start := len(e.dest)
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if len(keys[i]) != len(keys[j]) {
			return len(keys[i]) < len(keys[j])
		}
		return keys[i] < keys[j]
	})
	count := uint64(len(keys))
	if !large && count > jbMaxSmall {
		return errJSONTooBig
	}
	e.dest = jbAppendOffset(e.dest, count, large)
	sizePos := len(e.dest)
	e.dest = jbAppendOffset(e.dest, 0, large)
	keyEntrySize := 2 + jbSmallOffset
	valueEntrySize := 1 + jbSmallOffset
	if large {
		keyEntrySize = 2 + jbLargeOffset
		valueEntrySize = 1 + jbLargeOffset
	}
	firstKeyOffset := uint64(len(e.dest) + len(keys)*(keyEntrySize+valueEntrySize) - start)
	if !large && firstKeyOffset > jbMaxSmall {
		return errJSONTooBig
	}
	off := firstKeyOffset
	for _, k := range keys {
		if len(k) > 0xFFFF {
			return fmt.Errorf("JSON key too long")
		}
		if !large && off > jbMaxSmall {
			return errJSONTooBig
		}
		e.dest = jbAppendOffset(e.dest, off, large)
		e.dest = jbAppendInt16(e.dest, int16(len(k)))
		off += uint64(len(k))
	}
	valueEntryStart := len(e.dest)
	e.dest = append(e.dest, make([]byte, len(keys)*valueEntrySize)...)
	for _, k := range keys {
		e.dest = append(e.dest, k...)
	}
	entryPos := valueEntryStart
	for _, k := range keys {
		child := obj[k]
		if typ, val, ok := jbInlinedType(child, large); ok {
			e.writeEntryInline(entryPos, typ, val, large)
		} else {
			offset := uint64(len(e.dest) - start)
			if !large && offset > jbMaxSmall {
				return errJSONTooBig
			}
			jbPutOffset(e.dest, entryPos+1, offset, large)
			if _, err := e.serializeValue(child, entryPos, depth, !large); err != nil {
				return err
			}
		}
		entryPos += valueEntrySize
	}
	bytes := uint64(len(e.dest) - start)
	if !large && bytes > jbMaxSmall {
		return errJSONTooBig
	}
	jbPutOffset(e.dest, sizePos, bytes, large)
	return nil
}
