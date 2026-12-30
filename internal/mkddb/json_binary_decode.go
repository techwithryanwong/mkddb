package mkddb

import (
	"encoding/binary"
	"fmt"
	"math"
)

func jbReadOffset(b []byte, large bool) uint64 {
	if large {
		return uint64(binary.LittleEndian.Uint32(b))
	}
	return uint64(binary.LittleEndian.Uint16(b))
}

func jbReadVarLen(b []byte) (uint64, int, error) {
	var v uint64
	var shift uint
	for i := 0; i < len(b) && i < 10; i++ {
		c := b[i]
		v |= uint64(c&0x7f) << shift
		if c&0x80 == 0 {
			return v, i + 1, nil
		}
		shift += 7
	}
	return 0, 0, fmt.Errorf("malformed JSON binary varint")
}

func mysqlBinaryJSONToText(raw []byte) (string, error) {
	if len(raw) == 0 {
		return "", fmt.Errorf("empty JSON binary value")
	}
	v, _, err := jbDecodeValue(raw, 0, 1)
	if err != nil {
		return "", err
	}
	return jsonMarshalMySQL(v), nil
}

// jbDecodeValue decodes one JSON binary value. typPos points at the type byte;
// payloadPos points at the value payload (or container header for arrays and
// objects).
func jbDecodeValue(data []byte, typPos int, payloadPos int) (any, int, error) {
	if typPos < 0 || typPos >= len(data) {
		return nil, 0, fmt.Errorf("truncated JSON binary value")
	}
	typ := data[typPos]
	switch typ {
	case jbSmallObject, jbLargeObject:
		return jbDecodeObject(data, payloadPos, typ == jbLargeObject)
	case jbSmallArray, jbLargeArray:
		return jbDecodeArray(data, payloadPos, typ == jbLargeArray)
	case jbLiteral:
		if payloadPos >= len(data) {
			return nil, 0, fmt.Errorf("truncated JSON literal")
		}
		switch data[payloadPos] {
		case jbNullLiteral:
			return nil, payloadPos + 1, nil
		case jbTrueLiteral:
			return true, payloadPos + 1, nil
		case jbFalseLiteral:
			return false, payloadPos + 1, nil
		default:
			return nil, 0, fmt.Errorf("invalid JSON literal %d", data[payloadPos])
		}
	case jbInt16:
		if payloadPos+2 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON int16")
		}
		return int64(int16(binary.LittleEndian.Uint16(data[payloadPos:]))), payloadPos + 2, nil
	case jbUint16:
		if payloadPos+2 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON uint16")
		}
		return int64(binary.LittleEndian.Uint16(data[payloadPos:])), payloadPos + 2, nil
	case jbInt32:
		if payloadPos+4 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON int32")
		}
		return int64(int32(binary.LittleEndian.Uint32(data[payloadPos:]))), payloadPos + 4, nil
	case jbUint32:
		if payloadPos+4 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON uint32")
		}
		return int64(binary.LittleEndian.Uint32(data[payloadPos:])), payloadPos + 4, nil
	case jbInt64:
		if payloadPos+8 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON int64")
		}
		return int64(binary.LittleEndian.Uint64(data[payloadPos:])), payloadPos + 8, nil
	case jbUint64:
		if payloadPos+8 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON uint64")
		}
		return binary.LittleEndian.Uint64(data[payloadPos:]), payloadPos + 8, nil
	case jbDouble:
		if payloadPos+8 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON double")
		}
		bits := binary.LittleEndian.Uint64(data[payloadPos:])
		return math.Float64frombits(bits), payloadPos + 8, nil
	case jbString:
		n, used, err := jbReadVarLen(data[payloadPos:])
		if err != nil {
			return nil, 0, err
		}
		start := payloadPos + used
		end := start + int(n)
		if end > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON string")
		}
		return string(data[start:end]), end, nil
	case jbOpaque:
		if payloadPos >= len(data) {
			return nil, 0, fmt.Errorf("truncated JSON opaque type")
		}
		n, used, err := jbReadVarLen(data[payloadPos+1:])
		if err != nil {
			return nil, 0, err
		}
		start := payloadPos + 1 + used
		end := start + int(n)
		if end > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON opaque value")
		}
		return string(data[start:end]), end, nil
	default:
		return nil, 0, fmt.Errorf("unknown JSON binary type 0x%02x", typ)
	}
}

func jbDecodeEntry(data []byte, entryPos int, large bool, containerStart int) (any, error) {
	if entryPos >= len(data) {
		return nil, fmt.Errorf("truncated JSON entry")
	}
	typ := data[entryPos]
	inline := false
	switch typ {
	case jbLiteral, jbInt16, jbUint16:
		inline = true
	case jbInt32, jbUint32:
		inline = large
	}
	offSize := jbSmallOffset
	if large {
		offSize = jbLargeOffset
	}
	if entryPos+1+offSize > len(data) {
		return nil, fmt.Errorf("truncated JSON entry payload")
	}
	if inline {
		valPos := entryPos + 1
		switch typ {
		case jbLiteral:
			if valPos >= len(data) {
				return nil, fmt.Errorf("truncated JSON inline literal")
			}
			switch data[valPos] {
			case jbNullLiteral:
				return nil, nil
			case jbTrueLiteral:
				return true, nil
			case jbFalseLiteral:
				return false, nil
			default:
				return nil, fmt.Errorf("invalid JSON literal %d", data[valPos])
			}
		case jbInt16:
			return int64(int16(binary.LittleEndian.Uint16(data[valPos:]))), nil
		case jbUint16:
			return int64(binary.LittleEndian.Uint16(data[valPos:])), nil
		case jbInt32:
			return int64(int32(binary.LittleEndian.Uint32(data[valPos:]))), nil
		case jbUint32:
			return int64(binary.LittleEndian.Uint32(data[valPos:])), nil
		}
	}
	off := jbReadOffset(data[entryPos+1:], large)
	pos := containerStart + int(off)
	switch typ {
	case jbSmallObject, jbLargeObject:
		v, _, err := jbDecodeObject(data, pos, typ == jbLargeObject)
		return v, err
	case jbSmallArray, jbLargeArray:
		v, _, err := jbDecodeArray(data, pos, typ == jbLargeArray)
		return v, err
	default:
		v, _, err := jbDecodeValueAt(data, typ, pos)
		return v, err
	}
}

func jbDecodeValueAt(data []byte, typ byte, payloadPos int) (any, int, error) {
	switch typ {
	case jbLiteral:
		if payloadPos >= len(data) {
			return nil, 0, fmt.Errorf("truncated JSON literal")
		}
		switch data[payloadPos] {
		case jbNullLiteral:
			return nil, payloadPos + 1, nil
		case jbTrueLiteral:
			return true, payloadPos + 1, nil
		case jbFalseLiteral:
			return false, payloadPos + 1, nil
		default:
			return nil, 0, fmt.Errorf("invalid JSON literal")
		}
	case jbInt16:
		if payloadPos+2 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON int16")
		}
		return int64(int16(binary.LittleEndian.Uint16(data[payloadPos:]))), payloadPos + 2, nil
	case jbUint16:
		if payloadPos+2 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON uint16")
		}
		return int64(binary.LittleEndian.Uint16(data[payloadPos:])), payloadPos + 2, nil
	case jbInt32:
		if payloadPos+4 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON int32")
		}
		return int64(int32(binary.LittleEndian.Uint32(data[payloadPos:]))), payloadPos + 4, nil
	case jbUint32:
		if payloadPos+4 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON uint32")
		}
		return int64(binary.LittleEndian.Uint32(data[payloadPos:])), payloadPos + 4, nil
	case jbInt64:
		if payloadPos+8 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON int64")
		}
		return int64(binary.LittleEndian.Uint64(data[payloadPos:])), payloadPos + 8, nil
	case jbUint64:
		if payloadPos+8 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON uint64")
		}
		return binary.LittleEndian.Uint64(data[payloadPos:]), payloadPos + 8, nil
	case jbDouble:
		if payloadPos+8 > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON double")
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(data[payloadPos:])), payloadPos + 8, nil
	case jbString:
		n, used, err := jbReadVarLen(data[payloadPos:])
		if err != nil {
			return nil, 0, err
		}
		start := payloadPos + used
		end := start + int(n)
		if end > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON string")
		}
		return string(data[start:end]), end, nil
	case jbOpaque:
		if payloadPos >= len(data) {
			return nil, 0, fmt.Errorf("truncated JSON opaque")
		}
		n, used, err := jbReadVarLen(data[payloadPos+1:])
		if err != nil {
			return nil, 0, err
		}
		start := payloadPos + 1 + used
		end := start + int(n)
		if end > len(data) {
			return nil, 0, fmt.Errorf("truncated JSON opaque data")
		}
		return string(data[start:end]), end, nil
	default:
		return nil, 0, fmt.Errorf("unsupported JSON binary type 0x%02x", typ)
	}
}

func jbDecodeArray(data []byte, start int, large bool) (any, int, error) {
	offSize := jbSmallOffset
	if large {
		offSize = jbLargeOffset
	}
	if start+2*offSize > len(data) {
		return nil, 0, fmt.Errorf("truncated JSON array header")
	}
	var count, size uint64
	if large {
		count = uint64(binary.LittleEndian.Uint32(data[start:]))
		size = uint64(binary.LittleEndian.Uint32(data[start+4:]))
	} else {
		count = uint64(binary.LittleEndian.Uint16(data[start:]))
		size = uint64(binary.LittleEndian.Uint16(data[start+2:]))
	}
	end := start + int(size)
	if end > len(data) || end < start {
		return nil, 0, fmt.Errorf("invalid JSON array size")
	}
	entrySize := 1 + offSize
	entryPos := start + 2*offSize
	if entryPos+int(count)*entrySize > end {
		return nil, 0, fmt.Errorf("truncated JSON array entries")
	}
	out := make([]any, 0, count)
	for i := uint64(0); i < count; i++ {
		v, err := jbDecodeEntry(data[:end], entryPos, large, start)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, v)
		entryPos += entrySize
	}
	return out, end, nil
}

func jbDecodeObject(data []byte, start int, large bool) (any, int, error) {
	offSize := jbSmallOffset
	if large {
		offSize = jbLargeOffset
	}
	if start+2*offSize > len(data) {
		return nil, 0, fmt.Errorf("truncated JSON object header")
	}
	var count, size uint64
	if large {
		count = uint64(binary.LittleEndian.Uint32(data[start:]))
		size = uint64(binary.LittleEndian.Uint32(data[start+4:]))
	} else {
		count = uint64(binary.LittleEndian.Uint16(data[start:]))
		size = uint64(binary.LittleEndian.Uint16(data[start+2:]))
	}
	end := start + int(size)
	if end > len(data) || end < start {
		return nil, 0, fmt.Errorf("invalid JSON object size")
	}
	keyEntrySize := 2 + offSize
	valEntrySize := 1 + offSize
	keyEntryStart := start + 2*offSize
	valEntryStart := keyEntryStart + int(count)*keyEntrySize
	if valEntryStart+int(count)*valEntrySize > end {
		return nil, 0, fmt.Errorf("truncated JSON object entries")
	}
	out := make(map[string]any, count)
	for i := uint64(0); i < count; i++ {
		kp := keyEntryStart + int(i)*keyEntrySize
		koff := jbReadOffset(data[kp:], large)
		klen := int(binary.LittleEndian.Uint16(data[kp+offSize:]))
		kstart := start + int(koff)
		kend := kstart + klen
		if kstart < 0 || kend > end {
			return nil, 0, fmt.Errorf("invalid JSON key offset")
		}
		key := string(data[kstart:kend])
		val, err := jbDecodeEntry(data[:end], valEntryStart+int(i)*valEntrySize, large, start)
		if err != nil {
			return nil, 0, err
		}
		out[key] = val
	}
	return out, end, nil
}
