package mkddb

import (
	"strings"
)

// Windows-1252 (MySQL latin1) mappings for bytes 0x80..0x9F.
var cp1252Extra = map[byte]rune{
	0x80: '\u20AC', 0x82: '\u201A', 0x83: '\u0192', 0x84: '\u201E',
	0x85: '\u2026', 0x86: '\u2020', 0x87: '\u2021', 0x88: '\u02C6',
	0x89: '\u2030', 0x8A: '\u0160', 0x8B: '\u2039', 0x8C: '\u0152',
	0x8E: '\u017D', 0x91: '\u2018', 0x92: '\u2019', 0x93: '\u201C',
	0x94: '\u201D', 0x95: '\u2022', 0x96: '\u2013', 0x97: '\u2014',
	0x98: '\u02DC', 0x99: '\u2122', 0x9A: '\u0161', 0x9B: '\u203A',
	0x9C: '\u0153', 0x9E: '\u017E', 0x9F: '\u0178',
}

var cp1252Reverse = func() map[rune]byte {
	m := make(map[rune]byte, len(cp1252Extra))
	for b, r := range cp1252Extra {
		m[r] = b
	}
	return m
}()

// decodeLatin1 interprets bytes as MySQL's latin1 (cp1252) and returns UTF-8.
func decodeLatin1(b []byte) string {
	var sb strings.Builder
	for _, c := range b {
		if c < 0x80 {
			sb.WriteByte(c)
			continue
		}
		if r, ok := cp1252Extra[c]; ok {
			sb.WriteRune(r)
			continue
		}
		sb.WriteRune(rune(c))
	}
	return sb.String()
}

// encodeLatin1 converts UTF-8 text to MySQL's latin1 (cp1252); characters not
// representable in latin1 become '?'.
func encodeLatin1(s string) []byte {
	out := make([]byte, 0, len(s))
	for _, r := range s {
		switch {
		case r < 0x80:
			out = append(out, byte(r))
		case r >= 0xA0 && r <= 0xFF:
			out = append(out, byte(r))
		default:
			if b, ok := cp1252Reverse[r]; ok {
				out = append(out, b)
			} else {
				out = append(out, '?')
			}
		}
	}
	return out
}

func encodeASCII(s string) []byte {
	out := make([]byte, 0, len(s))
	for _, r := range s {
		if r < 0x80 {
			out = append(out, byte(r))
		} else {
			out = append(out, '?')
		}
	}
	return out
}

// convertCharsetValue implements CONVERT(expr USING charset) semantics.
func convertCharsetValue(v any, target string) (any, error) {
	cs, err := normalizeCharset(target)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	var raw []byte
	switch x := v.(type) {
	case []byte:
		raw = x
	case string:
		raw = []byte(x)
	default:
		raw = []byte(stringSQL(v))
	}
	return string(encodeCharsetBytes(cs, string(raw))), nil
}

// encodeCharsetBytes encodes a UTF-8 Go string into the target MySQL charset's
// byte representation (used by CONVERT ... USING / CAST ... CHARACTER SET).
func encodeCharsetBytes(cs, s string) []byte {
	switch cs {
	case "binary":
		return []byte(s)
	case "utf8mb4", "utf8mb3", "":
		if cs == "utf8mb3" {
			// Replace supplementary code points with '?', matching MySQL.
			var sb strings.Builder
			for _, r := range s {
				if r > 0xFFFF {
					sb.WriteByte('?')
				} else {
					sb.WriteRune(r)
				}
			}
			return []byte(sb.String())
		}
		return []byte(s)
	case "ascii":
		return encodeASCII(s)
	case "utf16":
		return encodeUTF16(s, false)
	case "utf16le":
		return encodeUTF16(s, true)
	case "ucs2":
		return encodeUCS2(s)
	case "utf32":
		return encodeUTF32(s)
	}
	if tbl, ok := charsetSingleByteTables[cs]; ok {
		initCharsetEncodeTables()
		rev := charsetSingleByteEncode[cs]
		out := make([]byte, 0, len(s))
		for _, r := range s {
			switch {
			case r < 0x80:
				out = append(out, byte(r))
			default:
				if b, ok2 := rev[r]; ok2 {
					out = append(out, b)
				} else {
					out = append(out, '?')
				}
			}
		}
		_ = tbl
		return out
	}
	if out, ok := encodeCJKCharset(cs, s); ok {
		return out
	}
	return []byte(s)
}

func encodeUTF16(s string, little bool) []byte {
	out := make([]byte, 0, len(s)*2)
	put := func(u uint16) {
		if little {
			out = append(out, byte(u), byte(u>>8))
		} else {
			out = append(out, byte(u>>8), byte(u))
		}
	}
	for _, r := range s {
		if r <= 0xFFFF {
			if r >= 0xD800 && r <= 0xDFFF {
				put(0xFFFD)
				continue
			}
			put(uint16(r))
			continue
		}
		r -= 0x10000
		put(uint16(0xD800 + (r >> 10)))
		put(uint16(0xDC00 + (r & 0x3FF)))
	}
	return out
}

func encodeUCS2(s string) []byte {
	out := make([]byte, 0, len(s)*2)
	for _, r := range s {
		if r > 0xFFFF || (r >= 0xD800 && r <= 0xDFFF) {
			r = '?'
		}
		out = append(out, byte(r>>8), byte(r))
	}
	return out
}

func encodeUTF32(s string) []byte {
	out := make([]byte, 0, len(s)*4)
	for _, r := range s {
		if r > 0x10FFFF || (r >= 0xD800 && r <= 0xDFFF) {
			r = 0xFFFD
		}
		out = append(out, byte(r>>24), byte(r>>16), byte(r>>8), byte(r))
	}
	return out
}

// decodeCharsetBytes decodes bytes in a MySQL charset into a UTF-8 Go string.
// Supported: single-byte charsets (latin1/latin2/cp1250/cp1251/...), ascii,
// binary, utf8mb4/utf8mb3, utf16/utf16le/ucs2/utf32.
func decodeCharsetBytes(cs string, raw []byte) string {
	switch cs {
	case "binary", "utf8mb4", "utf8mb3", "":
		return string(raw)
	case "ascii":
		var sb strings.Builder
		for _, b := range raw {
			if b < 0x80 {
				sb.WriteByte(b)
			} else {
				sb.WriteByte('?')
			}
		}
		return sb.String()
	case "utf16", "utf16le":
		little := cs == "utf16le"
		var sb strings.Builder
		for i := 0; i+1 < len(raw); i += 2 {
			var u uint16
			if little {
				u = uint16(raw[i]) | uint16(raw[i+1])<<8
			} else {
				u = uint16(raw[i])<<8 | uint16(raw[i+1])
			}
			if u >= 0xD800 && u <= 0xDBFF && i+3 < len(raw) {
				var u2 uint16
				if little {
					u2 = uint16(raw[i+2]) | uint16(raw[i+3])<<8
				} else {
					u2 = uint16(raw[i+2])<<8 | uint16(raw[i+3])
				}
				if u2 >= 0xDC00 && u2 <= 0xDFFF {
					r := 0x10000 + (rune(u-0xD800) << 10) + rune(u2-0xDC00)
					sb.WriteRune(r)
					i += 2
					continue
				}
			}
			sb.WriteRune(rune(u))
		}
		return sb.String()
	case "ucs2":
		var sb strings.Builder
		for i := 0; i+1 < len(raw); i += 2 {
			u := uint16(raw[i])<<8 | uint16(raw[i+1])
			sb.WriteRune(rune(u))
		}
		return sb.String()
	case "utf32":
		var sb strings.Builder
		for i := 0; i+3 < len(raw); i += 4 {
			r := rune(raw[i])<<24 | rune(raw[i+1])<<16 | rune(raw[i+2])<<8 | rune(raw[i+3])
			if r > 0x10FFFF {
				r = '?'
			}
			sb.WriteRune(r)
		}
		return sb.String()
	}
	if tbl, ok := charsetSingleByteTables[cs]; ok {
		var sb strings.Builder
		for _, b := range raw {
			if b < 0x80 {
				sb.WriteByte(b)
			} else {
				sb.WriteRune(tbl[b-0x80])
			}
		}
		return sb.String()
	}
	if s, ok := decodeCJKCharset(cs, raw); ok {
		return s
	}
	return string(raw)
}

func (db *DB) padCharColumn(col *Column, v any) any {
	if db == nil || col == nil || !db.padCharToFullLength() || v == nil {
		return v
	}
	if col.Type.Kind != TypeChar || col.Type.Length <= 0 {
		return v
	}
	str, ok := v.(string)
	if !ok || len(str) >= col.Type.Length {
		return v
	}
	return str + strings.Repeat(" ", col.Type.Length-len(str))
}

// decodeColumn decodes one column and applies PAD_CHAR_TO_FULL_LENGTH.
func (db *DB) decodeColumn(s *Schema, ci int, raw []byte) (any, error) {
	v, err := DecodeColumn(s, ci, raw)
	if err != nil {
		return nil, err
	}
	if db != nil && db.padCharToFullLength() && ci >= 0 && ci < len(s.Columns) {
		return db.padCharColumn(&s.Columns[ci], v), nil
	}
	return v, nil
}

// decodePrunedRow decodes (possibly pruned) row columns and pads CHAR values
// when PAD_CHAR_TO_FULL_LENGTH is active.
func (db *DB) decodePrunedRow(s *Schema, raw []byte, idx []int) ([]any, error) {
	if db != nil && db.core != nil {
		db.core.rowsDecoded.Add(1)
	}
	vals, err := decodePrunedRow(s, raw, idx)
	if err != nil || db == nil || !db.padCharToFullLength() {
		return vals, err
	}
	if idx == nil {
		for i := range s.Columns {
			if i < len(vals) {
				vals[i] = db.padCharColumn(&s.Columns[i], vals[i])
			}
		}
		return vals, nil
	}
	for j, ci := range idx {
		if j < len(vals) && ci >= 0 && ci < len(s.Columns) {
			vals[j] = db.padCharColumn(&s.Columns[ci], vals[j])
		}
	}
	return vals, nil
}
