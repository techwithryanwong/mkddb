package mkddb

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"io"
	"sync"
	"unicode/utf8"
)

var (
	cjkCollationOnce   sync.Once
	cjkCollationTables map[string]map[string][]uint16
	cjkCollationErr    error
)

// loadCJKCollationTables decodes the generated CJW1 blob of MySQL 8.4.13
// CJK WEIGHT_STRING tables (collation_cjk_tables.go). Each table maps a
// charset byte sequence to its byte weights (stored as uint16 byte values).
func loadCJKCollationTables() (map[string]map[string][]uint16, error) {
	cjkCollationOnce.Do(func() {
		gz, err := base64.StdEncoding.DecodeString(collationCJKWeightBlobB64)
		if err != nil {
			cjkCollationErr = err
			return
		}
		r, err := gzip.NewReader(bytes.NewReader(gz))
		if err != nil {
			cjkCollationErr = err
			return
		}
		raw, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			cjkCollationErr = err
			return
		}
		if len(raw) < 4 || string(raw[:4]) != "CJW1" {
			cjkCollationErr = io.ErrUnexpectedEOF
			return
		}
		pos := 4
		readUV := func() (uint64, bool) {
			var v uint64
			var shift uint
			for pos < len(raw) {
				b := raw[pos]
				pos++
				v |= uint64(b&0x7f) << shift
				if b&0x80 == 0 {
					return v, true
				}
				shift += 7
				if shift > 63 {
					return 0, false
				}
			}
			return 0, false
		}
		nTables, ok := readUV()
		if !ok {
			cjkCollationErr = io.ErrUnexpectedEOF
			return
		}
		tables := make(map[string]map[string][]uint16, nTables)
		for ti := uint64(0); ti < nTables; ti++ {
			nameLen, ok := readUV()
			if !ok || pos+int(nameLen) > len(raw) {
				cjkCollationErr = io.ErrUnexpectedEOF
				return
			}
			name := string(raw[pos : pos+int(nameLen)])
			pos += int(nameLen)
			nEntries, ok := readUV()
			if !ok {
				cjkCollationErr = io.ErrUnexpectedEOF
				return
			}
			entries := make(map[string][]uint16, nEntries)
			for ei := uint64(0); ei < nEntries; ei++ {
				keyLen, ok := readUV()
				if !ok || pos+int(keyLen) > len(raw) {
					cjkCollationErr = io.ErrUnexpectedEOF
					return
				}
				key := string(raw[pos : pos+int(keyLen)])
				pos += int(keyLen)
				wLen, ok := readUV()
				if !ok || pos+int(wLen) > len(raw) {
					cjkCollationErr = io.ErrUnexpectedEOF
					return
				}
				ws := make([]uint16, wLen)
				for wi := range ws {
					ws[wi] = uint16(raw[pos+wi])
				}
				pos += int(wLen)
				entries[key] = ws
			}
			tables[name] = entries
		}
		cjkCollationTables = tables
	})
	return cjkCollationTables, cjkCollationErr
}

func collationCJKWeightTable(name string) map[string][]uint16 {
	tables, err := loadCJKCollationTables()
	if err != nil || tables == nil {
		return nil
	}
	return tables[name]
}

// rawWeights computes comparison weights for raw charset bytes. For cjk_table
// collations it longest-matches character sequences against the oracle-derived
// per-character table; for charset_bytes (_bin) collations the weights are the
// encoded bytes themselves.
func (p *collationPlan) rawWeights(raw []byte) []uint16 {
	if p == nil {
		return nil
	}
	if p.charTable != nil {
		out := make([]uint16, 0, len(raw)*2)
		for i := 0; i < len(raw); {
			matched := false
			maxL := 4
			if maxL > len(raw)-i {
				maxL = len(raw) - i
			}
			for l := maxL; l >= 1; l-- {
				if ws, ok := p.charTable[string(raw[i:i+l])]; ok && len(ws) > 0 {
					out = append(out, ws...)
					i += l
					matched = true
					break
				}
			}
			if !matched {
				out = append(out, uint16(raw[i]))
				i++
			}
		}
		return out
	}
	out := make([]uint16, len(raw))
	for i, b := range raw {
		out[i] = uint16(b)
	}
	return out
}

func cjkCharsetEncoder(cs string) func(string) []byte {
	return func(s string) []byte {
		if !utf8.ValidString(s) {
			return []byte(s)
		}
		return encodeCharsetBytes(cs, s)
	}
}
