package mkddb

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"io"
	"strings"
	"sync"
)

var (
	charsetCJKOnce   sync.Once
	charsetCJKDecode = map[string]map[string]rune{}
	charsetCJKEncode = map[string]map[rune]string{}
)

func initCharsetCJKTables() {
	charsetCJKOnce.Do(func() {
		for cs, blob := range charsetCJKBlobs {
			gz, err := base64.StdEncoding.DecodeString(blob)
			if err != nil {
				continue
			}
			zr, err := gzip.NewReader(bytes.NewReader(gz))
			if err != nil {
				continue
			}
			raw, err := io.ReadAll(zr)
			_ = zr.Close()
			if err != nil {
				continue
			}
			dec := make(map[string]rune, len(raw)/3)
			enc := make(map[rune]string, len(raw)/3)
			off := 0
			prev := uint32(0)
			readVarint := func() (uint32, bool) {
				var v uint32
				var shift uint
				for off < len(raw) {
					b := raw[off]
					off++
					v |= uint32(b&0x7f) << shift
					if b&0x80 == 0 {
						return v, true
					}
					shift += 7
					if shift > 35 {
						return 0, false
					}
				}
				return 0, false
			}
			for off < len(raw) {
				delta, ok := readVarint()
				if !ok || off >= len(raw) {
					break
				}
				prev += delta
				blen := int(raw[off])
				off++
				if blen < 1 || blen > 4 || off+blen > len(raw) {
					break
				}
				bs := string(raw[off : off+blen])
				off += blen
				dec[bs] = rune(prev)
				if _, exists := enc[rune(prev)]; !exists {
					enc[rune(prev)] = bs
				}
			}
			charsetCJKDecode[cs] = dec
			charsetCJKEncode[cs] = enc
		}
	})
}

func encodeCJKCharset(cs, s string) ([]byte, bool) {
	initCharsetCJKTables()
	enc, ok := charsetCJKEncode[cs]
	if !ok {
		return nil, false
	}
	out := make([]byte, 0, len(s)*2)
	for _, r := range s {
		if r < 0x80 {
			out = append(out, byte(r))
			continue
		}
		if b, ok := enc[r]; ok {
			out = append(out, b...)
		} else {
			out = append(out, '?')
		}
	}
	return out, true
}

func decodeCJKCharset(cs string, raw []byte) (string, bool) {
	initCharsetCJKTables()
	dec, ok := charsetCJKDecode[cs]
	if !ok {
		return "", false
	}
	var sb strings.Builder
	for i := 0; i < len(raw); {
		matched := false
		for l := 4; l >= 1; l-- {
			if i+l > len(raw) {
				continue
			}
			if r, ok := dec[string(raw[i:i+l])]; ok {
				sb.WriteRune(r)
				i += l
				matched = true
				break
			}
		}
		if !matched {
			sb.WriteByte('?')
			i++
		}
	}
	return sb.String(), true
}
