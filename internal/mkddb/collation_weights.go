package mkddb

import (
	"bytes"
	"encoding/binary"
	"strings"
	"sync"
	"unicode/utf8"
)

// collationWeightSpec describes how a MySQL collation is represented in the
// generated collation weight tables (collation_tables.go).
type collationWeightSpec struct {
	kind         string
	levels       int
	ovkey        string
	family       string
	localeSuffix string
	table        string
	charset      string
}

var collationWeightSpecs map[string]collationWeightSpec

func lookupCollationWeightSpec(coll string) (collationWeightSpec, bool) {
	c := canonicalCollationAlias(strings.ToLower(strings.TrimSpace(coll)))
	if c == "" {
		c = "utf8mb4_general_ci"
	}
	spec, ok := collationWeightSpecs[c]
	if !ok {
		// utf8mb3 aliases map like utf8mb4 for Unicode weight tables.
		if strings.HasPrefix(c, "utf8mb4_") {
			if alt, ok2 := collationWeightSpecs["utf8mb3_"+strings.TrimPrefix(c, "utf8mb4_")]; ok2 {
				return alt, true
			}
		}
	}
	return spec, ok
}

type collationPlan struct {
	coll         string
	kind         string
	levels       int
	base         []map[uint32][][]uint16
	override     []map[uint32][][]uint16
	contractions map[string][][]uint16
	maxContLen   int
	byteTable    map[uint32][][]uint16
	charTable    map[string][]uint16
	byteEnc      func(string) []byte
	pad          bool
}

var collationPlanCache sync.Map

func collationPlanFor(coll string) (*collationPlan, bool) {
	c := canonicalCollationAlias(strings.ToLower(strings.TrimSpace(coll)))
	if c == "" {
		c = "utf8mb4_general_ci"
	}
	if v, ok := collationPlanCache.Load(c); ok {
		if v == nil {
			return nil, false
		}
		return v.(*collationPlan), true
	}
	spec, ok := lookupCollationWeightSpec(c)
	if !ok {
		collationPlanCache.Store(c, nil)
		return nil, false
	}
	p := &collationPlan{coll: c, kind: spec.kind, levels: spec.levels, pad: !isNoPadCollation(c)}
	if p.levels <= 0 {
		p.levels = 1
	}
	switch spec.kind {
	case "0900":
		p.base = make([]map[uint32][][]uint16, p.levels)
		p.override = make([]map[uint32][][]uint16, p.levels)
		for li := 0; li < p.levels; li++ {
			if li < 3 {
				p.base[li] = collationWeightTable("base0900." + string(rune('0'+li)))
			}
			p.override[li] = collationWeightTable("o0900." + spec.ovkey + "." + string(rune('0'+li)))
		}
		if cm := collationContractionWeights[spec.ovkey]; cm != nil {
			p.contractions = cm
			for k := range cm {
				if len(k) > p.maxContLen {
					p.maxContLen = len(k)
				}
			}
		}
	case "legacy":
		p.base = []map[uint32][][]uint16{collationWeightTable("base_" + spec.family + ".0")}
		var ov map[uint32][][]uint16
		if spec.family == "unicode" && spec.localeSuffix != "" {
			ov = collationWeightTable("ounicode." + spec.localeSuffix + ".0")
		}
		p.override = []map[uint32][][]uint16{ov}
		var ckey string
		switch spec.family {
		case "unicode":
			suf := spec.localeSuffix
			if suf == "" {
				suf = "unicode_ci"
			}
			ckey = "legacy:unicode:" + suf
		case "general":
			ckey = "legacy:general"
		case "general500":
			ckey = "legacy:general500"
		case "unicode520":
			ckey = "legacy:unicode520"
		}
		if cm := collationContractionWeights[ckey]; cm != nil {
			p.contractions = cm
			for k := range cm {
				if len(k) > p.maxContLen {
					p.maxContLen = len(k)
				}
			}
		}
	case "latin1_table":
		p.byteTable = collationWeightTable(spec.table)
		p.byteEnc = func(s string) []byte {
			if !utf8.ValidString(s) {
				return []byte(s)
			}
			return encodeLatin1(s)
		}
		p.levels = 1
	case "ascii_table":
		p.byteTable = collationWeightTable(spec.table)
		p.byteEnc = encodeASCII
		p.levels = 1
	case "single_byte_table":
		p.byteTable = collationWeightTable(spec.table)
		cs := spec.charset
		p.byteEnc = func(s string) []byte {
			if !utf8.ValidString(s) {
				return []byte(s)
			}
			return encodeCharsetBytes(cs, s)
		}
		p.levels = 1
	case "cjk_table":
		p.charTable = collationCJKWeightTable(spec.table)
		if p.charTable == nil {
			collationPlanCache.Store(c, nil)
			return nil, false
		}
		p.byteEnc = cjkCharsetEncoder(spec.charset)
		p.levels = 1
	case "charset_bytes":
		p.byteEnc = cjkCharsetEncoder(spec.charset)
		p.levels = 1
	case "latin1_bytes":
		p.byteEnc = func(s string) []byte {
			if !utf8.ValidString(s) {
				return []byte(s)
			}
			return encodeLatin1(s)
		}
	case "ascii_bytes":
		p.byteEnc = encodeASCII
	case "binary", "binary0900", "codepoint_bin", "tolower":
		// handled by byte/codepoint comparison paths
	default:
		collationPlanCache.Store(c, nil)
		return nil, false
	}
	collationPlanCache.Store(c, p)
	return p, true
}

func appendWeightSeq(dst []uint16, src []uint16) []uint16 {
	return append(dst, src...)
}

func (p *collationPlan) runeSeq(cp uint32, li int) []uint16 {
	var ws []uint16
	if li < len(p.base) && p.base[li] != nil {
		if lv, ok := p.base[li][cp]; ok && len(lv) > 0 {
			ws = lv[0]
		}
	}
	if li < len(p.override) && p.override[li] != nil {
		if lv, ok := p.override[li][cp]; ok {
			if len(lv) > 0 {
				ws = lv[0]
			} else {
				ws = nil
			}
		}
	}
	return ws
}

// weightLevels computes the comparison weights for each level of s.
func (p *collationPlan) weightLevels(s string) [][]uint16 {
	if p.pad {
		s = strings.TrimRight(s, " ")
	}
	return p.weightLevelsExact(s)
}

// weightLevelsExact computes weights without PAD SPACE trimming (used by
// WEIGHT_STRING, which reflects the literal string's trailing space weights).
func (p *collationPlan) weightLevelsExact(s string) [][]uint16 {
	out := make([][]uint16, p.levels)
	if p.charTable != nil || p.kind == "charset_bytes" {
		raw := []byte(s)
		if p.byteEnc != nil {
			raw = p.byteEnc(s)
		}
		out[0] = p.rawWeights(raw)
		return out
	}
	if p.byteTable != nil {
		raw := p.byteEnc(s)
		for _, b := range raw {
			if lv, ok := p.byteTable[uint32(b)]; ok && len(lv) > 0 {
				out[0] = append(out[0], lv[0]...)
			}
		}
		return out
	}
	for i := 0; i < len(s); {
		if p.maxContLen >= 2 {
			matched := false
			maxL := p.maxContLen
			if maxL > len(s)-i {
				maxL = len(s) - i
			}
			for l := maxL; l >= 2; l-- {
				if sub := s[i : i+l]; sub != "" {
					if lv, ok := p.contractions[sub]; ok {
						for li := 0; li < p.levels && li < len(lv); li++ {
							out[li] = appendWeightSeq(out[li], lv[li])
						}
						i += l
						matched = true
						break
					}
				}
			}
			if matched {
				continue
			}
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		i += size
		if r == utf8.RuneError && size == 1 {
			// invalid UTF-8 byte: fall back to byte weight if present
			for li := 0; li < p.levels; li++ {
				out[li] = appendWeightSeq(out[li], p.runeSeq(uint32(s[i-1]), li))
			}
			continue
		}
		cp := uint32(r)
		for li := 0; li < p.levels; li++ {
			out[li] = appendWeightSeq(out[li], p.runeSeq(cp, li))
		}
	}
	return out
}

// weightLevelsBytes computes weights for raw charset bytes (used for
// binary-string values compared under single-byte collations).
func (p *collationPlan) weightLevelsBytes(raw []byte) [][]uint16 {
	out := make([][]uint16, p.levels)
	if p.pad {
		raw = bytes.TrimRight(raw, " ")
	}
	if p.charTable != nil || p.kind == "charset_bytes" {
		out[0] = p.rawWeights(raw)
		return out
	}
	if p.byteTable == nil {
		return p.weightLevels(string(raw))
	}
	for _, b := range raw {
		if lv, ok := p.byteTable[uint32(b)]; ok && len(lv) > 0 {
			out[0] = append(out[0], lv[0]...)
		}
	}
	return out
}

// runeWeights returns the weight sequence for a single rune (no contractions).
func (p *collationPlan) runeWeights(r rune) [][]uint16 {
	out := make([][]uint16, p.levels)
	if p.charTable != nil || p.kind == "charset_bytes" {
		var raw []byte
		if p.byteEnc != nil {
			raw = p.byteEnc(string(r))
		}
		out[0] = p.rawWeights(raw)
		return out
	}
	if p.byteTable != nil {
		var raw []byte
		if p.byteEnc != nil {
			raw = p.byteEnc(string(r))
		}
		for _, b := range raw {
			if lv, ok := p.byteTable[uint32(b)]; ok && len(lv) > 0 {
				out[0] = append(out[0], lv[0]...)
			}
		}
		return out
	}
	for li := 0; li < p.levels; li++ {
		out[li] = appendWeightSeq(out[li], p.runeSeq(uint32(r), li))
	}
	return out
}

func compareWeightSlices(a, b []uint16) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	}
	return 0
}

func weightLevelsEqual(a, b [][]uint16) bool {
	for i := range a {
		if i >= len(b) {
			return false
		}
		if compareWeightSlices(a[i], b[i]) != 0 {
			return false
		}
	}
	return true
}

// compareCollatedPlan compares two strings using a weight-table collation.
func compareCollatedPlan(a, b string, p *collationPlan) int {
	if a == b {
		return 0
	}
	switch p.kind {
	case "binary", "binary0900":
		return strings.Compare(a, b)
	case "latin1_bytes", "ascii_bytes", "charset_bytes":
		ba := p.byteEnc(a)
		if p.pad {
			ba = bytes.TrimRight(ba, " ")
		}
		bb := p.byteEnc(b)
		if p.pad {
			bb = bytes.TrimRight(bb, " ")
		}
		return bytes.Compare(ba, bb)
	case "codepoint_bin":
		if p.pad {
			a = strings.TrimRight(a, " ")
			b = strings.TrimRight(b, " ")
		}
		return strings.Compare(a, b)
	case "tolower":
		if p.pad {
			a = strings.TrimRight(a, " ")
			b = strings.TrimRight(b, " ")
		}
		return strings.Compare(strings.ToLower(a), strings.ToLower(b))
	}
	la := p.weightLevels(a)
	lb := p.weightLevels(b)
	for li := 0; li < p.levels; li++ {
		if c := compareWeightSlices(la[li], lb[li]); c != 0 {
			return c
		}
	}
	return 0
}

// collationWeightKey returns a canonical key for grouping/DISTINCT equality
// under the given collation, using the same weights as compareStringsCollated.
func collationWeightKey(s, coll string) (string, bool) {
	p, ok := collationPlanFor(coll)
	if !ok {
		return "", false
	}
	var buf bytes.Buffer
	switch p.kind {
	case "binary", "binary0900":
		buf.WriteByte('B')
		buf.WriteString(s)
		return buf.String(), true
	case "latin1_bytes", "ascii_bytes", "charset_bytes":
		b := p.byteEnc(s)
		if p.pad {
			b = bytes.TrimRight(b, " ")
		}
		buf.WriteByte('b')
		buf.Write(b)
		return buf.String(), true
	case "codepoint_bin":
		if p.pad {
			s = strings.TrimRight(s, " ")
		}
		buf.WriteByte('c')
		buf.WriteString(s)
		return buf.String(), true
	case "tolower":
		if p.pad {
			s = strings.TrimRight(s, " ")
		}
		buf.WriteByte('l')
		buf.WriteString(strings.ToLower(s))
		return buf.String(), true
	}
	lv := p.weightLevels(s)
	buf.WriteByte('W')
	for li := 0; li < p.levels; li++ {
		var lenb [10]byte
		n := binary.PutUvarint(lenb[:], uint64(len(lv[li])))
		buf.Write(lenb[:n])
		for _, w := range lv[li] {
			buf.WriteByte(byte(w >> 8))
			buf.WriteByte(byte(w))
		}
	}
	return buf.String(), true
}

// weightStringBytes renders MySQL's WEIGHT_STRING() output for a collation.
func weightStringBytes(s, coll string) ([]byte, bool) {
	p, ok := collationPlanFor(coll)
	if !ok {
		return nil, false
	}
	switch p.kind {
	case "binary", "binary0900":
		return []byte(s), true
	case "latin1_bytes", "ascii_bytes", "charset_bytes":
		return p.byteEnc(s), true
	case "codepoint_bin":
		width := 2
		if strings.HasPrefix(p.coll, "utf8mb4_") {
			width = 3
		} else if strings.HasPrefix(p.coll, "utf32_") {
			width = 4
		}
		var out []byte
		for _, r := range s {
			v := uint32(r)
			for sh := (width - 1) * 8; sh >= 0; sh -= 8 {
				out = append(out, byte(v>>uint(sh)))
			}
		}
		return out, true
	case "tolower":
		low := strings.ToLower(s)
		var out []byte
		for _, r := range low {
			out = append(out, byte(uint32(r)>>8), byte(uint32(r)))
		}
		return out, true
	}
	lv := p.weightLevelsExact(s)
	// For byte-weight tables (latin1/ascii/CJK), preserve 1-byte weights.
	if p.byteTable != nil || p.charTable != nil {
		out := make([]byte, 0, len(lv[0]))
		for _, w := range lv[0] {
			out = append(out, byte(w))
		}
		return out, true
	}
	var out []byte
	emitted := false
	for li := 0; li < len(lv); li++ {
		if len(lv[li]) == 0 {
			continue
		}
		if emitted {
			out = append(out, 0, 0)
		}
		for _, w := range lv[li] {
			out = append(out, byte(w>>8), byte(w))
		}
		emitted = true
	}
	return out, true
}

// likeMatchCollatedWeights performs LIKE with MySQL collation weight equality
// per character. Wildcards match one/many characters, not weight units, so
// expansions such as ß == ss do not make 'ß' LIKE 'ss' true (matching MySQL).
func likeMatchCollatedWeights(pattern, s string, esc rune, p *collationPlan) bool {
	defer noteLikeMatch()
	pr := []rune(pattern)
	sr := []rune(s)
	type state struct{ pi, si int }
	memo := map[state]bool{}
	seen := map[state]bool{}
	srW := make([][][]uint16, len(sr))
	for i, r := range sr {
		srW[i] = p.runeWeights(r)
	}
	runeW := func(r rune) [][]uint16 { return p.runeWeights(r) }
	var match func(pi, si int) bool
	match = func(pi, si int) bool {
		st := state{pi, si}
		if seen[st] {
			return memo[st]
		}
		seen[st] = true
		var res bool
		switch {
		case pi == len(pr):
			res = si == len(sr)
		case esc != 0 && pr[pi] == esc && pi+1 < len(pr):
			res = si < len(sr) && weightLevelsEqual(runeW(pr[pi+1]), srW[si]) && match(pi+2, si+1)
		case pr[pi] == '%':
			res = match(pi+1, si) || (si < len(sr) && match(pi, si+1))
		case pr[pi] == '_':
			res = si < len(sr) && match(pi+1, si+1)
		default:
			res = si < len(sr) && weightLevelsEqual(runeW(pr[pi]), srW[si]) && match(pi+1, si+1)
		}
		memo[st] = res
		return res
	}
	return match(0, 0)
}
