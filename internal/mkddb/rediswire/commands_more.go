package rediswire

import (
	"math"
	"sort"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/kv"
)

// ---- BITFIELD ----

func (sess *session) cmdBitField(args [][]byte, readOnly bool) {
	if len(args) < 2 {
		sess.wrongArity(string(args[0]))
		return
	}
	overflow := "WRAP"
	var ops []kv.BitFieldOp
	for i := 2; i < len(args); {
		opName := parseUpper(args[i])
		switch opName {
		case "OVERFLOW":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			mode := parseUpper(args[i+1])
			if mode != "WRAP" && mode != "SAT" && mode != "FAIL" {
				sess.writeError("ERR Invalid OVERFLOW type specified")
				return
			}
			overflow = mode
			i += 2
		case "GET", "SET", "INCRBY":
			need := 2
			if opName != "GET" {
				need = 3
			}
			if i+need >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			signed, bits, tok, ok := parseBitFieldType(args[i+1])
			if !ok {
				sess.writeError("ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.")
				return
			}
			offset, ok := parseBitFieldOffset(args[i+2], bits)
			if !ok {
				sess.writeError("ERR bit offset is not an integer or out of range")
				return
			}
			op := kv.BitFieldOp{Signed: signed, Bits: bits, Offset: offset, Overflow: overflow}
			switch opName {
			case "GET":
				op.Kind = kv.BitFieldGet
			case "SET":
				if readOnly {
					sess.writeError("ERR BITFIELD_RO only supports the GET subcommand")
					return
				}
				v, ok := parseI64(args[i+3])
				if !ok {
					sess.writeError("ERR value is not an integer or out of range")
					return
				}
				op.Kind = kv.BitFieldSet
				op.Value = v
			case "INCRBY":
				if readOnly {
					sess.writeError("ERR BITFIELD_RO only supports the GET subcommand")
					return
				}
				v, ok := parseI64(args[i+3])
				if !ok {
					sess.writeError("ERR value is not an integer or out of range")
					return
				}
				op.Kind = kv.BitFieldIncrBy
				op.Value = v
			}
			ops = append(ops, op)
			i += need + 1
			_ = tok
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	results, err := sess.srv.store.BitField(args[1], ops)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeArrayHeader(len(results))
	for _, r := range results {
		if r == nil {
			sess.writeNullBulk()
			continue
		}
		switch v := r.(type) {
		case int64:
			sess.writeInt(v)
		case int:
			sess.writeInt(int64(v))
		}
	}
}

func parseBitFieldType(b []byte) (signed bool, bits int, tok string, ok bool) {
	if len(b) < 2 {
		return false, 0, "", false
	}
	switch b[0] {
	case 'i', 'I':
		signed = true
	case 'u', 'U':
		signed = false
	default:
		return false, 0, "", false
	}
	n, err := strconv.Atoi(string(b[1:]))
	if err != nil {
		return false, 0, "", false
	}
	if signed {
		if n < 1 || n > 64 {
			return false, 0, "", false
		}
	} else if n < 1 || n > 63 {
		return false, 0, "", false
	}
	return signed, n, string(b), true
}

func parseBitFieldOffset(b []byte, bits int) (uint64, bool) {
	s := string(b)
	mult := false
	if strings.HasPrefix(s, "#") {
		mult = true
		s = s[1:]
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	off := uint64(n)
	if mult {
		if off > ((1<<32)-1)/uint64(bits) {
			return 0, false
		}
		off *= uint64(bits)
	}
	if off > (1<<32)-1 || off+uint64(bits) > (1<<32) {
		return 0, false
	}
	return off, true
}

// ---- SORT ----

type sortEntry struct {
	elem  []byte
	byVal []byte
	hasBy bool
	order int
	score float64
}

func (sess *session) cmdSort(args [][]byte, readOnly bool) {
	if len(args) < 2 {
		sess.wrongArity(string(args[0]))
		return
	}
	byPattern := ""
	byNoSort := false
	alpha := false
	desc := false
	hasLimit := false
	var limitOffset, limitCount int64
	var getPatterns []string
	var storeDest []byte
	for i := 2; i < len(args); {
		opt := parseUpper(args[i])
		switch opt {
		case "BY":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			byPattern = string(args[i+1])
			if strings.EqualFold(byPattern, "nosort") {
				byNoSort = true
			}
			i += 2
		case "LIMIT":
			if i+2 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			o, ok1 := parseI64(args[i+1])
			c, ok2 := parseI64(args[i+2])
			if !ok1 || !ok2 {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			hasLimit = true
			limitOffset, limitCount = o, c
			i += 3
		case "GET":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			getPatterns = append(getPatterns, string(args[i+1]))
			i += 2
		case "ASC":
			desc = false
			i++
		case "DESC":
			desc = true
			i++
		case "ALPHA":
			alpha = true
			i++
		case "STORE":
			if readOnly {
				sess.writeError("ERR syntax error")
				return
			}
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			storeDest = args[i+1]
			i += 2
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	st := sess.srv.store
	key := args[1]
	typ, err := st.Type(key)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	var elems [][]byte
	switch typ {
	case "none":
		elems = nil
	case "list":
		elems, err = st.LRange(key, 0, -1)
	case "set":
		elems, err = st.SMembers(key)
	case "zset":
		var items []kv.ZItem
		items, err = st.ZRange(key, 0, -1, false)
		elems = make([][]byte, len(items))
		for i, it := range items {
			elems[i] = []byte(it.Member)
		}
	default:
		sess.writeError("WRONGTYPE Operation against a key holding the wrong kind of value")
		return
	}
	if err != nil {
		sess.writeKVError(err)
		return
	}
	// Build sort entries with BY weights.
	entries := make([]sortEntry, len(elems))
	for i, el := range elems {
		entries[i] = sortEntry{elem: el, order: i}
		if byPattern != "" && !byNoSort {
			val, ok := sess.sortLookupPattern(byPattern, el)
			entries[i].byVal = val
			entries[i].hasBy = ok
		} else {
			entries[i].byVal = el
			entries[i].hasBy = true
		}
	}
	if !byNoSort {
		var sortErr string
		if alpha {
			sort.SliceStable(entries, func(i, j int) bool {
				a, b := entries[i].byVal, entries[j].byVal
				if !entries[i].hasBy {
					a = nil
				}
				if !entries[j].hasBy {
					b = nil
				}
				cmp := strings.Compare(string(a), string(b))
				if desc {
					return cmp > 0
				}
				return cmp < 0
			})
		} else {
			for i := range entries {
				if !entries[i].hasBy {
					entries[i].score = 0
					continue
				}
				if len(entries[i].byVal) == 0 && byPattern != "" {
					entries[i].score = 0
					continue
				}
				f, perr := strconv.ParseFloat(strings.TrimSpace(string(entries[i].byVal)), 64)
				if perr != nil || math.IsNaN(f) {
					if byPattern != "" && !entries[i].hasBy {
						f = 0
					} else {
						sortErr = "ERR One or more scores can't be converted into double"
						break
					}
				}
				entries[i].score = f
			}
			if sortErr != "" {
				sess.writeError(sortErr)
				return
			}
			sort.SliceStable(entries, func(i, j int) bool {
				if entries[i].score == entries[j].score {
					return false
				}
				if desc {
					return entries[i].score > entries[j].score
				}
				return entries[i].score < entries[j].score
			})
		}
	}
	if hasLimit {
		if limitOffset < 0 {
			limitOffset = 0
		}
		if limitOffset >= int64(len(entries)) {
			entries = nil
		} else {
			entries = entries[limitOffset:]
			if limitCount >= 0 && int64(len(entries)) > limitCount {
				entries = entries[:limitCount]
			}
		}
	}
	// Build output values (flat list of GET results, or elements).
	type outVal struct {
		v   []byte
		nil bool
	}
	var out []outVal
	if len(getPatterns) == 0 {
		for _, e := range entries {
			out = append(out, outVal{v: e.elem})
		}
	} else {
		for _, e := range entries {
			for _, pat := range getPatterns {
				if pat == "#" {
					out = append(out, outVal{v: e.elem})
					continue
				}
				v, ok := sess.sortLookupPattern(pat, e.elem)
				if !ok {
					out = append(out, outVal{nil: true})
				} else {
					out = append(out, outVal{v: v})
				}
			}
		}
	}
	if storeDest != nil {
		if _, err := st.Del([][]byte{storeDest}); err != nil {
			sess.writeKVError(err)
			return
		}
		if len(out) > 0 {
			vals := make([][]byte, len(out))
			for i, ov := range out {
				if !ov.nil {
					vals[i] = ov.v
				} else {
					vals[i] = []byte{}
				}
			}
			if _, err := st.LPush(storeDest, vals, false); err != nil {
				sess.writeKVError(err)
				return
			}
		}
		sess.writeInt(int64(len(out)))
		return
	}
	sess.writeArrayHeader(len(out))
	for _, ov := range out {
		if ov.nil {
			sess.writeNullBulk()
		} else {
			sess.writeBulk(ov.v)
		}
	}
}

func (sess *session) sortLookupPattern(pattern string, elem []byte) ([]byte, bool) {
	st := sess.srv.store
	if idx := strings.LastIndex(pattern, "->"); idx >= 0 {
		keyPat := pattern[:idx]
		field := pattern[idx+2:]
		keyName := strings.ReplaceAll(keyPat, "*", string(elem))
		v, ok, err := st.HGet([]byte(keyName), []byte(field))
		if err != nil || !ok {
			return nil, false
		}
		return v, true
	}
	keyName := strings.ReplaceAll(pattern, "*", string(elem))
	v, ok, err := st.Get([]byte(keyName))
	if err != nil || !ok {
		return nil, false
	}
	return v, true
}

// ---- ZSET lex, range store, and read-only set operations ----

type lexBound struct {
	kind int // 0 neginf, 1 posinf, 2 inclusive, 3 exclusive
	val  string
}

func parseLexBound(b []byte) (lexBound, bool) {
	s := string(b)
	if s == "-" {
		return lexBound{kind: 0}, true
	}
	if s == "+" {
		return lexBound{kind: 1}, true
	}
	if len(s) >= 1 && s[0] == '[' {
		return lexBound{kind: 2, val: s[1:]}, true
	}
	if len(s) >= 1 && s[0] == '(' {
		return lexBound{kind: 3, val: s[1:]}, true
	}
	return lexBound{}, false
}

func lexAboveLower(m string, b lexBound) bool {
	switch b.kind {
	case 0:
		return true
	case 1:
		return false
	case 2:
		return m >= b.val
	default:
		return m > b.val
	}
}

func lexBelowUpper(m string, b lexBound) bool {
	switch b.kind {
	case 0:
		return false
	case 1:
		return true
	case 2:
		return m <= b.val
	default:
		return m < b.val
	}
}

func (sess *session) zsetAll(key []byte) ([]kv.ZItem, error) {
	return sess.srv.store.ZRange(key, 0, -1, false)
}

func (sess *session) cmdZLex(args [][]byte, mode string) {
	if mode == "ZLEXCOUNT" {
		if len(args) != 4 {
			sess.wrongArity("ZLEXCOUNT")
			return
		}
		minB, ok1 := parseLexBound(args[2])
		maxB, ok2 := parseLexBound(args[3])
		if !ok1 || !ok2 {
			sess.writeError("ERR min or max not valid string range item")
			return
		}
		items, err := sess.zsetAll(args[1])
		if err != nil {
			sess.writeKVError(err)
			return
		}
		var n int64
		for _, it := range items {
			if lexAboveLower(it.Member, minB) && lexBelowUpper(it.Member, maxB) {
				n++
			}
		}
		sess.writeInt(n)
		return
	}
	if len(args) < 4 {
		sess.wrongArity(mode)
		return
	}
	if mode == "ZREMRANGEBYLEX" {
		if len(args) != 4 {
			sess.wrongArity(mode)
			return
		}
		minB, ok1 := parseLexBound(args[2])
		maxB, ok2 := parseLexBound(args[3])
		if !ok1 || !ok2 {
			sess.writeError("ERR min or max not valid string range item")
			return
		}
		items, err := sess.zsetAll(args[1])
		if err != nil {
			sess.writeKVError(err)
			return
		}
		var members [][]byte
		for _, it := range items {
			if lexAboveLower(it.Member, minB) && lexBelowUpper(it.Member, maxB) {
				members = append(members, []byte(it.Member))
			}
		}
		n, err := sess.srv.store.ZRem(args[1], members)
		if err != nil {
			sess.writeKVError(err)
			return
		}
		sess.writeInt(n)
		return
	}
	rev := mode == "ZREVRANGEBYLEX"
	var minB, maxB lexBound
	var ok1, ok2 bool
	if rev {
		maxB, ok1 = parseLexBound(args[2])
		minB, ok2 = parseLexBound(args[3])
	} else {
		minB, ok1 = parseLexBound(args[2])
		maxB, ok2 = parseLexBound(args[3])
	}
	if !ok1 || !ok2 {
		sess.writeError("ERR min or max not valid string range item")
		return
	}
	rest := args[4:]
	hasLimit := false
	var offset, count int64
	if len(rest) > 0 {
		if len(rest) != 3 || parseUpper(rest[0]) != "LIMIT" {
			sess.writeError("ERR syntax error")
			return
		}
		var a, b bool
		offset, a = parseI64(rest[1])
		count, b = parseI64(rest[2])
		if !a || !b {
			sess.writeError("ERR value is not an integer or out of range")
			return
		}
		hasLimit = true
	}
	items, err := sess.zsetAll(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	// Lex ranges operate on lexicographically ordered members.
	sort.SliceStable(items, func(i, j int) bool {
		if rev {
			return items[i].Member > items[j].Member
		}
		return items[i].Member < items[j].Member
	})
	var out []string
	for _, it := range items {
		if lexAboveLower(it.Member, minB) && lexBelowUpper(it.Member, maxB) {
			out = append(out, it.Member)
		}
	}
	if hasLimit {
		if offset < 0 {
			offset = 0
		}
		if offset >= int64(len(out)) {
			out = nil
		} else {
			out = out[offset:]
			if count >= 0 && int64(len(out)) > count {
				out = out[:count]
			}
		}
	}
	sess.writeArrayHeader(len(out))
	for _, m := range out {
		sess.writeBulkString(m)
	}
}

func parseScoreBoundForRange(b []byte) (float64, bool, bool) {
	s := strings.ToLower(string(b))
	exclusive := false
	if strings.HasPrefix(s, "(") {
		exclusive = true
		s = s[1:]
	}
	switch s {
	case "-inf", "-infinity":
		return math.Inf(-1), exclusive, true
	case "+inf", "inf", "infinity":
		return math.Inf(1), exclusive, true
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) {
		return 0, false, false
	}
	return f, exclusive, true
}

func scoreInBoundRange(score, low float64, lowExcl bool, high float64, highExcl bool) bool {
	if lowExcl {
		if score <= low {
			return false
		}
	} else if score < low {
		return false
	}
	if highExcl {
		if score >= high {
			return false
		}
	} else if score > high {
		return false
	}
	return true
}

func (sess *session) cmdZRangeStore(args [][]byte) {
	if len(args) < 5 {
		sess.wrongArity("ZRANGESTORE")
		return
	}
	dest, src := args[1], args[2]
	startArg, stopArg := args[3], args[4]
	mode := "RANK"
	rev := false
	hasLimit := false
	var offset, count int64
	for i := 5; i < len(args); {
		switch parseUpper(args[i]) {
		case "BYSCORE":
			mode = "SCORE"
			i++
		case "BYLEX":
			mode = "LEX"
			i++
		case "REV":
			rev = true
			i++
		case "LIMIT":
			if i+2 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			var ok1, ok2 bool
			offset, ok1 = parseI64(args[i+1])
			count, ok2 = parseI64(args[i+2])
			if !ok1 || !ok2 {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			hasLimit = true
			i += 3
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	items, err := sess.zsetAll(src)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	var result []kv.ZItem
	switch mode {
	case "RANK":
		start, ok1 := parseI64(startArg)
		stop, ok2 := parseI64(stopArg)
		if !ok1 || !ok2 {
			sess.writeError("ERR value is not an integer or out of range")
			return
		}
		if hasLimit {
			sess.writeError("ERR syntax error")
			return
		}
		if rev {
			reverseZItems(items)
		}
		result = sliceZItems(items, start, stop)
	case "SCORE":
		if hasLimit && offset < 0 {
			offset = 0
		}
		var highS, lowS []byte
		if rev {
			highS, lowS = startArg, stopArg
		} else {
			lowS, highS = startArg, stopArg
		}
		low, lowExcl, ok1 := parseScoreBoundForRange(lowS)
		high, highExcl, ok2 := parseScoreBoundForRange(highS)
		if !ok1 || !ok2 {
			sess.writeError("ERR min or max is not a float")
			return
		}
		for _, it := range items {
			if scoreInBoundRange(it.Score, low, lowExcl, high, highExcl) {
				result = append(result, it)
			}
		}
		if rev {
			reverseZItems(result)
		}
		if hasLimit {
			result = limitZItems(result, offset, count)
		}
	case "LEX":
		var maxB, minB lexBound
		var ok1, ok2 bool
		if rev {
			maxB, ok1 = parseLexBound(startArg)
			minB, ok2 = parseLexBound(stopArg)
		} else {
			minB, ok1 = parseLexBound(startArg)
			maxB, ok2 = parseLexBound(stopArg)
		}
		if !ok1 || !ok2 {
			sess.writeError("ERR min or max not valid string range item")
			return
		}
		sort.SliceStable(items, func(i, j int) bool { return items[i].Member < items[j].Member })
		for _, it := range items {
			if lexAboveLower(it.Member, minB) && lexBelowUpper(it.Member, maxB) {
				result = append(result, it)
			}
		}
		if rev {
			reverseZItems(result)
		}
		if hasLimit {
			result = limitZItems(result, offset, count)
		}
	}
	st := sess.srv.store
	if _, err := st.Del([][]byte{dest}); err != nil {
		sess.writeKVError(err)
		return
	}
	if len(result) > 0 {
		members := make([]string, len(result))
		scores := make([]float64, len(result))
		for i, it := range result {
			members[i] = it.Member
			scores[i] = it.Score
		}
		if _, _, err := st.ZAdd(dest, members, scores, kv.ZAddOptions{}); err != nil {
			sess.writeKVError(err)
			return
		}
	}
	sess.writeInt(int64(len(result)))
}

func reverseZItems(items []kv.ZItem) {
	for i, j := 0, len(items)-1; i < j; i, j = i+1, j-1 {
		items[i], items[j] = items[j], items[i]
	}
}

func sliceZItems(items []kv.ZItem, start, stop int64) []kv.ZItem {
	n := int64(len(items))
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n || stop < 0 {
		return nil
	}
	return append([]kv.ZItem(nil), items[start:stop+1]...)
}

func limitZItems(items []kv.ZItem, offset, count int64) []kv.ZItem {
	if offset < 0 {
		offset = 0
	}
	if offset >= int64(len(items)) {
		return nil
	}
	items = items[offset:]
	if count >= 0 && int64(len(items)) > count {
		items = items[:count]
	}
	return items
}

func (sess *session) cmdZSetReadOp(cmd string, args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity(cmd)
		return
	}
	nk, ok := parseI64(args[1])
	if !ok || nk <= 0 || int(nk)+2 > len(args) {
		sess.writeError("ERR syntax error")
		return
	}
	numKeys := int(nk)
	keys := args[2 : 2+numKeys]
	rest := args[2+numKeys:]
	weights := make([]float64, numKeys)
	for i := range weights {
		weights[i] = 1
	}
	aggregate := "SUM"
	withScores := false
	limit := int64(0)
	hasLimit := false
	for i := 0; i < len(rest); {
		switch parseUpper(rest[i]) {
		case "WITHSCORES":
			if cmd == "ZINTERCARD" {
				sess.writeError("ERR syntax error")
				return
			}
			withScores = true
			i++
		case "WEIGHTS":
			if cmd == "ZDIFF" || cmd == "ZINTERCARD" || i+numKeys >= len(rest) {
				sess.writeError("ERR syntax error")
				return
			}
			for j := 0; j < numKeys; j++ {
				w, err := strconv.ParseFloat(string(rest[i+1+j]), 64)
				if err != nil || math.IsNaN(w) {
					sess.writeError("ERR weight value is not a float")
					return
				}
				weights[j] = w
			}
			i += numKeys + 1
		case "AGGREGATE":
			if cmd == "ZDIFF" || cmd == "ZINTERCARD" || i+1 >= len(rest) {
				sess.writeError("ERR syntax error")
				return
			}
			aggregate = parseUpper(rest[i+1])
			if aggregate != "SUM" && aggregate != "MIN" && aggregate != "MAX" {
				sess.writeError("ERR syntax error")
				return
			}
			i += 2
		case "LIMIT":
			if cmd != "ZINTERCARD" || i+1 >= len(rest) {
				sess.writeError("ERR syntax error")
				return
			}
			n, ok := parseI64(rest[i+1])
			if !ok {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			if n < 0 {
				sess.writeError("ERR LIMIT can't be negative")
				return
			}
			limit = n
			hasLimit = true
			i += 2
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	st := sess.srv.store
	maps := make([]map[string]float64, numKeys)
	for i, k := range keys {
		items, err := st.ZRange(k, 0, -1, false)
		if err != nil {
			sess.writeKVError(err)
			return
		}
		m := make(map[string]float64, len(items))
		for _, it := range items {
			sc := it.Score * weights[i]
			if math.IsNaN(sc) {
				sc = 0
			}
			m[it.Member] = sc
		}
		maps[i] = m
	}
	combine := func(cur, add float64, has bool) float64 {
		if !has {
			return add
		}
		switch aggregate {
		case "MIN":
			if add < cur {
				return add
			}
		case "MAX":
			if add > cur {
				return add
			}
		default:
			return cur + add
		}
		return cur
	}
	agg := map[string]float64{}
	switch cmd {
	case "ZUNION":
		for _, m := range maps {
			for mem, sc := range m {
				cur, has := agg[mem]
				agg[mem] = combine(cur, sc, has)
			}
		}
	case "ZINTER":
		if len(maps) > 0 {
			for mem, sc := range maps[0] {
				cur := sc
				present := true
				for _, m := range maps[1:] {
					v, ok := m[mem]
					if !ok {
						present = false
						break
					}
					cur = combine(cur, v, true)
				}
				if present {
					agg[mem] = cur
				}
			}
		}
	case "ZDIFF":
		if len(maps) > 0 {
			for mem, sc := range maps[0] {
				excluded := false
				for _, m := range maps[1:] {
					if _, ok := m[mem]; ok {
						excluded = true
						break
					}
				}
				if !excluded {
					agg[mem] = sc
				}
			}
		}
	case "ZINTERCARD":
		if len(maps) > 0 {
			for mem := range maps[0] {
				present := true
				for _, m := range maps[1:] {
					if _, ok := m[mem]; !ok {
						present = false
						break
					}
				}
				if present {
					agg[mem] = 0
				}
			}
		}
	}
	if cmd == "ZINTERCARD" {
		count := int64(len(agg))
		if hasLimit && limit > 0 && count > limit {
			count = limit
		}
		sess.writeInt(count)
		return
	}
	items := make([]kv.ZItem, 0, len(agg))
	for m, sc := range agg {
		items = append(items, kv.ZItem{Member: m, Score: sc})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Score != items[j].Score {
			return items[i].Score < items[j].Score
		}
		return items[i].Member < items[j].Member
	})
	if withScores {
		sess.writeArrayHeader(len(items) * 2)
	} else {
		sess.writeArrayHeader(len(items))
	}
	for _, it := range items {
		sess.writeBulkString(it.Member)
		if withScores {
			sess.writeBulkString(strconv.FormatFloat(it.Score, 'g', -1, 64))
		}
	}
}
