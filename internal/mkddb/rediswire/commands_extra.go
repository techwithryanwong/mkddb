package rediswire

import (
	"math"
	mrand "math/rand"
	"sort"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/kv"
)

func (sess *session) dispatchExtra(cmd string, args [][]byte) bool {
	switch cmd {
	case "GETRANGE", "SUBSTR":
		sess.cmdGetRange(args)
	case "SETRANGE":
		sess.cmdSetRange(args)
	case "GETEX":
		sess.cmdGetEx(args)
	case "INCRBYFLOAT":
		sess.cmdIncrByFloat(args)
	case "LINDEX":
		sess.cmdLIndex(args)
	case "LSET":
		sess.cmdLSet(args)
	case "LREM":
		sess.cmdLRem(args)
	case "LTRIM":
		sess.cmdLTrim(args)
	case "LINSERT":
		sess.cmdLInsert(args)
	case "RPOPLPUSH", "LMOVE":
		sess.cmdListMove(args, cmd)
	case "SMISMEMBER":
		sess.cmdSMIsMember(args)
	case "SMOVE":
		sess.cmdSMove(args)
	case "SUNION", "SINTER", "SDIFF":
		sess.cmdSetOp(args, cmd)
	case "SUNIONSTORE", "SINTERSTORE", "SDIFFSTORE":
		sess.cmdSetOpStore(args, cmd)
	case "ZRANGEBYSCORE", "ZREVRANGEBYSCORE":
		sess.cmdZRangeByScore(args, cmd == "ZREVRANGEBYSCORE")
	case "ZREMRANGEBYSCORE":
		sess.cmdZRemRangeByScore(args)
	case "ZREMRANGEBYRANK":
		sess.cmdZRemRangeByRank(args)
	case "ZPOPMIN", "ZPOPMAX":
		sess.cmdZPop(args, cmd == "ZPOPMAX")
	case "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE":
		sess.cmdZStoreOp(args, cmd)
	case "HINCRBYFLOAT":
		sess.cmdHIncrByFloat(args)
	case "HSCAN":
		sess.cmdHScan(args)
	case "RENAMENX":
		sess.cmdRenameNX(args)
	case "COPY":
		sess.cmdCopy(args)
	case "TOUCH":
		sess.cmdTouch(args)
	case "RANDOMKEY":
		sess.cmdRandomKey(args)
	case "EXPIRETIME", "PEXPIRETIME":
		sess.cmdExpireTime(args, cmd == "PEXPIRETIME")
	case "OBJECT":
		sess.cmdObject(args)
	case "PUBSUB":
		sess.cmdPubSub(args)
	case "LPOS":
		sess.cmdLPos(args)
	case "SSCAN":
		sess.cmdSScan(args)
	case "ZSCAN":
		sess.cmdZScan(args)
	case "ZMSCORE":
		sess.cmdZMScore(args)
	case "SINTERCARD":
		sess.cmdSInterCard(args)
	case "SRANDMEMBER":
		sess.cmdSRandMember(args)
	case "ZRANDMEMBER":
		sess.cmdZRandMember(args)
	case "SORT":
		sess.cmdSort(args, false)
	case "SORT_RO":
		sess.cmdSort(args, true)
	case "BITFIELD":
		sess.cmdBitField(args, false)
	case "BITFIELD_RO":
		sess.cmdBitField(args, true)
	case "ZLEXCOUNT":
		sess.cmdZLex(args, "ZLEXCOUNT")
	case "ZRANGEBYLEX", "ZREVRANGEBYLEX", "ZREMRANGEBYLEX":
		sess.cmdZLex(args, cmd)
	case "ZRANGESTORE":
		sess.cmdZRangeStore(args)
	case "GEOSEARCHSTORE":
		sess.cmdGeoSearchStore(args)
	case "GEORADIUSBYMEMBER":
		sess.cmdGeoRadiusFull(args, false, true)
	case "GEORADIUSBYMEMBER_RO":
		sess.cmdGeoRadiusFull(args, true, true)
	case "BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH", "BLMPOP", "BZPOPMIN", "BZPOPMAX", "BZMPOP":
		sess.cmdPopImmediate(args)
	case "LMPOP", "ZMPOP":
		sess.cmdMultiPop(args)
	case "ZDIFF", "ZINTER", "ZUNION", "ZINTERCARD":
		sess.cmdZSetReadOp(cmd, args)
	case "UNLINK":
		return false
	default:
		return false
	}
	return true
}

func (sess *session) cmdGetRange(args [][]byte) {
	if len(args) != 4 {
		sess.wrongArity(string(args[0]))
		return
	}
	start, ok1 := parseI64(args[2])
	end, ok2 := parseI64(args[3])
	if !ok1 || !ok2 {
		sess.writeError("ERR value is not an integer or out of range")
		return
	}
	v, ok, err := sess.srv.store.Get(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if !ok {
		sess.writeBulkString("")
		return
	}
	n := int64(len(v))
	if start < 0 {
		start = n + start
	}
	if end < 0 {
		end = n + end
	}
	if start < 0 {
		start = 0
	}
	if end >= n {
		end = n - 1
	}
	if start > end || start >= n || end < 0 {
		sess.writeBulkString("")
		return
	}
	sess.writeBulk(v[start : end+1])
}

func (sess *session) cmdSetRange(args [][]byte) {
	if len(args) != 4 {
		sess.wrongArity("SETRANGE")
		return
	}
	off, ok := parseI64(args[2])
	if !ok || off < 0 {
		sess.writeError("ERR offset is out of range")
		return
	}
	if off > 1<<30 {
		sess.writeError("ERR string exceeds maximum allowed size")
		return
	}
	st := sess.srv.store
	v, _, err := st.Get(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	val := args[3]
	if len(val) == 0 {
		sess.writeInt(int64(len(v)))
		return
	}
	need := int(off) + len(val)
	if need < len(v) {
		need = len(v)
	}
	buf := make([]byte, need)
	copy(buf, v)
	copy(buf[off:], val)
	if _, _, _, err := st.Set(args[1], buf, kv.SetOptions{KeepTTL: true}); err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeInt(int64(len(buf)))
}

func (sess *session) cmdGetEx(args [][]byte) {
	if len(args) < 2 {
		sess.wrongArity("GETEX")
		return
	}
	st := sess.srv.store
	v, ok, err := st.Get(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if !ok {
		sess.writeNullBulk()
		return
	}
	i := 2
	for i < len(args) {
		opt := parseUpper(args[i])
		switch opt {
		case "PERSIST":
			_, _ = st.Persist(args[1])
			i++
		case "EX", "PX", "EXAT", "PXAT":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			n, ok := parseI64(args[i+1])
			if !ok {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			now := nowMs()
			var at int64
			switch opt {
			case "EX":
				at = now + n*1000
			case "PX":
				at = now + n
			case "EXAT":
				at = n * 1000
			case "PXAT":
				at = n
			}
			if _, err := st.Expire(args[1], at); err != nil {
				sess.writeKVError(err)
				return
			}
			i += 2
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	sess.writeBulk(v)
}

func (sess *session) cmdIncrByFloat(args [][]byte) {
	if len(args) != 3 {
		sess.wrongArity(string(args[0]))
		return
	}
	delta, err := strconv.ParseFloat(string(args[2]), 64)
	if err != nil || math.IsNaN(delta) || math.IsInf(delta, 0) {
		sess.writeError("ERR value is not a valid float")
		return
	}
	st := sess.srv.store
	cur, ok, err := st.Get(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	old := float64(0)
	if ok {
		old, err = strconv.ParseFloat(string(cur), 64)
		if err != nil {
			sess.writeError("ERR value is not a valid float")
			return
		}
	}
	nv := old + delta
	if math.IsNaN(nv) || math.IsInf(nv, 0) {
		sess.writeError("ERR increment would produce NaN or Infinity")
		return
	}
	out := formatRedisFloat(nv)
	if _, _, _, err := st.Set(args[1], []byte(out), kv.SetOptions{KeepTTL: true}); err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeBulkString(out)
}

func formatRedisFloat(f float64) string {
	if f == 0 {
		return "0"
	}
	s := strconv.FormatFloat(f, 'g', 17, 64)
	if strings.Contains(s, "e") || strings.Contains(s, "E") {
		s = strconv.FormatFloat(f, 'f', -1, 64)
	}
	return s
}

func (sess *session) cmdLIndex(args [][]byte) {
	if len(args) != 3 {
		sess.wrongArity("LINDEX")
		return
	}
	idx, ok := parseI64(args[2])
	if !ok {
		sess.writeError("ERR value is not an integer or out of range")
		return
	}
	v, ok, err := sess.srv.store.ListIndex(args[1], idx)
	if err != nil {
		sess.writeKVError(err)
	} else if !ok {
		sess.writeNullBulk()
	} else {
		sess.writeBulk(v)
	}
}

func (sess *session) cmdLSet(args [][]byte) {
	if len(args) != 4 {
		sess.wrongArity("LSET")
		return
	}
	idx, ok := parseI64(args[2])
	if !ok {
		sess.writeError("ERR value is not an integer or out of range")
		return
	}
	err := sess.srv.store.ListSet(args[1], idx, args[3])
	if err != nil {
		if err == kv.ErrNoSuchKey {
			sess.writeError("ERR no such key")
		} else if strings.Contains(err.Error(), "index out of range") {
			sess.writeError("ERR index out of range")
		} else {
			sess.writeKVError(err)
		}
		return
	}
	sess.writeSimple("OK")
}

func (sess *session) cmdLRem(args [][]byte) {
	if len(args) != 4 {
		sess.wrongArity("LREM")
		return
	}
	count, ok := parseI64(args[2])
	if !ok {
		sess.writeError("ERR value is not an integer or out of range")
		return
	}
	n, err := sess.srv.store.ListRem(args[1], count, args[3])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeInt(n)
}

func (sess *session) cmdLTrim(args [][]byte) {
	if len(args) != 4 {
		sess.wrongArity("LTRIM")
		return
	}
	start, ok1 := parseI64(args[2])
	stop, ok2 := parseI64(args[3])
	if !ok1 || !ok2 {
		sess.writeError("ERR value is not an integer or out of range")
		return
	}
	if err := sess.srv.store.ListTrim(args[1], start, stop); err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeSimple("OK")
}

func (sess *session) cmdLInsert(args [][]byte) {
	if len(args) != 5 {
		sess.wrongArity("LINSERT")
		return
	}
	var before bool
	switch parseUpper(args[2]) {
	case "BEFORE":
		before = true
	case "AFTER":
		before = false
	default:
		sess.writeError("ERR syntax error")
		return
	}
	n, err := sess.srv.store.ListInsert(args[1], before, args[3], args[4])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeInt(n)
}

func (sess *session) cmdListMove(args [][]byte, cmd string) {
	if cmd == "RPOPLPUSH" {
		if len(args) != 3 {
			sess.wrongArity(cmd)
			return
		}
		v, ok, err := sess.srv.store.ListMove(args[1], args[2], false, true)
		if err != nil {
			sess.writeKVError(err)
		} else if !ok {
			sess.writeNullBulk()
		} else {
			sess.writeBulk(v)
		}
		return
	}
	if len(args) != 5 {
		sess.wrongArity("LMOVE")
		return
	}
	fromLeft := parseUpper(args[3]) == "LEFT"
	toLeft := parseUpper(args[4]) == "LEFT"
	if (parseUpper(args[3]) != "LEFT" && parseUpper(args[3]) != "RIGHT") ||
		(parseUpper(args[4]) != "LEFT" && parseUpper(args[4]) != "RIGHT") {
		sess.writeError("ERR syntax error")
		return
	}
	v, ok, err := sess.srv.store.ListMove(args[1], args[2], fromLeft, toLeft)
	if err != nil {
		sess.writeKVError(err)
	} else if !ok {
		sess.writeNullBulk()
	} else {
		sess.writeBulk(v)
	}
}

func (sess *session) cmdSMIsMember(args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity("SMISMEMBER")
		return
	}
	st := sess.srv.store
	sess.writeArrayHeader(len(args) - 2)
	for _, m := range args[2:] {
		ok, err := st.SIsMember(args[1], m)
		if err != nil {
			sess.writeKVError(err)
			return
		}
		if ok {
			sess.writeInt(1)
		} else {
			sess.writeInt(0)
		}
	}
}

func (sess *session) cmdSMove(args [][]byte) {
	if len(args) != 4 {
		sess.wrongArity("SMOVE")
		return
	}
	st := sess.srv.store
	ok, err := st.SIsMember(args[1], args[3])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if !ok {
		sess.writeInt(0)
		return
	}
	if string(args[1]) == string(args[2]) {
		sess.writeInt(1)
		return
	}
	if _, err := st.SAdd(args[2], [][]byte{args[3]}); err != nil {
		sess.writeKVError(err)
		return
	}
	if _, err := st.SRem(args[1], [][]byte{args[3]}); err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeInt(1)
}

func setMembersAll(st *kv.Store, keys [][]byte) ([]string, error) {
	seen := map[string]struct{}{}
	for _, k := range keys {
		ms, err := st.SMembers(k)
		if err != nil {
			return nil, err
		}
		for _, m := range ms {
			seen[string(m)] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for m := range seen {
		out = append(out, m)
	}
	sort.Strings(out)
	return out, nil
}

func setOpMembers(st *kv.Store, cmd string, keys [][]byte) ([]string, error) {
	if cmd == "SUNION" {
		return setMembersAll(st, keys)
	}
	if len(keys) == 0 {
		return nil, nil
	}
	counts := map[string]int{}
	order := map[string]string{}
	for _, k := range keys {
		ms, err := st.SMembers(k)
		if err != nil {
			return nil, err
		}
		for _, m := range ms {
			counts[string(m)]++
			order[string(m)] = string(m)
		}
	}
	var out []string
	if cmd == "SINTER" {
		for m, c := range counts {
			if c == len(keys) {
				out = append(out, m)
			}
		}
	} else { // SDIFF: in first, not in others
		first, err := st.SMembers(keys[0])
		if err != nil {
			return nil, err
		}
		for _, m := range first {
			if counts[string(m)] == 1 {
				out = append(out, string(m))
			}
		}
	}
	sort.Strings(out)
	return out, nil
}

func (sess *session) cmdSetOp(args [][]byte, cmd string) {
	if len(args) < 2 {
		sess.wrongArity(cmd)
		return
	}
	out, err := setOpMembers(sess.srv.store, cmd, args[1:])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeArrayHeader(len(out))
	for _, m := range out {
		sess.writeBulkString(m)
	}
}

func (sess *session) cmdSetOpStore(args [][]byte, cmd string) {
	if len(args) < 3 {
		sess.wrongArity(cmd)
		return
	}
	base := strings.TrimSuffix(cmd, "STORE")
	out, err := setOpMembers(sess.srv.store, base, args[2:])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	st := sess.srv.store
	if _, err := st.Del([][]byte{args[1]}); err != nil {
		sess.writeKVError(err)
		return
	}
	if len(out) > 0 {
		members := make([][]byte, len(out))
		for i, m := range out {
			members[i] = []byte(m)
		}
		if _, err := st.SAdd(args[1], members); err != nil {
			sess.writeKVError(err)
			return
		}
	}
	sess.writeInt(int64(len(out)))
}

type zScoreBound struct {
	val  float64
	excl bool
}

func parseZScoreBound(b []byte) (zScoreBound, bool) {
	s := string(b)
	if s == "" {
		return zScoreBound{}, false
	}
	var out zScoreBound
	if s[0] == '(' {
		out.excl = true
		s = s[1:]
	}
	switch strings.ToLower(s) {
	case "-inf", "-infinity":
		out.val = math.Inf(-1)
	case "+inf", "inf", "infinity":
		out.val = math.Inf(1)
	default:
		v, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(v) {
			return zScoreBound{}, false
		}
		out.val = v
	}
	return out, true
}

func scoreInRange(score float64, min, max zScoreBound) bool {
	if score < min.val || (min.excl && score == min.val) {
		return false
	}
	if score > max.val || (max.excl && score == max.val) {
		return false
	}
	return true
}

func (sess *session) cmdZRangeByScore(args [][]byte, rev bool) {
	if len(args) < 4 {
		sess.wrongArity("ZRANGEBYSCORE")
		return
	}
	lo, ok1 := parseZScoreBound(args[2])
	hi, ok2 := parseZScoreBound(args[3])
	if !ok1 || !ok2 {
		sess.writeError("ERR min or max is not a float")
		return
	}
	min, max := lo, hi
	if rev {
		min, max = hi, lo
	}
	withScores := false
	var limitOffset, limitCount int64 = 0, -1
	hasLimit := false
	for i := 4; i < len(args); i++ {
		switch parseUpper(args[i]) {
		case "WITHSCORES":
			withScores = true
		case "LIMIT":
			if i+2 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			o, o1 := parseI64(args[i+1])
			c, o2 := parseI64(args[i+2])
			if !o1 || !o2 {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			limitOffset, limitCount, hasLimit = o, c, true
			i += 2
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	all, err := sess.srv.store.ZRange(args[1], 0, -1, rev)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	var items []kv.ZItem
	for _, it := range all {
		if scoreInRange(it.Score, min, max) {
			items = append(items, it)
		}
	}
	if hasLimit {
		if limitOffset < 0 {
			limitOffset = 0
		}
		if limitOffset >= int64(len(items)) || limitCount == 0 {
			items = nil
		} else {
			items = items[limitOffset:]
			if limitCount > 0 && int64(len(items)) > limitCount {
				items = items[:limitCount]
			}
		}
	}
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

func (sess *session) cmdZRemRangeByScore(args [][]byte) {
	if len(args) != 4 {
		sess.wrongArity("ZREMRANGEBYSCORE")
		return
	}
	min, ok1 := parseZScoreBound(args[2])
	max, ok2 := parseZScoreBound(args[3])
	if !ok1 || !ok2 {
		sess.writeError("ERR min or max is not a float")
		return
	}
	all, err := sess.srv.store.ZRange(args[1], 0, -1, false)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	var members [][]byte
	for _, it := range all {
		if scoreInRange(it.Score, min, max) {
			members = append(members, []byte(it.Member))
		}
	}
	if len(members) == 0 {
		sess.writeInt(0)
		return
	}
	n, err := sess.srv.store.ZRem(args[1], members)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeInt(n)
}

func (sess *session) cmdZRemRangeByRank(args [][]byte) {
	if len(args) != 4 {
		sess.wrongArity("ZREMRANGEBYRANK")
		return
	}
	start, _ := parseI64(args[2])
	stop, _ := parseI64(args[3])
	items, err := sess.srv.store.ZRange(args[1], start, stop, false)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if len(items) == 0 {
		sess.writeInt(0)
		return
	}
	members := make([][]byte, len(items))
	for i, it := range items {
		members[i] = []byte(it.Member)
	}
	n, err := sess.srv.store.ZRem(args[1], members)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeInt(n)
}

func (sess *session) cmdZPop(args [][]byte, max bool) {
	if len(args) != 2 && len(args) != 3 {
		sess.wrongArity(string(args[0]))
		return
	}
	count := int64(1)
	if len(args) == 3 {
		v, ok := parseI64(args[2])
		if !ok || v < 0 {
			sess.writeError("ERR value is not an integer or out of range")
			return
		}
		count = v
	}
	if count == 0 {
		sess.writeEmptyArray()
		return
	}
	items, err := sess.srv.store.ZRange(args[1], 0, -1, max)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if int64(len(items)) > count {
		items = items[:count]
	}
	if len(items) == 0 {
		sess.writeEmptyArray()
		return
	}
	members := make([][]byte, len(items))
	for i, it := range items {
		members[i] = []byte(it.Member)
	}
	if _, err := sess.srv.store.ZRem(args[1], members); err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeArrayHeader(len(items) * 2)
	for _, it := range items {
		sess.writeBulkString(it.Member)
		sess.writeBulkString(strconv.FormatFloat(it.Score, 'g', -1, 64))
	}
}

func (sess *session) cmdZStoreOp(args [][]byte, cmd string) {
	if len(args) < 4 {
		sess.wrongArity(cmd)
		return
	}
	nk, ok := parseI64(args[2])
	if !ok || nk <= 0 || int(nk)+3 > len(args) {
		sess.writeError("ERR syntax error")
		return
	}
	numKeys := int(nk)
	dest := args[1]
	keys := args[3 : 3+numKeys]
	weights := make([]float64, numKeys)
	for i := range weights {
		weights[i] = 1
	}
	aggregate := "SUM"
	rest := args[3+numKeys:]
	for i := 0; i < len(rest); i++ {
		switch parseUpper(rest[i]) {
		case "WEIGHTS":
			if i+numKeys >= len(rest) {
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
			i += numKeys
		case "AGGREGATE":
			if i+1 >= len(rest) {
				sess.writeError("ERR syntax error")
				return
			}
			aggregate = parseUpper(rest[i+1])
			if aggregate != "SUM" && aggregate != "MIN" && aggregate != "MAX" {
				sess.writeError("ERR syntax error")
				return
			}
			i++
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
		m := map[string]float64{}
		for _, it := range items {
			sc := it.Score * weights[i]
			if math.IsNaN(sc) {
				sc = 0
			}
			m[it.Member] = sc
		}
		maps[i] = m
	}
	aggScores := map[string]float64{}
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
	switch cmd {
	case "ZUNIONSTORE":
		for _, m := range maps {
			for mem, sc := range m {
				cur, has := aggScores[mem]
				aggScores[mem] = combine(cur, sc, has)
			}
		}
	case "ZINTERSTORE":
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
					aggScores[mem] = cur
				}
			}
		}
	case "ZDIFFSTORE":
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
					aggScores[mem] = sc
				}
			}
		}
	}
	if _, err := st.Del([][]byte{dest}); err != nil {
		sess.writeKVError(err)
		return
	}
	if len(aggScores) > 0 {
		members := make([]string, 0, len(aggScores))
		scores := make([]float64, 0, len(aggScores))
		for m, sc := range aggScores {
			members = append(members, m)
			scores = append(scores, sc)
		}
		if _, _, err := st.ZAdd(dest, members, scores, kv.ZAddOptions{}); err != nil {
			sess.writeKVError(err)
			return
		}
	}
	sess.writeInt(int64(len(aggScores)))
}

func (sess *session) cmdHIncrByFloat(args [][]byte) {
	if len(args) != 4 {
		sess.wrongArity("HINCRBYFLOAT")
		return
	}
	delta, err := strconv.ParseFloat(string(args[3]), 64)
	if err != nil || math.IsNaN(delta) || math.IsInf(delta, 0) {
		sess.writeError("ERR value is not a valid float")
		return
	}
	st := sess.srv.store
	cur, ok, err := st.HGet(args[1], args[2])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	old := float64(0)
	if ok {
		old, err = strconv.ParseFloat(string(cur), 64)
		if err != nil {
			sess.writeError("ERR hash value is not a float")
			return
		}
	}
	nv := old + delta
	if math.IsNaN(nv) || math.IsInf(nv, 0) {
		sess.writeError("ERR increment would produce NaN or Infinity")
		return
	}
	out := formatRedisFloat(nv)
	if _, err := st.HSet(args[1], [][2][]byte{{args[2], []byte(out)}}); err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeBulkString(out)
}

func (sess *session) cmdHScan(args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity("HSCAN")
		return
	}
	pattern := []byte("*")
	for i := 3; i+1 < len(args); i++ {
		switch parseUpper(args[i]) {
		case "MATCH":
			pattern = args[i+1]
			i++
		case "COUNT":
			i++
		}
	}
	all, err := sess.srv.store.HGetAll(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	var flat [][]byte
	for _, kvp := range all {
		if kv.MatchPattern(pattern, kvp[0]) {
			flat = append(flat, kvp[0], kvp[1])
		}
	}
	sess.writeArrayHeader(2)
	sess.writeBulkString("0")
	sess.writeArrayHeader(len(flat))
	for _, v := range flat {
		sess.writeBulk(v)
	}
}

func (sess *session) cmdRenameNX(args [][]byte) {
	if len(args) != 3 {
		sess.wrongArity("RENAMENX")
		return
	}
	ok, err := sess.srv.store.RenameNX(args[1], args[2])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if ok {
		sess.writeInt(1)
	} else {
		sess.writeInt(0)
	}
}

func (sess *session) cmdCopy(args [][]byte) {
	if len(args) < 3 || len(args) > 5 {
		sess.wrongArity("COPY")
		return
	}
	replace := false
	for i := 3; i < len(args); i++ {
		switch parseUpper(args[i]) {
		case "REPLACE":
			replace = true
		case "DB":
			i++
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	ok, err := sess.srv.store.CopyKey(args[1], args[2], replace)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if ok {
		sess.writeInt(1)
	} else {
		sess.writeInt(0)
	}
}

func (sess *session) cmdTouch(args [][]byte) {
	if len(args) < 2 {
		sess.wrongArity("TOUCH")
		return
	}
	var n int64
	var keys []string
	for _, k := range args[1:] {
		exists, err := sess.srv.store.ExistsKey(k)
		if err != nil {
			sess.writeKVError(err)
			return
		}
		if exists {
			n++
		}
		keys = append(keys, string(k))
	}
	sess.srv.store.TouchKeys(keys)
	sess.writeInt(n)
}

func (sess *session) cmdRandomKey(args [][]byte) {
	if len(args) != 1 {
		sess.wrongArity("RANDOMKEY")
		return
	}
	keys := sess.srv.store.Keys([]byte("*"))
	if len(keys) == 0 {
		sess.writeNullBulk()
		return
	}
	sess.writeBulk(keys[0])
}

func (sess *session) cmdExpireTime(args [][]byte, milli bool) {
	if len(args) != 2 {
		sess.wrongArity(string(args[0]))
		return
	}
	ttl, kind, err := sess.srv.store.TTLms(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if kind != 0 {
		sess.writeInt(int64(kind))
		return
	}
	at := nowMs() + ttl
	if milli {
		sess.writeInt(at)
	} else {
		sess.writeInt(at / 1000)
	}
}

func (sess *session) cmdObject(args [][]byte) {
	if len(args) < 2 {
		sess.wrongArity("OBJECT")
		return
	}
	switch parseUpper(args[1]) {
	case "ENCODING":
		if len(args) != 3 {
			sess.wrongArity("OBJECT")
			return
		}
		enc, ok, err := sess.srv.store.ObjectEncoding(args[2])
		if err != nil {
			sess.writeKVError(err)
			return
		}
		if !ok {
			sess.writeNullBulk()
			return
		}
		sess.writeBulkString(enc)
	default:
		sess.writeSimple("OK")
	}
}

// mute unreferenced import guard
var _ = sort.Strings

func (sess *session) cmdPubSub(args [][]byte) {
	if len(args) < 2 {
		sess.wrongArity("PUBSUB")
		return
	}
	switch parseUpper(args[1]) {
	case "CHANNELS":
		pat := []byte("*")
		if len(args) >= 3 {
			pat = args[2]
		}
		var out [][]byte
		sess.srv.subMu.Lock()
		for ch, subs := range sess.srv.subs {
			if len(subs) > 0 && kv.MatchPattern(pat, []byte(ch)) {
				out = append(out, []byte(ch))
			}
		}
		sess.srv.subMu.Unlock()
		sort.Slice(out, func(i, j int) bool { return string(out[i]) < string(out[j]) })
		sess.writeArrayHeader(len(out))
		for _, ch := range out {
			sess.writeBulk(ch)
		}
	case "NUMSUB":
		sess.writeArrayHeader((len(args) - 2) * 2)
		sess.srv.subMu.Lock()
		for _, ch := range args[2:] {
			n := len(sess.srv.subs[string(ch)])
			sess.srv.subMu.Unlock()
			sess.writeBulk(ch)
			sess.writeInt(int64(n))
			sess.srv.subMu.Lock()
		}
		sess.srv.subMu.Unlock()
	case "NUMPAT":
		sess.srv.subMu.Lock()
		n := 0
		for _, subs := range sess.srv.psubs {
			n += len(subs)
		}
		sess.srv.subMu.Unlock()
		sess.writeInt(int64(n))
	default:
		sess.writeError("ERR unknown PUBSUB subcommand")
	}
}

func (sess *session) cmdLPos(args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity("LPOS")
		return
	}
	rank := int64(1)
	count := int64(1)
	maxLen := int64(0)
	hasCount := false
	for i := 3; i+1 < len(args); i += 2 {
		switch parseUpper(args[i]) {
		case "RANK":
			rank, _ = parseI64(args[i+1])
		case "COUNT":
			count, _ = parseI64(args[i+1])
			hasCount = true
		case "MAXLEN":
			maxLen, _ = parseI64(args[i+1])
		}
	}
	if rank == 0 {
		sess.writeError("ERR RANK can't be zero")
		return
	}
	all, err := sess.srv.store.LRange(args[1], 0, -1)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if maxLen > 0 && int64(len(all)) > maxLen {
		if rank > 0 {
			all = all[:maxLen]
		} else {
			all = all[int64(len(all))-maxLen:]
		}
	}
	var matches []int64
	if rank > 0 {
		var occ int64
		for i, v := range all {
			if string(v) == string(args[2]) {
				occ++
				if occ >= rank {
					matches = append(matches, int64(i))
					if !hasCount || (count > 0 && int64(len(matches)) >= count) {
						break
					}
				}
			}
		}
	} else {
		var occ int64
		for i := len(all) - 1; i >= 0; i-- {
			if string(all[i]) == string(args[2]) {
				occ++
				if occ >= -rank {
					matches = append(matches, int64(i))
					if !hasCount || (count > 0 && int64(len(matches)) >= count) {
						break
					}
				}
			}
		}
	}
	if !hasCount {
		if len(matches) == 0 {
			sess.writeNullBulk()
		} else {
			sess.writeInt(matches[0])
		}
		return
	}
	if count == 0 {
		matches = nil
	} else if count > 0 && int64(len(matches)) > count {
		matches = matches[:count]
	}
	sess.writeArrayHeader(len(matches))
	for _, p := range matches {
		sess.writeInt(p)
	}
}

func (sess *session) cmdSScan(args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity("SSCAN")
		return
	}
	pattern := []byte("*")
	for i := 3; i+1 < len(args); i++ {
		switch parseUpper(args[i]) {
		case "MATCH":
			pattern = args[i+1]
			i++
		case "COUNT":
			i++
		}
	}
	members, err := sess.srv.store.SMembers(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	var out [][]byte
	for _, m := range members {
		if kv.MatchPattern(pattern, m) {
			out = append(out, m)
		}
	}
	sess.writeArrayHeader(2)
	sess.writeBulkString("0")
	sess.writeArrayHeader(len(out))
	for _, m := range out {
		sess.writeBulk(m)
	}
}

func (sess *session) cmdZScan(args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity("ZSCAN")
		return
	}
	pattern := []byte("*")
	for i := 3; i+1 < len(args); i++ {
		switch parseUpper(args[i]) {
		case "MATCH":
			pattern = args[i+1]
			i++
		case "COUNT":
			i++
		}
	}
	items, err := sess.srv.store.ZRange(args[1], 0, -1, false)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeArrayHeader(2)
	sess.writeBulkString("0")
	var flat int
	for _, it := range items {
		if kv.MatchPattern(pattern, []byte(it.Member)) {
			flat += 2
		}
	}
	sess.writeArrayHeader(flat)
	for _, it := range items {
		if kv.MatchPattern(pattern, []byte(it.Member)) {
			sess.writeBulkString(it.Member)
			sess.writeBulkString(strconv.FormatFloat(it.Score, 'g', -1, 64))
		}
	}
}

func (sess *session) cmdZMScore(args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity("ZMSCORE")
		return
	}
	sess.writeArrayHeader(len(args) - 2)
	for _, m := range args[2:] {
		sc, ok, err := sess.srv.store.ZScore(args[1], m)
		if err != nil {
			sess.writeKVError(err)
			return
		}
		if !ok {
			sess.writeNullBulk()
		} else {
			sess.writeBulkString(strconv.FormatFloat(sc, 'g', -1, 64))
		}
	}
}

func (sess *session) cmdSInterCard(args [][]byte) {
	if len(args) < 4 {
		sess.wrongArity("SINTERCARD")
		return
	}
	n, ok := parseI64(args[1])
	if !ok || n <= 0 || int(n)+2 > len(args) {
		sess.writeError("ERR syntax error")
		return
	}
	keys := args[2 : 2+int(n)]
	limit := int64(0)
	for i := 2 + int(n); i+1 < len(args); i += 2 {
		if parseUpper(args[i]) != "LIMIT" {
			sess.writeError("ERR syntax error")
			return
		}
		limit, _ = parseI64(args[i+1])
	}
	out, err := setOpMembers(sess.srv.store, "SINTER", keys)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	cnt := int64(len(out))
	if limit > 0 && cnt > limit {
		cnt = limit
	}
	sess.writeInt(cnt)
}

func (sess *session) cmdSRandMember(args [][]byte) {
	if len(args) != 2 && len(args) != 3 {
		sess.wrongArity("SRANDMEMBER")
		return
	}
	members, err := sess.srv.store.SMembers(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if len(args) == 2 {
		if len(members) == 0 {
			sess.writeNullBulk()
		} else {
			sess.writeBulk(members[0])
		}
		return
	}
	n, ok := parseI64(args[2])
	if !ok {
		sess.writeError("ERR value is not an integer or out of range")
		return
	}
	if n == 0 {
		sess.writeEmptyArray()
		return
	}
	abs := n
	if abs < 0 {
		abs = -abs
	}
	sess.writeArrayHeader(int(abs))
	for i := int64(0); i < abs; i++ {
		if len(members) == 0 {
			sess.writeNullBulk()
		} else if n > 0 {
			sess.writeBulk(members[int(i)%len(members)])
		} else {
			sess.writeBulk(members[int(i)%len(members)])
		}
	}
}

func (sess *session) cmdZRandMember(args [][]byte) {
	if len(args) < 2 || len(args) > 4 {
		sess.wrongArity("ZRANDMEMBER")
		return
	}
	items, err := sess.srv.store.ZRange(args[1], 0, -1, false)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if len(items) == 0 {
		if len(args) == 2 {
			sess.writeNullBulk()
		} else {
			sess.writeEmptyArray()
		}
		return
	}
	if len(args) == 2 {
		sess.writeBulkString(randItem(items).Member)
		return
	}
	n, ok := parseI64(args[2])
	if !ok {
		sess.writeError("ERR value is not an integer or out of range")
		return
	}
	withScores := false
	if len(args) == 4 {
		if parseUpper(args[3]) != "WITHSCORES" {
			sess.writeError("ERR syntax error")
			return
		}
		withScores = true
	}
	var out []kv.ZItem
	if n >= 0 {
		count := int(n)
		if count > len(items) {
			count = len(items)
		}
		perm := randPerm(len(items))
		out = make([]kv.ZItem, count)
		for i := 0; i < count; i++ {
			out[i] = items[perm[i]]
		}
	} else {
		count := int(-n)
		if count > 1<<20 {
			sess.writeError("ERR count is out of range")
			return
		}
		out = make([]kv.ZItem, count)
		for i := 0; i < count; i++ {
			out[i] = items[luaLikeRandInt(len(items))]
		}
	}
	if withScores {
		sess.writeArrayHeader(len(out) * 2)
	} else {
		sess.writeArrayHeader(len(out))
	}
	for _, it := range out {
		sess.writeBulkString(it.Member)
		if withScores {
			sess.writeBulkString(strconv.FormatFloat(it.Score, 'g', -1, 64))
		}
	}
}

func randItem(items []kv.ZItem) kv.ZItem {
	return items[mrand.Intn(len(items))]
}

func randPerm(n int) []int {
	return mrand.Perm(n)
}

func luaLikeRandInt(n int) int {
	if n <= 1 {
		return 0
	}
	return mrand.Intn(n)
}
