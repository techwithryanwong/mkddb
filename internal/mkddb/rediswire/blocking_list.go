package rediswire

import (
	"math"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/kv"
)

type blockingSpec struct {
	cmd        string
	timeoutSec float64
	hasTimeout bool
	keys       [][]byte
	dest       []byte // BLMOVE/BRPOPLPUSH
	fromLeft   bool   // list pop side / BLMOVE pop side
	toLeft     bool   // BLMOVE push side
	zpopMax    bool
	count      int
	move       bool
	multiPop   bool
	zset       bool
}

type popOutcome struct {
	found  bool
	kind   string // list, move, listmulti, zsingle, zmulti
	key    []byte
	val    []byte
	vals   [][]byte
	zitems []kv.ZItem
	errMsg string
	keys   [][]byte
}

func isBlockingListCommand(cmd string) bool {
	switch cmd {
	case "BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH", "BLMPOP", "BZPOPMIN", "BZPOPMAX", "BZMPOP":
		return true
	}
	return false
}

func parseBlockingTimeout(b []byte) (float64, string) {
	f, err := strconv.ParseFloat(string(b), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, "ERR timeout is not a float or out of range"
	}
	if f < 0 {
		return 0, "ERR timeout is negative"
	}
	return f, ""
}

func parseBlockingSpec(args [][]byte) (blockingSpec, string) {
	if len(args) == 0 {
		return blockingSpec{}, "ERR syntax error"
	}
	cmd := parseUpper(args[0])
	spec := blockingSpec{cmd: cmd, keys: nil, count: 1}
	switch cmd {
	case "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX":
		if len(args) < 3 {
			return spec, "ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command"
		}
		f, msg := parseBlockingTimeout(args[len(args)-1])
		if msg != "" {
			return spec, msg
		}
		spec.timeoutSec = f
		spec.hasTimeout = true
		spec.keys = args[1 : len(args)-1]
		spec.zset = cmd == "BZPOPMIN" || cmd == "BZPOPMAX"
		spec.zpopMax = cmd == "BZPOPMAX"
		if spec.zset {
			spec.count = 1
		}
	case "BLMOVE":
		if len(args) != 6 {
			return spec, "ERR wrong number of arguments for 'blmove' command"
		}
		from := parseUpper(args[3])
		to := parseUpper(args[4])
		if (from != "LEFT" && from != "RIGHT") || (to != "LEFT" && to != "RIGHT") {
			return spec, "ERR syntax error"
		}
		f, msg := parseBlockingTimeout(args[5])
		if msg != "" {
			return spec, msg
		}
		spec.timeoutSec = f
		spec.hasTimeout = true
		spec.keys = [][]byte{args[1]}
		spec.dest = args[2]
		spec.fromLeft = from == "LEFT"
		spec.toLeft = to == "LEFT"
		spec.move = true
	case "BRPOPLPUSH":
		if len(args) != 4 {
			return spec, "ERR wrong number of arguments for 'brpoplpush' command"
		}
		f, msg := parseBlockingTimeout(args[3])
		if msg != "" {
			return spec, msg
		}
		spec.timeoutSec = f
		spec.hasTimeout = true
		spec.keys = [][]byte{args[1]}
		spec.dest = args[2]
		spec.fromLeft = false
		spec.toLeft = true
		spec.move = true
	case "BLMPOP", "BZMPOP":
		if len(args) < 5 {
			return spec, "ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command"
		}
		f, msg := parseBlockingTimeout(args[1])
		if msg != "" {
			return spec, msg
		}
		spec.timeoutSec = f
		spec.hasTimeout = true
		nk, ok := parseI64(args[2])
		if !ok || nk <= 0 || int(nk)+4 > len(args) {
			return spec, "ERR syntax error"
		}
		spec.keys = args[3 : 3+int(nk)]
		dirArg := parseUpper(args[3+int(nk)])
		spec.multiPop = true
		if cmd == "BLMPOP" {
			if dirArg != "LEFT" && dirArg != "RIGHT" {
				return spec, "ERR syntax error"
			}
			spec.fromLeft = dirArg == "LEFT"
		} else {
			if dirArg != "MIN" && dirArg != "MAX" {
				return spec, "ERR syntax error"
			}
			spec.zset = true
			spec.zpopMax = dirArg == "MAX"
		}
		rest := args[4+int(nk):]
		spec.count = 1
		if len(rest) > 0 {
			if len(rest) != 2 || parseUpper(rest[0]) != "COUNT" {
				return spec, "ERR syntax error"
			}
			n, ok := parseI64(rest[1])
			if !ok || n <= 0 {
				return spec, "ERR count should be greater than 0"
			}
			spec.count = int(n)
		}
	case "LMPOP", "ZMPOP":
		if len(args) < 4 {
			return spec, "ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command"
		}
		nk, ok := parseI64(args[1])
		if !ok || nk <= 0 || int(nk)+3 > len(args) {
			return spec, "ERR syntax error"
		}
		spec.keys = args[2 : 2+int(nk)]
		dirArg := parseUpper(args[2+int(nk)])
		spec.multiPop = true
		if cmd == "LMPOP" {
			if dirArg != "LEFT" && dirArg != "RIGHT" {
				return spec, "ERR syntax error"
			}
			spec.fromLeft = dirArg == "LEFT"
		} else {
			if dirArg != "MIN" && dirArg != "MAX" {
				return spec, "ERR syntax error"
			}
			spec.zset = true
			spec.zpopMax = dirArg == "MAX"
		}
		rest := args[3+int(nk):]
		spec.count = 1
		if len(rest) > 0 {
			if len(rest) != 2 || parseUpper(rest[0]) != "COUNT" {
				return spec, "ERR syntax error"
			}
			n, ok := parseI64(rest[1])
			if !ok || n <= 0 {
				return spec, "ERR count should be greater than 0"
			}
			spec.count = int(n)
		}
	default:
		return spec, "ERR syntax error"
	}
	return spec, ""
}

// tryPopOnce performs one atomic attempt against the store. The caller must hold
// the appropriate command locks.
func (sess *session) tryPopOnce(spec blockingSpec) popOutcome {
	st := sess.srv.store
	if spec.zset {
		if spec.move {
			return popOutcome{}
		}
		for _, key := range spec.keys {
			typ, err := st.Type(key)
			if err != nil {
				return popOutcome{errMsg: "ERR " + err.Error()}
			}
			if typ == "none" {
				continue
			}
			if typ != "zset" {
				return popOutcome{errMsg: "WRONGTYPE Operation against a key holding the wrong kind of value"}
			}
			limit := 1
			if spec.multiPop {
				limit = spec.count
			}
			var items []kv.ZItem
			for j := 0; j < limit; j++ {
				top, err := st.ZRange(key, 0, 0, spec.zpopMax)
				if err != nil {
					return popOutcome{errMsg: "ERR " + err.Error()}
				}
				if len(top) == 0 {
					break
				}
				it := top[0]
				n, err := st.ZRem(key, [][]byte{[]byte(it.Member)})
				if err != nil {
					return popOutcome{errMsg: "ERR " + err.Error()}
				}
				if n == 1 {
					items = append(items, it)
				}
			}
			if len(items) == 0 {
				continue
			}
			if spec.multiPop {
				return popOutcome{found: true, kind: "zmulti", key: key, zitems: items, keys: [][]byte{key}}
			}
			return popOutcome{found: true, kind: "zsingle", key: key, zitems: items[:1], keys: [][]byte{key}}
		}
		return popOutcome{}
	}

	if spec.move {
		key := spec.keys[0]
		typ, err := st.Type(key)
		if err != nil {
			return popOutcome{errMsg: "ERR " + err.Error()}
		}
		if typ == "none" {
			return popOutcome{}
		}
		if typ != "list" {
			return popOutcome{errMsg: "WRONGTYPE Operation against a key holding the wrong kind of value"}
		}
		// Ensure destination type is compatible before popping.
		if dtyp, derr := st.Type(spec.dest); derr == nil && dtyp != "none" && dtyp != "list" {
			return popOutcome{errMsg: "WRONGTYPE Operation against a key holding the wrong kind of value"}
		}
		val, ok, err := st.LPop(key, !spec.fromLeft)
		if err != nil {
			return popOutcome{errMsg: "ERR " + err.Error()}
		}
		if !ok {
			return popOutcome{}
		}
		if _, err := st.LPush(spec.dest, [][]byte{val}, spec.toLeft); err != nil {
			return popOutcome{errMsg: "ERR " + err.Error()}
		}
		keys := [][]byte{key}
		if string(spec.dest) != string(key) {
			keys = append(keys, spec.dest)
		}
		return popOutcome{found: true, kind: "move", val: val, keys: keys}
	}

	for _, key := range spec.keys {
		typ, err := st.Type(key)
		if err != nil {
			return popOutcome{errMsg: "ERR " + err.Error()}
		}
		if typ == "none" {
			continue
		}
		if typ != "list" {
			return popOutcome{errMsg: "WRONGTYPE Operation against a key holding the wrong kind of value"}
		}
		limit := 1
		if spec.multiPop {
			limit = spec.count
		}
		var vals [][]byte
		for j := 0; j < limit; j++ {
			val, ok, err := st.LPop(key, !spec.fromLeft)
			if err != nil {
				return popOutcome{errMsg: "ERR " + err.Error()}
			}
			if !ok {
				break
			}
			vals = append(vals, val)
		}
		if len(vals) == 0 {
			continue
		}
		if spec.multiPop {
			return popOutcome{found: true, kind: "listmulti", key: key, vals: vals, keys: [][]byte{key}}
		}
		return popOutcome{found: true, kind: "list", key: key, val: vals[0], keys: [][]byte{key}}
	}
	return popOutcome{}
}

func writePopOutcome(sess *session, out popOutcome) {
	switch out.kind {
	case "list":
		sess.writeArrayHeader(2)
		sess.writeBulk(out.key)
		sess.writeBulk(out.val)
	case "listmulti":
		sess.writeArrayHeader(2)
		sess.writeBulk(out.key)
		sess.writeArrayHeader(len(out.vals))
		for _, v := range out.vals {
			sess.writeBulk(v)
		}
	case "move":
		sess.writeBulk(out.val)
	case "zsingle":
		sess.writeArrayHeader(3)
		sess.writeBulk(out.key)
		sess.writeBulkString(out.zitems[0].Member)
		sess.writeBulkString(strconv.FormatFloat(out.zitems[0].Score, 'g', -1, 64))
	case "zmulti":
		sess.writeArrayHeader(2)
		sess.writeBulk(out.key)
		sess.writeArrayHeader(len(out.zitems))
		for _, it := range out.zitems {
			sess.writeArrayHeader(2)
			sess.writeBulkString(it.Member)
			sess.writeBulkString(strconv.FormatFloat(it.Score, 'g', -1, 64))
		}
	}
}

func writePopTimeout(sess *session, spec blockingSpec) {
	switch spec.cmd {
	case "BLMOVE", "BRPOPLPUSH":
		sess.writeNullBulk()
	default:
		sess.writeNullArray()
	}
}

func (sess *session) afterBlockingMutation(args [][]byte, out popOutcome) {
	sess.srv.notifyKeyspaceEvent(parseUpper(args[0]), args)
	protected := ""
	if len(args) > 1 {
		protected = string(args[1])
	}
	evicted := sess.srv.store.EnforceMemoryLimit(protected)
	keys, checkpoint := commandAOFKeys(args)
	if out.keys != nil {
		keys = make([]string, 0, len(out.keys))
		for _, k := range out.keys {
			keys = append(keys, string(k))
		}
	}
	sess.persistAOF(keys, checkpoint || evicted > 0)
	sess.propagateCommand(args)
}

func (sess *session) handleBlockingListCommand(args [][]byte) {
	spec, errMsg := parseBlockingSpec(args)
	if errMsg != "" {
		sess.writeError(errMsg)
		return
	}
	var deadline time.Time
	if spec.timeoutSec > 0 {
		deadline = time.Now().Add(time.Duration(spec.timeoutSec * float64(time.Second)))
	}
	for {
		waitCh := sess.srv.streamWaitCh()
		unlock := sess.srv.lockCommand(args)
		out := sess.tryPopOnce(spec)
		unlock()
		if out.errMsg != "" {
			sess.writeError(out.errMsg)
			return
		}
		if out.found {
			writePopOutcome(sess, out)
			sess.afterBlockingMutation(args, out)
			return
		}
		if sess.srv.isClosed() {
			writePopTimeout(sess, spec)
			return
		}
		if spec.timeoutSec == 0 {
			select {
			case <-waitCh:
				continue
			case <-time.After(250 * time.Millisecond):
				if sess.srv.isClosed() {
					writePopTimeout(sess, spec)
					return
				}
			}
			continue
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			writePopTimeout(sess, spec)
			return
		}
		timer := time.NewTimer(remaining)
		select {
		case <-waitCh:
			timer.Stop()
			continue
		case <-timer.C:
			writePopTimeout(sess, spec)
			return
		}
	}
}

// cmdPopImmediate handles blocking commands inside MULTI/EXEC and Lua, where
// they must not block (they return a timeout-null response immediately).
func (sess *session) cmdPopImmediate(args [][]byte) {
	spec, errMsg := parseBlockingSpec(args)
	if errMsg != "" {
		sess.writeError(errMsg)
		return
	}
	out := sess.tryPopOnce(spec)
	if out.errMsg != "" {
		sess.writeError(out.errMsg)
		return
	}
	if !out.found {
		writePopTimeout(sess, spec)
		return
	}
	writePopOutcome(sess, out)
}

// cmdMultiPop implements LMPOP and ZMPOP (non-blocking).
func (sess *session) cmdMultiPop(args [][]byte) {
	spec, errMsg := parseBlockingSpec(args)
	if errMsg != "" {
		sess.writeError(errMsg)
		return
	}
	out := sess.tryPopOnce(spec)
	if out.errMsg != "" {
		sess.writeError(out.errMsg)
		return
	}
	if !out.found {
		sess.writeNullArray()
		return
	}
	writePopOutcome(sess, out)
}

func (sess *session) cmdBlockingInExec(args [][]byte) {
	sess.cmdPopImmediate(args)
}
