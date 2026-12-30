package rediswire

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/kv"
)

func parseUpper(b []byte) string { return strings.ToUpper(string(b)) }

var mutatingRedisCommands = map[string]bool{
	"SET": true, "GETDEL": true, "GETSET": true, "SETNX": true, "SETEX": true, "PSETEX": true,
	"APPEND": true, "INCR": true, "DECR": true, "INCRBY": true, "DECRBY": true,
	"MSET": true, "MSETNX": true, "DEL": true, "UNLINK": true,
	"EXPIRE": true, "PEXPIRE": true, "EXPIREAT": true, "PEXPIREAT": true, "PERSIST": true,
	"HSET": true, "HMSET": true, "HSETNX": true, "HDEL": true, "HINCRBY": true,
	"LPUSH": true, "RPUSH": true, "LPUSHX": true, "RPUSHX": true, "LPOP": true, "RPOP": true,
	"SADD": true, "SREM": true, "SPOP": true, "RENAME": true, "FLUSHDB": true, "FLUSHALL": true,
	"ZADD": true, "ZREM": true, "ZINCRBY": true,
	"XADD": true, "XDEL": true, "XTRIM": true,
	"XGROUP": true, "XACK": true, "XCLAIM": true, "XREADGROUP": true,
	"SETBIT": true, "BITOP": true, "PFADD": true, "PFMERGE": true, "GEOADD": true,
	"SETRANGE": true, "GETEX": true, "INCRBYFLOAT": true,
	"LSET": true, "LREM": true, "LTRIM": true, "LINSERT": true, "RPOPLPUSH": true, "LMOVE": true,
	"SMOVE": true, "SUNIONSTORE": true, "SINTERSTORE": true, "SDIFFSTORE": true,
	"ZREMRANGEBYSCORE": true, "ZREMRANGEBYRANK": true, "ZPOPMIN": true, "ZPOPMAX": true,
	"ZUNIONSTORE": true, "ZINTERSTORE": true, "ZDIFFSTORE": true,
	"HINCRBYFLOAT": true, "RENAMENX": true, "COPY": true,
	"SORT": true, "BITFIELD": true, "ZRANGESTORE": true, "ZREMRANGEBYLEX": true,
	"GEOSEARCHSTORE": true, "GEORADIUS": true, "GEORADIUSBYMEMBER": true,
	"BLPOP": true, "BRPOP": true, "BLMOVE": true, "BRPOPLPUSH": true, "BLMPOP": true,
	"BZPOPMIN": true, "BZPOPMAX": true, "BZMPOP": true, "LMPOP": true, "ZMPOP": true,
}

func cloneArgs(args [][]byte) [][]byte {
	out := make([][]byte, len(args))
	for i, a := range args {
		b := make([]byte, len(a))
		copy(b, a)
		out[i] = b
	}
	return out
}

func (sess *session) dispatch(args [][]byte) {
	if len(args) == 0 {
		return
	}
	cmd := parseUpper(args[0])
	if !sess.multi && (cmd == "XREAD" || cmd == "XREADGROUP") {
		if ms, ok := streamBlockArg(args); ok && ms >= 0 {
			sess.handleBlockingStreamRead(args)
			return
		}
	}
	if sess.checkClusterRedirect(cmd, args) {
		return
	}
	if !sess.multi && isBlockingListCommand(cmd) {
		sess.handleBlockingListCommand(args)
		return
	}
	if cmd == "CLUSTER" && len(args) >= 2 {
		switch parseUpper(args[1]) {
		case "NODES", "SLOTS", "SHARDS", "INFO":
			sess.srv.refreshClusterPeers(false)
		}
	}
	unlock := sess.srv.lockCommand(args)
	defer unlock()
	sess.dispatchLocked(args)
}

func (sess *session) dispatchLocked(args [][]byte) {
	cmd := parseUpper(args[0])
	if cmd == "WATCH" {
		if sess.multi {
			sess.writeError("ERR WATCH inside MULTI is not allowed")
			return
		}
		if len(args) < 2 {
			sess.wrongArity(cmd)
			return
		}
		if sess.watched == nil {
			sess.watched = map[string]watchVersion{}
		}
		for _, rawKey := range args[1:] {
			k := string(rawKey)
			e, v := sess.srv.store.WatchVersion(k)
			sess.watched[k] = watchVersion{epoch: e, version: v}
		}
		sess.writeSimple("OK")
		return
	}
	if cmd == "UNWATCH" {
		if len(args) != 1 {
			sess.wrongArity(cmd)
			return
		}
		sess.watched = nil
		sess.writeSimple("OK")
		return
	}
	if sess.multi {
		switch cmd {
		case "MULTI":
			sess.writeError("ERR MULTI calls can not be nested")
			return
		case "DISCARD":
			sess.multi = false
			sess.multiQueue = nil
			sess.watched = nil
			sess.writeSimple("OK")
			return
		case "EXEC":
			queue := sess.multiQueue
			sess.multi = false
			sess.multiQueue = nil
			if len(sess.watched) > 0 {
				conflict := false
				for k, w := range sess.watched {
					e, v := sess.srv.store.WatchVersion(k)
					if e != w.epoch || v != w.version {
						conflict = true
						break
					}
				}
				sess.watched = nil
				if conflict {
					sess.writeNullArray()
					return
				}
			}
			sess.writeArrayHeader(len(queue))
			var aofKeys []string
			checkpoint := false
			evictedAny := false
			for _, queued := range queue {
				qcmd := parseUpper(queued[0])
				sess.dispatchInner(queued)
				if mutatingRedisCommands[qcmd] {
					sess.srv.signalStreamWaiters()
					protected := ""
					if len(queued) > 1 {
						protected = string(queued[1])
					}
					if sess.srv.store.EnforceMemoryLimit(protected) > 0 {
						evictedAny = true
					}
					k, cp := commandAOFKeys(queued)
					aofKeys = append(aofKeys, k...)
					if cp {
						checkpoint = true
					}
				}
			}
			sess.persistAOF(aofKeys, checkpoint || evictedAny)
			return
		}
		sess.multiQueue = append(sess.multiQueue, cloneArgs(args))
		sess.writeSimple("QUEUED")
		return
	}
	switch cmd {
	case "MULTI":
		sess.multi = true
		sess.multiQueue = nil
		sess.writeSimple("OK")
		return
	case "EXEC":
		sess.writeError("ERR EXEC without MULTI")
		return
	case "DISCARD":
		sess.writeError("ERR DISCARD without MULTI")
		return
	}
	sess.dispatchInner(args)
	if mutatingRedisCommands[cmd] || cmd == "EVAL" || cmd == "EVALSHA" {
		sess.srv.signalStreamWaiters()
	}
	if mutatingRedisCommands[cmd] {
		sess.srv.notifyKeyspaceEvent(cmd, args)
		protected := ""
		if len(args) > 1 {
			protected = string(args[1])
		}
		evicted := sess.srv.store.EnforceMemoryLimit(protected)
		keys, checkpoint := commandAOFKeys(args)
		sess.persistAOF(keys, checkpoint || evicted > 0)
	}
	sess.propagateCommand(args)
}

func (sess *session) propagateCommand(args [][]byte) {
	if sess.applyingReplica || len(args) == 0 || sess.srv.replicaCount() == 0 {
		return
	}
	cmd := parseUpper(args[0])
	switch cmd {
	case "SYNC", "PSYNC", "REPLICAOF", "SLAVEOF", "REPLCONF", "CLUSTER", "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "READONLY", "READWRITE":
		return
	}
	if mutatingRedisCommands[cmd] || cmd == "EVAL" || cmd == "EVALSHA" || cmd == "SCRIPT" {
		sess.srv.propagateToReplicas(args)
	}
}

func commandAOFKeys(args [][]byte) ([]string, bool) {
	if len(args) == 0 {
		return nil, false
	}
	cmd := parseUpper(args[0])
	if !mutatingRedisCommands[cmd] {
		return nil, false
	}
	switch cmd {
	case "FLUSHDB", "FLUSHALL":
		return nil, true
	case "MSET", "MSETNX":
		keys := make([]string, 0, len(args)/2)
		for i := 1; i+1 < len(args); i += 2 {
			keys = append(keys, string(args[i]))
		}
		return keys, false
	case "RENAME", "RENAMENX", "COPY", "SMOVE", "RPOPLPUSH", "LMOVE":
		if len(args) >= 3 {
			return []string{string(args[1]), string(args[2])}, false
		}
		return nil, false
	case "BITOP":
		if len(args) >= 3 {
			return []string{string(args[2])}, false
		}
		return nil, false
	case "SORT":
		for i := 1; i+1 < len(args); i++ {
			if strings.ToUpper(string(args[i])) == "STORE" {
				return []string{string(args[i+1])}, false
			}
		}
		return nil, false
	case "BITFIELD":
		if len(args) >= 2 {
			return []string{string(args[1])}, false
		}
		return nil, false
	case "ZRANGESTORE", "GEOSEARCHSTORE":
		if len(args) >= 2 {
			return []string{string(args[1])}, false
		}
		return nil, false
	case "ZREMRANGEBYLEX":
		if len(args) >= 2 {
			return []string{string(args[1])}, false
		}
		return nil, false
	case "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX":
		if len(args) < 3 {
			return nil, false
		}
		keys := make([]string, 0, len(args)-2)
		for _, k := range args[1 : len(args)-1] {
			keys = append(keys, string(k))
		}
		return keys, false
	case "BLMOVE", "BRPOPLPUSH":
		if len(args) >= 3 {
			return []string{string(args[1]), string(args[2])}, false
		}
		return nil, false
	case "BLMPOP", "BZMPOP":
		if len(args) >= 4 {
			nk, ok := parseI64(args[2])
			if ok && nk > 0 && int(nk)+3 <= len(args) {
				keys := make([]string, 0, int(nk))
				for _, k := range args[3 : 3+int(nk)] {
					keys = append(keys, string(k))
				}
				return keys, false
			}
		}
		return nil, false
	case "LMPOP", "ZMPOP":
		if len(args) >= 3 {
			nk, ok := parseI64(args[1])
			if ok && nk > 0 && int(nk)+2 <= len(args) {
				keys := make([]string, 0, int(nk))
				for _, k := range args[2 : 2+int(nk)] {
					keys = append(keys, string(k))
				}
				return keys, false
			}
		}
		return nil, false
	case "GEORADIUS", "GEORADIUSBYMEMBER":
		for i := 1; i+1 < len(args); i++ {
			up := strings.ToUpper(string(args[i]))
			if up == "STORE" || up == "STOREDIST" {
				return []string{string(args[i+1])}, false
			}
		}
		return nil, false
	case "DEL", "UNLINK":
		keys := make([]string, 0, len(args)-1)
		for i := 1; i < len(args); i++ {
			keys = append(keys, string(args[i]))
		}
		return keys, false
	default:
		if len(args) > 1 {
			return []string{string(args[1])}, false
		}
		return nil, false
	}
}

func (sess *session) persistAOF(keys []string, checkpoint bool) {
	if checkpoint {
		_ = sess.srv.store.Save()
		sess.srv.store.TouchAll()
		return
	}
	if len(keys) > 0 {
		_ = sess.srv.store.AppendAOFKeys(keys)
		sess.srv.store.TouchKeys(keys)
	}
}

func (sess *session) dispatchInner(args [][]byte) {
	cmd := parseUpper(args[0])
	st := sess.srv.store

	exact := func(n int) bool {
		if len(args)-1 != n {
			sess.wrongArity(cmd)
			return false
		}
		return true
	}
	atLeast := func(n int) bool {
		if len(args)-1 < n {
			sess.wrongArity(cmd)
			return false
		}
		return true
	}

	switch cmd {
	case "PING":
		if len(args) == 1 {
			sess.writeSimple("PONG")
		} else if len(args) == 2 {
			sess.writeBulk(args[1])
		} else {
			sess.wrongArity(cmd)
		}
	case "ECHO":
		if exact(1) {
			sess.writeBulk(args[1])
		}
	case "SUBSCRIBE":
		if atLeast(1) {
			if sess.subs == nil {
				sess.subs = map[string]struct{}{}
			}
			for _, ch := range args[1:] {
				key := string(ch)
				sess.subs[key] = struct{}{}
				sess.srv.subMu.Lock()
				if sess.srv.subs[key] == nil {
					sess.srv.subs[key] = map[uint64]*session{}
				}
				sess.srv.subs[key][sess.connID] = sess
				sess.srv.subMu.Unlock()
				sess.writePubSubAck("subscribe", ch, sess.pubSubCount())
			}
		}
	case "UNSUBSCRIBE":
		targets := args[1:]
		if len(targets) == 0 {
			for ch := range sess.subs {
				targets = append(targets, []byte(ch))
			}
			if len(targets) == 0 {
				sess.writePubSubAck("unsubscribe", nil, sess.pubSubCount())
				return
			}
		}
		for _, ch := range targets {
			key := string(ch)
			delete(sess.subs, key)
			sess.srv.subMu.Lock()
			if m := sess.srv.subs[key]; m != nil {
				delete(m, sess.connID)
				if len(m) == 0 {
					delete(sess.srv.subs, key)
				}
			}
			sess.srv.subMu.Unlock()
			sess.writePubSubAck("unsubscribe", ch, sess.pubSubCount())
		}
	case "PSUBSCRIBE":
		if atLeast(1) {
			if sess.psubs == nil {
				sess.psubs = map[string]struct{}{}
			}
			for _, pat := range args[1:] {
				key := string(pat)
				sess.psubs[key] = struct{}{}
				sess.srv.subMu.Lock()
				if sess.srv.psubs[key] == nil {
					sess.srv.psubs[key] = map[uint64]*session{}
				}
				sess.srv.psubs[key][sess.connID] = sess
				sess.srv.subMu.Unlock()
				sess.writePubSubAck("psubscribe", pat, sess.pubSubCount())
			}
		}
	case "PUNSUBSCRIBE":
		targets := args[1:]
		if len(targets) == 0 {
			for pat := range sess.psubs {
				targets = append(targets, []byte(pat))
			}
			if len(targets) == 0 {
				sess.writePubSubAck("punsubscribe", nil, sess.pubSubCount())
				return
			}
		}
		for _, pat := range targets {
			key := string(pat)
			delete(sess.psubs, key)
			sess.srv.subMu.Lock()
			if m := sess.srv.psubs[key]; m != nil {
				delete(m, sess.connID)
				if len(m) == 0 {
					delete(sess.srv.psubs, key)
				}
			}
			sess.srv.subMu.Unlock()
			sess.writePubSubAck("punsubscribe", pat, sess.pubSubCount())
		}
	case "PUBLISH":
		if exact(2) {
			ch := args[1]
			msg := args[2]
			type delivery struct {
				sub *session
				pat string
			}
			var deliveries []delivery
			sess.srv.subMu.Lock()
			for _, sub := range sess.srv.subs[string(ch)] {
				deliveries = append(deliveries, delivery{sub: sub})
			}
			for pat, subs := range sess.srv.psubs {
				if !kv.MatchPattern([]byte(pat), ch) {
					continue
				}
				for _, sub := range subs {
					deliveries = append(deliveries, delivery{sub: sub, pat: pat})
				}
			}
			sess.srv.subMu.Unlock()
			for _, d := range deliveries {
				if d.pat == "" {
					d.sub.pushPubSub("message", ch, msg)
				} else {
					d.sub.pushPubSub("pmessage", []byte(d.pat), ch, msg)
				}
			}
			sess.writeInt(int64(len(deliveries)))
		}
	case "QUIT":
		sess.writeSimple("OK")
		sess.closeAfter = true
	case "AUTH":
		if len(args) == 2 || len(args) == 3 {
			sess.writeSimple("OK")
		} else {
			sess.wrongArity(cmd)
		}
	case "SELECT":
		if exact(1) {
			n, ok := parseI64(args[1])
			if !ok {
				sess.writeError("ERR value is not an integer or out of range")
			} else if n != 0 {
				sess.writeError("ERR DB index is out of range")
			} else {
				sess.writeSimple("OK")
			}
		}
	case "HELLO":
		proto := int64(2)
		if len(args) >= 2 {
			n, ok := parseI64(args[1])
			if !ok {
				sess.writeError("ERR Protocol version is not an integer or out of range")
				return
			}
			proto = n
		}
		if proto != 2 && proto != 3 {
			sess.writeError("NOPROTO unsupported protocol version")
			return
		}
		sess.proto = int(proto)
		if proto == 3 {
			sess.writeMapHeader(7)
		} else {
			sess.writeArrayHeader(14)
		}
		sess.writeBulkString("server")
		sess.writeBulkString("redis")
		sess.writeBulkString("version")
		sess.writeBulkString("7.0.0")
		sess.writeBulkString("proto")
		sess.writeInt(proto)
		sess.writeBulkString("id")
		sess.writeInt(int64(sess.connID))
		sess.writeBulkString("mode")
		sess.writeBulkString("standalone")
		sess.writeBulkString("role")
		sess.writeBulkString("master")
		sess.writeBulkString("modules")
		sess.writeEmptyArray()
	case "CLIENT":
		sess.srv.cmdClient(args, sess)
	case "COMMAND":
		if len(args) >= 2 && parseUpper(args[1]) == "COUNT" {
			sess.writeInt(25)
		} else {
			sess.writeEmptyArray()
		}
	case "CONFIG":
		sess.cmdConfig(args)
	case "ACL":
		if len(args) >= 2 && parseUpper(args[1]) == "WHOAMI" {
			sess.writeBulkString("default")
		} else {
			sess.writeSimple("OK")
		}
	case "INFO":
		section := ""
		if len(args) >= 2 {
			section = string(args[1])
		}
		sess.writeBulkString(sess.srv.infoString(st, section))
	case "TIME":
		if exact(0) {
			now := time.Now()
			sess.writeArrayHeader(2)
			sess.writeBulkString(strconv.FormatInt(now.Unix(), 10))
			sess.writeBulkString(strconv.FormatInt(int64(now.Nanosecond()/1000), 10))
		}
	case "DBSIZE":
		if exact(0) {
			sess.writeInt(int64(st.DbSize()))
		}
	case "FLUSHDB", "FLUSHALL":
		if len(args) <= 2 {
			st.Flush()
			sess.writeSimple("OK")
		} else {
			sess.wrongArity(cmd)
		}
	case "BGREWRITEAOF":
		if exact(0) {
			if err := st.RewriteAOF(); err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeSimple("Background append only file rewriting started")
			}
		}
	case "SAVE":
		if exact(0) {
			if err := st.Save(); err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeSimple("OK")
			}
		}
	case "BGSAVE":
		if err := st.Save(); err != nil {
			sess.writeKVError(err)
		} else {
			sess.writeSimple("Background saving started")
		}
	case "LASTSAVE":
		if exact(0) {
			sess.writeInt(time.Now().Unix())
		}

	// ---- strings ----
	case "GET":
		if exact(1) {
			v, ok, err := st.Get(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else if !ok {
				sess.writeNullBulk()
			} else {
				sess.writeBulk(v)
			}
		}
	case "GETDEL":
		if exact(1) {
			v, ok, err := st.Get(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else if !ok {
				sess.writeNullBulk()
			} else {
				_, _ = st.Del([][]byte{args[1]})
				sess.writeBulk(v)
			}
		}
	case "GETSET":
		if exact(2) {
			old, oldOk, _, err := st.Set(args[1], args[2], kv.SetOptions{GET: true})
			if err != nil {
				sess.writeKVError(err)
			} else if oldOk {
				sess.writeBulk(old)
			} else {
				sess.writeNullBulk()
			}
		}
	case "SETNX":
		if exact(2) {
			_, _, set, err := st.Set(args[1], args[2], kv.SetOptions{NX: true})
			if err != nil {
				sess.writeKVError(err)
			} else if set {
				sess.writeInt(1)
			} else {
				sess.writeInt(0)
			}
		}
	case "SET":
		sess.cmdSet(args)
	case "SETEX", "PSETEX":
		if exact(3) {
			n, ok := parseI64(args[2])
			if !ok || n <= 0 {
				sess.writeError("ERR invalid expire time in '" + strings.ToLower(cmd) + "' command")
				return
			}
			ms := n
			if cmd == "SETEX" {
				if n > math.MaxInt64/1000 {
					sess.writeError("ERR invalid expire time in 'setex' command")
					return
				}
				ms = n * 1000
			}
			now := nowMs()
			if ms > math.MaxInt64-now {
				sess.writeError("ERR invalid expire time")
				return
			}
			_, _, _, err := st.Set(args[1], args[3], kv.SetOptions{HasExpire: true, ExpireAtMs: now + ms})
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeSimple("OK")
			}
		}
	case "APPEND":
		if exact(2) {
			n, err := st.Append(args[1], args[2])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "STRLEN":
		if exact(1) {
			v, ok, err := st.Get(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else if !ok {
				sess.writeInt(0)
			} else {
				sess.writeInt(int64(len(v)))
			}
		}
	case "INCR", "DECR", "INCRBY", "DECRBY":
		sess.cmdIncr(args, cmd)
	case "MGET":
		if atLeast(1) {
			keys := args[1:]
			for _, k := range keys {
				if len(k) > st.KeyWidth() {
					sess.writeKVError(fmt.Errorf("%w: key is %d bytes, slot allows %d", kv.ErrKeyTooLarge, len(k), st.KeyWidth()))
					return
				}
			}
			vals := make([][]byte, len(keys))
			okv := make([]bool, len(keys))
			for i, k := range keys {
				v, ok, err := st.Get(k)
				if err != nil && !errors.Is(err, kv.ErrWrongType) {
					sess.writeKVError(err)
					return
				}
				if err == nil && ok {
					vals[i], okv[i] = v, true
				}
			}
			sess.writeArrayHeader(len(keys))
			for i := range keys {
				if okv[i] {
					sess.writeBulk(vals[i])
				} else {
					sess.writeNullBulk()
				}
			}
		}
	case "MSET":
		if len(args) < 3 || (len(args)-1)%2 != 0 {
			sess.wrongArity(cmd)
			return
		}
		pairs := make([][2][]byte, 0, (len(args)-1)/2)
		for i := 1; i < len(args); i += 2 {
			pairs = append(pairs, [2][]byte{args[i], args[i+1]})
		}
		if err := st.MSet(pairs); err != nil {
			sess.writeKVError(err)
		} else {
			sess.writeSimple("OK")
		}
	case "MSETNX":
		if len(args) < 3 || (len(args)-1)%2 != 0 {
			sess.wrongArity(cmd)
			return
		}
		n, err := st.Exists(func() [][]byte {
			ks := make([][]byte, 0, (len(args)-1)/2)
			for i := 1; i < len(args); i += 2 {
				ks = append(ks, args[i])
			}
			return ks
		}())
		if err != nil {
			sess.writeKVError(err)
			return
		}
		if n > 0 {
			sess.writeInt(0)
			return
		}
		for i := 1; i < len(args); i += 2 {
			if _, _, _, err := st.Set(args[i], args[i+1], kv.SetOptions{}); err != nil {
				sess.writeKVError(err)
				return
			}
		}
		sess.writeInt(1)
	case "DEL", "UNLINK":
		if atLeast(1) {
			n, err := st.Del(args[1:])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "EXISTS":
		if atLeast(1) {
			n, err := st.Exists(args[1:])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "TYPE":
		if exact(1) {
			t, err := st.Type(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeSimple(t)
			}
		}
	case "RENAME":
		if exact(2) {
			if err := st.Rename(args[1], args[2]); err != nil {
				if err.Error() == "no such key" {
					sess.writeError("ERR no such key")
				} else {
					sess.writeKVError(err)
				}
			} else {
				sess.writeSimple("OK")
			}
		}
	case "KEYS":
		if exact(1) {
			keys := st.Keys(args[1])
			sess.writeArrayHeader(len(keys))
			for _, k := range keys {
				sess.writeBulk(k)
			}
		}
	case "SCAN":
		sess.cmdScan(args)
	case "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT":
		sess.cmdExpire(args, cmd)
	case "TTL", "PTTL":
		if exact(1) {
			ms, status, err := st.TTLms(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else if status != 0 {
				sess.writeInt(int64(status))
			} else if cmd == "TTL" {
				sess.writeInt((ms + 500) / 1000)
			} else {
				sess.writeInt(ms)
			}
		}
	case "PERSIST":
		if exact(1) {
			ok, err := st.Persist(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else if ok {
				sess.writeInt(1)
			} else {
				sess.writeInt(0)
			}
		}

	// ---- hashes ----
	case "HSET", "HMSET":
		if len(args) < 4 || (len(args)-2)%2 != 0 {
			sess.wrongArity(cmd)
			return
		}
		pairs := make([][2][]byte, 0, (len(args)-2)/2)
		for i := 2; i < len(args); i += 2 {
			pairs = append(pairs, [2][]byte{args[i], args[i+1]})
		}
		added, err := st.HSet(args[1], pairs)
		if err != nil {
			sess.writeKVError(err)
		} else if cmd == "HMSET" {
			sess.writeSimple("OK")
		} else {
			sess.writeInt(added)
		}
	case "HSETNX":
		if exact(3) {
			exists, err := st.HExists(args[1], args[2])
			if err != nil {
				sess.writeKVError(err)
			} else if exists {
				sess.writeInt(0)
			} else if _, err := st.HSet(args[1], [][2][]byte{{args[2], args[3]}}); err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(1)
			}
		}
	case "HGET":
		if exact(2) {
			v, ok, err := st.HGet(args[1], args[2])
			if err != nil {
				sess.writeKVError(err)
			} else if !ok {
				sess.writeNullBulk()
			} else {
				sess.writeBulk(v)
			}
		}
	case "HMGET":
		if atLeast(2) {
			fields := args[2:]
			vals := make([][]byte, len(fields))
			okv := make([]bool, len(fields))
			for i, f := range fields {
				v, ok, err := st.HGet(args[1], f)
				if err != nil {
					sess.writeKVError(err)
					return
				}
				if ok {
					vals[i], okv[i] = v, true
				}
			}
			sess.writeArrayHeader(len(fields))
			for i := range fields {
				if okv[i] {
					sess.writeBulk(vals[i])
				} else {
					sess.writeNullBulk()
				}
			}
		}
	case "HGETALL":
		if exact(1) {
			pairs, err := st.HGetAll(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else if sess.proto == 3 {
				sess.writeMapHeader(len(pairs))
				for _, p := range pairs {
					sess.writeBulk(p[0])
					sess.writeBulk(p[1])
				}
			} else {
				sess.writeArrayHeader(len(pairs) * 2)
				for _, p := range pairs {
					sess.writeBulk(p[0])
					sess.writeBulk(p[1])
				}
			}
		}
	case "HDEL":
		if atLeast(2) {
			n, err := st.HDel(args[1], args[2:])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "HEXISTS":
		if exact(2) {
			ok, err := st.HExists(args[1], args[2])
			if err != nil {
				sess.writeKVError(err)
			} else if ok {
				sess.writeInt(1)
			} else {
				sess.writeInt(0)
			}
		}
	case "HLEN":
		if exact(1) {
			n, err := st.HLen(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "HKEYS":
		if exact(1) {
			keys, err := st.HKeys(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeBulkArray(keys)
			}
		}
	case "HVALS":
		if exact(1) {
			vals, err := st.HVals(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeBulkArray(vals)
			}
		}
	case "HINCRBY":
		if exact(3) {
			delta, ok := parseI64(args[3])
			if !ok {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			n, err := st.HIncrBy(args[1], args[2], delta)
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "HSTRLEN":
		if exact(2) {
			v, ok, err := st.HGet(args[1], args[2])
			if err != nil {
				sess.writeKVError(err)
			} else if !ok {
				sess.writeInt(0)
			} else {
				sess.writeInt(int64(len(v)))
			}
		}

	// ---- lists ----
	case "LPUSH", "RPUSH", "LPUSHX", "RPUSHX":
		if atLeast(2) {
			left := cmd == "LPUSH" || cmd == "LPUSHX"
			if cmd == "LPUSHX" || cmd == "RPUSHX" {
				n, err := st.LLen(args[1])
				if err != nil {
					sess.writeKVError(err)
					return
				}
				if n == 0 {
					sess.writeInt(0)
					return
				}
			}
			n, err := st.LPush(args[1], args[2:], left)
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "LPOP", "RPOP":
		if len(args) == 2 || len(args) == 3 {
			countProvided := len(args) == 3
			count := int64(1)
			if countProvided {
				n, ok := parseI64(args[2])
				if !ok || n < 0 {
					sess.writeError("ERR value is out of range, must be positive")
					return
				}
				count = n
			}
			right := cmd == "RPOP"
			if !countProvided {
				v, ok, err := st.LPop(args[1], right)
				if err != nil {
					sess.writeKVError(err)
				} else if !ok {
					sess.writeNullBulk()
				} else {
					sess.writeBulk(v)
				}
				return
			}
			vals := make([][]byte, 0, count)
			for i := int64(0); i < count; i++ {
				v, ok, err := st.LPop(args[1], right)
				if err != nil {
					sess.writeKVError(err)
					return
				}
				if !ok {
					break
				}
				vals = append(vals, v)
			}
			sess.writeBulkArray(vals)
		} else {
			sess.wrongArity(cmd)
		}
	case "LLEN":
		if exact(1) {
			n, err := st.LLen(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "LRANGE":
		if exact(3) {
			start, ok1 := parseI64(args[2])
			stop, ok2 := parseI64(args[3])
			if !ok1 || !ok2 {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			vals, err := st.LRange(args[1], start, stop)
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeBulkArray(vals)
			}
		}

	// ---- sets ----
	case "SADD":
		if atLeast(2) {
			n, err := st.SAdd(args[1], args[2:])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "SREM":
		if atLeast(2) {
			n, err := st.SRem(args[1], args[2:])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "SMEMBERS":
		if exact(1) {
			members, err := st.SMembers(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeBulkArray(members)
			}
		}
	case "SCARD":
		if exact(1) {
			n, err := st.SCard(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "SPOP":
		if len(args) == 2 || len(args) == 3 {
			count := 1
			hasCount := len(args) == 3
			if hasCount {
				n, ok := parseI64(args[2])
				if !ok || n < 0 {
					sess.writeError("ERR value is out of range, must be positive")
					return
				}
				count = int(n)
			}
			vals, ok, err := st.SPop(args[1], count, hasCount)
			if err != nil {
				sess.writeKVError(err)
			} else if !ok {
				if hasCount {
					sess.writeEmptyArray()
				} else {
					sess.writeNullBulk()
				}
			} else if hasCount {
				sess.writeBulkArray(vals)
			} else if len(vals) == 0 {
				sess.writeNullBulk()
			} else {
				sess.writeBulk(vals[0])
			}
		} else {
			sess.wrongArity(cmd)
		}
	case "SISMEMBER":
		if exact(2) {
			ok, err := st.SIsMember(args[1], args[2])
			if err != nil {
				sess.writeKVError(err)
			} else if ok {
				sess.writeInt(1)
			} else {
				sess.writeInt(0)
			}
		}
	case "ZADD":
		if len(args) < 4 {
			sess.wrongArity(cmd)
			return
		}
		var opts kv.ZAddOptions
		ch := false
		i := 2
		for ; i < len(args); i++ {
			switch parseUpper(args[i]) {
			case "NX":
				opts.NX = true
			case "XX":
				opts.XX = true
			case "GT":
				opts.GT = true
			case "LT":
				opts.LT = true
			case "CH":
				ch = true
			default:
				goto zaddPairs
			}
		}
	zaddPairs:
		if i >= len(args) || (len(args)-i)%2 != 0 {
			sess.writeError("ERR syntax error")
			return
		}
		var members []string
		var scores []float64
		for ; i < len(args); i += 2 {
			sc, err := strconv.ParseFloat(string(args[i]), 64)
			if err != nil || math.IsNaN(sc) {
				sess.writeError("ERR value is not a valid float")
				return
			}
			members = append(members, string(args[i+1]))
			scores = append(scores, sc)
		}
		added, changed, err := st.ZAdd(args[1], members, scores, opts)
		if err != nil {
			sess.writeKVError(err)
		} else if ch {
			sess.writeInt(changed)
		} else {
			sess.writeInt(added)
		}
	case "ZREM":
		if atLeast(2) {
			n, err := st.ZRem(args[1], args[2:])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "ZSCORE":
		if exact(2) {
			sc, ok, err := st.ZScore(args[1], args[2])
			if err != nil {
				sess.writeKVError(err)
			} else if !ok {
				sess.writeNullBulk()
			} else {
				sess.writeBulkString(strconv.FormatFloat(sc, 'g', -1, 64))
			}
		}
	case "ZCARD":
		if exact(1) {
			n, err := st.ZCard(args[1])
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "ZINCRBY":
		if exact(3) {
			delta, err := strconv.ParseFloat(string(args[2]), 64)
			if err != nil || math.IsNaN(delta) {
				sess.writeError("ERR value is not a valid float")
				return
			}
			sc, err := st.ZIncrBy(args[1], args[3], delta)
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeBulkString(strconv.FormatFloat(sc, 'g', -1, 64))
			}
		}
	case "ZRANGE", "ZREVRANGE":
		if len(args) == 4 || len(args) == 5 {
			start, ok1 := parseI64(args[2])
			stop, ok2 := parseI64(args[3])
			if !ok1 || !ok2 {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			withScores := false
			if len(args) == 5 {
				if parseUpper(args[4]) != "WITHSCORES" {
					sess.writeError("ERR syntax error")
					return
				}
				withScores = true
			}
			items, err := st.ZRange(args[1], start, stop, cmd == "ZREVRANGE")
			if err != nil {
				sess.writeKVError(err)
			} else {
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
		} else {
			sess.wrongArity(cmd)
		}
	case "ZRANK", "ZREVRANK":
		if exact(2) {
			rank, ok, err := st.ZRank(args[1], args[2], cmd == "ZREVRANK")
			if err != nil {
				sess.writeKVError(err)
			} else if !ok {
				sess.writeNullBulk()
			} else {
				sess.writeInt(rank)
			}
		}
	case "ZCOUNT":
		if exact(3) {
			parseBound := func(b []byte) (float64, bool) {
				s := strings.ToLower(string(b))
				switch s {
				case "-inf":
					return math.Inf(-1), true
				case "+inf", "inf":
					return math.Inf(1), true
				}
				f, err := strconv.ParseFloat(s, 64)
				return f, err == nil && !math.IsNaN(f)
			}
			minv, ok1 := parseBound(args[2])
			maxv, ok2 := parseBound(args[3])
			if !ok1 || !ok2 {
				sess.writeError("ERR min or max is not a float")
				return
			}
			if minv > maxv {
				sess.writeInt(0)
				return
			}
			n, err := st.ZCount(args[1], minv, maxv)
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeInt(n)
			}
		}
	case "XADD":
		sess.cmdXAdd(args)
	case "XLEN":
		sess.cmdXLen(args)
	case "XRANGE", "XREVRANGE":
		sess.cmdXRange(args, cmd == "XREVRANGE")
	case "XDEL":
		sess.cmdXDel(args)
	case "XTRIM":
		sess.cmdXTrim(args)
	case "XREAD":
		sess.cmdXRead(args)
	case "XREADGROUP":
		sess.cmdXReadGroup(args)
	case "XGROUP":
		sess.cmdXGroup(args)
	case "XACK":
		sess.cmdXAck(args)
	case "XPENDING":
		sess.cmdXPending(args)
	case "XCLAIM":
		sess.cmdXClaim(args)
	case "SETBIT":
		sess.cmdSetBit(args)
	case "GETBIT":
		sess.cmdGetBit(args)
	case "BITCOUNT":
		sess.cmdBitCount(args)
	case "BITPOS":
		sess.cmdBitPos(args)
	case "BITOP":
		sess.cmdBitOp(args)
	case "PFADD":
		sess.cmdPFAdd(args)
	case "PFCOUNT":
		sess.cmdPFCount(args)
	case "PFMERGE":
		sess.cmdPFMerge(args)
	case "GEOADD":
		sess.cmdGeoAdd(args)
	case "GEOPOS":
		sess.cmdGeoPos(args)
	case "GEODIST":
		sess.cmdGeoDist(args)
	case "GEOHASH":
		sess.cmdGeoHash(args)
	case "GEOSEARCH":
		sess.cmdGeoSearch(args)
	case "GEORADIUS":
		sess.cmdGeoRadiusFull(args, false, false)
	case "GEORADIUS_RO":
		sess.cmdGeoRadiusFull(args, true, false)
	case "SLOWLOG":
		sess.cmdSlowlog(args)
	case "MONITOR":
		sess.cmdMonitor(args)
	case "ASKING":
		sess.asking = true
		sess.writeSimple("OK")
	case "XINFO":
		sess.cmdXInfo(args)
	case "EVAL":
		sess.cmdEval(args, false)
	case "EVALSHA":
		sess.cmdEval(args, true)
	case "SCRIPT":
		sess.cmdScript(args)
	case "CLUSTER":
		sess.cmdCluster(args)
	case "READONLY", "READWRITE":
		sess.writeSimple("OK")
	case "SYNC", "PSYNC":
		sess.cmdSync(args, cmd)
	case "REPLCONF":
		sess.writeSimple("OK")
	case "REPLICAOF", "SLAVEOF":
		sess.cmdReplicaOf(args)
	case "ROLE":
		sess.cmdRole(args)
	case "WAIT":
		sess.writeInt(int64(sess.srv.replicaCount()))
	default:
		if sess.dispatchExtra(cmd, args) {
			return
		}
		sess.writeError(fmt.Sprintf("ERR unknown command '%s', with args beginning with: ", strings.ToLower(string(args[0]))))
	}
}

func (sess *session) writeBulkArray(vals [][]byte) {
	sess.writeArrayHeader(len(vals))
	for _, v := range vals {
		sess.writeBulk(v)
	}
}

func (sess *session) cmdSet(args [][]byte) {
	st := sess.srv.store
	if len(args) < 3 {
		sess.wrongArity("SET")
		return
	}
	var opts kv.SetOptions
	for i := 3; i < len(args); i++ {
		opt := parseUpper(args[i])
		switch opt {
		case "NX":
			opts.NX = true
		case "XX":
			opts.XX = true
		case "GET":
			opts.GET = true
		case "KEEPTTL":
			opts.KeepTTL = true
		case "EX", "PX", "EXAT", "PXAT":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			i++
			n, ok := parseI64(args[i])
			if !ok {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			now := nowMs()
			var at int64
			switch opt {
			case "EX":
				if n <= 0 || n > math.MaxInt64/1000 {
					sess.writeError("ERR invalid expire time in 'set' command")
					return
				}
				if n*1000 > math.MaxInt64-now {
					sess.writeError("ERR invalid expire time in 'set' command")
					return
				}
				at = now + n*1000
			case "PX":
				if n <= 0 || n > math.MaxInt64-now {
					sess.writeError("ERR invalid expire time in 'set' command")
					return
				}
				at = now + n
			case "EXAT":
				if n <= 0 || n > math.MaxInt64/1000 {
					sess.writeError("ERR invalid expire time in 'set' command")
					return
				}
				at = n * 1000
			case "PXAT":
				if n <= 0 {
					sess.writeError("ERR invalid expire time in 'set' command")
					return
				}
				at = n
			}
			opts.HasExpire = true
			opts.ExpireAtMs = at
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	old, oldOk, set, err := st.Set(args[1], args[2], opts)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if opts.GET {
		if oldOk {
			sess.writeBulk(old)
		} else {
			sess.writeNullBulk()
		}
		return
	}
	if !set {
		sess.writeNullBulk()
		return
	}
	sess.writeSimple("OK")
}

func (sess *session) cmdIncr(args [][]byte, cmd string) {
	st := sess.srv.store
	var delta int64 = 1
	switch cmd {
	case "INCR", "DECR":
		if len(args) != 2 {
			sess.wrongArity(cmd)
			return
		}
		if cmd == "DECR" {
			delta = -1
		}
	case "INCRBY", "DECRBY":
		if len(args) != 3 {
			sess.wrongArity(cmd)
			return
		}
		n, ok := parseI64(args[2])
		if !ok {
			sess.writeError("ERR value is not an integer or out of range")
			return
		}
		if cmd == "DECRBY" {
			if n == math.MinInt64 {
				sess.writeError("ERR increment or decrement would overflow")
				return
			}
			n = -n
		}
		delta = n
	}
	n, err := st.IncrBy(args[1], delta)
	if err != nil {
		sess.writeKVError(err)
	} else {
		sess.writeInt(n)
	}
}

func (sess *session) cmdExpire(args [][]byte, cmd string) {
	st := sess.srv.store
	if len(args) < 3 || len(args) > 6 {
		sess.wrongArity(cmd)
		return
	}
	n, ok := parseI64(args[2])
	if !ok {
		sess.writeError("ERR value is not an integer or out of range")
		return
	}
	now := nowMs()
	var at int64
	unitMs := int64(1000)
	if cmd == "PEXPIRE" || cmd == "PEXPIREAT" {
		unitMs = 1
	}
	absolute := cmd == "EXPIREAT" || cmd == "PEXPIREAT"
	if absolute {
		if n <= 0 {
			sess.writeError("ERR invalid expire time in '" + strings.ToLower(cmd) + "' command")
			return
		}
		if n > math.MaxInt64/unitMs {
			sess.writeError("ERR invalid expire time")
			return
		}
		at = n * unitMs
	} else {
		if n > math.MaxInt64/unitMs {
			sess.writeError("ERR invalid expire time")
			return
		}
		delta := n * unitMs
		if delta > 0 && now > math.MaxInt64-delta {
			sess.writeError("ERR invalid expire time")
			return
		}
		at = now + delta
	}
	var nx, xx, gt, lt bool
	for _, f := range args[3:] {
		switch parseUpper(f) {
		case "NX":
			nx = true
		case "XX":
			xx = true
		case "GT":
			gt = true
		case "LT":
			lt = true
		default:
			sess.writeError("ERR Unsupported option " + string(f))
			return
		}
	}
	if nx && (xx || gt || lt) || (gt && lt) {
		sess.writeError("ERR NX and XX, GT or LT options at the same time are not compatible")
		return
	}
	curMs, status, err := st.TTLms(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if status == -2 {
		sess.writeInt(0)
		return
	}
	if nx && status == 0 {
		sess.writeInt(0)
		return
	}
	if xx && status == -1 {
		sess.writeInt(0)
		return
	}
	if gt {
		if status == -1 || at <= now+curMs {
			sess.writeInt(0)
			return
		}
	}
	if lt {
		if status == 0 && at >= now+curMs {
			sess.writeInt(0)
			return
		}
	}
	okv, err := st.Expire(args[1], at)
	if err != nil {
		sess.writeKVError(err)
	} else if okv {
		sess.writeInt(1)
	} else {
		sess.writeInt(0)
	}
}

func (sess *session) cmdScan(args [][]byte) {
	st := sess.srv.store
	if len(args) < 2 {
		sess.wrongArity("SCAN")
		return
	}
	cursor, ok := parseI64(args[1])
	if !ok || cursor < 0 {
		sess.writeError("ERR invalid cursor")
		return
	}
	pattern := []byte("*")
	typeFilter := ""
	for i := 2; i < len(args); i++ {
		opt := parseUpper(args[i])
		switch opt {
		case "MATCH":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			i++
			pattern = args[i]
		case "COUNT":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			i++
			if _, ok := parseI64(args[i]); !ok {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
		case "TYPE":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			i++
			typeFilter = strings.ToLower(string(args[i]))
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	// Single-pass SCAN: cursor 0 returns all matching keys and next cursor 0.
	keys := st.Keys(pattern)
	if cursor != 0 {
		keys = nil
	}
	if typeFilter != "" {
		filtered := make([][]byte, 0, len(keys))
		for _, k := range keys {
			if t, err := st.Type(k); err == nil && t == typeFilter {
				filtered = append(filtered, k)
			}
		}
		keys = filtered
	}
	sess.writeArrayHeader(2)
	sess.writeBulkString("0")
	sess.writeBulkArray(keys)
}
