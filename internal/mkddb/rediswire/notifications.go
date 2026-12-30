package rediswire

import (
	"fmt"
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/kv"
)

// ConfigureClusterRedirect configures a slot redirect address (used to surface
// MOVED/ASK responses in cluster mode).
func (s *Server) ConfigureClusterRedirect(slot int, addr string) {
	if slot < 0 || slot >= 16384 {
		return
	}
	s.clusterMu.Lock()
	if s.clusterRedirect == nil {
		s.clusterRedirect = map[int]string{}
	}
	if addr == "" {
		delete(s.clusterRedirect, slot)
	} else {
		s.clusterRedirect[slot] = addr
	}
	s.clusterMu.Unlock()
}

func (s *Server) clusterRedirectFor(slot int) (string, bool) {
	s.clusterMu.Lock()
	addr, ok := s.clusterRedirect[slot]
	s.clusterMu.Unlock()
	return addr, ok
}

func controlClusterCommand(cmd string) bool {
	switch cmd {
	case "CLUSTER", "ASKING", "CONFIG", "INFO", "PING", "PONG", "AUTH", "HELLO", "SELECT",
		"COMMAND", "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH", "QUIT", "SUBSCRIBE",
		"UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PUBLISH", "SYNC", "PSYNC", "REPLCONF",
		"REPLICAOF", "SLAVEOF", "ROLE", "READONLY", "READWRITE", "WAIT", "SHUTDOWN", "SAVE",
		"BGSAVE", "BGREWRITEAOF", "LASTSAVE", "DBSIZE", "FLUSHDB", "FLUSHALL", "KEYS", "SCAN",
		"RANDOMKEY", "CLIENT", "ACL", "SCRIPT", "EVAL", "EVALSHA", "TIME":
		return true
	}
	return false
}

func redisCommandKeyArgs(cmd string, args [][]byte) [][]byte {
	if len(args) < 2 {
		return nil
	}
	switch cmd {
	case "DEL", "UNLINK", "EXISTS", "TOUCH", "MGET":
		return args[1:]
	case "MSET", "MSETNX":
		var keys [][]byte
		for i := 1; i+1 < len(args); i += 2 {
			keys = append(keys, args[i])
		}
		return keys
	case "RENAME", "RENAMENX", "COPY", "SMOVE", "RPOPLPUSH", "BRPOPLPUSH", "BLMOVE",
		"ZRANGESTORE", "GEOSEARCHSTORE", "LMOVE":
		if len(args) >= 3 {
			return args[1:3]
		}
		return args[1:2]
	case "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX":
		if len(args) >= 3 {
			return args[1 : len(args)-1]
		}
		return nil
	case "BLMPOP", "BZMPOP":
		if len(args) >= 4 {
			n, ok := parseI64(args[2])
			if ok && n > 0 && int(n)+3 <= len(args) {
				return args[3 : 3+int(n)]
			}
		}
		return nil
	case "LMPOP", "ZMPOP":
		if len(args) >= 3 {
			n, ok := parseI64(args[1])
			if ok && n > 0 && int(n)+2 <= len(args) {
				return args[2 : 2+int(n)]
			}
		}
		return nil
	case "ZDIFF", "ZINTER", "ZUNION", "ZINTERCARD":
		if len(args) >= 3 {
			n, ok := parseI64(args[1])
			if ok && n > 0 && int(n)+2 <= len(args) {
				return args[2 : 2+int(n)]
			}
		}
		return nil
	case "SORT", "SORT_RO":
		keys := [][]byte{args[1]}
		for i := 2; i+1 < len(args); i++ {
			if parseUpper(args[i]) == "STORE" {
				keys = append(keys, args[i+1])
			}
		}
		return keys
	case "BITFIELD", "BITFIELD_RO":
		return args[1:2]
	case "XREAD", "XREADGROUP":
		for i := 1; i < len(args); i++ {
			if parseUpper(args[i]) == "STREAMS" {
				rest := args[i+1:]
				if len(rest) >= 2 && len(rest)%2 == 0 {
					return rest[:len(rest)/2]
				}
				return nil
			}
		}
		return nil
	case "EVAL", "EVALSHA":
		if len(args) < 3 {
			return nil
		}
		n, ok := parseI64(args[2])
		if !ok || n < 0 || int(n) > len(args)-3 {
			return nil
		}
		return args[3 : 3+int(n)]
	case "SUNION", "SINTER", "SDIFF", "SUNIONSTORE", "SINTERSTORE", "SDIFFSTORE":
		if len(args) >= 3 && strings.HasSuffix(cmd, "STORE") {
			return args[1:]
		}
		return args[1:]
	case "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE":
		if len(args) >= 4 {
			n, ok := parseI64(args[2])
			if ok && n > 0 && int(n)+3 <= len(args) {
				keys := [][]byte{args[1]}
				keys = append(keys, args[3:3+int(n)]...)
				return keys
			}
		}
		return args[1:2]
	case "BITOP":
		if len(args) >= 4 {
			return args[2:]
		}
		return nil
	default:
		return args[1:2]
	}
}

func (sess *session) checkClusterRedirect(cmd string, args [][]byte) bool {
	if controlClusterCommand(cmd) {
		return false
	}
	keys := redisCommandKeyArgs(cmd, args)
	if len(keys) == 0 {
		return false
	}
	srv := sess.srv
	srv.clusterMu.Lock()
	enabled := srv.clusterEnabled
	srv.clusterMu.Unlock()
	if enabled && len(keys) > 1 {
		firstSlot := clusterKeySlot(keys[0])
		for _, k := range keys[1:] {
			if clusterKeySlot(k) != firstSlot {
				sess.asking = false
				sess.writeError("CROSSSLOT Keys in request don't hash to the same slot")
				return true
			}
		}
	}
	for _, k := range keys {
		slot := clusterKeySlot(k)
		if addr, ok := srv.clusterRedirectFor(slot); ok {
			if sess.asking {
				continue
			}
			sess.asking = false
			sess.writeError(fmt.Sprintf("MOVED %d %s", slot, addr))
			return true
		}
		if !enabled {
			continue
		}
		verdict, target := srv.clusterRedirectDecision(slot, k, sess.asking)
		if verdict == "down" {
			srv.refreshClusterPeers(true)
			verdict, target = srv.clusterRedirectDecision(slot, k, sess.asking)
		}
		switch verdict {
		case "moved":
			sess.asking = false
			sess.writeError(fmt.Sprintf("MOVED %d %s", slot, target))
			return true
		case "ask":
			sess.asking = false
			sess.writeError(fmt.Sprintf("ASK %d %s", slot, target))
			return true
		case "down":
			sess.asking = false
			sess.writeError("CLUSTERDOWN Hash slot not served")
			return true
		}
	}
	sess.asking = false
	return false
}

func (sess *session) cmdConfig(args [][]byte) {
	if len(args) < 2 {
		sess.wrongArity("CONFIG")
		return
	}
	srv := sess.srv
	switch parseUpper(args[1]) {
	case "GET":
		if len(args) != 3 {
			sess.wrongArity("CONFIG")
			return
		}
		pat := string(args[2])
		srv.configMu.Lock()
		keys := make([]string, 0, len(srv.config))
		vals := map[string]string{}
		for k, v := range srv.config {
			if kv.MatchPattern([]byte(pat), []byte(k)) {
				keys = append(keys, k)
				vals[k] = v
			}
		}
		srv.configMu.Unlock()
		sort.Strings(keys)
		sess.writeArrayHeader(len(keys) * 2)
		for _, k := range keys {
			sess.writeBulkString(k)
			sess.writeBulkString(vals[k])
		}
	case "SET":
		if len(args) != 4 {
			sess.wrongArity("CONFIG")
			return
		}
		name := strings.ToLower(string(args[2]))
		value := string(args[3])
		if name == "notify-keyspace-events" {
			for _, ch := range value {
				if !strings.ContainsRune("KEg$lshztxedmnA", ch) {
					sess.writeError("ERR Invalid argument '" + value + "' for CONFIG SET 'notify-keyspace-events'")
					return
				}
			}
		}
		srv.configMu.Lock()
		srv.config[name] = value
		srv.configMu.Unlock()
		sess.writeSimple("OK")
	case "RESETSTAT", "REWRITE":
		sess.writeSimple("OK")
	case "HELP":
		sess.writeArrayHeader(1)
		sess.writeBulkString("CONFIG GET|SET|RESETSTAT|REWRITE")
	default:
		sess.writeError("ERR Unknown CONFIG subcommand or wrong number of arguments")
	}
}

func (srv *Server) deliverMessage(channel, payload []byte) int {
	type delivery struct {
		sub *session
		pat string
	}
	var deliveries []delivery
	srv.subMu.Lock()
	for _, sub := range srv.subs[string(channel)] {
		deliveries = append(deliveries, delivery{sub: sub})
	}
	for pat, subs := range srv.psubs {
		if !kv.MatchPattern([]byte(pat), channel) {
			continue
		}
		for _, sub := range subs {
			deliveries = append(deliveries, delivery{sub: sub, pat: pat})
		}
	}
	srv.subMu.Unlock()
	for _, d := range deliveries {
		if d.pat == "" {
			d.sub.pushPubSub("message", channel, payload)
		} else {
			d.sub.pushPubSub("pmessage", []byte(d.pat), channel, payload)
		}
	}
	return len(deliveries)
}

func keyspaceNotifySpec(cmd string, args [][]byte) (event string, class byte, keys [][]byte) {
	keys = redisCommandKeyArgs(cmd, args)
	switch cmd {
	case "SET", "SETEX", "PSETEX", "SETNX", "GETSET":
		return "set", '$', keys
	case "APPEND":
		return "append", '$', keys
	case "SETRANGE", "SETBIT":
		return "setrange", '$', keys
	case "BITOP":
		if len(args) >= 3 {
			return "setrange", '$', args[2:3]
		}
		return "", 0, nil
	case "INCRBY":
		return "incrby", '$', keys
	case "DECRBY":
		return "decrby", '$', keys
	case "INCRBYFLOAT":
		return "incrbyfloat", '$', keys
	case "GETDEL", "DEL", "UNLINK":
		return "del", 'g', keys
	case "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT":
		return "expire", 'g', keys
	case "PERSIST":
		return "persist", 'g', keys
	case "RENAME":
		return "rename_from", 'g', keys
	case "MOVE":
		return "move_from", 'g', keys
	case "HSET", "HMSET", "HSETNX":
		return "hset", 'h', keys
	case "HDEL":
		return "hdel", 'h', keys
	case "HINCRBY":
		return "hincrby", 'h', keys
	case "HINCRBYFLOAT":
		return "hincrbyfloat", 'h', keys
	case "LPUSH", "LPUSHX":
		return "lpush", 'l', keys
	case "RPUSH", "RPUSHX":
		return "rpush", 'l', keys
	case "LPOP":
		return "lpop", 'l', keys
	case "RPOP":
		return "rpop", 'l', keys
	case "LSET":
		return "lset", 'l', keys
	case "LREM":
		return "lrem", 'l', keys
	case "LTRIM":
		return "ltrim", 'l', keys
	case "LINSERT":
		return "linsert", 'l', keys
	case "SADD":
		return "sadd", 's', keys
	case "SREM":
		return "srem", 's', keys
	case "SPOP":
		return "spop", 's', keys
	case "ZADD", "GEOADD":
		return "zadd", 'z', keys
	case "ZREM":
		return "zrem", 'z', keys
	case "ZINCRBY":
		return "zincrby", 'z', keys
	case "ZPOPMIN":
		return "zpopmin", 'z', keys
	case "ZPOPMAX":
		return "zpopmax", 'z', keys
	case "XADD":
		return "xadd", 't', keys
	case "XDEL":
		return "xdel", 't', keys
	case "XTRIM":
		return "xtrim", 't', keys
	case "XGROUP":
		if len(args) >= 2 {
			ev := "xgroup-" + strings.ToLower(string(args[1]))
			return ev, 't', args[2:3]
		}
		return "", 0, nil
	}
	return "", 0, nil
}

func (srv *Server) notifyKeyspaceEvent(cmd string, args [][]byte) {
	srv.configMu.Lock()
	cfg := srv.config["notify-keyspace-events"]
	srv.configMu.Unlock()
	if cfg == "" {
		return
	}
	allowK := strings.Contains(cfg, "K")
	allowE := strings.Contains(cfg, "E")
	if !allowK && !allowE {
		return
	}
	allowAll := strings.Contains(cfg, "A")
	event, class, keys := keyspaceNotifySpec(cmd, args)
	if event == "" || len(keys) == 0 || class == 0 {
		return
	}
	if !allowAll && !strings.ContainsRune(cfg, rune(class)) {
		return
	}
	publishOne := func(k []byte, ev string) {
		if allowK {
			ch := append([]byte("__keyspace@0__:"), k...)
			srv.deliverMessage(ch, []byte(ev))
		}
		if allowE {
			ch := append([]byte("__keyevent@0__:"), ev...)
			srv.deliverMessage(ch, k)
		}
	}
	for _, k := range keys {
		publishOne(k, event)
	}
	if cmd == "RENAME" && len(keys) == 2 && (allowAll || strings.ContainsRune(cfg, 'g')) {
		publishOne(keys[1], "rename_to")
	}
}
