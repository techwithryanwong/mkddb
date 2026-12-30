package rediswire

import (
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/kv"
)

type cmdStat struct {
	calls int64
	usec  int64
}

type slowEntry struct {
	id     int64
	ts     int64
	durUs  int64
	args   []string
	client string
	name   string
}

func (s *Server) recordCommand(args [][]byte, dur time.Duration, sess *session) {
	cmd := parseUpper(args[0])
	var stat cmdStat
	s.statsMu.Lock()
	st := s.cmdStats[cmd]
	if st == nil {
		st = &cmdStat{}
		s.cmdStats[cmd] = st
	}
	us := dur.Microseconds()
	if us < 1 {
		us = 1
	}
	st.calls++
	st.usec += us
	stat = *st
	s.statsMu.Unlock()
	_ = stat

	s.configMu.Lock()
	thrStr := s.config["slowlog-log-slower-than"]
	maxStr := s.config["slowlog-max-len"]
	s.configMu.Unlock()
	thr, err1 := strconv.ParseInt(thrStr, 10, 64)
	maxLen, err2 := strconv.ParseInt(maxStr, 10, 64)
	if err1 != nil {
		thr = 10000
	}
	if err2 != nil || maxLen < 0 {
		maxLen = 128
	}
	if thr < 0 || us < thr || cmd == "SLOWLOG" || cmd == "MONITOR" {
		return
	}
	entry := slowEntry{
		ts:     time.Now().Unix(),
		durUs:  us,
		client: sess.conn.RemoteAddr().String(),
		name:   string(sess.clientName),
	}
	for _, a := range args {
		if len(a) > 128 {
			entry.args = append(entry.args, string(a[:128])+"...")
		} else {
			entry.args = append(entry.args, string(a))
		}
	}
	if cmd == "AUTH" && len(entry.args) > 1 {
		entry.args[1] = "(redacted)"
	}
	s.statsMu.Lock()
	s.nextSlowID++
	entry.id = s.nextSlowID
	s.slowlog = append(s.slowlog, entry)
	if int64(len(s.slowlog)) > maxLen {
		s.slowlog = s.slowlog[int64(len(s.slowlog))-maxLen:]
	}
	s.statsMu.Unlock()
}

func (sess *session) cmdSlowlog(args [][]byte) {
	if len(args) < 2 {
		sess.wrongArity("SLOWLOG")
		return
	}
	srv := sess.srv
	switch parseUpper(args[1]) {
	case "GET":
		n := int64(10)
		if len(args) == 3 {
			v, ok := parseI64(args[2])
			if !ok || v < -1 {
				sess.writeError("ERR count should be greater than or equal to -1")
				return
			}
			if v == -1 {
				n = int64(1 << 30)
			} else {
				n = v
			}
		} else if len(args) > 3 {
			sess.wrongArity("SLOWLOG")
			return
		}
		srv.statsMu.Lock()
		total := len(srv.slowlog)
		if int64(total) > n {
			total = int(n)
		}
		entries := make([]slowEntry, total)
		for i := 0; i < total; i++ {
			entries[i] = srv.slowlog[len(srv.slowlog)-1-i]
		}
		srv.statsMu.Unlock()
		sess.writeArrayHeader(len(entries))
		for _, e := range entries {
			sess.writeArrayHeader(6)
			sess.writeInt(e.id)
			sess.writeInt(e.ts)
			sess.writeInt(e.durUs)
			sess.writeArrayHeader(len(e.args))
			for _, a := range e.args {
				sess.writeBulkString(a)
			}
			sess.writeBulkString(e.client)
			sess.writeBulkString(e.name)
		}
	case "LEN":
		if len(args) != 2 {
			sess.wrongArity("SLOWLOG")
			return
		}
		srv.statsMu.Lock()
		n := len(srv.slowlog)
		srv.statsMu.Unlock()
		sess.writeInt(int64(n))
	case "RESET":
		if len(args) != 2 {
			sess.wrongArity("SLOWLOG")
			return
		}
		srv.statsMu.Lock()
		srv.slowlog = nil
		srv.statsMu.Unlock()
		sess.writeSimple("OK")
	case "HELP":
		sess.writeArrayHeader(1)
		sess.writeBulkString("SLOWLOG GET|LEN|RESET")
	default:
		sess.writeError("ERR unknown subcommand '" + strings.ToLower(string(args[1])) + "'. Try SLOWLOG HELP.")
	}
}

func quoteMonitorArg(a []byte) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, c := range a {
		switch c {
		case '\\', '"':
			b.WriteByte('\\')
			b.WriteByte(c)
		case '\n':
			b.WriteString("\\n")
		case '\r':
			b.WriteString("\\r")
		case '\t':
			b.WriteString("\\t")
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func (s *Server) notifyMonitors(src *session, args [][]byte) {
	cmd := parseUpper(args[0])
	if cmd == "MONITOR" || cmd == "AUTH" {
		return
	}
	s.monitorMu.Lock()
	monitors := make([]*session, 0, len(s.monitors))
	for id, m := range s.monitors {
		if m == src {
			continue
		}
		if src != nil && id == src.connID {
			continue
		}
		monitors = append(monitors, m)
	}
	s.monitorMu.Unlock()
	if len(monitors) == 0 {
		return
	}
	line := fmt.Sprintf("%d [0 %s]", time.Now().Unix(), src.conn.RemoteAddr().String())
	for _, a := range args {
		line += " " + quoteMonitorArg(a)
	}
	for _, m := range monitors {
		m.writeMu.Lock()
		m.bw.WriteByte('+')
		m.bw.WriteString(line)
		m.bw.WriteString("\r\n")
		_ = m.bw.Flush()
		m.writeMu.Unlock()
	}
}

func (sess *session) cmdMonitor(args [][]byte) {
	if len(args) != 1 {
		sess.wrongArity("MONITOR")
		return
	}
	sess.monitor = true
	sess.writeMu.Lock()
	sess.bw.WriteString("+OK\r\n")
	_ = sess.bw.Flush()
	sess.writeMu.Unlock()
	sess.srv.monitorMu.Lock()
	if sess.srv.monitors == nil {
		sess.srv.monitors = map[uint64]*session{}
	}
	sess.srv.monitors[sess.connID] = sess
	sess.srv.monitorMu.Unlock()
}

func (s *Server) clientLine(sess *session) string {
	addr := ""
	if sess.conn != nil {
		addr = sess.conn.RemoteAddr().String()
	}
	cmd := sess.lastCmd
	if cmd == "" {
		cmd = "NULL"
	}
	return fmt.Sprintf("id=%d addr=%s name=%s age=0 idle=0 flags=N db=0 sub=%d psub=%d multi=%d cmd=%s",
		sess.connID, addr, string(sess.clientName), len(sess.subs), len(sess.psubs), boolInt(sess.multi), cmd)
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (s *Server) cmdClient(args [][]byte, sess *session) {
	if len(args) < 2 {
		sess.wrongArity("CLIENT")
		return
	}
	switch parseUpper(args[1]) {
	case "LIST":
		s.mu.Lock()
		sessions := make([]*session, 0, len(s.sessions))
		for _, cl := range s.sessions {
			sessions = append(sessions, cl)
		}
		s.mu.Unlock()
		sort.Slice(sessions, func(i, j int) bool { return sessions[i].connID < sessions[j].connID })
		var b strings.Builder
		for _, cl := range sessions {
			b.WriteString(s.clientLine(cl))
			b.WriteByte('\n')
		}
		sess.writeBulkString(b.String())
	case "INFO":
		sess.writeBulkString(s.clientLine(sess))
	case "ID":
		sess.writeInt(int64(sess.connID))
	case "GETNAME":
		sess.writeBulk(sess.clientName)
	case "SETNAME":
		if len(args) >= 3 {
			sess.clientName = append(sess.clientName[:0], args[2]...)
		}
		sess.writeSimple("OK")
	case "SETINFO", "PAUSE", "UNPAUSE", "REPLY", "NO-EVICT", "NO-TOUCH":
		sess.writeSimple("OK")
	case "KILL":
		if len(args) >= 4 {
			switch parseUpper(args[2]) {
			case "ID":
				id, ok := parseI64(args[3])
				if !ok {
					sess.writeError("ERR value is not an integer or out of range")
					return
				}
				s.mu.Lock()
				target := s.sessions[uint64(id)]
				s.mu.Unlock()
				if target == nil {
					sess.writeInt(0)
					return
				}
				_ = target.conn.Close()
				sess.writeInt(1)
				return
			case "ADDR":
				s.mu.Lock()
				var target *session
				for _, cl := range s.sessions {
					if cl.conn.RemoteAddr().String() == string(args[3]) {
						target = cl
						break
					}
				}
				s.mu.Unlock()
				if target == nil {
					sess.writeInt(0)
					return
				}
				_ = target.conn.Close()
				sess.writeInt(1)
				return
			}
		}
		sess.writeError("ERR syntax error")
	default:
		sess.writeSimple("OK")
	}
}

func (s *Server) infoString(st *kv.Store, section string) string {
	section = strings.ToLower(strings.TrimSpace(section))
	include := func(name string) bool {
		if section == "" || section == "all" || section == "default" {
			return true
		}
		return section == strings.ToLower(name)
	}
	var b strings.Builder
	if include("server") {
		b.WriteString("# Server\r\nredis_version:7.0.0\r\nredis_mode:standalone\r\n")
	}
	if include("clients") {
		s.mu.Lock()
		n := len(s.sessions)
		s.mu.Unlock()
		fmt.Fprintf(&b, "# Clients\r\nconnected_clients:%d\r\n", n)
	}
	if include("memory") {
		fmt.Fprintf(&b, "# Memory\r\nused_memory:%d\r\nmaxmemory:%d\r\n", st.MemoryUsedBytes(), st.MaxMemoryBytes())
	}
	if include("stats") {
		s.statsMu.Lock()
		var total int64
		for _, cs := range s.cmdStats {
			total += cs.calls
		}
		s.statsMu.Unlock()
		fmt.Fprintf(&b, "# Stats\r\ntotal_commands_processed:%d\r\ntotal_connections_received:%d\r\n", total, s.lastConnID())
	}
	if include("replication") {
		role := "master"
		if s.isReplicaMode() {
			role = "slave"
		}
		fmt.Fprintf(&b, "# Replication\r\nrole:%s\r\nconnected_slaves:%d\r\n", role, s.replicaCount())
	}
	if include("commandstats") {
		b.WriteString("# Commandstats\r\n")
		s.statsMu.Lock()
		names := make([]string, 0, len(s.cmdStats))
		for k := range s.cmdStats {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			cs := s.cmdStats[k]
			per := float64(0)
			if cs.calls > 0 {
				per = float64(cs.usec) / float64(cs.calls)
			}
			fmt.Fprintf(&b, "cmdstat_%s:calls=%d,usec=%d,usec_per_call=%.2f\r\n", strings.ToLower(k), cs.calls, cs.usec, per)
		}
		s.statsMu.Unlock()
	}
	if include("keyspace") {
		fmt.Fprintf(&b, "# Keyspace\r\ndb0:keys=%d,expires=0,avg_ttl=0\r\n", st.DbSize())
	}
	return b.String()
}

func (s *Server) MetricsText() string {
	var b strings.Builder
	st := s.store
	s.statsMu.Lock()
	var total int64
	for _, cs := range s.cmdStats {
		total += cs.calls
	}
	names := make([]string, 0, len(s.cmdStats))
	for k := range s.cmdStats {
		names = append(names, k)
	}
	sort.Strings(names)
	b.WriteString(fmt.Sprintf("mkddb_redis_commands_total %d\n", total))
	for _, k := range names {
		cs := s.cmdStats[k]
		b.WriteString(fmt.Sprintf("mkddb_redis_command_calls{command=\"%s\"} %d\n", strings.ToLower(k), cs.calls))
	}
	slowLen := len(s.slowlog)
	s.statsMu.Unlock()
	s.mu.Lock()
	conns := len(s.sessions)
	s.mu.Unlock()
	b.WriteString(fmt.Sprintf("mkddb_redis_connections %d\n", conns))
	b.WriteString(fmt.Sprintf("mkddb_redis_keys %d\n", st.DbSize()))
	b.WriteString(fmt.Sprintf("mkddb_redis_memory_used_bytes %d\n", st.MemoryUsedBytes()))
	b.WriteString(fmt.Sprintf("mkddb_redis_slowlog_entries %d\n", slowLen))
	return b.String()
}

func (s *Server) isReplicaMode() bool {
	s.replicaMu.Lock()
	defer s.replicaMu.Unlock()
	return s.replicaTarget != ""
}

func (s *Server) lastConnID() uint64 {
	return s.nextConnID.Load()
}

var _ = net.IPv4len
