package protocol

import (
	"bufio"
	"crypto/subtle"
	"errors"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Optional Redis RESP2/RESP3 compatibility shim (task M12-15).
//
// It implements the commonly used cache/session subset over an in-process
// document/KV store: strings (GET/SET/TTL/expiry/INCR), hashes, lists and
// sorted sets, plus HELLO protocol negotiation. It is a P3 convenience shim;
// the Mongo wire protocol and REST API remain the primary interfaces.

// RedisConfig configures the RESP shim.
type RedisConfig struct {
	Password    string
	RequireAuth bool
	Now         func() time.Time
	// Engine optionally connects the shim to an Engine-backed KV store through
	// a future adapter; when nil the shim uses its built-in in-memory store.
	Engine Engine
}

// RESPServer serves RESP connections sharing one keyspace.
type RESPServer struct {
	Config RedisConfig
	mu     sync.Mutex
	dbs    map[int]*redisDB
}

// NewRESPServer creates a RESP shim server.
func NewRESPServer(cfg RedisConfig) *RESPServer {
	return &RESPServer{Config: cfg, dbs: map[int]*redisDB{0: newRedisDB()}}
}

// ServeRESPConnection serves one connection with default config.
func ServeRESPConnection(stream Stream) error {
	return NewRESPServer(RedisConfig{}).ServeRESPConnection(stream)
}

// ServeRESPConnectionWithConfig serves one connection with cfg.
func ServeRESPConnectionWithConfig(stream Stream, cfg RedisConfig) error {
	return NewRESPServer(cfg).ServeRESPConnection(stream)
}

// ServeRESPConnection handles one RESP2/RESP3 connection.
func (s *RESPServer) ServeRESPConnection(stream Stream) error {
	if stream == nil {
		return core.Newf(core.KindValidation, "nil RESP stream")
	}
	if s.dbs == nil {
		s.mu.Lock()
		if s.dbs == nil {
			s.dbs = map[int]*redisDB{0: newRedisDB()}
		}
		s.mu.Unlock()
	}
	c := &respConn{
		srv:    s,
		stream: stream,
		reader: bufio.NewReaderSize(stream, 32*1024),
		writer: bufio.NewWriterSize(stream, 32*1024),
		proto:  2,
		db:     0,
		authOK: s.Config.Password == "" && !s.Config.RequireAuth,
	}
	err := c.serve()
	if err != nil && errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func (s *RESPServer) now() time.Time {
	if s.Config.Now != nil {
		return s.Config.Now()
	}
	return time.Now()
}

func (s *RESPServer) db(index int) *redisDB {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dbs == nil {
		s.dbs = map[int]*redisDB{0: newRedisDB()}
	}
	d, ok := s.dbs[index]
	if !ok {
		d = newRedisDB()
		s.dbs[index] = d
	}
	return d
}

type redisEntry struct {
	typ       string // string, hash, list, zset
	str       string
	hash      map[string]string
	list      []string
	zset      map[string]float64
	expiresAt time.Time
}

type redisDB struct {
	mu   sync.Mutex
	data map[string]*redisEntry
}

func newRedisDB() *redisDB { return &redisDB{data: make(map[string]*redisEntry)} }

func (d *redisDB) get(key string, now time.Time) (*redisEntry, bool) {
	e, ok := d.data[key]
	if !ok {
		return nil, false
	}
	if !e.expiresAt.IsZero() && !now.Before(e.expiresAt) {
		delete(d.data, key)
		return nil, false
	}
	return e, true
}

type respReply struct {
	kind  byte // '+', '-', ':', '$', '*', '%', '_'
	str   string
	num   int64
	bulk  []byte
	null  bool
	arr   []respReply
	pairs [][2]respReply
}

func respSimple(s string) respReply          { return respReply{kind: '+', str: s} }
func respErr(s string) respReply             { return respReply{kind: '-', str: s} }
func respInt(n int64) respReply              { return respReply{kind: ':', num: n} }
func respBulk(s string) respReply            { return respReply{kind: '$', bulk: []byte(s)} }
func respNil() respReply                     { return respReply{kind: '$', null: true} }
func respNull() respReply                    { return respReply{kind: '_'} }
func respArray(items ...respReply) respReply { return respReply{kind: '*', arr: items} }
func respMap(pairs [][2]respReply) respReply { return respReply{kind: '%', pairs: pairs} }

func writeRESP(w *bufio.Writer, proto int, r respReply) error {
	if r.kind == '_' || (r.kind == '$' && r.null) {
		if proto >= 3 {
			_, err := w.WriteString("_\r\n")
			return err
		}
		_, err := w.WriteString("$-1\r\n")
		return err
	}
	if r.kind == '*' && r.null {
		if proto >= 3 {
			_, err := w.WriteString("_\r\n")
			return err
		}
		_, err := w.WriteString("*-1\r\n")
		return err
	}
	switch r.kind {
	case '+':
		_, err := w.WriteString("+" + r.str + "\r\n")
		return err
	case '-':
		_, err := w.WriteString("-" + r.str + "\r\n")
		return err
	case ':':
		_, err := w.WriteString(":" + strconv.FormatInt(r.num, 10) + "\r\n")
		return err
	case '$':
		_, err := w.WriteString("$" + strconv.Itoa(len(r.bulk)) + "\r\n")
		if err != nil {
			return err
		}
		if _, err := w.Write(r.bulk); err != nil {
			return err
		}
		_, err = w.WriteString("\r\n")
		return err
	case '*':
		if _, err := w.WriteString("*" + strconv.Itoa(len(r.arr)) + "\r\n"); err != nil {
			return err
		}
		for _, item := range r.arr {
			if err := writeRESP(w, proto, item); err != nil {
				return err
			}
		}
		return nil
	case '%':
		if proto >= 3 {
			if _, err := w.WriteString("%" + strconv.Itoa(len(r.pairs)) + "\r\n"); err != nil {
				return err
			}
			for _, kv := range r.pairs {
				if err := writeRESP(w, proto, kv[0]); err != nil {
					return err
				}
				if err := writeRESP(w, proto, kv[1]); err != nil {
					return err
				}
			}
			return nil
		}
		// RESP2 flattens maps to arrays.
		flat := respArray()
		for _, kv := range r.pairs {
			flat.arr = append(flat.arr, kv[0], kv[1])
		}
		return writeRESP(w, proto, flat)
	case '_':
		_, err := w.WriteString("_\r\n")
		return err
	default:
		return core.Newf(core.KindInternal, "unknown RESP reply kind %q", r.kind)
	}
}

type respConn struct {
	srv    *RESPServer
	stream Stream
	reader *bufio.Reader
	writer *bufio.Writer
	proto  int
	db     int
	authOK bool
}

func (c *respConn) serve() error {
	for {
		args, err := c.readCommand()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			_ = writeRESP(c.writer, c.proto, respErr("ERR Protocol error: "+err.Error()))
			_ = c.writer.Flush()
			return err
		}
		if len(args) == 0 {
			continue
		}
		reply, closeConn := c.handle(args)
		if werr := writeRESP(c.writer, c.proto, reply); werr != nil {
			return werr
		}
		if ferr := c.writer.Flush(); ferr != nil {
			return ferr
		}
		if closeConn {
			return nil
		}
	}
}

func (c *respConn) readCommand() ([]string, error) {
	first, err := c.reader.ReadByte()
	if err != nil {
		return nil, err
	}
	if first == '*' {
		line, err := c.readLine()
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(strings.TrimSpace(line))
		if err != nil || n < 0 {
			return nil, core.Newf(core.KindCorrupt, "invalid RESP array length")
		}
		if n > 1024*1024 {
			return nil, core.Newf(core.KindValidation, "RESP command too large")
		}
		args := make([]string, 0, n)
		for i := 0; i < n; i++ {
			t, err := c.reader.ReadByte()
			if err != nil {
				return nil, err
			}
			val, _, err := c.readRESPValue(t)
			if err != nil {
				return nil, err
			}
			switch val.kind {
			case '$':
				if val.null {
					args = append(args, "")
				} else {
					args = append(args, string(val.bulk))
				}
			case '+', ':':
				if val.kind == '+' {
					args = append(args, val.str)
				} else {
					args = append(args, strconv.FormatInt(val.num, 10))
				}
			default:
				return nil, core.Newf(core.KindCorrupt, "RESP command arguments must be bulk strings")
			}
		}
		return args, nil
	}
	// Inline command.
	line, err := c.readLine()
	if err != nil {
		return nil, err
	}
	parts := strings.Fields(string(first) + line)
	return parts, nil
}

func (c *respConn) readLine() (string, error) {
	line, err := c.reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSuffix(line, "\n")
	line = strings.TrimSuffix(line, "\r")
	return line, nil
}

func (c *respConn) readRESPValue(t byte) (respReply, int, error) {
	switch t {
	case '+':
		line, err := c.readLine()
		if err != nil {
			return respReply{}, 0, err
		}
		return respReply{kind: '+', str: line}, 0, nil
	case '-':
		line, err := c.readLine()
		if err != nil {
			return respReply{}, 0, err
		}
		return respReply{kind: '-', str: line}, 0, nil
	case ':':
		line, err := c.readLine()
		if err != nil {
			return respReply{}, 0, err
		}
		n, err := strconv.ParseInt(strings.TrimSpace(line), 10, 64)
		if err != nil {
			return respReply{}, 0, core.Newf(core.KindCorrupt, "invalid RESP integer")
		}
		return respReply{kind: ':', num: n}, 0, nil
	case '$':
		line, err := c.readLine()
		if err != nil {
			return respReply{}, 0, err
		}
		n, err := strconv.Atoi(strings.TrimSpace(line))
		if err != nil || n < -1 || n > core.MaxMessageSizeBytes {
			return respReply{}, 0, core.Newf(core.KindCorrupt, "invalid RESP bulk length")
		}
		if n == -1 {
			return respReply{kind: '$', null: true}, 0, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(c.reader, buf); err != nil {
			return respReply{}, 0, err
		}
		if buf[n] != '\r' || buf[n+1] != '\n' {
			return respReply{}, 0, core.Newf(core.KindCorrupt, "malformed RESP bulk terminator")
		}
		return respReply{kind: '$', bulk: buf[:n]}, 0, nil
	case '_':
		line, err := c.readLine()
		if err != nil {
			return respReply{}, 0, err
		}
		if line != "" {
			return respReply{}, 0, core.Newf(core.KindCorrupt, "malformed RESP3 null")
		}
		return respReply{kind: '_'}, 0, nil
	default:
		return respReply{}, 0, core.Newf(core.KindCorrupt, "unknown RESP type byte %q", t)
	}
}

func (c *respConn) handle(args []string) (respReply, bool) {
	cmd := strings.ToUpper(args[0])
	if cmd == "HELLO" {
		return c.cmdHello(args)
	}
	if cmd == "QUIT" {
		return respSimple("OK"), true
	}
	if !c.authOK && cmd != "AUTH" {
		return respErr("NOAUTH Authentication required."), false
	}
	switch cmd {
	case "AUTH":
		return c.cmdAuth(args), false
	case "PING":
		if len(args) == 1 {
			return respSimple("PONG"), false
		}
		if len(args) == 2 {
			return respBulk(args[1]), false
		}
		return respErr("ERR wrong number of arguments for 'ping' command"), false
	case "ECHO":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'echo' command"), false
		}
		return respBulk(args[1]), false
	case "SELECT":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'select' command"), false
		}
		n, err := strconv.Atoi(args[1])
		if err != nil || n < 0 || n > 15 {
			return respErr("ERR DB index is out of range"), false
		}
		c.db = n
		return respSimple("OK"), false
	case "SET":
		return c.cmdSet(args), false
	case "GET":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'get' command"), false
		}
		return c.cmdGet(args[1]), false
	case "MGET":
		if len(args) < 2 {
			return respErr("ERR wrong number of arguments for 'mget' command"), false
		}
		arr := make([]respReply, len(args)-1)
		for i, k := range args[1:] {
			arr[i] = c.cmdGet(k)
		}
		return respArray(arr...), false
	case "DEL", "UNLINK":
		return c.cmdDel(args[1:]), false
	case "EXISTS":
		return respInt(c.cmdExists(args[1:])), false
	case "TYPE":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'type' command"), false
		}
		return respSimple(c.cmdType(args[1])), false
	case "EXPIRE", "PEXPIRE":
		return c.cmdExpire(args, cmd == "PEXPIRE"), false
	case "PERSIST":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'persist' command"), false
		}
		return c.cmdPersist(args[1]), false
	case "TTL":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'ttl' command"), false
		}
		return c.cmdTTL(args[1], false), false
	case "PTTL":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'pttl' command"), false
		}
		return c.cmdTTL(args[1], true), false
	case "INCR", "DECR", "INCRBY", "DECRBY":
		return c.cmdIncr(args, cmd), false
	case "DBSIZE":
		db := c.srv.db(c.db)
		db.mu.Lock()
		defer db.mu.Unlock()
		now := c.srv.now()
		n := int64(0)
		for k := range db.data {
			if _, ok := db.get(k, now); ok {
				n++
			}
		}
		return respInt(n), false
	case "FLUSHDB":
		db := c.srv.db(c.db)
		db.mu.Lock()
		db.data = make(map[string]*redisEntry)
		db.mu.Unlock()
		return respSimple("OK"), false
	case "HSET", "HSETNX", "HGET", "HMGET", "HGETALL", "HDEL", "HEXISTS", "HLEN", "HKEYS", "HVALS", "HINCRBY":
		return c.cmdHash(cmd, args), false
	case "LPUSH", "RPUSH", "LPOP", "RPOP", "LLEN", "LRANGE", "LINDEX", "LSET", "LREM":
		return c.cmdList(cmd, args), false
	case "ZADD", "ZREM", "ZCARD", "ZSCORE", "ZRANGE", "ZRANK", "ZREVRANK", "ZINCRBY", "ZCOUNT":
		return c.cmdZSet(cmd, args), false
	default:
		return respErr("ERR unknown command '" + strings.ToLower(args[0]) + "'"), false
	}
}

func (c *respConn) cmdHello(args []string) (respReply, bool) {
	proto := c.proto
	i := 1
	if i < len(args) {
		if v, err := strconv.Atoi(args[i]); err == nil {
			if v != 2 && v != 3 {
				return respErr("NOPROTO unsupported protocol version"), false
			}
			proto = v
			i++
		}
	}
	for i < len(args) {
		opt := strings.ToUpper(args[i])
		switch opt {
		case "AUTH":
			if i+2 >= len(args) {
				return respErr("ERR Syntax error in HELLO option 'AUTH'"), false
			}
			user, pass := args[i+1], args[i+2]
			reply := c.authWith(user, pass)
			if reply.kind == '-' {
				return reply, false
			}
			i += 3
		case "SETNAME":
			if i+1 >= len(args) {
				return respErr("ERR Syntax error in HELLO option 'SETNAME'"), false
			}
			i += 2
		default:
			return respErr("ERR Syntax error in HELLO option '" + opt + "'"), false
		}
	}
	c.proto = proto
	pairs := [][2]respReply{
		{respBulk("server"), respBulk("mkdocument")},
		{respBulk("version"), respBulk("0.1.0")},
		{respBulk("proto"), respInt(int64(proto))},
		{respBulk("id"), respInt(1)},
		{respBulk("mode"), respBulk("standalone")},
		{respBulk("role"), respBulk("master")},
		{respBulk("modules"), respArray()},
	}
	if proto >= 3 {
		return respMap(pairs), false
	}
	flat := respArray()
	for _, kv := range pairs {
		flat.arr = append(flat.arr, kv[0], kv[1])
	}
	return flat, false
}

func (c *respConn) cmdAuth(args []string) respReply {
	var user, pass string
	switch len(args) {
	case 2:
		user, pass = "default", args[1]
	case 3:
		user, pass = args[1], args[2]
	default:
		return respErr("ERR wrong number of arguments for 'auth' command")
	}
	return c.authWith(user, pass)
}

func (c *respConn) authWith(user, pass string) respReply {
	if c.srv.Config.Password == "" {
		if c.srv.Config.RequireAuth {
			return respErr("ERR AUTH is not configured")
		}
		return respErr("ERR Client sent AUTH, but no password is set. Did you mean AUTH <username> <password>?")
	}
	if user != "default" || subtle.ConstantTimeCompare([]byte(pass), []byte(c.srv.Config.Password)) != 1 {
		return respErr("WRONGPASS invalid username-password pair or user is disabled.")
	}
	c.authOK = true
	return respSimple("OK")
}

func (c *respConn) cmdSet(args []string) respReply {
	if len(args) < 3 {
		return respErr("ERR wrong number of arguments for 'set' command")
	}
	key, val := args[1], args[2]
	var nx, xx, get, keepTTL bool
	var expiry time.Duration
	var hasExpiry bool
	for i := 3; i < len(args); i++ {
		opt := strings.ToUpper(args[i])
		switch opt {
		case "NX":
			nx = true
		case "XX":
			xx = true
		case "GET":
			get = true
		case "KEEPTTL":
			keepTTL = true
		case "EX", "PX", "EXAT", "PXAT":
			if i+1 >= len(args) {
				return respErr("ERR syntax error")
			}
			raw := args[i+1]
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n <= 0 {
				return respErr("ERR invalid expire time in 'set' command")
			}
			switch opt {
			case "EX":
				expiry = time.Duration(n) * time.Second
				hasExpiry = true
			case "PX":
				expiry = time.Duration(n) * time.Millisecond
				hasExpiry = true
			case "EXAT":
				expiry = time.Until(time.Unix(n, 0))
				hasExpiry = true
			case "PXAT":
				expiry = time.Until(time.UnixMilli(n))
				hasExpiry = true
			}
			i++
		default:
			return respErr("ERR syntax error")
		}
	}
	if nx && xx {
		return respErr("ERR syntax error")
	}
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	now := c.srv.now()
	old, existed := db.get(key, now)
	var oldReply respReply = respNil()
	if existed {
		if old.typ != "string" {
			return respErr("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		oldReply = respBulk(old.str)
	}
	if (nx && existed) || (xx && !existed) {
		return respNil()
	}
	e := &redisEntry{typ: "string", str: val}
	if keepTTL && existed && old.typ == "string" {
		e.expiresAt = old.expiresAt
	} else if hasExpiry {
		e.expiresAt = now.Add(expiry)
	}
	db.data[key] = e
	if get {
		return oldReply
	}
	return respSimple("OK")
}

func (c *respConn) cmdGet(key string) respReply {
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	e, ok := db.get(key, c.srv.now())
	if !ok {
		return respNil()
	}
	if e.typ != "string" {
		return respErr("WRONGTYPE Operation against a key holding the wrong kind of value")
	}
	return respBulk(e.str)
}

func (c *respConn) cmdDel(keys []string) respReply {
	if len(keys) == 0 {
		return respErr("ERR wrong number of arguments for 'del' command")
	}
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	now := c.srv.now()
	n := int64(0)
	for _, k := range keys {
		if _, ok := db.get(k, now); ok {
			delete(db.data, k)
			n++
		}
	}
	return respInt(n)
}

func (c *respConn) cmdExists(keys []string) int64 {
	if len(keys) == 0 {
		return 0
	}
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	now := c.srv.now()
	var n int64
	for _, k := range keys {
		if _, ok := db.get(k, now); ok {
			n++
		}
	}
	return n
}

func (c *respConn) cmdType(key string) string {
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	e, ok := db.get(key, c.srv.now())
	if !ok {
		return "none"
	}
	return e.typ
}

func (c *respConn) cmdExpire(args []string, millis bool) respReply {
	if len(args) < 3 || len(args) > 4 {
		return respErr("ERR wrong number of arguments for 'expire' command")
	}
	n, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return respErr("ERR value is not an integer or out of range")
	}
	var cond string
	if len(args) == 4 {
		cond = strings.ToUpper(args[3])
		if cond != "NX" && cond != "XX" && cond != "GT" && cond != "LT" {
			return respErr("ERR Unsupported option " + args[3])
		}
	}
	ttl := time.Duration(n) * time.Second
	if millis {
		ttl = time.Duration(n) * time.Millisecond
	}
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	now := c.srv.now()
	e, ok := db.get(args[1], now)
	if !ok {
		return respInt(0)
	}
	newAt := now.Add(ttl)
	switch cond {
	case "NX":
		if !e.expiresAt.IsZero() {
			return respInt(0)
		}
	case "XX":
		if e.expiresAt.IsZero() {
			return respInt(0)
		}
	case "GT":
		if e.expiresAt.IsZero() || !newAt.After(e.expiresAt) {
			return respInt(0)
		}
	case "LT":
		if !e.expiresAt.IsZero() && !newAt.Before(e.expiresAt) {
			return respInt(0)
		}
	}
	if n <= 0 {
		delete(db.data, args[1])
	} else {
		e.expiresAt = newAt
	}
	return respInt(1)
}

func (c *respConn) cmdPersist(key string) respReply {
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	e, ok := db.get(key, c.srv.now())
	if !ok || e.expiresAt.IsZero() {
		return respInt(0)
	}
	e.expiresAt = time.Time{}
	return respInt(1)
}

func (c *respConn) cmdTTL(key string, millis bool) respReply {
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	now := c.srv.now()
	e, ok := db.get(key, now)
	if !ok {
		return respInt(-2)
	}
	if e.expiresAt.IsZero() {
		return respInt(-1)
	}
	rem := e.expiresAt.Sub(now)
	if millis {
		return respInt(int64(rem / time.Millisecond))
	}
	return respInt(int64(math.Ceil(rem.Seconds())))
}

func (c *respConn) cmdIncr(args []string, cmd string) respReply {
	if len(args) < 2 {
		return respErr("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
	}
	var by int64 = 1
	if cmd == "INCRBY" || cmd == "DECRBY" {
		if len(args) != 3 {
			return respErr("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
		}
		n, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return respErr("ERR value is not an integer or out of range")
		}
		by = n
	} else if len(args) != 2 {
		return respErr("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
	}
	if cmd == "DECR" || cmd == "DECRBY" {
		by = -by
	}
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	now := c.srv.now()
	e, ok := db.get(args[1], now)
	var cur int64
	if ok {
		if e.typ != "string" {
			return respErr("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		n, err := strconv.ParseInt(e.str, 10, 64)
		if err != nil {
			return respErr("ERR value is not an integer or out of range")
		}
		cur = n
	}
	if (by > 0 && cur > math.MaxInt64-by) || (by < 0 && cur < math.MinInt64-by) {
		return respErr("ERR increment or decrement would overflow")
	}
	cur += by
	if ok {
		e.str = strconv.FormatInt(cur, 10)
	} else {
		db.data[args[1]] = &redisEntry{typ: "string", str: strconv.FormatInt(cur, 10)}
	}
	return respInt(cur)
}

func (c *respConn) cmdHash(cmd string, args []string) respReply {
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	now := c.srv.now()
	key := ""
	if len(args) >= 2 {
		key = args[1]
	}
	getOrCreate := func() (*redisEntry, respReply, bool) {
		if e, ok := db.get(key, now); ok {
			if e.typ != "hash" {
				return nil, respErr("WRONGTYPE Operation against a key holding the wrong kind of value"), false
			}
			return e, respReply{}, true
		}
		e := &redisEntry{typ: "hash", hash: map[string]string{}}
		db.data[key] = e
		return e, respReply{}, true
	}
	getExisting := func() (*redisEntry, respReply, bool) {
		e, ok := db.get(key, now)
		if !ok {
			return nil, respReply{}, false
		}
		if e.typ != "hash" {
			return nil, respErr("WRONGTYPE Operation against a key holding the wrong kind of value"), false
		}
		return e, respReply{}, true
	}
	switch cmd {
	case "HSET", "HSETNX":
		if (cmd == "HSET" && (len(args) < 4 || len(args)%2 != 0)) || (cmd == "HSETNX" && len(args) != 4) {
			return respErr("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
		}
		if cmd == "HSETNX" {
			e, errR, ok := getExisting()
			if !ok {
				e, errR, _ = getOrCreate()
				if errR.kind == '-' {
					return errR
				}
			}
			if _, exists := e.hash[args[2]]; exists {
				return respInt(0)
			}
			e.hash[args[2]] = args[3]
			return respInt(1)
		}
		e, errR, _ := getOrCreate()
		if errR.kind == '-' {
			return errR
		}
		added := int64(0)
		for i := 2; i+1 < len(args); i += 2 {
			if _, ok := e.hash[args[i]]; !ok {
				added++
			}
			e.hash[args[i]] = args[i+1]
		}
		return respInt(added)
	case "HGET":
		if len(args) != 3 {
			return respErr("ERR wrong number of arguments for 'hget' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respNil()
		}
		v, ok := e.hash[args[2]]
		if !ok {
			return respNil()
		}
		return respBulk(v)
	case "HMGET":
		if len(args) < 3 {
			return respErr("ERR wrong number of arguments for 'hmget' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		out := make([]respReply, len(args)-2)
		for i, f := range args[2:] {
			if ok {
				if v, exists := e.hash[f]; exists {
					out[i] = respBulk(v)
					continue
				}
			}
			out[i] = respNil()
		}
		return respArray(out...)
	case "HGETALL":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'hgetall' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respArray()
		}
		keys := make([]string, 0, len(e.hash))
		for k := range e.hash {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if c.proto >= 3 {
			pairs := make([][2]respReply, 0, len(keys))
			for _, k := range keys {
				pairs = append(pairs, [2]respReply{respBulk(k), respBulk(e.hash[k])})
			}
			return respMap(pairs)
		}
		out := make([]respReply, 0, len(keys)*2)
		for _, k := range keys {
			out = append(out, respBulk(k), respBulk(e.hash[k]))
		}
		return respArray(out...)
	case "HDEL":
		if len(args) < 3 {
			return respErr("ERR wrong number of arguments for 'hdel' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respInt(0)
		}
		var n int64
		for _, f := range args[2:] {
			if _, exists := e.hash[f]; exists {
				delete(e.hash, f)
				n++
			}
		}
		return respInt(n)
	case "HEXISTS":
		if len(args) != 3 {
			return respErr("ERR wrong number of arguments for 'hexists' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if ok {
			if _, exists := e.hash[args[2]]; exists {
				return respInt(1)
			}
		}
		return respInt(0)
	case "HLEN":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'hlen' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respInt(0)
		}
		return respInt(int64(len(e.hash)))
	case "HKEYS", "HVALS":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respArray()
		}
		keys := make([]string, 0, len(e.hash))
		for k := range e.hash {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([]respReply, len(keys))
		for i, k := range keys {
			if cmd == "HKEYS" {
				out[i] = respBulk(k)
			} else {
				out[i] = respBulk(e.hash[k])
			}
		}
		return respArray(out...)
	case "HINCRBY":
		if len(args) != 4 {
			return respErr("ERR wrong number of arguments for 'hincrby' command")
		}
		by, err := strconv.ParseInt(args[3], 10, 64)
		if err != nil {
			return respErr("ERR value is not an integer or out of range")
		}
		e, errR, _ := getOrCreate()
		if errR.kind == '-' {
			return errR
		}
		var cur int64
		if v, ok := e.hash[args[2]]; ok {
			cur, err = strconv.ParseInt(v, 10, 64)
			if err != nil {
				return respErr("ERR hash value is not an integer")
			}
		}
		if (by > 0 && cur > math.MaxInt64-by) || (by < 0 && cur < math.MinInt64-by) {
			return respErr("ERR increment or decrement would overflow")
		}
		cur += by
		e.hash[args[2]] = strconv.FormatInt(cur, 10)
		return respInt(cur)
	}
	return respErr("ERR unknown hash command")
}

func (c *respConn) cmdList(cmd string, args []string) respReply {
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	now := c.srv.now()
	if len(args) < 2 {
		return respErr("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
	}
	key := args[1]
	getOrCreate := func() (*redisEntry, respReply, bool) {
		if e, ok := db.get(key, now); ok {
			if e.typ != "list" {
				return nil, respErr("WRONGTYPE Operation against a key holding the wrong kind of value"), false
			}
			return e, respReply{}, true
		}
		e := &redisEntry{typ: "list", list: []string{}}
		db.data[key] = e
		return e, respReply{}, true
	}
	getExisting := func() (*redisEntry, respReply, bool) {
		e, ok := db.get(key, now)
		if !ok {
			return nil, respReply{}, false
		}
		if e.typ != "list" {
			return nil, respErr("WRONGTYPE Operation against a key holding the wrong kind of value"), false
		}
		return e, respReply{}, true
	}
	switch cmd {
	case "LPUSH", "RPUSH":
		if len(args) < 3 {
			return respErr("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
		}
		e, errR, _ := getOrCreate()
		if errR.kind == '-' {
			return errR
		}
		if cmd == "LPUSH" {
			for _, v := range args[2:] {
				e.list = append([]string{v}, e.list...)
			}
		} else {
			e.list = append(e.list, args[2:]...)
		}
		return respInt(int64(len(e.list)))
	case "LPOP", "RPOP":
		if len(args) < 2 || len(args) > 3 {
			return respErr("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok || len(e.list) == 0 {
			return respNil()
		}
		count := 1
		if len(args) == 3 {
			n, err := strconv.Atoi(args[2])
			if err != nil || n < 0 {
				return respErr("ERR value is not an integer or out of range")
			}
			count = n
		}
		if count == 0 {
			return respArray()
		}
		if count > len(e.list) {
			count = len(e.list)
		}
		popped := make([]string, 0, count)
		for i := 0; i < count; i++ {
			if cmd == "LPOP" {
				popped = append(popped, e.list[0])
				e.list = e.list[1:]
			} else {
				popped = append(popped, e.list[len(e.list)-1])
				e.list = e.list[:len(e.list)-1]
			}
		}
		if len(args) == 2 {
			return respBulk(popped[0])
		}
		out := make([]respReply, len(popped))
		for i, v := range popped {
			out[i] = respBulk(v)
		}
		return respArray(out...)
	case "LLEN":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'llen' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respInt(0)
		}
		return respInt(int64(len(e.list)))
	case "LRANGE":
		if len(args) != 4 {
			return respErr("ERR wrong number of arguments for 'lrange' command")
		}
		start, err1 := strconv.Atoi(args[2])
		stop, err2 := strconv.Atoi(args[3])
		if err1 != nil || err2 != nil {
			return respErr("ERR value is not an integer or out of range")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respArray()
		}
		n := len(e.list)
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
		if start > stop || start >= n {
			return respArray()
		}
		out := make([]respReply, 0, stop-start+1)
		for _, v := range e.list[start : stop+1] {
			out = append(out, respBulk(v))
		}
		return respArray(out...)
	case "LINDEX":
		if len(args) != 3 {
			return respErr("ERR wrong number of arguments for 'lindex' command")
		}
		idx, err := strconv.Atoi(args[2])
		if err != nil {
			return respErr("ERR value is not an integer or out of range")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respNil()
		}
		if idx < 0 {
			idx += len(e.list)
		}
		if idx < 0 || idx >= len(e.list) {
			return respNil()
		}
		return respBulk(e.list[idx])
	case "LSET":
		if len(args) != 4 {
			return respErr("ERR wrong number of arguments for 'lset' command")
		}
		idx, err := strconv.Atoi(args[2])
		if err != nil {
			return respErr("ERR value is not an integer or out of range")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respErr("ERR no such key")
		}
		if idx < 0 {
			idx += len(e.list)
		}
		if idx < 0 || idx >= len(e.list) {
			return respErr("ERR index out of range")
		}
		e.list[idx] = args[3]
		return respSimple("OK")
	case "LREM":
		if len(args) != 4 {
			return respErr("ERR wrong number of arguments for 'lrem' command")
		}
		count, err := strconv.Atoi(args[2])
		if err != nil {
			return respErr("ERR value is not an integer or out of range")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respInt(0)
		}
		removed := int64(0)
		if count >= 0 {
			out := e.list[:0]
			for _, v := range e.list {
				if v == args[3] && (count == 0 || removed < int64(count)) {
					removed++
					continue
				}
				out = append(out, v)
			}
			e.list = out
		} else {
			limit := -count
			out := make([]string, 0, len(e.list))
			for i := len(e.list) - 1; i >= 0; i-- {
				if e.list[i] == args[3] && removed < int64(limit) {
					removed++
					continue
				}
				out = append(out, e.list[i])
			}
			for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
				out[i], out[j] = out[j], out[i]
			}
			e.list = out
		}
		return respInt(removed)
	}
	return respErr("ERR unknown list command")
}

func (c *respConn) cmdZSet(cmd string, args []string) respReply {
	db := c.srv.db(c.db)
	db.mu.Lock()
	defer db.mu.Unlock()
	now := c.srv.now()
	if len(args) < 2 {
		return respErr("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
	}
	key := args[1]
	getOrCreate := func() (*redisEntry, respReply, bool) {
		if e, ok := db.get(key, now); ok {
			if e.typ != "zset" {
				return nil, respErr("WRONGTYPE Operation against a key holding the wrong kind of value"), false
			}
			return e, respReply{}, true
		}
		e := &redisEntry{typ: "zset", zset: map[string]float64{}}
		db.data[key] = e
		return e, respReply{}, true
	}
	getExisting := func() (*redisEntry, respReply, bool) {
		e, ok := db.get(key, now)
		if !ok {
			return nil, respReply{}, false
		}
		if e.typ != "zset" {
			return nil, respErr("WRONGTYPE Operation against a key holding the wrong kind of value"), false
		}
		return e, respReply{}, true
	}
	orderedMembers := func(e *redisEntry) []string {
		members := make([]string, 0, len(e.zset))
		for m := range e.zset {
			members = append(members, m)
		}
		sort.Slice(members, func(i, j int) bool {
			si, sj := e.zset[members[i]], e.zset[members[j]]
			if si != sj {
				return si < sj
			}
			return members[i] < members[j]
		})
		return members
	}
	switch cmd {
	case "ZADD":
		if len(args) < 4 {
			return respErr("ERR wrong number of arguments for 'zadd' command")
		}
		var nx, xx, gt, lt, ch, incr bool
		i := 2
		for ; i < len(args); i++ {
			switch strings.ToUpper(args[i]) {
			case "NX":
				nx = true
			case "XX":
				xx = true
			case "GT":
				gt = true
			case "LT":
				lt = true
			case "CH":
				ch = true
			case "INCR":
				incr = true
			default:
				goto parsedFlags
			}
		}
	parsedFlags:
		if nx && (xx || gt || lt) || gt && lt {
			return respErr("ERR XX, NX, GT and LT options at the same time are not compatible")
		}
		rest := args[i:]
		if len(rest) < 2 || len(rest)%2 != 0 {
			return respErr("ERR syntax error")
		}
		e, errR, _ := getOrCreate()
		if errR.kind == '-' {
			return errR
		}
		if incr && len(rest) != 2 {
			return respErr("ERR INCR option supports a single increment-element pair")
		}
		added, changed := int64(0), int64(0)
		var incrResult *float64
		for j := 0; j+1 < len(rest); j += 2 {
			score, err := strconv.ParseFloat(rest[j], 64)
			if err != nil || math.IsNaN(score) {
				return respErr("ERR value is not a valid float")
			}
			member := rest[j+1]
			old, exists := e.zset[member]
			if nx && exists {
				continue
			}
			if xx && !exists {
				continue
			}
			newScore := score
			if incr {
				if exists {
					newScore = old + score
				}
				if math.IsNaN(newScore) {
					return respErr("ERR resulting score is not a number (NaN)")
				}
			}
			if exists && ((gt && !(newScore > old)) || (lt && !(newScore < old))) {
				continue
			}
			if !exists {
				added++
				changed++
			} else if old != newScore {
				changed++
			}
			e.zset[member] = newScore
			if incr {
				v := newScore
				incrResult = &v
			}
		}
		if incr {
			if incrResult == nil {
				return respNil()
			}
			return respBulk(strconv.FormatFloat(*incrResult, 'g', -1, 64))
		}
		if ch {
			return respInt(changed)
		}
		return respInt(added)
	case "ZREM":
		if len(args) < 3 {
			return respErr("ERR wrong number of arguments for 'zrem' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respInt(0)
		}
		var n int64
		for _, m := range args[2:] {
			if _, exists := e.zset[m]; exists {
				delete(e.zset, m)
				n++
			}
		}
		return respInt(n)
	case "ZCARD":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'zcard' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respInt(0)
		}
		return respInt(int64(len(e.zset)))
	case "ZSCORE":
		if len(args) != 3 {
			return respErr("ERR wrong number of arguments for 'zscore' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respNil()
		}
		score, ok := e.zset[args[2]]
		if !ok {
			return respNil()
		}
		return respBulk(strconv.FormatFloat(score, 'g', -1, 64))
	case "ZINCRBY":
		if len(args) != 4 {
			return respErr("ERR wrong number of arguments for 'zincrby' command")
		}
		by, err := strconv.ParseFloat(args[2], 64)
		if err != nil || math.IsNaN(by) {
			return respErr("ERR value is not a valid float")
		}
		e, errR, _ := getOrCreate()
		if errR.kind == '-' {
			return errR
		}
		newScore := e.zset[args[3]] + by
		if math.IsNaN(newScore) {
			return respErr("ERR resulting score is not a number (NaN)")
		}
		e.zset[args[3]] = newScore
		return respBulk(strconv.FormatFloat(newScore, 'g', -1, 64))
	case "ZRANK", "ZREVRANK":
		if len(args) != 3 {
			return respErr("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respNil()
		}
		members := orderedMembers(e)
		for i, m := range members {
			if m == args[2] {
				if cmd == "ZREVRANK" {
					i = len(members) - 1 - i
				}
				return respInt(int64(i))
			}
		}
		return respNil()
	case "ZRANGE":
		if len(args) < 4 {
			return respErr("ERR wrong number of arguments for 'zrange' command")
		}
		byScore := false
		rev := false
		withScores := false
		limitOffset, limitCount := -1, -1
		i := 4
		for i < len(args) {
			switch strings.ToUpper(args[i]) {
			case "BYSCORE":
				byScore = true
				i++
			case "BYLEX":
				byScore = false
				i++
			case "REV":
				rev = true
				i++
			case "WITHSCORES":
				withScores = true
				i++
			case "LIMIT":
				if i+2 >= len(args) {
					return respErr("ERR syntax error")
				}
				var e1, e2 error
				limitOffset, e1 = strconv.Atoi(args[i+1])
				limitCount, e2 = strconv.Atoi(args[i+2])
				if e1 != nil || e2 != nil {
					return respErr("ERR value is not an integer or out of range")
				}
				i += 3
			default:
				return respErr("ERR syntax error")
			}
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respArray()
		}
		members := orderedMembers(e)
		if rev {
			for l, r := 0, len(members)-1; l < r; l, r = l+1, r-1 {
				members[l], members[r] = members[r], members[l]
			}
		}
		var selected []string
		if byScore {
			b1, err := parseZBound(args[2])
			if err != nil {
				return respErr("ERR min or max is not a float")
			}
			b2, err := parseZBound(args[3])
			if err != nil {
				return respErr("ERR min or max is not a float")
			}
			lo, hi := b1, b2
			if rev {
				// Redis REV BYSCORE order is max then min.
				lo, hi = b2, b1
			}
			for _, m := range members {
				sc := e.zset[m]
				if zMatchMin(sc, lo) && zMatchMax(sc, hi) {
					selected = append(selected, m)
				}
			}
		} else {
			start, err1 := strconv.Atoi(args[2])
			stop, err2 := strconv.Atoi(args[3])
			if err1 != nil || err2 != nil {
				return respErr("ERR value is not an integer or out of range")
			}
			n := len(members)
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
			if start <= stop && start < n {
				selected = append(selected, members[start:stop+1]...)
			}
		}
		if limitOffset >= 0 {
			if limitOffset >= len(selected) {
				selected = nil
			} else {
				selected = selected[limitOffset:]
			}
			if limitCount >= 0 && limitCount < len(selected) {
				selected = selected[:limitCount]
			}
		}
		out := make([]respReply, 0, len(selected)*2)
		for _, m := range selected {
			out = append(out, respBulk(m))
			if withScores {
				out = append(out, respBulk(strconv.FormatFloat(e.zset[m], 'g', -1, 64)))
			}
		}
		return respArray(out...)
	case "ZCOUNT":
		if len(args) != 4 {
			return respErr("ERR wrong number of arguments for 'zcount' command")
		}
		minB, err1 := parseZBound(args[2])
		maxB, err2 := parseZBound(args[3])
		if err1 != nil || err2 != nil {
			return respErr("ERR min or max is not a float")
		}
		e, errR, ok := getExisting()
		if errR.kind == '-' {
			return errR
		}
		if !ok {
			return respInt(0)
		}
		var n int64
		for _, s := range e.zset {
			if zMatchMin(s, minB) && zMatchMax(s, maxB) {
				n++
			}
		}
		return respInt(n)
	}
	return respErr("ERR unknown sorted set command")
}

type zBound struct {
	val       float64
	exclusive bool
	inf       int // -1, 0, +1
}

func parseZBound(s string) (zBound, error) {
	b := zBound{}
	if strings.HasPrefix(s, "(") {
		b.exclusive = true
		s = s[1:]
	}
	switch strings.ToLower(s) {
	case "-inf":
		b.inf = -1
		return b, nil
	case "+inf", "inf":
		b.inf = 1
		return b, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return b, err
	}
	b.val = f
	return b, nil
}

func zMatchMin(score float64, b zBound) bool {
	if b.inf < 0 {
		return false
	}
	if b.inf > 0 {
		return true
	}
	if b.exclusive {
		return score > b.val
	}
	return score >= b.val
}

func zMatchMax(score float64, b zBound) bool {
	if b.inf > 0 {
		return true
	}
	if b.inf < 0 {
		return false
	}
	if b.exclusive {
		return score < b.val
	}
	return score <= b.val
}
