package rediswire

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"world.local/playground/internal/mkddb/kv"
)

func startRedisTestServer(t *testing.T, kw, vw int) (*Server, *kv.Store, string) {
	t.Helper()
	dir := t.TempDir()
	st, err := kv.Open(kv.Options{Dir: dir, KeyWidth: kw, ValueWidth: vw})
	if err != nil {
		t.Fatalf("kv open: %v", err)
	}
	srv := NewServer(st, "127.0.0.1:0")
	if err := srv.Listen(); err != nil {
		_ = st.Close()
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		cancel()
		<-done
		_ = st.Close()
	})
	return srv, st, dir
}

type respErr string

type respClient struct {
	conn net.Conn
	br   *bufio.Reader
}

func dialRESP(t *testing.T, addr string) *respClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	c := &respClient{conn: conn, br: bufio.NewReaderSize(conn, 64*1024)}
	t.Cleanup(func() { _ = conn.Close() })
	return c
}

func encodeRESPCommand(args ...string) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.Bytes()
}

func (c *respClient) send(args ...string) error {
	_, err := c.conn.Write(encodeRESPCommand(args...))
	return err
}

func (c *respClient) readVal() (any, error) {
	line, err := c.br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if !strings.HasSuffix(line, "\r\n") {
		return nil, fmt.Errorf("bad line ending %q", line)
	}
	line = strings.TrimSuffix(line, "\r\n")
	switch line[0] {
	case '%':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, err
		}
		out := map[string]any{}
		for i := 0; i < n; i++ {
			k, err := c.readVal()
			if err != nil {
				return nil, err
			}
			v, err := c.readVal()
			if err != nil {
				return nil, err
			}
			out[fmt.Sprint(k)] = v
		}
		return out, nil
	case '_':
		return nil, nil
	case '+':
		return line[1:], nil
	case '-':
		return respErr(line[1:]), nil
	case ':':
		n, err := strconv.ParseInt(line[1:], 10, 64)
		return n, err
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, err
		}
		if n == -1 {
			return nil, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(c.br, buf); err != nil {
			return nil, err
		}
		if string(buf[n:]) != "\r\n" {
			return nil, errors.New("bulk not CRLF terminated")
		}
		return string(buf[:n]), nil
	case '*':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, err
		}
		if n == -1 {
			return nil, nil
		}
		out := make([]any, n)
		for i := 0; i < n; i++ {
			out[i], err = c.readVal()
			if err != nil {
				return nil, err
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unknown RESP prefix %q", line)
	}
}

func (c *respClient) do(t *testing.T, args ...string) any {
	t.Helper()
	if err := c.send(args...); err != nil {
		t.Fatalf("send %v: %v", args, err)
	}
	v, err := c.readVal()
	if err != nil {
		t.Fatalf("read %v: %v", args, err)
	}
	return v
}

func expectSimple(t *testing.T, got any, want string) {
	t.Helper()
	if got != want {
		t.Fatalf("got %#v, want %q", got, want)
	}
}

func expectInt(t *testing.T, got any, want int64) {
	t.Helper()
	if got != want {
		t.Fatalf("got %#v, want int %d", got, want)
	}
}

func expectBulk(t *testing.T, got any, want string) {
	t.Helper()
	if got != want {
		t.Fatalf("got %#v, want bulk %q", got, want)
	}
}

func TestRESPStringsTTLAndErrors(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 16, 32)
	c := dialRESP(t, srv.Addr())

	expectSimple(t, c.do(t, "PING"), "PONG")
	expectBulk(t, c.do(t, "PING", "hi"), "hi")
	expectBulk(t, c.do(t, "ECHO", "abc"), "abc")
	expectSimple(t, c.do(t, "SET", "k", "v1"), "OK")
	expectBulk(t, c.do(t, "GET", "k"), "v1")
	expectInt(t, c.do(t, "EXISTS", "k", "missing"), 1)
	expectSimple(t, c.do(t, "TYPE", "k"), "string")
	if _, ok := c.do(t, "SET", "k", "v2", "NX").(string); ok {
		t.Fatalf("SET NX should return nil when key exists")
	}
	expectSimple(t, c.do(t, "SET", "k", "v2", "XX"), "OK")
	expectBulk(t, c.do(t, "SET", "k", "v3", "GET"), "v2")
	expectBulk(t, c.do(t, "GET", "k"), "v3")
	expectInt(t, c.do(t, "INCR", "counter"), 1)
	expectInt(t, c.do(t, "INCRBY", "counter", "10"), 11)
	expectInt(t, c.do(t, "DECRBY", "counter", "4"), 7)
	if _, ok := c.do(t, "SET", "counter", "nan").(string); !ok {
		t.Fatal("set counter nan failed")
	}
	if e, ok := c.do(t, "INCR", "counter").(respErr); !ok || !strings.HasPrefix(string(e), "ERR ") {
		t.Fatalf("expected integer error, got %#v", e)
	}
	expectInt(t, c.do(t, "DEL", "k", "counter"), 2)
	if got := c.do(t, "GET", "k"); got != nil {
		t.Fatalf("GET deleted = %#v", got)
	}
	expectInt(t, c.do(t, "APPEND", "buf", "ab"), 2)
	expectInt(t, c.do(t, "APPEND", "buf", "cd"), 4)
	expectBulk(t, c.do(t, "GET", "buf"), "abcd")
	expectInt(t, c.do(t, "STRLEN", "buf"), 4)
	expectInt(t, c.do(t, "SETNX", "buf", "x"), 0)
	expectSimple(t, c.do(t, "SETEX", "tmp", "10", "v"), "OK")
	expectBulk(t, c.do(t, "GET", "tmp"), "v")
	if ttl, ok := c.do(t, "TTL", "tmp").(int64); !ok || ttl <= 0 || ttl > 10 {
		t.Fatalf("ttl = %#v", ttl)
	}
	expectInt(t, c.do(t, "PERSIST", "tmp"), 1)
	expectInt(t, c.do(t, "TTL", "tmp"), -1)
	expectInt(t, c.do(t, "EXPIRE", "tmp", "100"), 1)
	expectInt(t, c.do(t, "EXPIRE", "tmp", "100", "NX"), 0)
	expectInt(t, c.do(t, "PEXPIRE", "tmp", "1"), 1)
	time.Sleep(5 * time.Millisecond)
	if got := c.do(t, "GET", "tmp"); got != nil {
		t.Fatalf("expired tmp = %#v", got)
	}
	expectInt(t, c.do(t, "TTL", "tmp"), -2)

	// Binary-safe values including CRLF and NUL.
	bin := "a\x00b\r\nc"
	expectSimple(t, c.do(t, "SET", "bin", bin), "OK")
	expectBulk(t, c.do(t, "GET", "bin"), bin)

	// Fixed-width limits are enforced.
	if e, ok := c.do(t, "SET", "k", strings.Repeat("x", 33)).(respErr); !ok || !strings.Contains(string(e), "fixed-width") {
		t.Fatalf("expected value width error, got %#v", e)
	}
	if e, ok := c.do(t, "SET", strings.Repeat("k", 17), "v").(respErr); !ok || !strings.Contains(string(e), "fixed-width") {
		t.Fatalf("expected key width error, got %#v", e)
	}

	expectSimple(t, c.do(t, "MSET", "a", "1", "b", "2"), "OK")
	got := c.do(t, "MGET", "a", "missing", "b")
	arr, ok := got.([]any)
	if !ok || len(arr) != 3 || arr[0] != "1" || arr[1] != nil || arr[2] != "2" {
		t.Fatalf("MGET = %#v", got)
	}
	if keys, ok := c.do(t, "KEYS", "*").([]any); !ok || len(keys) < 2 {
		t.Fatalf("KEYS = %#v", keys)
	}
	scan := c.do(t, "SCAN", "0", "MATCH", "a*")
	arr, ok = scan.([]any)
	if !ok || len(arr) != 2 || arr[0] != "0" {
		t.Fatalf("SCAN = %#v", scan)
	}
	expectInt(t, c.do(t, "DBSIZE"), 4)
	expectSimple(t, c.do(t, "FLUSHDB"), "OK")
	expectInt(t, c.do(t, "DBSIZE"), 0)

	// Unknown command and wrong arity.
	if e, ok := c.do(t, "NOPE", "x").(respErr); !ok || !strings.Contains(string(e), "unknown command") {
		t.Fatalf("unknown command = %#v", e)
	}
	if e, ok := c.do(t, "GET").(respErr); !ok || !strings.Contains(string(e), "wrong number") {
		t.Fatalf("wrong arity = %#v", e)
	}
}

func TestRESPCollectionsAndWrongType(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 32, 96)
	c := dialRESP(t, srv.Addr())

	expectInt(t, c.do(t, "HSET", "h", "name", "alice", "age", "30"), 2)
	expectBulk(t, c.do(t, "HGET", "h", "name"), "alice")
	expectInt(t, c.do(t, "HLEN", "h"), 2)
	expectInt(t, c.do(t, "HEXISTS", "h", "age"), 1)
	expectInt(t, c.do(t, "HINCRBY", "h", "age", "5"), 35)
	all := c.do(t, "HGETALL", "h").([]any)
	if len(all) != 4 || all[0] != "age" || all[1] != "35" {
		t.Fatalf("HGETALL = %#v", all)
	}
	hm := c.do(t, "HMGET", "h", "name", "missing").([]any)
	if len(hm) != 2 || hm[0] != "alice" || hm[1] != nil {
		t.Fatalf("HMGET = %#v", hm)
	}
	expectInt(t, c.do(t, "HDEL", "h", "age"), 1)
	if got := c.do(t, "HVALS", "h").([]any); len(got) != 1 || got[0] != "alice" {
		t.Fatalf("HVALS = %#v", got)
	}

	expectInt(t, c.do(t, "LPUSH", "l", "a", "b"), 2)
	expectInt(t, c.do(t, "RPUSH", "l", "c"), 3)
	lr := c.do(t, "LRANGE", "l", "0", "-1").([]any)
	if len(lr) != 3 || lr[0] != "b" || lr[1] != "a" || lr[2] != "c" {
		t.Fatalf("LRANGE = %#v", lr)
	}
	expectBulk(t, c.do(t, "RPOP", "l"), "c")
	expectBulk(t, c.do(t, "LPOP", "l"), "b")
	expectInt(t, c.do(t, "LLEN", "l"), 1)

	expectInt(t, c.do(t, "SADD", "s", "x", "y", "x"), 2)
	expectInt(t, c.do(t, "SCARD", "s"), 2)
	expectInt(t, c.do(t, "SISMEMBER", "s", "y"), 1)
	members := c.do(t, "SMEMBERS", "s").([]any)
	if len(members) != 2 || members[0] != "x" || members[1] != "y" {
		t.Fatalf("SMEMBERS = %#v", members)
	}
	expectInt(t, c.do(t, "SREM", "s", "x", "zzz"), 1)
	expectBulk(t, c.do(t, "SPOP", "s"), "y")
	if got := c.do(t, "SPOP", "s"); got != nil {
		t.Fatalf("SPOP missing = %#v", got)
	}

	// Wrong-type operations.
	if e, ok := c.do(t, "GET", "h").(respErr); !ok || !strings.HasPrefix(string(e), "WRONGTYPE") {
		t.Fatalf("expected WRONGTYPE, got %#v", e)
	}
	if e, ok := c.do(t, "HGET", "l", "f").(respErr); !ok || !strings.HasPrefix(string(e), "WRONGTYPE") {
		t.Fatalf("expected WRONGTYPE, got %#v", e)
	}
	// SET overwrites a collection with a string.
	expectSimple(t, c.do(t, "SET", "s", "now-string"), "OK")
	expectBulk(t, c.do(t, "GET", "s"), "now-string")
}

func TestRESPHelloClientAdminAndPipelining(t *testing.T) {
	srv, st, _ := startRedisTestServer(t, 32, 64)
	c := dialRESP(t, srv.Addr())

	hello := c.do(t, "HELLO", "2")
	arr, ok := hello.([]any)
	if !ok || len(arr) != 14 {
		t.Fatalf("HELLO 2 = %#v", hello)
	}
	if m3, ok := c.do(t, "HELLO", "3").(map[string]any); !ok || m3["proto"] != int64(3) {
		t.Fatalf("HELLO 3 = %#v", m3)
	}
	expectSimple(t, c.do(t, "CLIENT", "SETINFO", "LIB-NAME", "test"), "OK")
	expectInt(t, c.do(t, "CLIENT", "ID"), 1)
	if info, ok := c.do(t, "INFO").(string); !ok || !strings.Contains(info, "redis_version") {
		t.Fatalf("INFO = %#v", info)
	}
	expectSimple(t, c.do(t, "SET", "p", "1"), "OK")
	expectSimple(t, c.do(t, "SAVE"), "OK")
	if _, _, err := st.Get([]byte("p")); err != nil {
		t.Fatalf("store after save: %v", err)
	}

	// Pipelined commands return responses in order.
	payload := append(encodeRESPCommand("SET", "p1", "a"), encodeRESPCommand("SET", "p2", "b")...)
	payload = append(payload, encodeRESPCommand("MGET", "p1", "p2")...)
	if _, err := c.conn.Write(payload); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		v, err := c.readVal()
		if err != nil || v != "OK" {
			t.Fatalf("pipeline response %d = %#v err=%v", i, v, err)
		}
	}
	v, err := c.readVal()
	if err != nil {
		t.Fatal(err)
	}
	got := v.([]any)
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("pipeline MGET = %#v", got)
	}

	// Inline command form.
	if _, err := c.conn.Write([]byte("SET inline hello\r\n")); err != nil {
		t.Fatal(err)
	}
	v, err = c.readVal()
	if err != nil || v != "OK" {
		t.Fatalf("inline SET = %#v err=%v", v, err)
	}
	expectBulk(t, c.do(t, "GET", "inline"), "hello")
	expectSimple(t, c.do(t, "QUIT"), "OK")
}

func TestRESP3HelloNullAndMap(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 32, 64)
	c := dialRESP(t, srv.Addr())
	hello := c.do(t, "HELLO", "3")
	m, ok := hello.(map[string]any)
	if !ok || m["proto"] != int64(3) || m["server"] != "redis" {
		t.Fatalf("HELLO 3 = %#v", hello)
	}
	if got := c.do(t, "GET", "missing"); got != nil {
		t.Fatalf("RESP3 missing GET = %#v, want nil", got)
	}
	expectInt(t, c.do(t, "HSET", "h3", "a", "1", "b", "2"), 2)
	hm := c.do(t, "HGETALL", "h3")
	mp, ok := hm.(map[string]any)
	if !ok || len(mp) != 2 || mp["a"] != "1" || mp["b"] != "2" {
		t.Fatalf("RESP3 HGETALL = %#v", hm)
	}
}

func TestRESPZSetCommands(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 32, 128)
	c := dialRESP(t, srv.Addr())
	expectInt(t, c.do(t, "ZADD", "board", "1", "a", "2", "b", "2", "c"), 3)
	expectInt(t, c.do(t, "ZADD", "board", "CH", "5", "a"), 1)
	expectInt(t, c.do(t, "ZADD", "board", "GT", "4", "a"), 0)
	expectInt(t, c.do(t, "ZADD", "board", "NX", "9", "a"), 0)
	expectInt(t, c.do(t, "ZCARD", "board"), 3)
	expectBulk(t, c.do(t, "ZSCORE", "board", "b"), "2")
	if got := c.do(t, "ZSCORE", "board", "missing"); got != nil {
		t.Fatalf("ZSCORE missing = %#v", got)
	}
	expectBulk(t, c.do(t, "ZINCRBY", "board", "0.5", "b"), "2.5")
	expectInt(t, c.do(t, "ZRANK", "board", "a"), 2)
	expectInt(t, c.do(t, "ZREVRANK", "board", "a"), 0)
	if got := c.do(t, "ZRANK", "board", "missing"); got != nil {
		t.Fatalf("ZRANK missing = %#v", got)
	}
	expectInt(t, c.do(t, "ZCOUNT", "board", "2", "3"), 2)
	r := c.do(t, "ZRANGE", "board", "0", "-1", "WITHSCORES").([]any)
	if len(r) != 6 || r[0] != "c" || r[1] != "2" || r[2] != "b" || r[3] != "2.5" || r[4] != "a" || r[5] != "5" {
		t.Fatalf("ZRANGE WITHSCORES = %#v", r)
	}
	rev := c.do(t, "ZREVRANGE", "board", "0", "1").([]any)
	if len(rev) != 2 || rev[0] != "a" || rev[1] != "b" {
		t.Fatalf("ZREVRANGE = %#v", rev)
	}
	expectInt(t, c.do(t, "ZREM", "board", "a", "none"), 1)
	if got := c.do(t, "ZRANGE", "board", "0", "-1").([]any); len(got) != 2 {
		t.Fatalf("ZRANGE after rem = %#v", got)
	}
	if e, ok := c.do(t, "ZADD", "x", "nan", "m").(respErr); !ok {
		t.Fatalf("expected NaN error, got %#v", e)
	}
}

func TestRESPMultiExecDiscard(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 128, 1024)
	c := dialRESP(t, srv.Addr())
	read := func() any {
		t.Helper()
		v, err := c.readVal()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		return v
	}
	_ = c.send("EXEC")
	if _, ok := read().(respErr); !ok {
		t.Fatalf("EXEC without MULTI should error")
	}
	_ = c.send("SET", "txk", "1")
	if v := read(); v != "OK" {
		t.Fatalf("initial SET reply=%v", v)
	}
	_ = c.send("MULTI")
	if v := read(); v != "OK" {
		t.Fatalf("MULTI reply=%v", v)
	}
	_ = c.send("SET", "txk", "2")
	_ = c.send("INCRBY", "txn", "7")
	_ = c.send("GET", "txk")
	for i := 0; i < 3; i++ {
		if v := read(); v != "QUEUED" {
			t.Fatalf("queue reply %d=%v", i, v)
		}
	}
	_ = c.send("EXEC")
	vals, ok := read().([]any)
	if !ok || len(vals) != 3 {
		t.Fatalf("EXEC reply=%#v", vals)
	}
	if vals[0] != "OK" || vals[1] != int64(7) || vals[2] != "2" {
		t.Fatalf("EXEC values=%#v", vals)
	}
	_ = c.send("MULTI")
	_ = read()
	_ = c.send("SET", "txk", "3")
	if read() != "QUEUED" {
		t.Fatalf("expected QUEUED")
	}
	_ = c.send("DISCARD")
	if read() != "OK" {
		t.Fatalf("DISCARD failed")
	}
	_ = c.send("GET", "txk")
	if v := read(); v != "2" {
		t.Fatalf("discarded write applied: %v", v)
	}
	_ = c.send("GET", "txn")
	if v := read(); v != "7" {
		t.Fatalf("txn=%v", v)
	}
}

func TestRESPAOFRecordsCommandsAndExecBatch(t *testing.T) {
	dir := t.TempDir()
	st, err := kv.Open(kv.Options{Dir: dir, KeyWidth: 32, ValueWidth: 128, AppendOnly: true, AOFSync: "full", ActiveExpireInterval: 0})
	if err != nil {
		t.Fatalf("kv open: %v", err)
	}
	srv := NewServer(st, "127.0.0.1:0")
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		cancel()
		<-done
		_ = st.Close()
	})
	c := dialRESP(t, srv.Addr())
	read := func() any {
		t.Helper()
		v, err := c.readVal()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		return v
	}
	_ = c.send("SET", "aof1", "one")
	if read() != "OK" {
		t.Fatal("SET failed")
	}
	_ = c.send("MSET", "aof2", "two", "aof3", "three")
	if read() != "OK" {
		t.Fatal("MSET failed")
	}
	_ = c.send("RENAME", "aof2", "aof4")
	if read() != "OK" {
		t.Fatal("RENAME failed")
	}
	_ = c.send("MULTI")
	if read() != "OK" {
		t.Fatal("MULTI failed")
	}
	_ = c.send("SET", "aof5", "five")
	if read() != "QUEUED" {
		t.Fatal("queue SET")
	}
	_ = c.send("DEL", "aof3")
	if read() != "QUEUED" {
		t.Fatal("queue DEL")
	}
	_ = c.send("EXEC")
	if vals, ok := read().([]any); !ok || len(vals) != 2 {
		t.Fatalf("EXEC reply=%#v", vals)
	}
	data, err := os.ReadFile(filepath.Join(dir, "kv.aof"))
	if err != nil {
		t.Fatal(err)
	}
	if len(data) <= aofHeaderSizeForTest {
		t.Fatalf("AOF not appended: %d bytes", len(data))
	}
	for _, key := range []string{"aof1", "aof3", "aof4", "aof5"} {
		if !bytes.Contains(data, []byte(key)) {
			t.Fatalf("AOF missing key %q", key)
		}
	}
}

const aofHeaderSizeForTest = 4096

func TestRESPWatchConflictAndUnwatch(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 128, 1024)
	c1 := dialRESP(t, srv.Addr())
	c2 := dialRESP(t, srv.Addr())
	read := func(c *respClient) any {
		t.Helper()
		v, err := c.readVal()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		return v
	}
	_ = c1.send("SET", "wk", "one")
	if read(c1) != "OK" {
		t.Fatal("SET failed")
	}
	_ = c1.send("WATCH", "wk")
	if read(c1) != "OK" {
		t.Fatal("WATCH failed")
	}
	_ = c1.send("MULTI")
	_ = read(c1)
	_ = c1.send("SET", "wk", "queued")
	if read(c1) != "QUEUED" {
		t.Fatal("queue failed")
	}
	_ = c2.send("SET", "wk", "other")
	if read(c2) != "OK" {
		t.Fatal("c2 SET failed")
	}
	_ = c1.send("EXEC")
	if v := read(c1); v != nil {
		t.Fatalf("conflicted EXEC should return null array, got %#v", v)
	}
	_ = c1.send("GET", "wk")
	if v := read(c1); v != "other" {
		t.Fatalf("watched write was not aborted: %v", v)
	}
	_ = c1.send("WATCH", "wk")
	_ = read(c1)
	_ = c1.send("MULTI")
	_ = read(c1)
	_ = c1.send("SET", "wk", "next")
	if read(c1) != "QUEUED" {
		t.Fatal("queue failed")
	}
	_ = c1.send("EXEC")
	if vals, ok := read(c1).([]any); !ok || len(vals) != 1 || vals[0] != "OK" {
		t.Fatalf("successful EXEC=%#v", vals)
	}
	_ = c1.send("GET", "wk")
	if v := read(c1); v != "next" {
		t.Fatalf("wk=%v", v)
	}
	_ = c1.send("WATCH", "wk")
	_ = read(c1)
	_ = c1.send("UNWATCH")
	if read(c1) != "OK" {
		t.Fatal("UNWATCH failed")
	}
	_ = c2.send("SET", "wk", "changed")
	_ = read(c2)
	_ = c1.send("MULTI")
	_ = read(c1)
	_ = c1.send("SET", "wk", "final")
	if read(c1) != "QUEUED" {
		t.Fatal("queue failed")
	}
	_ = c1.send("EXEC")
	if vals, ok := read(c1).([]any); !ok || len(vals) != 1 || vals[0] != "OK" {
		t.Fatalf("unwatched EXEC=%#v", vals)
	}
	_ = c1.send("MULTI")
	_ = read(c1)
	_ = c1.send("WATCH", "wk")
	if _, ok := read(c1).(respErr); !ok {
		t.Fatal("WATCH inside MULTI should error")
	}
	_ = c1.send("DISCARD")
	_ = read(c1)
}

func TestRESPPubSubSubscribePatternPublish(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 128, 1024)
	sub := dialRESP(t, srv.Addr())
	pub := dialRESP(t, srv.Addr())
	read := func(c *respClient) any {
		t.Helper()
		v, err := c.readVal()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		return v
	}
	_ = sub.send("SUBSCRIBE", "chan1")
	if v, ok := read(sub).([]any); !ok || len(v) != 3 || v[0] != "subscribe" || v[1] != "chan1" || v[2] != int64(1) {
		t.Fatalf("subscribe ack=%#v", v)
	}
	_ = pub.send("PUBLISH", "chan1", "hello")
	if v := read(pub); v != int64(1) {
		t.Fatalf("publish count=%#v", v)
	}
	if v, ok := read(sub).([]any); !ok || len(v) != 3 || v[0] != "message" || v[1] != "chan1" || v[2] != "hello" {
		t.Fatalf("message push=%#v", v)
	}
	_ = sub.send("PSUBSCRIBE", "news.*")
	if v, ok := read(sub).([]any); !ok || len(v) != 3 || v[0] != "psubscribe" || v[1] != "news.*" || v[2] != int64(2) {
		t.Fatalf("psubscribe ack=%#v", v)
	}
	_ = pub.send("PUBLISH", "news.tech", "x")
	if v := read(pub); v != int64(1) {
		t.Fatalf("pattern publish count=%#v", v)
	}
	if v, ok := read(sub).([]any); !ok || len(v) != 4 || v[0] != "pmessage" || v[1] != "news.*" || v[2] != "news.tech" || v[3] != "x" {
		t.Fatalf("pmessage push=%#v", v)
	}
	_ = sub.send("UNSUBSCRIBE", "chan1")
	if v, ok := read(sub).([]any); !ok || len(v) != 3 || v[0] != "unsubscribe" || v[1] != "chan1" || v[2] != int64(1) {
		t.Fatalf("unsubscribe ack=%#v", v)
	}
	_ = pub.send("PUBLISH", "chan1", "nobody")
	if v := read(pub); v != int64(0) {
		t.Fatalf("publish after unsubscribe=%#v", v)
	}
	_ = sub.send("PUNSUBSCRIBE")
	if v, ok := read(sub).([]any); !ok || len(v) != 3 || v[0] != "punsubscribe" || v[1] != "news.*" || v[2] != int64(0) {
		t.Fatalf("punsubscribe ack=%#v", v)
	}
	// Disconnect cleanup removes subscriptions.
	sub2 := dialRESP(t, srv.Addr())
	_ = sub2.send("SUBSCRIBE", "gone")
	_ = read(sub2)
	_ = sub2.conn.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		_ = pub.send("PUBLISH", "gone", "x")
		if v := read(pub); v == int64(0) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("disconnected subscriber still received messages")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
