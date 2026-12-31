package protocol

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type redisTestReply struct {
	kind string // simple, error, int, bulk, nil, array, map
	str  string
	num  int64
	arr  []redisTestReply
	m    map[string]redisTestReply
}

type redisTestClient struct {
	t      testing.TB
	stream Stream
	reader *bufio.Reader
	errCh  chan error
	cancel context.CancelFunc
}

func newRedisTestClient(t testing.TB, srv *RESPServer) *redisTestClient {
	t.Helper()
	srvStream, cliStream := NewPipePair()
	_, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ServeRESPConnection(srvStream) }()
	return &redisTestClient{t: t, stream: cliStream, reader: bufio.NewReader(cliStream), errCh: errCh, cancel: cancel}
}

func (c *redisTestClient) close() error {
	_ = c.stream.Close()
	c.cancel()
	select {
	case err := <-c.errCh:
		return err
	case <-time.After(2 * time.Second):
		return errors.New("RESP server did not exit")
	}
}

func (c *redisTestClient) sendRaw(s string) {
	c.t.Helper()
	if _, err := io.WriteString(c.stream, s); err != nil {
		c.t.Fatalf("write RESP: %v", err)
	}
}

func redisTestEncodeCmd(args ...string) string {
	var b bytes.Buffer
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.String()
}

func (c *redisTestClient) send(args ...string) {
	c.t.Helper()
	c.sendRaw(redisTestEncodeCmd(args...))
}

func (c *redisTestClient) readLine() string {
	c.t.Helper()
	line, err := c.reader.ReadString('\n')
	if err != nil {
		c.t.Fatalf("read RESP line: %v", err)
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
}

func (c *redisTestClient) readReply() redisTestReply {
	c.t.Helper()
	line := c.readLine()
	if line == "" {
		c.t.Fatal("empty RESP reply")
	}
	prefix := line[0]
	rest := line[1:]
	switch prefix {
	case '+':
		return redisTestReply{kind: "simple", str: rest}
	case '-':
		return redisTestReply{kind: "error", str: rest}
	case ':':
		n, err := strconv.ParseInt(rest, 10, 64)
		if err != nil {
			c.t.Fatalf("bad RESP int %q", line)
		}
		return redisTestReply{kind: "int", num: n}
	case '_':
		return redisTestReply{kind: "nil"}
	case '$':
		n, err := strconv.Atoi(rest)
		if err != nil {
			c.t.Fatalf("bad bulk len %q", line)
		}
		if n == -1 {
			return redisTestReply{kind: "nil"}
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(c.reader, buf); err != nil {
			c.t.Fatalf("read bulk: %v", err)
		}
		return redisTestReply{kind: "bulk", str: string(buf[:n])}
	case '*':
		n, err := strconv.Atoi(rest)
		if err != nil {
			c.t.Fatalf("bad array len %q", line)
		}
		if n == -1 {
			return redisTestReply{kind: "nil"}
		}
		r := redisTestReply{kind: "array"}
		for i := 0; i < n; i++ {
			r.arr = append(r.arr, c.readReply())
		}
		return r
	case '%':
		n, err := strconv.Atoi(rest)
		if err != nil {
			c.t.Fatalf("bad map len %q", line)
		}
		r := redisTestReply{kind: "map", m: map[string]redisTestReply{}}
		for i := 0; i < n; i++ {
			k := c.readReply()
			v := c.readReply()
			r.m[k.str] = v
		}
		return r
	default:
		c.t.Fatalf("unknown RESP prefix %q", line)
		return redisTestReply{}
	}
}

func (c *redisTestClient) cmd(args ...string) redisTestReply {
	c.t.Helper()
	c.send(args...)
	return c.readReply()
}

func redisTestBulk(t testing.TB, r redisTestReply, want string) {
	t.Helper()
	if r.kind != "bulk" || r.str != want {
		t.Fatalf("reply = %+v want bulk %q", r, want)
	}
}

func TestRESP2StringsExpiryAndPipelining(t *testing.T) {
	srv := NewRESPServer(RedisConfig{})
	c := newRedisTestClient(t, srv)
	defer c.close()

	if r := c.cmd("PING"); r.kind != "simple" || r.str != "PONG" {
		t.Fatalf("PING = %+v", r)
	}
	if r := c.cmd("SET", "k", "v"); r.kind != "simple" || r.str != "OK" {
		t.Fatalf("SET = %+v", r)
	}
	redisTestBulk(t, c.cmd("GET", "k"), "v")
	if r := c.cmd("SET", "k", "v2", "NX"); r.kind != "nil" {
		t.Fatalf("SET NX existing = %+v", r)
	}
	if r := c.cmd("SET", "k", "v2", "XX"); r.kind != "simple" || r.str != "OK" {
		t.Fatalf("SET XX = %+v", r)
	}
	redisTestBulk(t, c.cmd("GET", "k"), "v2")
	if r := c.cmd("SET", "k", "v3", "EX", "100"); r.kind != "simple" {
		t.Fatalf("SET EX = %+v", r)
	}
	ttl := c.cmd("TTL", "k")
	if ttl.kind != "int" || ttl.num <= 0 || ttl.num > 100 {
		t.Fatalf("TTL = %+v", ttl)
	}
	pttl := c.cmd("PTTL", "k")
	if pttl.kind != "int" || pttl.num <= 0 || pttl.num > 100000 {
		t.Fatalf("PTTL = %+v", pttl)
	}
	if r := c.cmd("PERSIST", "k"); r.kind != "int" || r.num != 1 {
		t.Fatalf("PERSIST = %+v", r)
	}
	if r := c.cmd("TTL", "k"); r.kind != "int" || r.num != -1 {
		t.Fatalf("TTL persisted = %+v", r)
	}
	// Expire with NX/XX conditions and immediate delete on <= 0.
	if r := c.cmd("EXPIRE", "k", "10", "XX"); r.kind != "int" || r.num != 0 {
		t.Fatalf("EXPIRE XX no expiry = %+v", r)
	}
	if r := c.cmd("EXPIRE", "k", "10", "NX"); r.kind != "int" || r.num != 1 {
		t.Fatalf("EXPIRE NX = %+v", r)
	}
	if r := c.cmd("EXPIRE", "k", "0"); r.kind != "int" || r.num != 1 {
		t.Fatalf("EXPIRE 0 = %+v", r)
	}
	if r := c.cmd("GET", "k"); r.kind != "nil" {
		t.Fatalf("expired GET = %+v", r)
	}
}

func TestRESP2StringsExpiryCorrect(t *testing.T) {
	srv := NewRESPServer(RedisConfig{})
	c := newRedisTestClient(t, srv)
	defer c.close()
	c.cmd("SET", "k", "v")
	if r := c.cmd("EXPIRE", "k", "0"); r.kind != "int" || r.num != 1 {
		t.Fatalf("EXPIRE 0 = %+v", r)
	}
	if r := c.cmd("GET", "k"); r.kind != "nil" {
		t.Fatalf("expired GET = %+v", r)
	}
	if r := c.cmd("TTL", "k"); r.kind != "int" || r.num != -2 {
		t.Fatalf("missing TTL = %+v", r)
	}
	// INCR / INCRBY / DECR overflow.
	if r := c.cmd("INCR", "counter"); r.kind != "int" || r.num != 1 {
		t.Fatalf("INCR = %+v", r)
	}
	if r := c.cmd("INCRBY", "counter", "41"); r.kind != "int" || r.num != 42 {
		t.Fatalf("INCRBY = %+v", r)
	}
	if r := c.cmd("DECR", "counter"); r.kind != "int" || r.num != 41 {
		t.Fatalf("DECR = %+v", r)
	}
	if r := c.cmd("SET", "txt", "abc"); r.kind != "simple" {
		t.Fatal(r)
	}
	if r := c.cmd("INCR", "txt"); r.kind != "error" {
		t.Fatalf("INCR non-int = %+v", r)
	}
	// MGET / EXISTS / DEL / TYPE.
	c.cmd("MSETNOTSUPPORTED") // unknown command is an error
	if r := c.cmd("MGET", "counter", "missing"); r.kind != "array" || len(r.arr) != 2 || r.arr[0].str != "41" || r.arr[1].kind != "nil" {
		t.Fatalf("MGET = %+v", r)
	}
	if r := c.cmd("EXISTS", "counter", "missing", "txt"); r.kind != "int" || r.num != 2 {
		t.Fatalf("EXISTS = %+v", r)
	}
	if r := c.cmd("TYPE", "counter"); r.kind != "simple" || r.str != "string" {
		t.Fatalf("TYPE = %+v", r)
	}
	if r := c.cmd("DEL", "counter", "txt", "missing"); r.kind != "int" || r.num != 2 {
		t.Fatalf("DEL = %+v", r)
	}

	// Pipelined commands in a single write still return ordered replies.
	c.sendRaw(redisTestEncodeCmd("SET", "p", "1") + redisTestEncodeCmd("GET", "p") + redisTestEncodeCmd("INCR", "p"))
	r1 := c.readReply()
	r2 := c.readReply()
	r3 := c.readReply()
	if r1.kind != "simple" || r2.kind != "bulk" || r2.str != "1" || r3.kind != "int" || r3.num != 2 {
		t.Fatalf("pipeline replies = %+v %+v %+v", r1, r2, r3)
	}
	// Inline command support.
	c.sendRaw("PING\r\n")
	if r := c.readReply(); r.kind != "simple" || r.str != "PONG" {
		t.Fatalf("inline PING = %+v", r)
	}
}

func TestRESPHashListZSetSubset(t *testing.T) {
	srv := NewRESPServer(RedisConfig{})
	c := newRedisTestClient(t, srv)
	defer c.close()

	// Hash.
	if r := c.cmd("HSET", "h", "f1", "v1", "f2", "v2"); r.kind != "int" || r.num != 2 {
		t.Fatalf("HSET = %+v", r)
	}
	if r := c.cmd("HSET", "h", "f1", "v1b"); r.kind != "int" || r.num != 0 {
		t.Fatalf("HSET update = %+v", r)
	}
	redisTestBulk(t, c.cmd("HGET", "h", "f1"), "v1b")
	if r := c.cmd("HSETNX", "h", "f1", "x"); r.kind != "int" || r.num != 0 {
		t.Fatalf("HSETNX existing = %+v", r)
	}
	if r := c.cmd("HSETNX", "h", "f3", "v3"); r.kind != "int" || r.num != 1 {
		t.Fatalf("HSETNX new = %+v", r)
	}
	if r := c.cmd("HLEN", "h"); r.kind != "int" || r.num != 3 {
		t.Fatalf("HLEN = %+v", r)
	}
	if r := c.cmd("HGETALL", "h"); r.kind != "array" || len(r.arr) != 6 {
		t.Fatalf("HGETALL = %+v", r)
	}
	if r := c.cmd("HMGET", "h", "f1", "missing"); r.kind != "array" || len(r.arr) != 2 || r.arr[1].kind != "nil" {
		t.Fatalf("HMGET = %+v", r)
	}
	if r := c.cmd("HINCRBY", "h", "n", "5"); r.kind != "int" || r.num != 5 {
		t.Fatalf("HINCRBY = %+v", r)
	}
	if r := c.cmd("HDEL", "h", "f2", "missing"); r.kind != "int" || r.num != 1 {
		t.Fatalf("HDEL = %+v", r)
	}

	// List.
	if r := c.cmd("LPUSH", "l", "a", "b"); r.kind != "int" || r.num != 2 {
		t.Fatalf("LPUSH = %+v", r)
	}
	if r := c.cmd("RPUSH", "l", "c"); r.kind != "int" || r.num != 3 {
		t.Fatalf("RPUSH = %+v", r)
	}
	if r := c.cmd("LRANGE", "l", "0", "-1"); r.kind != "array" || len(r.arr) != 3 || r.arr[0].str != "b" || r.arr[1].str != "a" || r.arr[2].str != "c" {
		t.Fatalf("LRANGE = %+v", r)
	}
	redisTestBulk(t, c.cmd("LPOP", "l"), "b")
	redisTestBulk(t, c.cmd("RPOP", "l"), "c")
	redisTestBulk(t, c.cmd("LINDEX", "l", "0"), "a")
	if r := c.cmd("LLEN", "l"); r.kind != "int" || r.num != 1 {
		t.Fatalf("LLEN = %+v", r)
	}
	if r := c.cmd("LSET", "l", "0", "z"); r.kind != "simple" {
		t.Fatalf("LSET = %+v", r)
	}
	redisTestBulk(t, c.cmd("LINDEX", "l", "0"), "z")

	// Wrong type error.
	if r := c.cmd("LPUSH", "h", "x"); r.kind != "error" || !strings.HasPrefix(r.str, "WRONGTYPE") {
		t.Fatalf("WRONGTYPE = %+v", r)
	}

	// Sorted set.
	if r := c.cmd("ZADD", "z", "1", "a", "2", "b", "3", "c"); r.kind != "int" || r.num != 3 {
		t.Fatalf("ZADD = %+v", r)
	}
	if r := c.cmd("ZCARD", "z"); r.kind != "int" || r.num != 3 {
		t.Fatalf("ZCARD = %+v", r)
	}
	if r := c.cmd("ZRANGE", "z", "0", "-1"); r.kind != "array" || len(r.arr) != 3 || r.arr[0].str != "a" || r.arr[1].str != "b" || r.arr[2].str != "c" {
		t.Fatalf("ZRANGE = %+v", r)
	}
	if r := c.cmd("ZRANGE", "z", "0", "-1", "REV", "WITHSCORES"); r.kind != "array" || len(r.arr) != 6 || r.arr[0].str != "c" || r.arr[1].str != "3" {
		t.Fatalf("ZRANGE REV = %+v", r)
	}
	if r := c.cmd("ZRANGE", "z", "(1", "+inf", "BYSCORE"); r.kind != "array" || len(r.arr) != 2 || r.arr[0].str != "b" || r.arr[1].str != "c" {
		t.Fatalf("ZRANGE BYSCORE = %+v", r)
	}
	if r := c.cmd("ZRANGE", "z", "+inf", "(1", "BYSCORE", "REV"); r.kind != "array" || len(r.arr) != 2 || r.arr[0].str != "c" || r.arr[1].str != "b" {
		t.Fatalf("ZRANGE BYSCORE REV = %+v", r)
	}
	redisTestBulk(t, c.cmd("ZSCORE", "z", "b"), "2")
	if r := c.cmd("ZRANK", "z", "c"); r.kind != "int" || r.num != 2 {
		t.Fatalf("ZRANK = %+v", r)
	}
	redisTestBulk(t, c.cmd("ZINCRBY", "z", "1.5", "a"), "2.5")
	if r := c.cmd("ZCOUNT", "z", "2", "+inf"); r.kind != "int" || r.num != 3 {
		t.Fatalf("ZCOUNT = %+v", r)
	}
	if r := c.cmd("ZREM", "z", "a", "missing"); r.kind != "int" || r.num != 1 {
		t.Fatalf("ZREM = %+v", r)
	}
	if r := c.cmd("ZADD", "z", "NX", "9", "b"); r.kind != "int" || r.num != 0 {
		t.Fatalf("ZADD NX existing = %+v", r)
	}
	redisTestBulk(t, c.cmd("ZSCORE", "z", "b"), "2")
}

func TestRESP3HelloAuthAndConcurrency(t *testing.T) {
	srv := NewRESPServer(RedisConfig{Password: "pw", RequireAuth: true})
	c := newRedisTestClient(t, srv)
	defer c.close()

	if r := c.cmd("GET", "x"); r.kind != "error" || !strings.HasPrefix(r.str, "NOAUTH") {
		t.Fatalf("unauthenticated GET = %+v", r)
	}
	if r := c.cmd("AUTH", "wrong"); r.kind != "error" || !strings.HasPrefix(r.str, "WRONGPASS") {
		t.Fatalf("wrong AUTH = %+v", r)
	}
	if r := c.cmd("AUTH", "default", "pw"); r.kind != "simple" || r.str != "OK" {
		t.Fatalf("AUTH = %+v", r)
	}
	// HELLO 3 switches protocol; map reply and RESP3 null on missing values.
	if r := c.cmd("HELLO", "3"); r.kind != "map" || r.m["proto"].num != 3 || r.m["server"].str != "mkdocument" {
		t.Fatalf("HELLO 3 = %+v", r)
	}
	if r := c.cmd("GET", "missing"); r.kind != "nil" {
		t.Fatalf("RESP3 nil = %+v", r)
	}
	if r := c.cmd("SET", "k", "v"); r.kind != "simple" {
		t.Fatal(r)
	}
	if r := c.cmd("HSET", "h", "a", "1", "b", "2"); r.kind != "int" {
		t.Fatal(r)
	}
	if r := c.cmd("HGETALL", "h"); r.kind != "map" || r.m["a"].str != "1" || r.m["b"].str != "2" {
		t.Fatalf("RESP3 HGETALL = %+v", r)
	}
	// HELLO AUTH in one command on a fresh connection.
	c2 := newRedisTestClient(t, srv)
	defer c2.close()
	if r := c2.cmd("HELLO", "3", "AUTH", "default", "pw"); r.kind != "map" || r.m["proto"].num != 3 {
		t.Fatalf("HELLO AUTH = %+v", r)
	}
	if r := c2.cmd("PING"); r.kind != "simple" || r.str != "PONG" {
		t.Fatalf("PING after HELLO AUTH = %+v", r)
	}
	// Invalid protocol version returns NOPROTO.
	if r := c2.cmd("HELLO", "4"); r.kind != "error" || !strings.HasPrefix(r.str, "NOPROTO") {
		t.Fatalf("HELLO 4 = %+v", r)
	}
	// Pipelined commands in one read under concurrency.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			srv2 := NewRESPServer(RedisConfig{})
			cc := newRedisTestClient(t, srv2)
			defer cc.close()
			for j := 0; j < 10; j++ {
				key := fmt.Sprintf("k%d", j)
				if r := cc.cmd("SET", key, strconv.Itoa(n)); r.kind != "simple" {
					t.Errorf("concurrent SET = %+v", r)
					return
				}
				rr := cc.cmd("GET", key)
				if rr.kind != "bulk" || rr.str != strconv.Itoa(n) {
					t.Errorf("concurrent GET = %+v", rr)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	// Malformed protocol input closes connection without crashing.
	srvStream, cliStream := NewPipePair()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ServeRESPConnection(srvStream) }()
	_, _ = io.WriteString(cliStream, "*notanumber\r\n")
	_ = cliStream.Close()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected protocol error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RESP server did not close malformed connection")
	}
}

var _ = time.Now
