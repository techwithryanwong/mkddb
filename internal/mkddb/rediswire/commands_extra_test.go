package rediswire

import (
	"strings"
	"testing"
)

func TestRedisAdditionalCommonCommands(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	c := dialRESP(t, srv.Addr())

	// Strings.
	c.do(t, "SET", "s", "hello world")
	if got := c.do(t, "GETRANGE", "s", "0", "4"); got != "hello" {
		t.Fatalf("GETRANGE=%v", got)
	}
	if got := c.do(t, "SETRANGE", "s", "6", "there"); got != int64(11) {
		t.Fatalf("SETRANGE len=%v", got)
	}
	if got := c.do(t, "GET", "s"); got != "hello there" {
		t.Fatalf("SETRANGE GET=%v", got)
	}
	if got := c.do(t, "INCRBYFLOAT", "flt", "1.5"); got != "1.5" {
		t.Fatalf("INCRBYFLOAT=%v", got)
	}
	if got := c.do(t, "INCRBYFLOAT", "flt", "0.25"); got != "1.75" {
		t.Fatalf("INCRBYFLOAT 2=%v", got)
	}
	c.do(t, "SET", "exkey", "v", "EX", "100")
	expectSimple(t, c.do(t, "GETEX", "exkey", "PERSIST"), "v")
	if got := c.do(t, "TTL", "exkey"); got != int64(-1) {
		t.Fatalf("GETEX PERSIST TTL=%v", got)
	}

	// Lists.
	c.do(t, "RPUSH", "l", "a", "b", "c")
	if got := c.do(t, "LINDEX", "l", "1"); got != "b" {
		t.Fatalf("LINDEX=%v", got)
	}
	expectSimple(t, c.do(t, "LSET", "l", "1", "B"), "OK")
	if got := c.do(t, "LRANGE", "l", "0", "-1").([]any); len(got) != 3 || got[1] != "B" {
		t.Fatalf("LSET LRANGE=%v", got)
	}
	if got := c.do(t, "LINSERT", "l", "BEFORE", "B", "x"); got != int64(4) {
		t.Fatalf("LINSERT=%v", got)
	}
	if got := c.do(t, "LREM", "l", "0", "x"); got != int64(1) {
		t.Fatalf("LREM=%v", got)
	}
	expectSimple(t, c.do(t, "LTRIM", "l", "0", "1"), "OK")
	if got := c.do(t, "LLEN", "l"); got != int64(2) {
		t.Fatalf("LTRIM LLEN=%v", got)
	}
	if got := c.do(t, "RPOPLPUSH", "l", "l2"); got != "B" {
		t.Fatalf("RPOPLPUSH=%v", got)
	}
	if got := c.do(t, "LMOVE", "l2", "l", "RIGHT", "LEFT"); got != "B" {
		t.Fatalf("LMOVE=%v", got)
	}
	if got := c.do(t, "LINDEX", "l", "0"); got != "B" {
		t.Fatalf("LMOVE LINDEX=%v", got)
	}

	// Sets.
	c.do(t, "SADD", "sa", "1", "2", "3")
	c.do(t, "SADD", "sb", "2", "3", "4")
	u := c.do(t, "SUNION", "sa", "sb").([]any)
	if len(u) != 4 {
		t.Fatalf("SUNION=%v", u)
	}
	in := c.do(t, "SINTER", "sa", "sb").([]any)
	if len(in) != 2 {
		t.Fatalf("SINTER=%v", in)
	}
	df := c.do(t, "SDIFF", "sa", "sb").([]any)
	if len(df) != 1 || df[0] != "1" {
		t.Fatalf("SDIFF=%v", df)
	}
	if got := c.do(t, "SUNIONSTORE", "su", "sa", "sb"); got != int64(4) {
		t.Fatalf("SUNIONSTORE=%v", got)
	}
	if got := c.do(t, "SMISMEMBER", "sa", "2", "9").([]any); len(got) != 2 || got[0] != int64(1) || got[1] != int64(0) {
		t.Fatalf("SMISMEMBER=%v", got)
	}
	if got := c.do(t, "SMOVE", "sa", "sb", "1"); got != int64(1) {
		t.Fatalf("SMOVE=%v", got)
	}

	// Sorted sets.
	c.do(t, "ZADD", "z", "1", "a", "2", "b", "3", "c")
	zr := c.do(t, "ZRANGEBYSCORE", "z", "2", "3", "WITHSCORES").([]any)
	if len(zr) != 4 || zr[0] != "b" || zr[2] != "c" {
		t.Fatalf("ZRANGEBYSCORE=%v", zr)
	}
	if got := c.do(t, "ZREMRANGEBYSCORE", "z", "2", "2"); got != int64(1) {
		t.Fatalf("ZREMRANGEBYSCORE=%v", got)
	}
	if got := c.do(t, "ZPOPMIN", "z", "1").([]any); len(got) != 2 || got[0] != "a" {
		t.Fatalf("ZPOPMIN=%v", got)
	}
	c.do(t, "ZADD", "z2", "2", "x", "5", "y")
	if got := c.do(t, "ZUNIONSTORE", "zu", "2", "z", "z2", "AGGREGATE", "MAX"); got != int64(3) {
		t.Fatalf("ZUNIONSTORE=%v", got)
	}
	if sc := c.do(t, "ZSCORE", "zu", "x"); sc != "2" {
		t.Fatalf("ZUNIONSTORE score=%v", sc)
	}

	// Keys/hash helpers.
	c.do(t, "SET", "k1", "v1", "PX", "5000")
	if got := c.do(t, "RENAMENX", "k1", "k2"); got != int64(1) {
		t.Fatalf("RENAMENX=%v", got)
	}
	if got := c.do(t, "COPY", "k2", "k3", "REPLACE"); got != int64(1) {
		t.Fatalf("COPY=%v", got)
	}
	if got := c.do(t, "TOUCH", "k2", "k3", "missing"); got != int64(2) {
		t.Fatalf("TOUCH=%v", got)
	}
	if got := c.do(t, "EXPIRETIME", "k2").(int64); got <= 0 {
		t.Fatalf("EXPIRETIME=%v", got)
	}
	c.do(t, "HSET", "h", "f", "1.5")
	if got := c.do(t, "HINCRBYFLOAT", "h", "f", "0.5"); got != "2" {
		t.Fatalf("HINCRBYFLOAT=%v", got)
	}
	hscan := c.do(t, "HSCAN", "h", "0", "MATCH", "f*").([]any)
	if len(hscan) != 2 || !strings.Contains(toStringSlice(hscan[1]), "f") {
		t.Fatalf("HSCAN=%v", hscan)
	}
}

func toStringSlice(v any) string {
	arr, ok := v.([]any)
	if !ok {
		return ""
	}
	parts := make([]string, 0, len(arr))
	for _, x := range arr {
		if s, ok := x.(string); ok {
			parts = append(parts, s)
		}
	}
	return strings.Join(parts, ",")
}
