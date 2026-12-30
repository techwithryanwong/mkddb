package rediswire

import (
	"fmt"
	"net"
	"testing"
	"time"
)

func TestStreamCommands(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	c := dialRESP(t, srv.Addr())
	id1, ok := c.do(t, "XADD", "st", "*", "f1", "v1").(string)
	if !ok || id1 == "" {
		t.Fatalf("XADD id=%v", id1)
	}
	id2, ok := c.do(t, "XADD", "st", "*", "f2", "v2", "f3", "v3").(string)
	if !ok || id2 == "" || id2 == id1 {
		t.Fatalf("XADD2 id=%v", id2)
	}
	if got := c.do(t, "XLEN", "st"); got != int64(2) {
		t.Fatalf("XLEN=%v", got)
	}
	rng, ok := c.do(t, "XRANGE", "st", "-", "+").([]any)
	if !ok || len(rng) != 2 {
		t.Fatalf("XRANGE=%v", rng)
	}
	first, _ := rng[0].([]any)
	if len(first) != 2 || first[0] != id1 {
		t.Fatalf("first entry=%v", rng[0])
	}
	fields, _ := first[1].([]any)
	if len(fields) != 2 || fields[0] != "f1" || fields[1] != "v1" {
		t.Fatalf("first fields=%v", first[1])
	}
	rev, _ := c.do(t, "XREVRANGE", "st", "+", "-", "COUNT", "1").([]any)
	if len(rev) != 1 {
		t.Fatalf("XREVRANGE count=%v", rev)
	}
	if got := c.do(t, "XDEL", "st", id1); got != int64(1) {
		t.Fatalf("XDEL=%v", got)
	}
	if got := c.do(t, "XTRIM", "st", "MAXLEN", "0"); got != int64(1) {
		t.Fatalf("XTRIM=%v", got)
	}
	if got := c.do(t, "TYPE", "st"); got != "stream" {
		t.Fatalf("TYPE=%v", got)
	}
	// Explicit IDs must be strictly increasing.
	if got := c.do(t, "XADD", "seq", "100-0", "a", "1"); got != "100-0" {
		t.Fatalf("explicit id=%v", got)
	}
	if got := c.do(t, "XADD", "seq", "100-1", "a", "2"); got != "100-1" {
		t.Fatalf("explicit id2=%v", got)
	}
	if _, isErr := c.do(t, "XADD", "seq", "99-0", "a", "3").(respErr); !isErr {
		t.Fatal("expected error for decreasing stream id")
	}
	if got := c.do(t, "XLEN", "seq"); got != int64(2) {
		t.Fatalf("seq len=%v", got)
	}
	if info, ok := c.do(t, "XINFO", "STREAM", "seq").([]any); !ok || len(info) < 4 {
		t.Fatalf("XINFO=%v", info)
	}
}

func TestLuaEvalScripts(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	c := dialRESP(t, srv.Addr())
	expectSimple(t, c.do(t, "EVAL", "return redis.call('set', KEYS[1], ARGV[1])", "1", "lk", "lv"), "OK")
	if got := c.do(t, "EVAL", "return redis.call('get', KEYS[1])", "1", "lk"); got != "lv" {
		t.Fatalf("eval get=%v", got)
	}
	script := "local n = tonumber(redis.call('incr', KEYS[1]))\nif n >= 2 then return n end\nreturn 0"
	if got := c.do(t, "EVAL", script, "1", "cnt"); got != int64(0) {
		t.Fatalf("first incr script=%v", got)
	}
	if got := c.do(t, "EVAL", script, "1", "cnt"); got != int64(2) {
		t.Fatalf("second incr script=%v", got)
	}
	if got := c.do(t, "EVAL", "return #KEYS", "2", "a", "b"); got != int64(2) {
		t.Fatalf("#KEYS=%v", got)
	}
	arr, ok := c.do(t, "EVAL", "local t = {}\nfor i=1,3 do t[#t+1] = i*2 end\nreturn t", "0").([]any)
	if !ok || len(arr) != 3 || arr[0] != int64(2) || arr[2] != int64(6) {
		t.Fatalf("loop table=%v", arr)
	}
	// Function definition, while loop, string builtins.
	fnScript := "local function sum(n)\n local s = 0\n local i = 1\n while i <= n do s = s + i i = i + 1 end\n return s\nend\nreturn string.upper(tostring(sum(4)))"
	if got := c.do(t, "EVAL", fnScript, "0"); got != "10" {
		t.Fatalf("function script=%v", got)
	}
	// redis.pcall returns err table converted to error reply at top level.
	if _, isErr := c.do(t, "EVAL", "return redis.pcall('nosuchcmd')", "0").(respErr); !isErr {
		t.Fatal("expected error from pcall invalid command")
	}
	if _, isErr := c.do(t, "EVAL", "return redis.call('nosuchcmd')", "0").(respErr); !isErr {
		t.Fatal("expected error from call invalid command")
	}
	sha, ok := c.do(t, "SCRIPT", "LOAD", "return 41 + 1").(string)
	if !ok || len(sha) != 40 {
		t.Fatalf("SCRIPT LOAD=%v", sha)
	}
	exists, _ := c.do(t, "SCRIPT", "EXISTS", sha, "deadbeef").([]any)
	if len(exists) != 2 || exists[0] != int64(1) || exists[1] != int64(0) {
		t.Fatalf("SCRIPT EXISTS=%v", exists)
	}
	if got := c.do(t, "EVALSHA", sha, "0"); got != int64(42) {
		t.Fatalf("EVALSHA=%v", got)
	}
	if _, isErr := c.do(t, "EVALSHA", "0000000000000000000000000000000000000000", "0").(respErr); !isErr {
		t.Fatal("expected NOSCRIPT error")
	}
	expectSimple(t, c.do(t, "SCRIPT", "FLUSH"), "OK")
}

func TestClusterAndReplication(t *testing.T) {
	master, _, _ := startRedisTestServer(t, 0, 0)
	replica, _, _ := startRedisTestServer(t, 0, 0)
	mc := dialRESP(t, master.Addr())
	rc := dialRESP(t, replica.Addr())
	// Cluster helpers.
	if got := mc.do(t, "CLUSTER", "KEYSLOT", "foo"); got != int64(12182) {
		t.Fatalf("CLUSTER KEYSLOT foo=%v want 12182", got)
	}
	if a, b := mc.do(t, "CLUSTER", "KEYSLOT", "a{x}1"), mc.do(t, "CLUSTER", "KEYSLOT", "b{x}2"); a != b {
		t.Fatalf("hash tags differ: %v vs %v", a, b)
	}
	if info, ok := mc.do(t, "CLUSTER", "INFO").(string); !ok || info == "" {
		t.Fatalf("CLUSTER INFO=%v", info)
	}
	expectSimple(t, mc.do(t, "READONLY"), "OK")
	expectSimple(t, mc.do(t, "READWRITE"), "OK")
	// Seed a key before replication: replica gets it via full snapshot sync.
	expectSimple(t, mc.do(t, "SET", "before", "snap"), "OK")
	host, port, err := net.SplitHostPort(master.Addr())
	if err != nil {
		t.Fatal(err)
	}
	expectSimple(t, rc.do(t, "REPLICAOF", host, port), "OK")
	waitFor := func(desc string, check func() bool) {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			if check() {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s", desc)
	}
	waitFor("initial snapshot key", func() bool {
		return rc.do(t, "GET", "before") == "snap"
	})
	// Live command propagation after the snapshot.
	expectSimple(t, mc.do(t, "SET", "live", "value"), "OK")
	if got := mc.do(t, "INCR", "counter"); got != int64(1) {
		t.Fatalf("master incr=%v", got)
	}
	waitFor("live key propagation", func() bool {
		return rc.do(t, "GET", "live") == "value" && rc.do(t, "GET", "counter") == "1"
	})
	// INFO/ROLE reflect replication state.
	if role, ok := rc.do(t, "ROLE").([]any); !ok || len(role) == 0 || role[0] != "slave" {
		t.Fatalf("replica ROLE=%v", role)
	}
	if role, ok := mc.do(t, "ROLE").([]any); !ok || len(role) == 0 || role[0] != "master" {
		t.Fatalf("master ROLE=%v", role)
	}
	expectSimple(t, rc.do(t, "REPLICAOF", "NO", "ONE"), "OK")
}

var _ = fmt.Sprintf
