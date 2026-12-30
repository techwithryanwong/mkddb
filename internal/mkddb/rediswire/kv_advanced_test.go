package rediswire

import (
	"fmt"
	"testing"
	"time"

	"world.local/playground/internal/mkddb/kv"
)

func TestStreamConsumerGroupsAndClaim(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	c := dialRESP(t, srv.Addr())
	id1, _ := c.do(t, "XADD", "jobs", "*", "job", "1").(string)
	c.do(t, "XADD", "jobs", "*", "job", "2")
	if _, isErr := c.do(t, "XGROUP", "CREATE", "missing", "g", "0").(respErr); !isErr {
		t.Fatal("expected error creating group on missing key without MKSTREAM")
	}
	expectSimple(t, c.do(t, "XGROUP", "CREATE", "jobs", "g", "0"), "OK")
	if _, isErr := c.do(t, "XGROUP", "CREATE", "jobs", "g", "0").(respErr); !isErr {
		t.Fatal("expected BUSYGROUP")
	}
	if got := c.do(t, "XGROUP", "CREATECONSUMER", "jobs", "g", "c1"); got != int64(1) {
		t.Fatalf("CREATECONSUMER=%v", got)
	}
	res, ok := c.do(t, "XREADGROUP", "GROUP", "g", "c1", "COUNT", "1", "STREAMS", "jobs", ">").([]any)
	if !ok || len(res) != 1 {
		t.Fatalf("XREADGROUP result=%v", res)
	}
	// XPENDING summary: 1 pending message, consumer c1.
	pend, ok := c.do(t, "XPENDING", "jobs", "g").([]any)
	if !ok || len(pend) != 4 || pend[0] != int64(1) {
		t.Fatalf("XPENDING summary=%v", pend)
	}
	if got := c.do(t, "XACK", "jobs", "g", id1); got != int64(1) {
		t.Fatalf("XACK=%v", got)
	}
	if pend := c.do(t, "XPENDING", "jobs", "g").([]any); pend[0] != int64(0) {
		t.Fatalf("XPENDING after ack=%v", pend)
	}
	// Deliver second message to c1 then claim to c2 with idle=0.
	res2, _ := c.do(t, "XREADGROUP", "GROUP", "g", "c1", "STREAMS", "jobs", ">").([]any)
	if len(res2) != 1 {
		t.Fatalf("second read=%v", res2)
	}
	pendExt, ok := c.do(t, "XPENDING", "jobs", "g", "-", "+", "10").([]any)
	if !ok || len(pendExt) != 1 {
		t.Fatalf("XPENDING ext=%v", pendExt)
	}
	entry, _ := pendExt[0].([]any)
	id2 := fmt.Sprint(entry[0])
	claimed, ok := c.do(t, "XCLAIM", "jobs", "g", "c2", "0", id2).([]any)
	if !ok || len(claimed) != 1 {
		t.Fatalf("XCLAIM=%v", claimed)
	}
	groups, ok := c.do(t, "XINFO", "GROUPS", "jobs").([]any)
	if !ok || len(groups) != 1 {
		t.Fatalf("XINFO GROUPS=%v", groups)
	}
	consumers, ok := c.do(t, "XINFO", "CONSUMERS", "jobs", "g").([]any)
	if !ok || len(consumers) < 2 {
		t.Fatalf("XINFO CONSUMERS=%v", consumers)
	}
	if got := c.do(t, "XGROUP", "DESTROY", "jobs", "g"); got != int64(1) {
		t.Fatalf("XGROUP DESTROY=%v", got)
	}
}

func TestBlockingXReadWakesOnXAdd(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	waiter := dialRESP(t, srv.Addr())
	writer := dialRESP(t, srv.Addr())
	done := make(chan any, 1)
	go func() {
		_ = waiter.send("XREAD", "BLOCK", "2000", "STREAMS", "blockstream", "$")
		v, _ := waiter.readVal()
		done <- v
	}()
	time.Sleep(60 * time.Millisecond)
	if id, ok := writer.do(t, "XADD", "blockstream", "*", "k", "v").(string); !ok || id == "" {
		t.Fatalf("XADD=%v", id)
	}
	select {
	case v := <-done:
		arr, ok := v.([]any)
		if !ok || len(arr) != 1 {
			t.Fatalf("blocking XREAD result=%v", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocking XREAD did not wake on XADD")
	}
}

func TestKeyspaceNotificationsAndConfig(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	sub := dialRESP(t, srv.Addr())
	pub := dialRESP(t, srv.Addr())
	_ = sub.send("SUBSCRIBE", "__keyevent@0__:set")
	if _, err := sub.readVal(); err != nil {
		t.Fatalf("subscribe ack: %v", err)
	}
	if got := pub.do(t, "CONFIG", "SET", "notify-keyspace-events", "KEA"); got != "OK" {
		t.Fatalf("CONFIG SET=%v", got)
	}
	cfg, ok := pub.do(t, "CONFIG", "GET", "notify-keyspace-events").([]any)
	if !ok || len(cfg) != 2 || cfg[1] != "KEA" {
		t.Fatalf("CONFIG GET=%v", cfg)
	}
	expectSimple(t, pub.do(t, "SET", "notifykey", "v"), "OK")
	msg, err := sub.readVal()
	if err != nil {
		t.Fatalf("read notification: %v", err)
	}
	arr, ok := msg.([]any)
	if !ok || len(arr) != 3 || arr[0] != "message" || arr[1] != "__keyevent@0__:set" || arr[2] != "notifykey" {
		t.Fatalf("notification=%v", msg)
	}
}

func TestClusterMovedAndAskingRedirect(t *testing.T) {
	srv, st, _ := startRedisTestServer(t, 0, 0)
	key := "cluster-redirect-key"
	slot := clusterKeySlot([]byte(key))
	srv.ConfigureClusterRedirect(slot, "127.0.0.1:7001")
	c := dialRESP(t, srv.Addr())
	v := c.do(t, "GET", key)
	if _, isErr := v.(respErr); !isErr {
		t.Fatalf("expected MOVED error, got %v", v)
	}
	if _, _, _, err := st.Set([]byte(key), []byte("v"), kv.SetOptions{}); err != nil {
		t.Fatalf("set: %v", err)
	}
	expectSimple(t, c.do(t, "ASKING"), "OK")
	if got := c.do(t, "GET", key); got != "v" {
		t.Fatalf("ASKING GET=%v", got)
	}
	srv.ConfigureClusterRedirect(slot, "")
	if got := c.do(t, "GET", key); got != "v" {
		t.Fatalf("GET after clearing redirect=%v", got)
	}
}
