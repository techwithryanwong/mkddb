package rediswire

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestRedisMoreKVCommands(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	c := dialRESP(t, srv.Addr())

	// SORT / SORT_RO
	c.do(t, "RPUSH", "ml", "3", "1", "2")
	if got := c.do(t, "SORT", "ml").([]any); len(got) != 3 || got[0] != "1" || got[1] != "2" || got[2] != "3" {
		t.Fatalf("SORT=%v", got)
	}
	if got := c.do(t, "SORT", "ml", "DESC").([]any); len(got) != 3 || got[0] != "3" {
		t.Fatalf("SORT DESC=%v", got)
	}
	c.do(t, "HSET", "w_1", "w", "20")
	c.do(t, "HSET", "w_2", "w", "10")
	c.do(t, "HSET", "w_3", "w", "30")
	c.do(t, "HSET", "d_1", "v", "one")
	c.do(t, "HSET", "d_2", "v", "two")
	c.do(t, "HSET", "d_3", "v", "three")
	by := c.do(t, "SORT", "ml", "BY", "w_*->w", "GET", "#", "GET", "d_*->v").([]any)
	if len(by) != 6 || by[0] != "2" || by[1] != "two" || by[2] != "1" || by[3] != "one" || by[4] != "3" || by[5] != "three" {
		t.Fatalf("SORT BY/GET=%v", by)
	}
	if got := c.do(t, "SORT", "ml", "STORE", "mlsorted"); got != int64(3) {
		t.Fatalf("SORT STORE count=%v", got)
	}
	if got := c.do(t, "LRANGE", "mlsorted", "0", "-1").([]any); len(got) != 3 || got[0] != "1" {
		t.Fatalf("SORT STORE list=%v", got)
	}
	if _, ok := c.do(t, "SORT_RO", "ml", "STORE", "x").(respErr); !ok {
		t.Fatal("SORT_RO STORE should error")
	}

	// BITFIELD / BITFIELD_RO
	r := c.do(t, "BITFIELD", "bf", "SET", "u8", "0", "255", "GET", "u8", "0").([]any)
	if len(r) != 2 || r[0] != int64(0) || r[1] != int64(255) {
		t.Fatalf("BITFIELD set/get=%v", r)
	}
	if r := c.do(t, "BITFIELD", "bf", "GET", "i8", "0").([]any); r[0] != int64(-1) {
		t.Fatalf("BITFIELD signed=%v", r)
	}
	if r := c.do(t, "BITFIELD", "bf", "INCRBY", "u8", "0", "10").([]any); r[0] != int64(9) {
		t.Fatalf("BITFIELD wrap=%v", r)
	}
	if r := c.do(t, "BITFIELD", "bf", "OVERFLOW", "SAT", "INCRBY", "u8", "0", "300").([]any); r[0] != int64(255) {
		t.Fatalf("BITFIELD sat=%v", r)
	}
	if r := c.do(t, "BITFIELD", "bf", "OVERFLOW", "FAIL", "INCRBY", "u8", "0", "1").([]any); r[0] != nil {
		t.Fatalf("BITFIELD fail=%v", r)
	}
	if r := c.do(t, "BITFIELD", "bf", "SET", "u4", "#2", "15", "GET", "u4", "8").([]any); r[1] != int64(15) {
		t.Fatalf("BITFIELD #offset=%v", r)
	}
	if r := c.do(t, "BITFIELD_RO", "bf", "GET", "u8", "0").([]any); r[0] != int64(255) {
		t.Fatalf("BITFIELD_RO=%v", r)
	}
	if _, ok := c.do(t, "BITFIELD_RO", "bf", "SET", "u8", "0", "1").(respErr); !ok {
		t.Fatal("BITFIELD_RO SET should error")
	}

	// ZSET lex/random/read ops
	c.do(t, "ZADD", "zl", "0", "alpha", "0", "beta", "0", "delta", "0", "gamma")
	if got := c.do(t, "ZLEXCOUNT", "zl", "-", "+"); got != int64(4) {
		t.Fatalf("ZLEXCOUNT=%v", got)
	}
	if got := c.do(t, "ZLEXCOUNT", "zl", "[beta", "(gamma"); got != int64(2) {
		t.Fatalf("ZLEXCOUNT range=%v", got)
	}
	if got := c.do(t, "ZRANGEBYLEX", "zl", "[beta", "(gamma").([]any); len(got) != 2 || got[0] != "beta" || got[1] != "delta" {
		t.Fatalf("ZRANGEBYLEX=%v", got)
	}
	if got := c.do(t, "ZREVRANGEBYLEX", "zl", "(gamma", "[beta").([]any); len(got) != 2 || got[0] != "delta" || got[1] != "beta" {
		t.Fatalf("ZREVRANGEBYLEX=%v", got)
	}
	if got := c.do(t, "ZREMRANGEBYLEX", "zl", "[beta", "(gamma"); got != int64(2) {
		t.Fatalf("ZREMRANGEBYLEX=%v", got)
	}
	c.do(t, "ZADD", "za", "1", "a", "2", "b")
	c.do(t, "ZADD", "zb", "3", "b", "4", "c")
	un := c.do(t, "ZUNION", "2", "za", "zb", "WITHSCORES").([]any)
	if len(un) != 6 {
		t.Fatalf("ZUNION=%v", un)
	}
	inter := c.do(t, "ZINTER", "2", "za", "zb", "WITHSCORES").([]any)
	if len(inter) != 2 || inter[0] != "b" || inter[1] != "5" {
		t.Fatalf("ZINTER=%v", inter)
	}
	if got := c.do(t, "ZDIFF", "2", "za", "zb").([]any); len(got) != 1 || got[0] != "a" {
		t.Fatalf("ZDIFF=%v", got)
	}
	if got := c.do(t, "ZINTERCARD", "2", "za", "zb", "LIMIT", "1"); got != int64(1) {
		t.Fatalf("ZINTERCARD=%v", got)
	}
	if got := c.do(t, "ZRANGESTORE", "zs", "za", "0", "0", "REV"); got != int64(1) {
		t.Fatalf("ZRANGESTORE=%v", got)
	}
	if got := c.do(t, "ZRANGE", "zs", "0", "-1").([]any); len(got) != 1 || got[0] != "b" {
		t.Fatalf("ZRANGESTORE content=%v", got)
	}
	c.do(t, "ZADD", "zr", "1", "a", "2", "b", "3", "c")
	if got := c.do(t, "ZRANDMEMBER", "zr", "2").([]any); len(got) != 2 || got[0] == got[1] {
		t.Fatalf("ZRANDMEMBER positive=%v", got)
	}
	if got := c.do(t, "ZRANDMEMBER", "zr", "-5").([]any); len(got) != 5 {
		t.Fatalf("ZRANDMEMBER negative=%v", got)
	}
	if got := c.do(t, "ZRANDMEMBER", "zr"); got != "a" && got != "b" && got != "c" {
		t.Fatalf("ZRANDMEMBER single=%v", got)
	}
}

func TestRedisGeoStoreAndBymember(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	c := dialRESP(t, srv.Addr())
	c.do(t, "GEOADD", "sicily", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania", "13.5", "38.2", "Other")
	if got := c.do(t, "GEOSEARCHSTORE", "gsdest", "sicily", "FROMMEMBER", "Palermo", "BYRADIUS", "200", "km", "ASC"); got != int64(3) {
		t.Fatalf("GEOSEARCHSTORE=%v", got)
	}
	members := c.do(t, "ZRANGE", "gsdest", "0", "-1").([]any)
	if len(members) != 3 || members[0] != "Palermo" {
		t.Fatalf("GEOSEARCHSTORE members=%v", members)
	}
	if got := c.do(t, "GEOSEARCHSTORE", "gddest", "sicily", "FROMMEMBER", "Palermo", "BYRADIUS", "200", "km", "STOREDIST"); got != int64(3) {
		t.Fatalf("GEOSEARCHSTORE STOREDIST=%v", got)
	}
	if sc := c.do(t, "ZSCORE", "gddest", "Palermo"); sc != "0" && sc != "0.0000" {
		t.Fatalf("GEOSEARCHSTORE STOREDIST score=%v", sc)
	}
	if got := c.do(t, "GEORADIUS", "sicily", "13.361389", "38.115556", "200", "km", "STORE", "grdest"); got != int64(3) {
		t.Fatalf("GEORADIUS STORE=%v", got)
	}
	if got := c.do(t, "GEORADIUSBYMEMBER", "sicily", "Palermo", "200", "km", "STORE", "gbdest"); got != int64(3) {
		t.Fatalf("GEORADIUSBYMEMBER STORE=%v", got)
	}
	if _, ok := c.do(t, "GEORADIUSBYMEMBER_RO", "sicily", "Palermo", "200", "km", "STORE", "x").(respErr); !ok {
		t.Fatal("GEORADIUSBYMEMBER_RO STORE should error")
	}
}

func TestRedisBlockingListAndZSetCommands(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	c1 := dialRESP(t, srv.Addr())
	c2 := dialRESP(t, srv.Addr())

	// BLPOP timeout.
	start := time.Now()
	if got := c1.do(t, "BLPOP", "missing-list", "0.05"); got != nil {
		t.Fatalf("BLPOP timeout=%v", got)
	}
	if time.Since(start) < 30*time.Millisecond {
		t.Fatal("BLPOP returned before timeout")
	}
	// BLPOP awakened by another client's RPUSH.
	if err := c1.send("BLPOP", "bk", "2"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	c2.do(t, "RPUSH", "bk", "hello")
	got, err := c1.readVal()
	if err != nil {
		t.Fatal(err)
	}
	arr, ok := got.([]any)
	if !ok || len(arr) != 2 || arr[0] != "bk" || arr[1] != "hello" {
		t.Fatalf("BLPOP woken=%v", got)
	}
	// BLMOVE.
	if err := c1.send("BLMOVE", "src", "dst", "LEFT", "RIGHT", "2"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	c2.do(t, "RPUSH", "src", "moved")
	if got, err := c1.readVal(); err != nil || got != "moved" {
		t.Fatalf("BLMOVE=%v err=%v", got, err)
	}
	if got := c2.do(t, "LRANGE", "dst", "0", "-1").([]any); len(got) != 1 || got[0] != "moved" {
		t.Fatalf("BLMOVE dst=%v", got)
	}
	// BLMPOP immediate and timeout.
	c1.do(t, "RPUSH", "bl", "a", "b")
	bmp := c1.do(t, "BLMPOP", "0", "1", "bl", "LEFT", "COUNT", "2").([]any)
	if len(bmp) != 2 || bmp[0] != "bl" {
		t.Fatalf("BLMPOP=%v", bmp)
	}
	if got := c1.do(t, "BLMPOP", "0.05", "1", "none", "LEFT"); got != nil {
		t.Fatalf("BLMPOP timeout=%v", got)
	}
	// BZPOPMIN and BZMPOP.
	c1.do(t, "ZADD", "bz", "1", "a", "2", "b")
	zb := c1.do(t, "BZPOPMIN", "bz", "1").([]any)
	if len(zb) != 3 || zb[0] != "bz" || zb[1] != "a" || zb[2] != "1" {
		t.Fatalf("BZPOPMIN=%v", zb)
	}
	bzm := c1.do(t, "BZMPOP", "0", "1", "bz", "MAX", "COUNT", "1").([]any)
	if len(bzm) != 2 || bzm[0] != "bz" {
		t.Fatalf("BZMPOP=%v", bzm)
	}
	c1.do(t, "RPUSH", "lm", "x", "y")
	lmp := c1.do(t, "LMPOP", "1", "lm", "RIGHT", "COUNT", "5").([]any)
	if len(lmp) != 2 || lmp[0] != "lm" {
		t.Fatalf("LMPOP=%v", lmp)
	}
}

func TestClusterTopologyReshardingAndFailover(t *testing.T) {
	// Use a small sleep for cluster peer rounds when needed by the protocol.
	_ = time.Second
	srvA, _, _ := startRedisTestServer(t, 0, 0)
	srvB, _, _ := startRedisTestServer(t, 0, 0)
	cA := dialRESP(t, srvA.Addr())
	cB := dialRESP(t, srvB.Addr())
	_, portB, _ := strings.Cut(srvB.Addr(), ":")
	_, portA, _ := strings.Cut(srvA.Addr(), ":")
	if got := cA.do(t, "CLUSTER", "MEET", "127.0.0.1", portB); got != "OK" {
		t.Fatalf("MEET A->B=%v", got)
	}
	if got := cB.do(t, "CLUSTER", "MEET", "127.0.0.1", portA); got != "OK" {
		t.Fatalf("MEET B->A=%v", got)
	}
	idA := cA.do(t, "CLUSTER", "MYID").(string)
	idB := cB.do(t, "CLUSTER", "MYID").(string)
	if got := cA.do(t, "CLUSTER", "ADDSLOTSRANGE", "0", "8191"); got != "OK" {
		t.Fatalf("A addslots failed: %v", got)
	}
	if got := cB.do(t, "CLUSTER", "ADDSLOTSRANGE", "8192", "16383"); got != "OK" {
		t.Fatalf("B addslots failed: %v", got)
	}
	// Sync topology through NODES refresh.
	nodesA := cA.do(t, "CLUSTER", "NODES").(string)
	if !strings.Contains(nodesA, idB) || !strings.Contains(nodesA, "myself") {
		t.Fatalf("cluster nodes A missing peer/myself: %q", nodesA)
	}
	// Key with slot in B's range ("foo" maps to 12182).
	if sl := clusterKeySlot([]byte("foo")); sl < 8192 {
		t.Fatalf("test assumption failed: foo slot %d", sl)
	}
	// Find a key owned by A.
	keyA := ""
	for i := 0; i < 10000; i++ {
		k := fmt.Sprintf("a-key-%d", i)
		if clusterKeySlot([]byte(k)) < 8192 {
			keyA = k
			break
		}
	}
	if keyA == "" {
		t.Fatal("could not find key in A slot range")
	}
	if got := cA.do(t, "GET", keyA); got != nil {
		t.Fatalf("GET A-owned key=%v", got)
	}
	moved, ok := cA.do(t, "GET", "foo").(respErr)
	if !ok || !strings.HasPrefix(string(moved), fmt.Sprintf("MOVED %d ", clusterKeySlot([]byte("foo")))) {
		t.Fatalf("expected MOVED for B-owned key, got %v", moved)
	}
	if !strings.Contains(string(moved), srvB.Addr()) {
		t.Fatalf("MOVED target=%q want %q", moved, srvB.Addr())
	}
	if got := cB.do(t, "GET", "foo"); got != nil {
		t.Fatalf("GET on owner=%v", got)
	}
	if _, ok := cA.do(t, "MGET", keyA, "foo").(respErr); !ok {
		t.Fatal("expected CROSSSLOT error")
	}
	slots := cA.do(t, "CLUSTER", "SLOTS").([]any)
	if len(slots) != 2 {
		t.Fatalf("CLUSTER SLOTS len=%d (%v)", len(slots), slots)
	}
	shards := cA.do(t, "CLUSTER", "SHARDS").([]any)
	if len(shards) != 2 {
		t.Fatalf("CLUSTER SHARDS len=%d", len(shards))
	}
	// Resharding slot for key "foo": migrate B -> A? Actually foo is owned by B (target A) or
	// migrate from B to A to exercise MIGRATING/IMPORTING.
	slot := clusterKeySlot([]byte("foo"))
	cA.do(t, "CLUSTER", "SETSLOT", fmt.Sprint(slot), "IMPORTING", idB)
	cB.do(t, "CLUSTER", "SETSLOT", fmt.Sprint(slot), "MIGRATING", idA)
	if ask, ok := cB.do(t, "GET", "foo").(respErr); !ok || !strings.HasPrefix(string(ask), "ASK ") {
		// key does not exist on B; migration source responds ASK
		t.Fatalf("migrating source missing key expected ASK, got %v", ask)
	}
	expectSimple(t, cA.do(t, "ASKING"), "OK")
	if got := cA.do(t, "GET", "foo"); got != nil {
		t.Fatalf("ASKING target GET=%v", got)
	}
	expectSimple(t, cA.do(t, "ASKING"), "OK")
	expectSimple(t, cA.do(t, "SET", "foo", "migrated"), "OK")
	cB.do(t, "CLUSTER", "SETSLOT", fmt.Sprint(slot), "NODE", idA)
	cA.do(t, "CLUSTER", "SETSLOT", fmt.Sprint(slot), "NODE", idA)
	if got := cB.do(t, "GET", "foo"); got != nil {
		// now owned by A: B must redirect MOVED
		if _, ok := got.(respErr); !ok {
			t.Fatalf("B after resharding got %v", got)
		}
	}
	if got := cA.do(t, "GET", "foo"); got != "migrated" {
		t.Fatalf("A after resharding GET=%v", got)
	}
}

func TestClusterFailoverPromotesReplica(t *testing.T) {
	srvA, _, _ := startRedisTestServer(t, 0, 0)
	srvB, _, _ := startRedisTestServer(t, 0, 0)
	cA := dialRESP(t, srvA.Addr())
	cB := dialRESP(t, srvB.Addr())
	_, portB, _ := strings.Cut(srvB.Addr(), ":")
	_, portA, _ := strings.Cut(srvA.Addr(), ":")
	cA.do(t, "CLUSTER", "ADDSLOTS", "0")
	cA.do(t, "CLUSTER", "MEET", "127.0.0.1", portB)
	cB.do(t, "CLUSTER", "MEET", "127.0.0.1", portA)
	idA := cA.do(t, "CLUSTER", "MYID").(string)
	idB := cB.do(t, "CLUSTER", "MYID").(string)
	// Ensure B learned A's slot from peer topology.
	cB.do(t, "CLUSTER", "NODES")
	if got := cB.do(t, "CLUSTER", "REPLICATE", idA); got != "OK" {
		t.Fatalf("CLUSTER REPLICATE=%v", got)
	}
	if got := cB.do(t, "CLUSTER", "FAILOVER"); got != "OK" {
		t.Fatalf("CLUSTER FAILOVER=%v", got)
	}
	slotsB := cB.do(t, "CLUSTER", "SLOTS").([]any)
	if len(slotsB) != 1 {
		t.Fatalf("after failover B slots=%v", slotsB)
	}
	nodesB := cB.do(t, "CLUSTER", "NODES").(string)
	if !strings.Contains(nodesB, idB) || !strings.Contains(nodesB, idA) || !strings.Contains(nodesB, "slave") {
		t.Fatalf("after failover nodes=%q", nodesB)
	}
}
