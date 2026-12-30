package rediswire

import (
	"math"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRedisBitmapsHyperLogLogAndGeo(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 256, 4096)
	c := dialRESP(t, srv.Addr())

	// Bitmaps.
	if got := c.do(t, "SETBIT", "bmp", "7", "1"); got != int64(0) {
		t.Fatalf("SETBIT first=%v", got)
	}
	if got := c.do(t, "SETBIT", "bmp", "7", "0"); got != int64(1) {
		t.Fatalf("SETBIT repeat=%v", got)
	}
	c.do(t, "SETBIT", "bmp", "1", "1")
	c.do(t, "SETBIT", "bmp", "15", "1")
	if got := c.do(t, "GETBIT", "bmp", "1"); got != int64(1) {
		t.Fatalf("GETBIT=%v", got)
	}
	if got := c.do(t, "BITCOUNT", "bmp"); got != int64(2) {
		t.Fatalf("BITCOUNT=%v", got)
	}
	if got := c.do(t, "BITPOS", "bmp", "1"); got != int64(1) {
		t.Fatalf("BITPOS=%v", got)
	}
	c.do(t, "SETBIT", "bmp2", "0", "1")
	if got := c.do(t, "BITOP", "OR", "bdest", "bmp", "bmp2"); got != int64(2) {
		t.Fatalf("BITOP length=%v", got)
	}
	if got := c.do(t, "BITCOUNT", "bdest"); got != int64(3) {
		t.Fatalf("BITOP count=%v", got)
	}

	// HyperLogLog.
	if got := c.do(t, "PFADD", "hll", "a", "b", "c"); got != int64(1) {
		t.Fatalf("PFADD=%v", got)
	}
	if got := c.do(t, "PFADD", "hll", "b"); got != int64(0) {
		t.Fatalf("PFADD existing=%v", got)
	}
	if got := c.do(t, "PFADD", "hll2", "c", "d"); got != int64(1) {
		t.Fatalf("PFADD hll2=%v", got)
	}
	if got := c.do(t, "PFCOUNT", "hll"); got != int64(3) {
		t.Fatalf("PFCOUNT=%v", got)
	}
	expectSimple(t, c.do(t, "PFMERGE", "hll3", "hll", "hll2"), "OK")
	if got := c.do(t, "PFCOUNT", "hll3"); got != int64(4) {
		t.Fatalf("PFMERGE count=%v", got)
	}
	if got := c.do(t, "TYPE", "hll3"); got != "string" {
		t.Fatalf("HLL TYPE=%v", got)
	}

	// Geo.
	if got := c.do(t, "GEOADD", "sicily", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania"); got != int64(2) {
		t.Fatalf("GEOADD=%v", got)
	}
	dist := c.do(t, "GEODIST", "sicily", "Palermo", "Catania", "km")
	distStr, ok := dist.(string)
	if !ok {
		t.Fatalf("GEODIST=%T %v", dist, dist)
	}
	dv, err := strconv.ParseFloat(distStr, 64)
	if err != nil || math.Abs(dv-166.27) > 1.5 {
		t.Fatalf("GEODIST=%v (want ~166.27 km)", dist)
	}
	pos, ok := c.do(t, "GEOPOS", "sicily", "Palermo").([]any)
	if !ok || len(pos) != 1 {
		t.Fatalf("GEOPOS=%v", pos)
	}
	coord, ok := pos[0].([]any)
	if !ok || len(coord) != 2 {
		t.Fatalf("GEOPOS point=%v", pos[0])
	}
	lon, _ := strconv.ParseFloat(coord[0].(string), 64)
	lat, _ := strconv.ParseFloat(coord[1].(string), 64)
	if math.Abs(lon-13.361389) > 0.001 || math.Abs(lat-38.115556) > 0.001 {
		t.Fatalf("GEOPOS coords=%s,%s", coord[0], coord[1])
	}
	gh := c.do(t, "GEOHASH", "sicily", "Palermo")
	arr, ok := gh.([]any)
	if !ok || len(arr) != 1 || len(arr[0].(string)) != 11 {
		t.Fatalf("GEOHASH=%v", gh)
	}
	search, ok := c.do(t, "GEOSEARCH", "sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC").([]any)
	if !ok || len(search) != 2 || search[0] != "Catania" || search[1] != "Palermo" {
		t.Fatalf("GEOSEARCH=%v", search)
	}
	box, ok := c.do(t, "GEOSEARCH", "sicily", "FROMLONLAT", "15", "37", "BYBOX", "400", "400", "km", "WITHDIST").([]any)
	if !ok || len(box) == 0 {
		t.Fatalf("GEOSEARCH BOX=%v", box)
	}
}

func TestRedisSlowlogCommandStatsClientAndMonitor(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	c := dialRESP(t, srv.Addr())
	expectSimple(t, c.do(t, "CONFIG", "SET", "slowlog-log-slower-than", "0"), "OK")
	c.do(t, "SET", "slk", "v")
	if got, ok := c.do(t, "SLOWLOG", "LEN").(int64); !ok || got < 1 {
		t.Fatalf("SLOWLOG LEN=%v", got)
	}
	entries, ok := c.do(t, "SLOWLOG", "GET", "5").([]any)
	if !ok || len(entries) == 0 {
		t.Fatalf("SLOWLOG GET=%v", entries)
	}
	entry, ok := entries[0].([]any)
	if !ok || len(entry) != 6 {
		t.Fatalf("SLOWLOG entry=%v", entry)
	}
	args, ok := entry[3].([]any)
	if !ok || len(args) == 0 {
		t.Fatalf("SLOWLOG entry args=%v", entry[3])
	}
	if got := c.do(t, "SLOWLOG", "RESET"); got != "OK" {
		t.Fatalf("SLOWLOG RESET=%v", got)
	}
	if got := c.do(t, "SLOWLOG", "LEN"); got != int64(0) {
		t.Fatalf("SLOWLOG LEN after reset=%v", got)
	}

	info, ok := c.do(t, "INFO").(string)
	if !ok || !strings.Contains(info, "# Commandstats") || !strings.Contains(info, "cmdstat_set:calls=") {
		t.Fatalf("INFO missing commandstats: %q", info)
	}
	cs, ok := c.do(t, "INFO", "commandstats").(string)
	if !ok || strings.Contains(cs, "# Server") || !strings.Contains(cs, "cmdstat_set") {
		t.Fatalf("INFO commandstats=%q", cs)
	}

	list, ok := c.do(t, "CLIENT", "LIST").(string)
	if !ok || !strings.Contains(list, "id=") || !strings.Contains(list, "cmd=client") {
		t.Fatalf("CLIENT LIST=%q", list)
	}

	mon := dialRESP(t, srv.Addr())
	expectSimple(t, mon.do(t, "MONITOR"), "OK")
	time.Sleep(20 * time.Millisecond)
	c.do(t, "SET", "monkey", "1")
	done := make(chan any, 1)
	go func() {
		v, _ := mon.readVal()
		done <- v
	}()
	select {
	case v := <-done:
		line, _ := v.(string)
		if !strings.Contains(line, "\"SET\"") || !strings.Contains(line, "\"monkey\"") {
			t.Fatalf("MONITOR line=%q", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("MONITOR did not receive command")
	}
}
