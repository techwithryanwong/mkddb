package mkddb

import (
	"encoding/binary"
	"encoding/hex"
	"hash/crc32"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestGTIDSetParsingAndSIDPayload(t *testing.T) {
	g, err := parseGTIDSet("aaaaaaaa-1111-2222-3333-444444444444:1-5:7,bbbbbbbb-1111-2222-3333-444444444444:3")
	if err != nil {
		t.Fatal(err)
	}
	if got := g.String(); got != "aaaaaaaa-1111-2222-3333-444444444444:1-5:7,bbbbbbbb-1111-2222-3333-444444444444:3" {
		t.Fatalf("canonical=%s", got)
	}
	g.addInterval("aaaaaaaa-1111-2222-3333-444444444444", 6, 8)
	if got := g.String(); got != "aaaaaaaa-1111-2222-3333-444444444444:1-8,bbbbbbbb-1111-2222-3333-444444444444:3" {
		t.Fatalf("merged=%s", got)
	}
	if !g.containsGTID("aaaaaaaa-1111-2222-3333-444444444444:6") || g.containsGTID("aaaaaaaa-1111-2222-3333-444444444444:9") {
		t.Fatalf("contains mismatch")
	}
	payload := g.gtidPayloadSIDs()
	back, err := parseGTIDPayloadSIDs(payload)
	if err != nil {
		t.Fatal(err)
	}
	if back.String() != g.String() {
		t.Fatalf("SID roundtrip=%s want %s", back.String(), g.String())
	}
	sub := g.subtract(mustParseGTIDSet(t, "aaaaaaaa-1111-2222-3333-444444444444:3-5"))
	if sub.String() != "aaaaaaaa-1111-2222-3333-444444444444:1-2:6-8,bbbbbbbb-1111-2222-3333-444444444444:3" {
		t.Fatalf("subtract=%s", sub.String())
	}
	empty, err := parseGTIDSet("")
	if err != nil || !empty.isEmpty() {
		t.Fatalf("empty parse=%v err=%v", empty, err)
	}
}

func mustParseGTIDSet(t *testing.T, s string) *gtidSet {
	t.Helper()
	g, err := parseGTIDSet(s)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestDecodeRealMySQL84TableMapAndRow(t *testing.T) {
	// Captured from MySQL 8.4.13 binlog (binprobe.t) for a table with columns:
	// id INT PK, c CHAR(8), v VARCHAR(16), b VARBINARY(4), d DATE,
	// dt DATETIME(3), tm TIME(2), ts TIMESTAMP, dec1 DECIMAL(10,2),
	// dec2 DECIMAL(18,4), ui INT UNSIGNED, y YEAR, f FLOAT, db DOUBLE.
	tmHex := "f961316b130100000057000000a4040400000084010000000001000862696e70726f6265000174000e03fe0f0f0a121311f6f6030d04050ffe20400004000302000a0212040408fe3f0101180205fcff00023f8c1928df"
	rowHex := "f961316b1e01000000680000000c0504000000840100000000010002000effff000001000000036162630568656c6c6f0201025dd00f99b2bac8b81ed27f3747f465e079f080bc614e5a80007b1b3a0c140d8000286bee7c0000c03f000000000000024092417cf2"
	tmRaw, _ := hex.DecodeString(tmHex)
	rowRaw, _ := hex.DecodeString(rowHex)
	dec := newBinlogStreamDecoder()
	dec.checksumAlg = 1
	ev, _, err := dec.DecodeForReplica(tmRaw)
	if err != nil {
		t.Fatalf("table map decode: %v", err)
	}
	_ = ev
	var tm *mysqlTableMap
	for _, m := range dec.tables {
		if m.Table == "t" && m.DB == "binprobe" {
			tm = m
		}
	}
	if tm == nil {
		t.Fatalf("table map not found in cache: %v", dec.tables)
	}
	if len(tm.Cols) != 14 {
		t.Fatalf("cols=%d", len(tm.Cols))
	}
	if tm.Cols[1].MaxLen != 32 || tm.Cols[2].MaxLen != 64 || tm.Cols[3].MaxLen != 4 {
		t.Fatalf("string metadata: c=%d v=%d b=%d", tm.Cols[1].MaxLen, tm.Cols[2].MaxLen, tm.Cols[3].MaxLen)
	}
	if !tm.Cols[10].Unsigned || tm.Cols[0].Unsigned {
		t.Fatalf("signedness: ui=%v id=%v", tm.Cols[10].Unsigned, tm.Cols[0].Unsigned)
	}
	if tm.Cols[5].Fsp != 3 || tm.Cols[6].Fsp != 2 {
		t.Fatalf("fsp metadata: dt=%d tm=%d", tm.Cols[5].Fsp, tm.Cols[6].Fsp)
	}
	if tm.Cols[8].Precision != 10 || tm.Cols[8].Scale != 2 || tm.Cols[9].Precision != 18 || tm.Cols[9].Scale != 4 {
		t.Fatalf("decimal metadata: %+v %+v", tm.Cols[8], tm.Cols[9])
	}
	_, changes, err := dec.DecodeForReplica(rowRaw)
	if err != nil {
		t.Fatalf("row decode: %v", err)
	}
	if len(changes) != 1 || changes[0].Op != "insert" || changes[0].After == nil {
		t.Fatalf("changes=%+v", changes)
	}
	vals := changes[0].After.Vals
	checks := map[int]string{
		0: "1", 1: "abc", 2: "hello", 4: "2024-02-29",
		5: "2024-02-29 12:34:56.789", 6: "-12:34:56.12",
		8: "12345678.90", 9: "123456789012.3456",
	}
	for i, want := range checks {
		if got := stringifyForTest(vals[i]); got != want {
			t.Errorf("column %d = %q want %q", i, got, want)
		}
	}
	if b, ok := vals[3].([]byte); !ok || len(b) != 2 || b[0] != 1 || b[1] != 2 {
		t.Errorf("varbinary=%#v", vals[3])
	}
	if asI64(t, vals[10]) != 4000000000 || asI64(t, vals[11]) != 2024 {
		t.Errorf("unsigned/year=%v %v", vals[10], vals[11])
	}
	if f, ok := vals[12].(float64); !ok || f != 1.5 {
		t.Errorf("float=%v", vals[12])
	}
	if f, ok := vals[13].(float64); !ok || f != 2.25 {
		t.Errorf("double=%v", vals[13])
	}
}

func stringifyForTest(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case []byte:
		return string(x)
	default:
		return ""
	}
}

var _ = crc32.ChecksumIEEE
var _ = binary.LittleEndian
var _ = os.Stat
var _ = time.Now
