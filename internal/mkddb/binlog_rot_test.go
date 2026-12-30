package mkddb

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"
)

func TestBinlogEncodingRoundTripFixedTypes(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE bt (
		id BIGINT PRIMARY KEY,
		ti TINYINT, si SMALLINT, mi MEDIUMINT, i INT, bi BIGINT, ui BIGINT UNSIGNED,
		f FLOAT, d DOUBLE, dec1 DECIMAL(10,2), dec2 DECIMAL(18,4),
		c CHAR(8), v VARCHAR(20), b VARBINARY(300),
		dt DATETIME(3), tm TIME(2), da DATE, y YEAR
	)`)
	mustExec(t, db, `INSERT INTO bt VALUES (1, -5, -300, -70000, -2000000000, -9000000000000, 18446744073709551615,
		1.5, -2.25, 12345678.90, 123456789012.3456,
		'abc', 'hello', ?, '2024-02-29 12:34:56.789', '-12:34:56.12', '2024-02-29', 2024)`, []byte{0x01, 0x02, 0x03, 0x04})
	mustExec(t, db, `UPDATE bt SET v = 'world', dec1 = -12.34 WHERE id = 1`)
	mustExec(t, db, `DELETE FROM bt WHERE id = 1`)

	entries, err := readBinlogEntriesFromFile(db.dir, db.currentBinlogFile())
	if err != nil {
		t.Fatal(err)
	}
	builder := db.newBinlogBuilderFor(db.currentBinlogFile(), true)
	dec := newBinlogStreamDecoder()
	dec.checksumAlg = 1
	cache := map[string][]mysqlRowCol{}
	_ = builder.initialEvents(db.currentBinlogFile(), uint32(time.Now().Unix()))
	var ops []string
	var insertVals, updateBefore, updateAfter, deleteBefore []any
	var tm *mysqlTableMap
	for _, e := range entries {
		if len(e.Rows) == 0 {
			continue
		}
		for _, ev := range builder.eventsForEntry(e, uint32(e.TS), cache) {
			dev, changes, derr := dec.DecodeForReplica(ev.data)
			if derr != nil {
				t.Fatalf("decode event type %d: %v", ev.typ, derr)
			}
			if dev.Typ == evTableMap {
				if m := dec.tables[func() uint32 {
					var id uint32
					for i := 0; i < 6; i++ {
						id |= uint32(dev.Payload[i]) << (8 * uint(i))
					}
					return id
				}()]; m != nil {
					tm = m
				}
			}
			for _, ch := range changes {
				ops = append(ops, ch.Op)
				switch ch.Op {
				case "insert":
					insertVals = ch.After.Vals
				case "update":
					updateBefore = ch.Before.Vals
					updateAfter = ch.After.Vals
				case "delete":
					deleteBefore = ch.Before.Vals
				}
			}
		}
	}
	if strings.Join(ops, ",") != "insert,update,delete" {
		t.Fatalf("ops=%v", ops)
	}
	if tm == nil || len(tm.Cols) != 18 {
		t.Fatalf("table map=%+v", tm)
	}
	if tm.Cols[13].MaxLen != 300 || tm.Cols[11].MaxLen != 32 || tm.Cols[12].MaxLen != 80 {
		t.Fatalf("string metadata max lens: b=%d c=%d v=%d", tm.Cols[13].MaxLen, tm.Cols[11].MaxLen, tm.Cols[12].MaxLen)
	}
	if !tm.Cols[6].Unsigned || !tm.Cols[17].Unsigned || tm.Cols[5].Unsigned {
		t.Fatalf("signedness flags: ui=%v y=%v bi=%v", tm.Cols[6].Unsigned, tm.Cols[17].Unsigned, tm.Cols[5].Unsigned)
	}
	if tm.Cols[9].Precision != 10 || tm.Cols[9].Scale != 2 || tm.Cols[10].Precision != 18 || tm.Cols[10].Scale != 4 {
		t.Fatalf("decimal metadata dec1=%+v dec2=%+v", tm.Cols[9], tm.Cols[10])
	}
	if tm.Cols[14].Fsp != 3 || tm.Cols[15].Fsp != 2 {
		t.Fatalf("fsp metadata dt=%d tm=%d", tm.Cols[14].Fsp, tm.Cols[15].Fsp)
	}
	checkStr := func(idx int, got any, want string) {
		t.Helper()
		if stringifyForTest(got) != want {
			t.Errorf("col %d = %q want %q", idx, stringifyForTest(got), want)
		}
	}
	checkStr(0, insertVals[0], "1")
	checkStr(1, insertVals[1], "-5")
	checkStr(2, insertVals[2], "-300")
	checkStr(3, insertVals[3], "-70000")
	checkStr(4, insertVals[4], "-2000000000")
	checkStr(5, insertVals[5], "-9000000000000")
	if u, ok := insertVals[6].(uint64); !ok || u != 18446744073709551615 {
		t.Errorf("bigint unsigned=%v (%T)", insertVals[6], insertVals[6])
	}
	if f, ok := insertVals[7].(float64); !ok || f != 1.5 {
		t.Errorf("float=%v", insertVals[7])
	}
	if f, ok := insertVals[8].(float64); !ok || f != -2.25 {
		t.Errorf("double=%v", insertVals[8])
	}
	checkStr(9, insertVals[9], "12345678.90")
	checkStr(10, insertVals[10], "123456789012.3456")
	checkStr(11, insertVals[11], "abc")
	checkStr(12, insertVals[12], "hello")
	if b, ok := insertVals[13].([]byte); !ok || len(b) != 4 || b[0] != 1 || b[3] != 4 {
		t.Errorf("varbinary=%#v", insertVals[13])
	}
	checkStr(14, insertVals[14], "2024-02-29 12:34:56.789")
	checkStr(15, insertVals[15], "-12:34:56.12")
	checkStr(16, insertVals[16], "2024-02-29")
	if s2014, ok := insertVals[17].(int64); !ok || s2014 != 2024 {
		t.Errorf("year=%v (%T)", insertVals[17], insertVals[17])
	}
	checkStr(12, updateBefore[12], "hello")
	checkStr(12, updateAfter[12], "world")
	checkStr(12, deleteBefore[12], "world")
	checkStr(9, deleteBefore[9], "-12.34")
}

func TestBinlogRotationChecksumGTIDAndAdminSQL(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `SET GLOBAL max_binlog_size = 4096`)
	mustExec(t, db, `CREATE TABLE rot_t (id BIGINT PRIMARY KEY, v INT)`)
	for i := 1; i <= 40; i++ {
		mustExec(t, db, `INSERT INTO rot_t VALUES (?, ?)`, i, i*10)
	}
	files, cur := db.binlogFileListSnapshot()
	if len(files) < 2 {
		t.Fatalf("expected binlog rotation, files=%v", files)
	}
	if cur == files[0] {
		t.Fatalf("current file %s should be latest %v", cur, files)
	}
	rs := testQuery(t, db, `SHOW BINARY LOGS`)
	if len(rs.Rows) != len(files) || len(rs.Columns) != 3 {
		t.Fatalf("show binary logs rows=%d cols=%v files=%v", len(rs.Rows), rs.Columns, files)
	}
	ms := testQuery(t, db, `SHOW MASTER STATUS`)
	if len(ms.Rows) != 1 || ms.Rows[0][0] != cur {
		t.Fatalf("master status=%v cur=%s", ms.Rows, cur)
	}
	if asI64(t, ms.Rows[0][1]) <= 4 {
		t.Fatalf("master position=%v", ms.Rows[0][1])
	}
	if !strings.Contains(asText(ms.Rows[0][4]), ":") {
		t.Fatalf("executed gtid set=%v", ms.Rows[0][4])
	}
	// SHOW BINLOG EVENTS on the first file includes event types.
	evs := testQuery(t, db, `SHOW BINLOG EVENTS IN '`+files[0]+`' LIMIT 20`)
	if len(evs.Rows) == 0 {
		t.Fatalf("no binlog events in %s", files[0])
	}
	seen := map[string]bool{}
	for _, r := range evs.Rows {
		seen[asText(r[2])] = true
	}
	for _, want := range []string{"Rotate", "Format_desc", "Gtid"} {
		if !seen[want] {
			t.Fatalf("missing %s in SHOW BINLOG EVENTS types=%v", want, seen)
		}
	}
	// FLUSH BINARY LOGS rotates to a new file.
	mustExec(t, db, `FLUSH BINARY LOGS`)
	files2, cur2 := db.binlogFileListSnapshot()
	if len(files2) != len(files)+1 || cur2 == cur {
		t.Fatalf("flush rotation files=%v cur=%s", files2, cur2)
	}
	// binlog_checksum toggle and invalid value.
	mustExec(t, db, `SET GLOBAL binlog_checksum = 'NONE'`)
	if db.binlogChecksumEnabled() {
		t.Fatal("checksum should be disabled")
	}
	mustExec(t, db, `INSERT INTO rot_t VALUES (100, 1000)`)
	if _, err := db.Exec(`SET GLOBAL binlog_checksum = 'BOGUS'`); err == nil {
		t.Fatal("expected invalid binlog_checksum error")
	} else if !strings.Contains(err.Error(), "1231") && !strings.Contains(err.Error(), "can't be set") {
		t.Fatalf("unexpected error: %v", err)
	}
	mustExec(t, db, `SET GLOBAL binlog_checksum = 'CRC32'`)
	// GTID_NEXT override is honored for one transaction then resets.
	uuid := db.core.serverUUID
	gtidTarget := uuid + ":500"
	mustExec(t, db, "SET GTID_NEXT='"+gtidTarget+"'")
	mustExec(t, db, `INSERT INTO rot_t VALUES (101, 1010)`)
	entries, err := readBinlogEntriesFromFile(db.dir, db.currentBinlogFile())
	if err != nil || len(entries) == 0 {
		t.Fatalf("read entries err=%v", err)
	}
	if entries[len(entries)-1].GTID != gtidTarget {
		t.Fatalf("gtid_next entry=%s want %s", entries[len(entries)-1].GTID, gtidTarget)
	}
	mustExec(t, db, `INSERT INTO rot_t VALUES (102, 1020)`)
	entries, _ = readBinlogEntriesFromFile(db.dir, db.currentBinlogFile())
	if entries[len(entries)-1].GTID == gtidTarget {
		t.Fatalf("gtid_next did not reset after transaction")
	}
	// PURGE BINARY LOGS TO removes older files and records gtid_purged.
	before, _ := db.binlogFileListSnapshot()
	mustExec(t, db, `PURGE BINARY LOGS TO '`+before[1]+`'`)
	after, _ := db.binlogFileListSnapshot()
	if len(after) >= len(before) || after[0] != before[1] {
		t.Fatalf("purge before=%v after=%v", before, after)
	}
	gs := testQuery(t, db, `SELECT @@gtid_purged`)
	if asText(gs.Rows[0][0]) == "" {
		t.Fatalf("gtid_purged should record purged transactions")
	}
	// RESET MASTER resets binlog state and executed GTID set.
	mustExec(t, db, `RESET MASTER`)
	files3, cur3 := db.binlogFileListSnapshot()
	if len(files3) != 1 || files3[0] != binlogDefaultFile || cur3 != binlogDefaultFile {
		t.Fatalf("reset master files=%v cur=%s", files3, cur3)
	}
	ms = testQuery(t, db, `SHOW MASTER STATUS`)
	if asText(ms.Rows[0][4]) != "" {
		t.Fatalf("executed gtid set after reset=%v", ms.Rows[0][4])
	}
}

func asText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return strings.TrimSpace(stringifyForTest(v))
	}
}

func decodeBase64Row(t *testing.T, s string) []byte {
	t.Helper()
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
