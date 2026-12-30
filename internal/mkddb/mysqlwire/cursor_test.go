package mysqlwire

import (
	"encoding/binary"
	"net"
	"testing"
	"time"
)

func TestWireServerCursorExecuteFetch(t *testing.T) {
	srv, db := startRawTestServer(t)
	if _, err := db.Exec(`CREATE TABLE cursor_t (id BIGINT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO cursor_t VALUES (1,10),(2,20),(3,30),(4,40),(5,50)`); err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pc := rawHandshake(t, conn)
	read := func() []byte {
		t.Helper()
		_, p, err := pc.readPacket()
		if err != nil {
			t.Fatalf("read packet: %v", err)
		}
		return p
	}

	sql := `SELECT id, v FROM cursor_t ORDER BY id`
	if err := pc.writePacket(0, append([]byte{comStmtPrepare}, []byte(sql)...)); err != nil {
		t.Fatal(err)
	}
	prep := read()
	if len(prep) < 9 || prep[0] != 0x00 {
		t.Fatalf("prepare response: %v", prep)
	}
	stmtID := binary.LittleEndian.Uint32(prep[1:5])
	numCols := int(binary.LittleEndian.Uint16(prep[5:7]))
	numParams := int(binary.LittleEndian.Uint16(prep[7:9]))
	if numCols != 2 || numParams != 0 {
		t.Fatalf("prepare counts cols=%d params=%d", numCols, numParams)
	}
	if numParams > 0 {
		for i := 0; i < numParams+1; i++ {
			read()
		}
	}
	for i := 0; i < numCols+1; i++ {
		read()
	}

	// COM_STMT_EXECUTE with CURSOR_TYPE_READ_ONLY opens a cursor: result metadata
	// only, plus EOF carrying SERVER_STATUS_CURSOR_EXISTS.
	data := make([]byte, 9)
	binary.LittleEndian.PutUint32(data[0:4], stmtID)
	data[4] = 0x01 // CURSOR_TYPE_READ_ONLY
	binary.LittleEndian.PutUint32(data[5:9], 1)
	if err := pc.writePacket(0, append([]byte{comStmtExecute}, data...)); err != nil {
		t.Fatal(err)
	}
	colCount := read()
	if len(colCount) == 0 || colCount[0] != 2 {
		t.Fatalf("cursor metadata column count=%v", colCount)
	}
	for i := 0; i < numCols; i++ {
		read()
	}
	eof := read()
	if len(eof) < 5 || eof[0] != 0xfe || binary.LittleEndian.Uint16(eof[3:5])&serverStatusCursorExists == 0 {
		t.Fatalf("cursor open EOF=%v", eof)
	}

	fetch := func(n uint32) ([][]byte, uint16) {
		t.Helper()
		payload := make([]byte, 9)
		payload[0] = comStmtFetch
		binary.LittleEndian.PutUint32(payload[1:5], stmtID)
		binary.LittleEndian.PutUint32(payload[5:9], n)
		if err := pc.writePacket(0, payload); err != nil {
			t.Fatal(err)
		}
		var rows [][]byte
		for {
			p := read()
			if len(p) > 0 && p[0] == 0xfe {
				return rows, binary.LittleEndian.Uint16(p[3:5])
			}
			if len(p) == 0 || p[0] != 0x00 {
				t.Fatalf("unexpected fetch packet: %v", p)
			}
			rows = append(rows, p)
		}
	}
	rowIDVal := func(row []byte) (uint64, uint64) {
		t.Helper()
		if len(row) != 14 {
			t.Fatalf("binary row length=%d want 14", len(row))
		}
		return binary.LittleEndian.Uint64(row[2:10]), uint64(binary.LittleEndian.Uint32(row[10:14]))
	}

	rows, status := fetch(2)
	if len(rows) != 2 || status&serverStatusCursorExists == 0 || status&serverStatusLastRowSent != 0 {
		t.Fatalf("fetch1 rows=%d status=%#x", len(rows), status)
	}
	for i, row := range rows {
		id, v := rowIDVal(row)
		if id != uint64(i+1) || v != uint64((i+1)*10) {
			t.Fatalf("fetch1 row %d id=%d v=%d", i, id, v)
		}
	}
	rows, status = fetch(2)
	if len(rows) != 2 || status&serverStatusCursorExists == 0 || status&serverStatusLastRowSent != 0 {
		t.Fatalf("fetch2 rows=%d status=%#x", len(rows), status)
	}
	for i, row := range rows {
		id, v := rowIDVal(row)
		if id != uint64(i+3) || v != uint64((i+3)*10) {
			t.Fatalf("fetch2 row %d id=%d v=%d", i, id, v)
		}
	}
	rows, status = fetch(2)
	if len(rows) != 1 || status&serverStatusLastRowSent == 0 {
		t.Fatalf("fetch3 rows=%d status=%#x", len(rows), status)
	}
	if id, v := rowIDVal(rows[0]); id != 5 || v != 50 {
		t.Fatalf("fetch3 row id=%d v=%d", id, v)
	}
	rows, status = fetch(2)
	if len(rows) != 0 || status&serverStatusLastRowSent == 0 {
		t.Fatalf("empty fetch rows=%d status=%#x", len(rows), status)
	}

	reset := make([]byte, 5)
	reset[0] = comStmtReset
	binary.LittleEndian.PutUint32(reset[1:5], stmtID)
	if err := pc.writePacket(0, reset); err != nil {
		t.Fatal(err)
	}
	if ok := read(); len(ok) == 0 || ok[0] != 0x00 {
		t.Fatalf("reset response=%v", ok)
	}
	errPayload := make([]byte, 9)
	errPayload[0] = comStmtFetch
	binary.LittleEndian.PutUint32(errPayload[1:5], stmtID)
	binary.LittleEndian.PutUint32(errPayload[5:9], 1)
	if err := pc.writePacket(0, errPayload); err != nil {
		t.Fatal(err)
	}
	ep := read()
	if len(ep) < 3 || ep[0] != 0xff || binary.LittleEndian.Uint16(ep[1:3]) != 1325 {
		t.Fatalf("fetch after reset packet=%v", ep)
	}
}
