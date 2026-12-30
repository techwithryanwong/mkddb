package mysqlwire

import (
	"encoding/binary"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

type rawResult struct {
	colCount int
	metaFlag int // -1 when CLIENT_OPTIONAL_RESULTSET_METADATA was not negotiated
	colDefs  [][]byte
	rows     [][]byte
	isOK     bool
	errCode  uint16
	errState string
	errMsg   string
}

func rawMetaConn(t *testing.T, srv *Server, caps uint32) *packetConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	pc := newPacketConn(conn)
	serverCaps, _ := handshakeParams(t, pc)
	if serverCaps&capOptionalResultsetMetadata == 0 {
		t.Fatalf("server did not advertise CLIENT_OPTIONAL_RESULTSET_METADATA: %#x", serverCaps)
	}
	writeHandshakeResponse(t, pc, caps, "root", "mysql_native_password", nil, nil, 0, false)
	_, payload, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read auth response: %v", err)
	}
	if len(payload) == 0 || payload[0] != 0x00 {
		t.Fatalf("handshake rejected: %x", payload)
	}
	return pc
}

func rawQueryMeta(t *testing.T, pc *packetConn, caps uint32, sql string) rawResult {
	t.Helper()
	req := append([]byte{comQuery}, []byte(sql)...)
	if err := pc.writePacket(0, req); err != nil {
		t.Fatalf("write query %q: %v", sql, err)
	}
	if err := pc.flush(); err != nil {
		t.Fatalf("flush query %q: %v", sql, err)
	}
	_, first, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read first packet for %q: %v", sql, err)
	}
	var res rawResult
	if len(first) == 0 {
		t.Fatalf("empty response for %q", sql)
	}
	switch first[0] {
	case 0x00:
		res.isOK = true
		return res
	case 0xff:
		res.errCode, res.errState, res.errMsg = parseRawErr(t, first)
		return res
	}
	res.colCount = int(first[0])
	res.metaFlag = -1
	includeMeta := true
	if caps&capOptionalResultsetMetadata != 0 {
		if len(first) < 2 {
			t.Fatalf("missing resultset metadata flag for %q: %x", sql, first)
		}
		res.metaFlag = int(first[1])
		includeMeta = res.metaFlag != 0
	}
	if includeMeta {
		for i := 0; i < res.colCount; i++ {
			_, col, err := pc.readPacket()
			if err != nil {
				t.Fatalf("read coldef %d for %q: %v", i, sql, err)
			}
			res.colDefs = append(res.colDefs, col)
		}
	}
	if caps&capDeprecateEOF == 0 {
		// Header-terminating EOF is sent even when metadata was omitted.
		_, eof, err := pc.readPacket()
		if err != nil {
			t.Fatalf("read header EOF for %q: %v", sql, err)
		}
		if len(eof) == 0 || eof[0] != 0xfe {
			t.Fatalf("expected header EOF for %q, got %x", sql, eof)
		}
	}
	for {
		_, p, err := pc.readPacket()
		if err != nil {
			t.Fatalf("read row for %q: %v", sql, err)
		}
		if len(p) > 0 && p[0] == 0xff {
			res.errCode, res.errState, res.errMsg = parseRawErr(t, p)
			return res
		}
		if len(p) > 0 && p[0] == 0xfe && len(p) < 9 {
			return res
		}
		res.rows = append(res.rows, p)
	}
}

func parseRawErr(t *testing.T, p []byte) (uint16, string, string) {
	t.Helper()
	if len(p) < 3 {
		t.Fatalf("short ERR packet: %x", p)
	}
	code := binary.LittleEndian.Uint16(p[1:3])
	state := ""
	msg := ""
	if len(p) >= 9 && p[3] == '#' {
		state = string(p[4:9])
		msg = string(p[9:])
	} else {
		msg = string(p[3:])
	}
	return code, state, msg
}

func expectRawErr(t *testing.T, res rawResult, code uint16, state, contains string) {
	t.Helper()
	if res.errCode == 0 {
		t.Fatalf("expected error %d, got success (rows=%d)", code, len(res.rows))
	}
	if res.errCode != code {
		t.Fatalf("error code=%d want %d (state=%s msg=%q)", res.errCode, code, res.errState, res.errMsg)
	}
	if state != "" && res.errState != state {
		t.Fatalf("error state=%q want %q", res.errState, state)
	}
	if contains != "" && !strings.Contains(res.errMsg, contains) {
		t.Fatalf("error message=%q does not contain %q", res.errMsg, contains)
	}
}

func expectOK(t *testing.T, res rawResult, label string) {
	t.Helper()
	if res.errCode != 0 {
		t.Fatalf("%s: unexpected error %d %s %q", label, res.errCode, res.errState, res.errMsg)
	}
	if !res.isOK {
		t.Fatalf("%s: expected OK packet, got resultset", label)
	}
}

func TestOptionalResultsetMetadataTextProtocol(t *testing.T) {
	srv, _ := startRawTestServer(t)
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth |
		capPluginAuthLenencClientData | capDeprecateEOF | capOptionalResultsetMetadata)
	pc := rawMetaConn(t, srv, caps)

	res := rawQueryMeta(t, pc, caps, "SELECT @@resultset_metadata")
	if res.metaFlag != 1 || len(res.colDefs) != 1 || len(res.rows) != 1 {
		t.Fatalf("initial @@resultset_metadata: cols=%d flag=%d defs=%d rows=%d", res.colCount, res.metaFlag, len(res.colDefs), len(res.rows))
	}
	if string(res.rows[0]) != "\x04FULL" {
		t.Fatalf("expected FULL row, got %x", res.rows[0])
	}

	expectOK(t, rawQueryMeta(t, pc, caps, "SET SESSION resultset_metadata=NONE"), "set NONE")

	res = rawQueryMeta(t, pc, caps, "SELECT 1")
	if res.colCount != 1 || res.metaFlag != 0 || len(res.colDefs) != 0 {
		t.Fatalf("NONE SELECT 1 header: cols=%d flag=%d defs=%d", res.colCount, res.metaFlag, len(res.colDefs))
	}
	if len(res.rows) != 1 || res.metaFlag != 0 || string(res.rows[0]) != "\x011" {
		t.Fatalf("NONE SELECT 1 rows=%q", res.rows)
	}

	res = rawQueryMeta(t, pc, caps, "SELECT 1, 'a'")
	if res.colCount != 2 || res.metaFlag != 0 || len(res.colDefs) != 0 {
		t.Fatalf("NONE SELECT 1,'a' header: cols=%d flag=%d defs=%d", res.colCount, res.metaFlag, len(res.colDefs))
	}
	if len(res.rows) != 1 || string(res.rows[0]) != "\x011\x01a" {
		t.Fatalf("NONE SELECT 1,'a' rows=%q", res.rows)
	}

	res = rawQueryMeta(t, pc, caps, "SELECT @@resultset_metadata")
	if res.metaFlag != 0 || len(res.colDefs) != 0 || len(res.rows) != 1 || string(res.rows[0]) != "\x04NONE" {
		t.Fatalf("NONE @@resultset_metadata rows=%q flag=%d defs=%d", res.rows, res.metaFlag, len(res.colDefs))
	}

	expectOK(t, rawQueryMeta(t, pc, caps, "SET SESSION resultset_metadata=none"), "set lowercase none")
	res = rawQueryMeta(t, pc, caps, "SELECT @@resultset_metadata")
	if len(res.rows) != 1 || string(res.rows[0]) != "\x04NONE" {
		t.Fatalf("lowercase none not applied: rows=%q", res.rows)
	}

	expectOK(t, rawQueryMeta(t, pc, caps, "SET SESSION resultset_metadata=FULL"), "restore FULL")
	res = rawQueryMeta(t, pc, caps, "SELECT 1")
	if res.metaFlag != 1 || len(res.colDefs) != 1 || len(res.rows) != 1 {
		t.Fatalf("FULL SELECT 1: cols=%d flag=%d defs=%d rows=%d", res.colCount, res.metaFlag, len(res.colDefs), len(res.rows))
	}

	res = rawQueryMeta(t, pc, caps, "SHOW SESSION VARIABLES LIKE 'resultset_metadata'")
	if len(res.colDefs) != 2 || len(res.rows) != 1 || !strings.Contains(string(res.rows[0]), "FULL") {
		t.Fatalf("SHOW SESSION VARIABLES resultset_metadata: defs=%d rows=%q", len(res.colDefs), res.rows)
	}
	res = rawQueryMeta(t, pc, caps, "SHOW GLOBAL VARIABLES LIKE 'resultset_metadata'")
	if len(res.rows) != 0 {
		t.Fatalf("SHOW GLOBAL VARIABLES should omit resultset_metadata, got %q", res.rows)
	}
}

func TestOptionalResultsetMetadataLegacyEOF(t *testing.T) {
	srv, _ := startRawTestServer(t)
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth |
		capPluginAuthLenencClientData | capOptionalResultsetMetadata)
	pc := rawMetaConn(t, srv, caps)

	expectOK(t, rawQueryMeta(t, pc, caps, "SET SESSION resultset_metadata=NONE"), "set NONE")
	res := rawQueryMeta(t, pc, caps, "SELECT 1, 'a'")
	if res.colCount != 2 || res.metaFlag != 0 || len(res.colDefs) != 0 || len(res.rows) != 1 {
		t.Fatalf("legacy NONE header: cols=%d flag=%d defs=%d rows=%d", res.colCount, res.metaFlag, len(res.colDefs), len(res.rows))
	}
	if string(res.rows[0]) != "\x011\x01a" {
		t.Fatalf("legacy NONE row=%q", res.rows[0])
	}
	expectOK(t, rawQueryMeta(t, pc, caps, "SET SESSION resultset_metadata=FULL"), "restore FULL")
	res = rawQueryMeta(t, pc, caps, "SELECT 1, 'a'")
	if res.metaFlag != 1 || len(res.colDefs) != 2 || len(res.rows) != 1 {
		t.Fatalf("legacy FULL header: cols=%d flag=%d defs=%d rows=%d", res.colCount, res.metaFlag, len(res.colDefs), len(res.rows))
	}
}

func rawPrepareStmt(t *testing.T, pc *packetConn, sql string) (uint32, uint16, uint16) {
	t.Helper()
	req := append([]byte{comStmtPrepare}, []byte(sql)...)
	if err := pc.writePacket(0, req); err != nil {
		t.Fatalf("write prepare: %v", err)
	}
	if err := pc.flush(); err != nil {
		t.Fatalf("flush prepare: %v", err)
	}
	_, p, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read prepare response: %v", err)
	}
	if len(p) < 12 || p[0] != 0x00 {
		t.Fatalf("prepare failed: %x", p)
	}
	id := binary.LittleEndian.Uint32(p[1:5])
	cols := binary.LittleEndian.Uint16(p[5:7])
	params := binary.LittleEndian.Uint16(p[7:9])
	return id, cols, params
}

func rawExecuteStmt(t *testing.T, pc *packetConn, id uint32, flags byte) {
	t.Helper()
	payload := make([]byte, 0, 13)
	payload = append(payload, comStmtExecute)
	var b4 [4]byte
	binary.LittleEndian.PutUint32(b4[:], id)
	payload = append(payload, b4[:]...)
	payload = append(payload, flags)
	binary.LittleEndian.PutUint32(b4[:], 1)
	payload = append(payload, b4[:]...)
	if err := pc.writePacket(0, payload); err != nil {
		t.Fatalf("write execute: %v", err)
	}
	if err := pc.flush(); err != nil {
		t.Fatalf("flush execute: %v", err)
	}
}

func rawReadResultAfterExecute(t *testing.T, pc *packetConn, caps uint32) rawResult {
	t.Helper()
	_, first, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read execute response: %v", err)
	}
	res := rawResult{colCount: int(first[0]), metaFlag: -1}
	include := true
	if caps&capOptionalResultsetMetadata != 0 {
		if len(first) < 2 {
			t.Fatalf("execute missing metadata flag: %x", first)
		}
		res.metaFlag = int(first[1])
		include = res.metaFlag != 0
	}
	if include {
		for i := 0; i < res.colCount; i++ {
			_, col, err := pc.readPacket()
			if err != nil {
				t.Fatalf("read execute coldef: %v", err)
			}
			res.colDefs = append(res.colDefs, col)
		}
	}
	if caps&capDeprecateEOF == 0 {
		_, eof, err := pc.readPacket()
		if err != nil || len(eof) == 0 || eof[0] != 0xfe {
			t.Fatalf("read execute header EOF: %x err=%v", eof, err)
		}
	}
	for {
		_, p, err := pc.readPacket()
		if err != nil {
			t.Fatalf("read execute row: %v", err)
		}
		if len(p) > 0 && p[0] == 0xfe && len(p) < 9 {
			return res
		}
		res.rows = append(res.rows, p)
	}
}

func TestOptionalResultsetMetadataPreparedStatements(t *testing.T) {
	srv, _ := startRawTestServer(t)
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth |
		capPluginAuthLenencClientData | capDeprecateEOF | capOptionalResultsetMetadata)
	pc := rawMetaConn(t, srv, caps)
	expectOK(t, rawQueryMeta(t, pc, caps, "SET SESSION resultset_metadata=NONE"), "set NONE")

	id, numCols, numParams := rawPrepareStmt(t, pc, "SELECT 1, 'a'")
	if numCols != 2 || numParams != 0 {
		t.Fatalf("prepare counts cols=%d params=%d", numCols, numParams)
	}
	// With metadata omitted and DEPRECATE_EOF there is no prepare follow-up
	// metadata packet; the next packet after COM_STMT_EXECUTE must be the
	// result header.
	rawExecuteStmt(t, pc, id, 0)
	res := rawReadResultAfterExecute(t, pc, caps)
	if res.colCount != 2 || res.metaFlag != 0 || len(res.colDefs) != 0 || len(res.rows) != 1 {
		t.Fatalf("NONE execute: cols=%d flag=%d defs=%d rows=%d", res.colCount, res.metaFlag, len(res.colDefs), len(res.rows))
	}
	if len(res.rows[0]) == 0 || res.rows[0][0] != 0x00 {
		t.Fatalf("expected binary row packet, got %x", res.rows[0])
	}
	// Close the statement (no response).
	closePkt := []byte{comStmtClose, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(closePkt[1:], id)
	_ = pc.writePacket(0, closePkt)

	// FULL prepare, then NONE execute: metadata from prepare is reused, the
	// execute response omits column definitions.
	expectOK(t, rawQueryMeta(t, pc, caps, "SET SESSION resultset_metadata=FULL"), "restore FULL")
	id2, _, _ := rawPrepareStmt(t, pc, "SELECT 1, 'a'")
	for i := 0; i < 2; i++ {
		_, col, err := pc.readPacket()
		if err != nil || len(col) == 0 || col[0] != 0x03 {
			t.Fatalf("FULL prepare coldef %d: %x err=%v", i, col, err)
		}
	}
	expectOK(t, rawQueryMeta(t, pc, caps, "SET SESSION resultset_metadata=NONE"), "set NONE again")
	rawExecuteStmt(t, pc, id2, 0)
	res = rawReadResultAfterExecute(t, pc, caps)
	if res.colCount != 2 || res.metaFlag != 0 || len(res.colDefs) != 0 || len(res.rows) != 1 {
		t.Fatalf("prepare FULL execute NONE: cols=%d flag=%d defs=%d rows=%d", res.colCount, res.metaFlag, len(res.colDefs), len(res.rows))
	}

	// Cursor open with metadata omitted: column-count packet with flag 0 and
	// cursor-status terminator, no column definitions.
	id3, _, _ := rawPrepareStmt(t, pc, "SELECT 1, 'a'")
	rawExecuteStmt(t, pc, id3, 0x01)
	_, first, err := pc.readPacket()
	if err != nil {
		t.Fatalf("cursor header: %v", err)
	}
	if len(first) != 2 || first[0] != 2 || first[1] != 0 {
		t.Fatalf("cursor header=%x want 0200", first)
	}
	_, term, err := pc.readPacket()
	if err != nil || len(term) < 7 || term[0] != 0xfe {
		t.Fatalf("cursor terminator=%x err=%v", term, err)
	}
	if status := binary.LittleEndian.Uint16(term[3:5]); status&serverStatusCursorExists == 0 {
		t.Fatalf("cursor status=%#x missing cursor exists", status)
	}
	fetch := make([]byte, 0, 9)
	fetch = append(fetch, comStmtFetch)
	var fb4 [4]byte
	binary.LittleEndian.PutUint32(fb4[:], id3)
	fetch = append(fetch, fb4[:]...)
	binary.LittleEndian.PutUint32(fb4[:], 1)
	fetch = append(fetch, fb4[:]...)
	if err := pc.writePacket(0, fetch); err != nil {
		t.Fatal(err)
	}
	if err := pc.flush(); err != nil {
		t.Fatal(err)
	}
	if _, row, err := pc.readPacket(); err != nil || len(row) == 0 || row[0] != 0x00 {
		t.Fatalf("cursor fetch row=%x err=%v", row, err)
	}
	if _, end, err := pc.readPacket(); err != nil || len(end) == 0 || end[0] != 0xfe {
		t.Fatalf("cursor fetch end=%x err=%v", end, err)
	}
}

func TestOptionalResultsetMetadataPrepareOmitsParamMetadata(t *testing.T) {
	srv, _ := startRawTestServer(t)

	// Legacy EOF mode: omitted parameter and result blocks still each emit a
	// block-terminating EOF packet.
	legacyCaps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth |
		capPluginAuthLenencClientData | capOptionalResultsetMetadata)
	pc := rawMetaConn(t, srv, legacyCaps)
	expectOK(t, rawQueryMeta(t, pc, legacyCaps, "SET SESSION resultset_metadata=NONE"), "set NONE")
	id, numCols, numParams := rawPrepareStmt(t, pc, "SELECT ?")
	if numCols != 1 || numParams != 1 {
		t.Fatalf("prepare counts cols=%d params=%d want 1/1", numCols, numParams)
	}
	for i := 0; i < 2; i++ {
		_, eof, err := pc.readPacket()
		if err != nil || len(eof) != 5 || eof[0] != 0xfe {
			t.Fatalf("prepare block terminator %d=%x err=%v want 5-byte EOF", i, eof, err)
		}
	}
	// Stream remains aligned after the two terminators.
	closeLegacy := []byte{comStmtClose, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(closeLegacy[1:], id)
	if err := pc.writePacket(0, closeLegacy); err != nil {
		t.Fatal(err)
	}
	res := rawQueryMeta(t, pc, legacyCaps, "SELECT 1")
	if len(res.rows) != 1 || string(res.rows[0]) != "\x011" {
		t.Fatalf("post-prepare query rows=%q", res.rows)
	}

	// DEPRECATE_EOF mode: no follow-up metadata packets at all.
	depCaps := legacyCaps | capDeprecateEOF
	pc2 := rawMetaConn(t, srv, depCaps)
	expectOK(t, rawQueryMeta(t, pc2, depCaps, "SET SESSION resultset_metadata=NONE"), "set NONE")
	id2, numCols, numParams := rawPrepareStmt(t, pc2, "SELECT ?")
	if numCols != 1 || numParams != 1 {
		t.Fatalf("prepare counts cols=%d params=%d want 1/1", numCols, numParams)
	}
	closeDep := []byte{comStmtClose, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(closeDep[1:], id2)
	if err := pc2.writePacket(0, closeDep); err != nil {
		t.Fatal(err)
	}
	req := append([]byte{comQuery}, []byte("SELECT 1")...)
	if err := pc2.writePacket(0, req); err != nil {
		t.Fatal(err)
	}
	if err := pc2.flush(); err != nil {
		t.Fatal(err)
	}
	seq, first, err := pc2.readPacket()
	if err != nil {
		t.Fatalf("read query response after prepare: %v", err)
	}
	if seq != 1 || len(first) != 2 || first[0] != 1 || first[1] != 0 {
		t.Fatalf("prepare left stray metadata packets: seq=%d payload=%x", seq, first)
	}
	if _, row, err := pc2.readPacket(); err != nil || string(row) != "\x011" {
		t.Fatalf("POST_PREPARE row=%q err=%v", row, err)
	}
	if _, term, err := pc2.readPacket(); err != nil || len(term) == 0 || term[0] != 0xfe {
		t.Fatalf("POST_PREPARE terminator=%x err=%v", term, err)
	}
}

func TestOptionalResultsetMetadataPreparedLegacyEOF(t *testing.T) {
	srv, _ := startRawTestServer(t)
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth |
		capPluginAuthLenencClientData | capOptionalResultsetMetadata)
	pc := rawMetaConn(t, srv, caps)
	expectOK(t, rawQueryMeta(t, pc, caps, "SET SESSION resultset_metadata=NONE"), "set NONE")
	id, numCols, _ := rawPrepareStmt(t, pc, "SELECT 1, 'a'")
	if numCols != 2 {
		t.Fatalf("numCols=%d", numCols)
	}
	// Without DEPRECATE_EOF, the prepare response still ends with an EOF packet
	// even when the column definition block is omitted.
	_, eof, err := pc.readPacket()
	if err != nil || len(eof) != 5 || eof[0] != 0xfe {
		t.Fatalf("prepare terminator=%x err=%v want 5-byte EOF", eof, err)
	}
	rawExecuteStmt(t, pc, id, 0)
	res := rawReadResultAfterExecute(t, pc, caps)
	if res.colCount != 2 || res.metaFlag != 0 || len(res.colDefs) != 0 || len(res.rows) != 1 {
		t.Fatalf("legacy NONE execute: cols=%d flag=%d defs=%d rows=%d", res.colCount, res.metaFlag, len(res.colDefs), len(res.rows))
	}
}

func TestOptionalResultsetMetadataErrorsAndScope(t *testing.T) {
	srv, _ := startRawTestServer(t)

	// Client without CLIENT_OPTIONAL_RESULTSET_METADATA.
	legacyCaps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth |
		capPluginAuthLenencClientData | capDeprecateEOF)
	legacy := rawMetaConn(t, srv, legacyCaps)

	res := rawQueryMeta(t, legacy, legacyCaps, "SET SESSION resultset_metadata=NONE")
	expectRawErr(t, res, 3640, "HY000", "The client doesn't support optional metadata transfer")

	res = rawQueryMeta(t, legacy, legacyCaps, "SET SESSION resultset_metadata=BOGUS")
	expectRawErr(t, res, 1231, "42000", "Variable 'resultset_metadata' can't be set to the value of 'BOGUS'")

	res = rawQueryMeta(t, legacy, legacyCaps, "SET GLOBAL resultset_metadata=NONE")
	expectRawErr(t, res, 1228, "HY000", "Variable 'resultset_metadata' is a SESSION variable and can't be used with SET GLOBAL")

	res = rawQueryMeta(t, legacy, legacyCaps, "SET GLOBAL resultset_metadata=BOGUS")
	expectRawErr(t, res, 1228, "HY000", "Variable 'resultset_metadata' is a SESSION variable and can't be used with SET GLOBAL")

	res = rawQueryMeta(t, legacy, legacyCaps, "SET PERSIST resultset_metadata=NONE")
	expectRawErr(t, res, 1228, "HY000", "Variable 'resultset_metadata' is a SESSION variable and can't be used with SET GLOBAL")

	res = rawQueryMeta(t, legacy, legacyCaps, "SELECT @@global.resultset_metadata")
	expectRawErr(t, res, 1238, "HY000", "Variable 'resultset_metadata' is a SESSION variable")

	res = rawQueryMeta(t, legacy, legacyCaps, "SELECT @@resultset_metadata")
	if res.metaFlag != -1 || len(res.colDefs) != 1 || len(res.rows) != 1 || string(res.rows[0]) != "\x04FULL" {
		t.Fatalf("legacy @@resultset_metadata: flag=%d defs=%d rows=%q", res.metaFlag, len(res.colDefs), res.rows)
	}
	expectOK(t, rawQueryMeta(t, legacy, legacyCaps, "SET SESSION resultset_metadata=DEFAULT"), "set DEFAULT")

	res = rawQueryMeta(t, legacy, legacyCaps, "SHOW GLOBAL VARIABLES LIKE 'resultset_metadata'")
	if len(res.rows) != 0 {
		t.Fatalf("SHOW GLOBAL VARIABLES returned %q", res.rows)
	}
	res = rawQueryMeta(t, legacy, legacyCaps, "SHOW SESSION VARIABLES LIKE 'resultset_metadata'")
	if len(res.rows) != 1 || !strings.Contains(string(res.rows[0]), "FULL") {
		t.Fatalf("SHOW SESSION VARIABLES resultset_metadata=%q", res.rows)
	}

	// Capable client: NONE works and scoped/global errors still apply.
	capCaps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth |
		capPluginAuthLenencClientData | capDeprecateEOF | capOptionalResultsetMetadata)
	capable := rawMetaConn(t, srv, capCaps)
	expectOK(t, rawQueryMeta(t, capable, capCaps, "SET SESSION resultset_metadata=NONE"), "capable set NONE")
	res = rawQueryMeta(t, capable, capCaps, "SELECT @@global.resultset_metadata")
	expectRawErr(t, res, 1238, "HY000", "Variable 'resultset_metadata' is a SESSION variable")
	res = rawQueryMeta(t, capable, capCaps, "SELECT @@session.resultset_metadata")
	if len(res.rows) != 1 || string(res.rows[0]) != "\x04NONE" {
		t.Fatalf("capable @@session.resultset_metadata=%q", res.rows)
	}
	res = rawQueryMeta(t, capable, capCaps, "SELECT @@global.resultset_metadata + 1")
	expectRawErr(t, res, 1238, "HY000", "Variable 'resultset_metadata' is a SESSION variable")
	_ = fmt.Sprintf
}
