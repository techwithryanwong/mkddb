package mysqlwire

import (
	"encoding/binary"
	"net"
	"strings"
	"testing"
	"time"
)

func lenEncStr(s string) []byte {
	b := appendLenEncInt(nil, uint64(len(s)))
	return append(b, s...)
}

func handshakeParams(t *testing.T, pc *packetConn) (caps uint32, scramble []byte) {
	t.Helper()
	seq, payload, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read handshake: %v", err)
	}
	if seq != 0 || len(payload) == 0 || payload[0] != 0x0a {
		t.Fatalf("unexpected handshake seq=%d", seq)
	}
	off := 1
	for off < len(payload) && payload[off] != 0 {
		off++
	}
	off++    // version NUL
	off += 4 // conn id
	s1 := payload[off : off+8]
	off += 8
	off++ // filler
	low := binary.LittleEndian.Uint16(payload[off : off+2])
	off += 2
	off++    // charset
	off += 2 // status
	high := binary.LittleEndian.Uint16(payload[off : off+2])
	off += 2
	authLen := int(payload[off])
	off++
	off += 10
	part2Len := 13
	if authLen-8 > 0 {
		part2Len = authLen - 8
	}
	if part2Len > 13 {
		part2Len = 13
	}
	part2 := payload[off : off+part2Len]
	scramble = append(append([]byte(nil), s1...), part2[:12]...)
	return uint32(low) | uint32(high)<<16, scramble
}

func writeHandshakeResponse(t *testing.T, pc *packetConn, caps uint32, user, plugin string, authResp []byte, attrs map[string]string, zstdLevel byte, includeZstd bool) {
	t.Helper()
	resp := make([]byte, 0, 256)
	var b4 [4]byte
	binary.LittleEndian.PutUint32(b4[:], caps)
	resp = append(resp, b4[:]...)
	binary.LittleEndian.PutUint32(b4[:], 16<<20)
	resp = append(resp, b4[:]...)
	resp = append(resp, charsetUtf8mb4General)
	resp = append(resp, make([]byte, 23)...)
	resp = append(resp, []byte(user)...)
	resp = append(resp, 0)
	if caps&capPluginAuthLenencClientData != 0 {
		resp = appendLenEncInt(resp, uint64(len(authResp)))
		resp = append(resp, authResp...)
	} else {
		resp = append(resp, byte(len(authResp)))
		resp = append(resp, authResp...)
	}
	if plugin != "" && caps&capPluginAuth != 0 {
		resp = append(resp, []byte(plugin)...)
		resp = append(resp, 0)
	}
	if caps&capConnectAttrs != 0 {
		var ab []byte
		for k, v := range attrs {
			ab = append(ab, lenEncStr(k)...)
			ab = append(ab, lenEncStr(v)...)
		}
		resp = appendLenEncInt(resp, uint64(len(ab)))
		resp = append(resp, ab...)
	}
	if includeZstd && caps&capZstdCompression != 0 {
		resp = append(resp, zstdLevel)
	}
	if err := pc.writePacket(1, resp); err != nil {
		t.Fatalf("write handshake response: %v", err)
	}
	if err := pc.flush(); err != nil {
		t.Fatalf("flush handshake response: %v", err)
	}
}

func wholeQuery(t *testing.T, pc *packetConn, sql string) [][]byte {
	t.Helper()
	req := append([]byte{comQuery}, []byte(sql)...)
	if err := pc.writePacket(0, req); err != nil {
		t.Fatalf("write query: %v", err)
	}
	if err := pc.flush(); err != nil {
		t.Fatalf("flush query: %v", err)
	}
	var packets [][]byte
	readOne := func() []byte {
		_, payload, err := pc.readPacket()
		if err != nil {
			t.Fatalf("read query response: %v", err)
		}
		packets = append(packets, payload)
		return payload
	}
	first := readOne()
	if len(first) == 0 || first[0] == 0x00 || first[0] == 0xff {
		return packets
	}
	colCount := int(first[0])
	for i := 0; i < colCount; i++ {
		readOne()
	}
	// Legacy protocol sends EOF after column definitions (tests here do not
	// negotiate CLIENT_DEPRECATE_EOF).
	term := readOne()
	if len(term) >= 4 && term[0] == 0xfe && len(term) < 9 {
		for {
			p := readOne()
			if p[0] == 0x00 || p[0] == 0xff || (p[0] == 0xfe && len(p) < 9) {
				break
			}
		}
	}
	return packets
}

func TestRawZstdCompressionAndConnectionAttrs(t *testing.T) {
	srv, _ := startRawTestServer(t)
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pc := newPacketConn(conn)
	handshakeParams(t, pc)
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth | capConnectAttrs | capZstdCompression)
	writeHandshakeResponse(t, pc, caps, "root", "mysql_native_password", nil, map[string]string{"_client_name": "ztest", "program_name": "adv"}, 3, true)
	seq, payload, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read auth: %v", err)
	}
	if seq != 2 || len(payload) == 0 || payload[0] != 0x00 {
		t.Fatalf("auth seq=%d payload=%v", seq, payload)
	}
	pc.enableCompression("zstd")
	packets := wholeQuery(t, pc, "SELECT REPEAT('x', 5000)")
	if len(packets) < 4 {
		t.Fatalf("zstd query packets=%d", len(packets))
	}
	// packets: column count, column def, row, EOF.
	row := packets[3]
	if len(row) < 5000 || strings.Count(string(row), "x") < 5000 {
		t.Fatalf("zstd row payload length=%d", len(row))
	}
}

func TestRawDeprecateEOFResultSet(t *testing.T) {
	srv, _ := startRawTestServer(t)
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pc := newPacketConn(conn)
	handshakeParams(t, pc)
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth | capDeprecateEOF)
	writeHandshakeResponse(t, pc, caps, "root", "mysql_native_password", nil, nil, 0, false)
	if _, payload, err := pc.readPacket(); err != nil || payload[0] != 0x00 {
		t.Fatalf("handshake failed: %v %v", err, payload)
	}
	req := append([]byte{comQuery}, []byte("SELECT 42")...)
	if err := pc.writePacket(0, req); err != nil {
		t.Fatal(err)
	}
	_ = pc.flush()
	// With CLIENT_DEPRECATE_EOF the column definition block has NO terminator.
	_, colCount, err := pc.readPacket()
	if err != nil || colCount[0] != 0x01 {
		t.Fatalf("col count=%v err=%v", colCount, err)
	}
	_, colDef, err := pc.readPacket()
	if err != nil || colDef[0] == 0xfe {
		t.Fatalf("expected column def, got %v err=%v", colDef, err)
	}
	_, row, err := pc.readPacket()
	if err != nil || row[0] == 0xfe {
		t.Fatalf("expected row directly after column def, got %v err=%v", row, err)
	}
	_, term, err := pc.readPacket()
	if err != nil || term[0] != 0xfe || len(term) < 7 {
		t.Fatalf("expected OK-as-EOF terminator, got %v err=%v", term, err)
	}
}

func TestRawRequireSecureTransportRejectsPlaintext(t *testing.T) {
	srv, _ := startRawTestServer(t)
	srv.ConfigureRequireSecureTransport(true)
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pc := newPacketConn(conn)
	handshakeParams(t, pc)
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth)
	writeHandshakeResponse(t, pc, caps, "root", "mysql_native_password", nil, nil, 0, false)
	_, payload, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read rejection: %v", err)
	}
	if payload[0] != 0xff {
		t.Fatalf("expected ERR packet, got %v", payload)
	}
	code := binary.LittleEndian.Uint16(payload[1:3])
	if code != 3159 {
		t.Fatalf("error code=%d want 3159", code)
	}
}

func TestRawCachingSHA2Auth(t *testing.T) {
	srv, _ := startRawTestServer(t)
	srv.ConfigureAuth("alice", "secret")
	if err := srv.ConfigureAuthPlugin("caching_sha2_password"); err != nil {
		t.Fatalf("configure plugin: %v", err)
	}
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pc := newPacketConn(conn)
	_, scramble := handshakeParams(t, pc)
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth)
	token := cachingSHA2Token("secret", scramble)
	writeHandshakeResponse(t, pc, caps, "alice", "caching_sha2_password", token, nil, 0, false)
	seq1, p1, err := pc.readPacket()
	if err != nil || seq1 != 2 || len(p1) != 2 || p1[0] != 0x01 || p1[1] != 0x03 {
		t.Fatalf("fast-auth packet seq=%d payload=%v err=%v", seq1, p1, err)
	}
	seq2, p2, err := pc.readPacket()
	if err != nil || seq2 != 3 || len(p2) == 0 || p2[0] != 0x00 {
		t.Fatalf("OK packet seq=%d payload=%v err=%v", seq2, p2, err)
	}

	// Wrong password is rejected with 1045.
	conn2, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial2: %v", err)
	}
	defer conn2.Close()
	_ = conn2.SetDeadline(time.Now().Add(5 * time.Second))
	pc2 := newPacketConn(conn2)
	_, scramble2 := handshakeParams(t, pc2)
	bad := cachingSHA2Token("wrong", scramble2)
	writeHandshakeResponse(t, pc2, caps, "alice", "caching_sha2_password", bad, nil, 0, false)
	_, pErr, err := pc2.readPacket()
	if err != nil || len(pErr) < 3 || pErr[0] != 0xff {
		t.Fatalf("expected auth error, payload=%v err=%v", pErr, err)
	}
	if code := binary.LittleEndian.Uint16(pErr[1:3]); code != 1045 {
		t.Fatalf("auth error code=%d want 1045", code)
	}
}

func TestRawLoadDataLocalInfile(t *testing.T) {
	srv, db := startRawTestServer(t)
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pc := newPacketConn(conn)
	handshakeParams(t, pc)
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth)
	writeHandshakeResponse(t, pc, caps, "root", "mysql_native_password", nil, nil, 0, false)
	if _, payload, err := pc.readPacket(); err != nil || payload[0] != 0x00 {
		t.Fatalf("auth failed: %v %v", err, payload)
	}
	if packets := wholeQuery(t, pc, "CREATE TABLE ld_t (id BIGINT PRIMARY KEY, name CHAR(16))"); len(packets) == 0 || packets[len(packets)-1][0] != 0x00 {
		t.Fatalf("create table failed: %v", packets)
	}
	sql := `LOAD DATA LOCAL INFILE 'local.csv' INTO TABLE ld_t FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n'`
	req := append([]byte{comQuery}, []byte(sql)...)
	if err := pc.writePacket(0, req); err != nil {
		t.Fatal(err)
	}
	_ = pc.flush()
	reqSeq, reqPayload, err := pc.readPacket()
	if err != nil || len(reqPayload) == 0 || reqPayload[0] != 0xfb || string(reqPayload[1:]) != "local.csv" {
		t.Fatalf("local infile request seq=%d payload=%q err=%v", reqSeq, reqPayload, err)
	}
	// Client sends file chunks then an empty packet.
	chunks := [][]byte{[]byte("1,alice\n2,bob\n"), {}}
	seq := reqSeq + 1
	for _, ch := range chunks {
		if err := pc.writePacket(seq, ch); err != nil {
			t.Fatalf("write file chunk: %v", err)
		}
		seq++
	}
	if err := pc.flush(); err != nil {
		t.Fatal(err)
	}
	okSeq, resp, err := pc.readPacket()
	if err != nil || len(resp) == 0 || resp[0] != 0x00 {
		t.Fatalf("load response seq=%d payload=%v err=%v", okSeq, resp, err)
	}
	rs, err := db.Query(`SELECT COUNT(*) FROM ld_t`)
	if err != nil || len(rs.Rows) != 1 || stringifyAny(rs.Rows[0][0]) != "2" {
		t.Fatalf("loaded rows=%v err=%v", rs, err)
	}
}

func stringifyAny(v any) string {
	switch x := v.(type) {
	case int64:
		return itoa64(x)
	case int:
		return itoa64(int64(x))
	case uint64:
		if x <= 1<<63-1 {
			return itoa64(int64(x))
		}
		var buf [20]byte
		i := len(buf)
		for x > 0 {
			i--
			buf[i] = byte('0' + x%10)
			x /= 10
		}
		return string(buf[i:])
	case string:
		return x
	}
	return ""
}

func itoa64(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [24]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
