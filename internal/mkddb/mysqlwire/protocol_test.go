package mysqlwire

import (
	"context"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"world.local/playground/internal/mkddb"
)

func startRawTestServer(t *testing.T) (*Server, *mkddb.DB) {
	t.Helper()
	db, err := mkddb.Open(t.TempDir())
	if err != nil {
		t.Fatalf("open mkddb: %v", err)
	}
	srv := NewServer(db, "127.0.0.1:0")
	if err := srv.Listen(); err != nil {
		_ = db.Close()
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		_ = srv.Close()
		<-done
		_ = db.Close()
	})
	return srv, db
}

func rawHandshake(t *testing.T, conn net.Conn) *packetConn {
	t.Helper()
	pc := newPacketConn(conn)
	seq, payload, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read handshake: %v", err)
	}
	if seq != 0 || len(payload) == 0 || payload[0] != 0x0a {
		t.Fatalf("unexpected handshake packet seq=%d first=%v", seq, payload[:1])
	}
	caps := uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth | capConnectWithDB)
	resp := make([]byte, 0, 128)
	var b4 [4]byte
	binary.LittleEndian.PutUint32(b4[:], caps)
	resp = append(resp, b4[:]...)
	binary.LittleEndian.PutUint32(b4[:], 16<<20)
	resp = append(resp, b4[:]...)
	resp = append(resp, charsetUtf8mb4General)
	resp = append(resp, make([]byte, 23)...)
	resp = append(resp, []byte("root")...)
	resp = append(resp, 0)
	resp = append(resp, 0) // empty auth response (secure-connection 1-byte length)
	resp = append(resp, []byte("mkddb")...)
	resp = append(resp, 0)
	resp = append(resp, []byte("mysql_native_password")...)
	resp = append(resp, 0)
	if err := pc.writePacket(seq+1, resp); err != nil {
		t.Fatalf("write handshake response: %v", err)
	}
	rseq, rpay, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read auth result: %v", err)
	}
	if rseq != seq+2 || len(rpay) == 0 || rpay[0] != 0x00 {
		t.Fatalf("unexpected auth response seq=%d payload=%v", rseq, rpay)
	}
	return pc
}

func TestRawProtocolFieldListAndErrors(t *testing.T) {
	srv, db := startRawTestServer(t)
	if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY, name CHAR(8))`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pc := rawHandshake(t, conn)

	// COM_FIELD_LIST returns column definitions followed by EOF (no column count).
	fieldReq := append([]byte{comFieldList}, []byte("t\x00")...)
	if err := pc.writePacket(0, fieldReq); err != nil {
		t.Fatalf("write field list: %v", err)
	}
	defs := 0
	sawEOF := false
	for i := 0; i < 10; i++ {
		seq, payload, err := pc.readPacket()
		if err != nil {
			t.Fatalf("read field list response: %v", err)
		}
		if len(payload) > 0 && payload[0] == 0xfe && len(payload) < 9 {
			sawEOF = true
			break
		}
		if seq == 0 || len(payload) == 0 {
			t.Fatalf("bad field list packet seq=%d len=%d", seq, len(payload))
		}
		defs++
	}
	if defs != 2 || !sawEOF {
		t.Fatalf("field list defs=%d sawEOF=%v, want 2 and true", defs, sawEOF)
	}

	// COM_PING -> OK.
	if err := pc.writePacket(0, []byte{comPing}); err != nil {
		t.Fatalf("write ping: %v", err)
	}
	seq, payload, err := pc.readPacket()
	if err != nil || seq != 1 || len(payload) == 0 || payload[0] != 0x00 {
		t.Fatalf("ping response seq=%d payload=%v err=%v", seq, payload, err)
	}

	// COM_INIT_DB -> OK.
	if err := pc.writePacket(0, []byte{comInitDB, 'd', 'b', '2'}); err != nil {
		t.Fatalf("write init db: %v", err)
	}
	seq, payload, err = pc.readPacket()
	if err != nil || seq != 1 || len(payload) == 0 || payload[0] != 0x00 {
		t.Fatalf("init db response seq=%d payload=%v err=%v", seq, payload, err)
	}

	// Invalid SQL -> ERR 1064.
	if err := pc.writePacket(0, append([]byte{comQuery}, []byte("SELECT")...)); err != nil {
		t.Fatalf("write bad query: %v", err)
	}
	seq, payload, err = pc.readPacket()
	if err != nil || len(payload) < 3 || payload[0] != 0xff || binary.LittleEndian.Uint16(payload[1:3]) != 1064 {
		t.Fatalf("bad query response seq=%d payload=%v err=%v", seq, payload, err)
	}

	// COM_QUIT closes cleanly.
	if err := pc.writePacket(0, []byte{comQuit}); err != nil {
		t.Fatalf("write quit: %v", err)
	}
}
