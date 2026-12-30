package mysqlwire

import (
	"encoding/binary"
	"net"
	"testing"
	"time"
)

func TestBinlogDumpRowEventStream(t *testing.T) {
	srv, db := startRawTestServer(t)
	if _, err := db.Exec(`CREATE TABLE binlog_t (id INT PRIMARY KEY, name VARCHAR(16), n BIGINT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO binlog_t VALUES (1, 'alice', 10), (2, 'bob', 20)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE binlog_t SET name='bobby', n=21 WHERE id=2`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DELETE FROM binlog_t WHERE id=1`); err != nil {
		t.Fatal(err)
	}

	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	pc := rawHandshake(t, conn)

	// COM_REGISTER_SLAVE (server id + empty fields).
	reg := []byte{0, 0, 0, 7}
	if err := pc.writePacket(0, append([]byte{comRegisterSlave}, reg...)); err != nil {
		t.Fatal(err)
	}
	seq, payload, err := pc.readPacket()
	if err != nil || seq != 1 || len(payload) == 0 || payload[0] != 0x00 {
		t.Fatalf("register slave response seq=%d payload=%v err=%v", seq, payload, err)
	}

	// COM_BINLOG_DUMP from position 4.
	dump := make([]byte, 0, 32)
	dump = append(dump, comBinlogDump)
	var u4 [4]byte
	binary.LittleEndian.PutUint32(u4[:], 4)
	dump = append(dump, u4[:]...)
	dump = append(dump, 0, 0) // flags
	binary.LittleEndian.PutUint32(u4[:], 1)
	dump = append(dump, u4[:]...)
	dump = append(dump, []byte("binlog.000001")...)
	if err := pc.writePacket(0, dump); err != nil {
		t.Fatal(err)
	}
	types := map[byte]int{}
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		_, pkt, err := pc.readPacket()
		if err != nil {
			t.Fatal(err)
		}
		if len(pkt) < 20 {
			t.Fatalf("short binlog packet len=%d", len(pkt))
		}
		if pkt[0] != 0x00 {
			t.Fatalf("binlog packet missing OK marker: %x", pkt[0])
		}
		ev := pkt[1:]
		typ := ev[4]
		size := binary.LittleEndian.Uint32(ev[9:13])
		if int(size) != len(ev) {
			t.Fatalf("event type=%d size=%d header=%d payload=%d", typ, size, 19, len(ev))
		}
		types[typ]++
		if typ == 30 && types[31] > 0 && types[32] > 0 {
			break
		}
		if types[30] > 0 && types[31] > 0 && types[32] > 0 {
			break
		}
	}
	if types[4] == 0 || types[15] == 0 || types[33] == 0 {
		t.Fatalf("missing initial binlog events: %v", types)
	}
	if types[19] == 0 || types[30] == 0 || types[31] == 0 || types[32] == 0 {
		t.Fatalf("missing row events: %v", types)
	}
	if types[2] == 0 || types[16] == 0 {
		t.Fatalf("missing query/xid events: %v", types)
	}
}
