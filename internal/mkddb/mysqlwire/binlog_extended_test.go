package mysqlwire

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"world.local/playground/internal/mkddb"
)

func uuidBytesForTest(u string) [16]byte {
	var out [16]byte
	parts := strings.Split(strings.TrimSpace(u), "-")
	if len(parts) != 5 {
		return out
	}
	b, _ := hex.DecodeString(strings.Join(parts, ""))
	copy(out[:], b)
	return out
}

func buildGTIDPayloadForTest(uuid string, intervals [][2]uint64) []byte {
	var out []byte
	var u8 [8]byte
	binary.LittleEndian.PutUint64(u8[:], 1)
	out = append(out, u8[:]...)
	ub := uuidBytesForTest(uuid)
	out = append(out, ub[:]...)
	binary.LittleEndian.PutUint64(u8[:], uint64(len(intervals)))
	out = append(out, u8[:]...)
	for _, iv := range intervals {
		var a, b [8]byte
		binary.LittleEndian.PutUint64(a[:], iv[0])
		binary.LittleEndian.PutUint64(b[:], iv[1])
		out = append(out, a[:]...)
		out = append(out, b[:]...)
	}
	return out
}

func TestBinlogDumpGTIDFiltersExecutedTransactions(t *testing.T) {
	srv, db := startRawTestServer(t)
	if _, err := db.Exec(`CREATE TABLE gtf (id BIGINT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 4; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO gtf VALUES (%d, %d)`, i, i*10)); err != nil {
			t.Fatal(err)
		}
	}
	ms, err := db.Query(`SHOW MASTER STATUS`)
	if err != nil {
		t.Fatal(err)
	}
	uuid := ""
	if first := fmt.Sprint(ms.Rows[0][4]); true {
		if i := strings.IndexByte(first, ':'); i > 0 {
			uuid = first[:i]
		}
	}
	if uuid == "" {
		t.Fatalf("could not determine server uuid: %v", ms.Rows)
	}
	// Client already executed GTIDs 1..3 (CREATE TABLE + first two inserts).
	payload := buildGTIDPayloadForTest(uuid, [][2]uint64{{1, 4}})
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pc := rawHandshake(t, conn)
	// Register slave.
	reg := []byte{0, 0, 0, 9}
	if err := pc.writePacket(0, append([]byte{comRegisterSlave}, reg...)); err != nil {
		t.Fatal(err)
	}
	if _, pkt, err := pc.readPacket(); err != nil || len(pkt) == 0 || pkt[0] != 0 {
		t.Fatalf("register resp=%v err=%v", pkt, err)
	}
	// COM_BINLOG_DUMP_GTID: flags(2) server_id(4) fname_len(4) fname pos(8) data_len(4) data
	dump := []byte{comBinlogDumpGTID}
	var u2 [2]byte
	binary.LittleEndian.PutUint16(u2[:], 1) // NON_BLOCK
	dump = append(dump, u2[:]...)
	var u4 [4]byte
	binary.LittleEndian.PutUint32(u4[:], 9)
	dump = append(dump, u4[:]...)
	binary.LittleEndian.PutUint32(u4[:], 0) // filename length 0 -> auto position picks start
	dump = append(dump, u4[:]...)
	var u8 [8]byte
	binary.LittleEndian.PutUint64(u8[:], 4)
	dump = append(dump, u8[:]...)
	binary.LittleEndian.PutUint32(u4[:], uint32(len(payload)))
	dump = append(dump, u4[:]...)
	dump = append(dump, payload...)
	if err := pc.writePacket(0, dump); err != nil {
		t.Fatal(err)
	}
	var seenGTIDs []string
	writes := 0
	for {
		_, pkt, err := pc.readPacket()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				break
			}
			if errors.Is(err, net.ErrClosed) || strings.Contains(err.Error(), "closed") {
				break
			}
			t.Fatalf("read binlog event: %v", err)
		}
		if len(pkt) < 20 || pkt[0] != 0 {
			continue
		}
		ev := pkt[1:]
		switch ev[4] {
		case 33: // GTID
			if len(ev) >= 19+25 {
				payload := ev[19:]
				gno := binary.LittleEndian.Uint64(payload[17:25])
				gid := uuidStringFromBytes(payload[1:17])
				seenGTIDs = append(seenGTIDs, fmt.Sprintf("%s:%d", gid, gno))
			}
		case 30:
			writes++
		}
		if writes >= 2 {
			break
		}
	}
	if len(seenGTIDs) != 2 || !strings.HasSuffix(seenGTIDs[0], ":4") || !strings.HasSuffix(seenGTIDs[1], ":5") {
		t.Fatalf("GTID filtering emitted %v (want :4,:5)", seenGTIDs)
	}
	if writes != 2 {
		t.Fatalf("write row events=%d want 2", writes)
	}
}

func uuidStringFromBytes(b []byte) string {
	if len(b) != 16 {
		return ""
	}
	return fmt.Sprintf("%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
		b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15])
}

func TestReplicaAutoPositionAndSemiSync(t *testing.T) {
	srv, srcDB := startRawTestServer(t)
	if _, err := srcDB.Exec(`SET GLOBAL rpl_semi_sync_source_enabled = ON`); err != nil {
		t.Fatal(err)
	}
	if _, err := srcDB.Exec(`SET GLOBAL rpl_semi_sync_source_timeout = 500`); err != nil {
		t.Fatal(err)
	}
	if _, err := srcDB.Exec(`CREATE TABLE ap_src (id BIGINT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := srcDB.Exec(`INSERT INTO ap_src VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}
	host, portStr, _ := net.SplitHostPort(srv.Addr())
	port, _ := strconv.Atoi(portStr)
	repDB, err := mkddb.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer repDB.Close()
	if _, err := repDB.Exec(`SET GLOBAL rpl_semi_sync_replica_enabled = ON`); err != nil {
		t.Fatal(err)
	}
	if _, err := repDB.Exec(`CHANGE REPLICATION SOURCE TO SOURCE_HOST='` + host + `', SOURCE_PORT=` + strconv.Itoa(port) + `, SOURCE_USER='root', SOURCE_PASSWORD='', SOURCE_AUTO_POSITION=1`); err != nil {
		t.Fatalf("change source: %v", err)
	}
	if _, err := repDB.Exec(`START REPLICA`); err != nil {
		t.Fatal(err)
	}
	defer repDB.Exec(`STOP REPLICA`)
	waitFor := func(cond func() bool, msg string) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				rs, _ := repDB.Query(`SHOW REPLICA STATUS`)
				var rows any
				if rs != nil {
					rows = rs.Rows
				}
				t.Fatalf("%s; replica status=%v", msg, rows)
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
	waitFor(func() bool {
		rs, err := repDB.Query(`SELECT v FROM ap_src WHERE id = 1`)
		return err == nil && len(rs.Rows) == 1 && rs.Rows[0][0] == int64(10)
	}, "auto-position replica did not catch up seed")
	// Semi-sync status counters on source show acknowledged transactions.
	rs, err := srcDB.Query(`SHOW STATUS LIKE 'Rpl_semi_sync_source_yes_transactions'`)
	if err != nil || len(rs.Rows) != 1 {
		t.Fatalf("semisync status=%v err=%v", rs, err)
	}
	if n, _ := strconv.ParseInt(fmt.Sprint(rs.Rows[0][1]), 10, 64); n < 1 {
		t.Fatalf("semisync yes transactions=%v", rs.Rows[0][1])
	}
	// Incremental changes replicate; stop/restart resumes from GTID set.
	if _, err := srcDB.Exec(`INSERT INTO ap_src VALUES (2, 20)`); err != nil {
		t.Fatal(err)
	}
	waitFor(func() bool {
		rs, err := repDB.Query(`SELECT COUNT(*) FROM ap_src`)
		return err == nil && len(rs.Rows) == 1 && rs.Rows[0][0] == int64(2)
	}, "incremental insert not applied via auto-position")
	if _, err := repDB.Exec(`STOP REPLICA`); err != nil {
		t.Fatal(err)
	}
	if _, err := srcDB.Exec(`INSERT INTO ap_src VALUES (3, 30)`); err != nil {
		t.Fatal(err)
	}
	if _, err := repDB.Exec(`START REPLICA`); err != nil {
		t.Fatal(err)
	}
	waitFor(func() bool {
		rs, err := repDB.Query(`SELECT COUNT(*) FROM ap_src`)
		return err == nil && len(rs.Rows) == 1 && rs.Rows[0][0] == int64(3)
	}, "auto-position restart did not catch up")
}

func TestSemiSyncMagicAndTimeout(t *testing.T) {
	srv, db := startRawTestServer(t)
	if _, err := db.Exec(`SET GLOBAL rpl_semi_sync_source_enabled = ON`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`SET GLOBAL rpl_semi_sync_source_timeout = 50`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE ss_t (id BIGINT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ss_t VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	ms, _ := db.Query(`SHOW MASTER STATUS`)
	fname := fmt.Sprint(ms.Rows[0][0])
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(4 * time.Second))
	pc := rawHandshake(t, conn)
	// SET @rpl_semi_sync_slave=1
	if err := pc.writePacket(0, append([]byte{comQuery}, []byte("SET @rpl_semi_sync_slave=1")...)); err != nil {
		t.Fatal(err)
	}
	if _, pkt, err := pc.readPacket(); err != nil || len(pkt) == 0 || pkt[0] != 0x00 {
		t.Fatalf("set opt-in failed: %v %v", pkt, err)
	}
	if err := pc.writePacket(0, append([]byte{comRegisterSlave}, []byte{0, 0, 0, 5}...)); err != nil {
		t.Fatal(err)
	}
	if _, pkt, err := pc.readPacket(); err != nil || len(pkt) == 0 || pkt[0] != 0x00 {
		t.Fatalf("register failed: %v %v", pkt, err)
	}
	dump := []byte{comBinlogDump}
	var u4 [4]byte
	binary.LittleEndian.PutUint32(u4[:], 4)
	dump = append(dump, u4[:]...)
	dump = append(dump, 1, 0) // NON_BLOCK
	binary.LittleEndian.PutUint32(u4[:], 5)
	dump = append(dump, u4[:]...)
	dump = append(dump, []byte(fname)...)
	if err := pc.writePacket(0, dump); err != nil {
		t.Fatal(err)
	}
	sawMagic := false
	for !sawMagic {
		_, pkt, err := pc.readPacket()
		if err != nil {
			t.Fatalf("read binlog packet: %v", err)
		}
		if len(pkt) < 20 || pkt[0] != 0 {
			continue
		}
		ev := pkt[1:]
		size := int(binary.LittleEndian.Uint32(ev[9:13]))
		if len(ev) == size {
			// The checksum can end in 0xef. The marker is outside the event.
			continue
		}
		if len(ev) != size+1 || ev[size] != 0xef {
			t.Fatalf("invalid semisync trailer: event size %d, received %d bytes", size, len(ev))
		}
		if ev[4] != evXIDByte {
			t.Fatalf("semisync magic attached to event type %d, want XID", ev[4])
		}
		sawMagic = true
	}
	// Do not ACK; wait for the source timeout to elapse.
	time.Sleep(120 * time.Millisecond)
	rs, err := db.Query(`SHOW STATUS LIKE 'Rpl_semi_sync_source_wait_timeouts'`)
	if err != nil || len(rs.Rows) != 1 {
		t.Fatalf("status rows=%v err=%v", rs, err)
	}
	if n, _ := strconv.ParseInt(fmt.Sprint(rs.Rows[0][1]), 10, 64); n < 1 {
		t.Fatalf("expected semisync wait timeout, rows=%v", rs.Rows)
	}
}
