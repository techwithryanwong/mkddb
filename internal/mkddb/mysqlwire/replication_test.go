package mysqlwire

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"world.local/playground/internal/mkddb"
)

func TestBinlogReplicationEndToEnd(t *testing.T) {
	srcDir := t.TempDir()
	srcDB, err := mkddb.Open(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()
	srcSrv := NewServer(srcDB, "127.0.0.1:0")
	if err := srcSrv.Listen(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	srcDone := make(chan struct{})
	go func() {
		_ = srcSrv.Serve(ctx)
		close(srcDone)
	}()
	defer func() {
		cancel()
		_ = srcSrv.Close()
		<-srcDone
	}()
	host, portStr, err := net.SplitHostPort(srcSrv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(portStr)

	// Seed source before configuring the replica.
	if _, err := srcDB.Exec(`CREATE TABLE repl_src (id BIGINT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := srcDB.Exec(`INSERT INTO repl_src VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}

	repDir := t.TempDir()
	repDB, err := mkddb.Open(repDir)
	if err != nil {
		t.Fatal(err)
	}
	defer repDB.Close()
	if _, err := repDB.Exec(`CHANGE REPLICATION SOURCE TO SOURCE_HOST='` + host + `', SOURCE_PORT=` + strconv.Itoa(port) + `, SOURCE_USER='root', SOURCE_PASSWORD=''`); err != nil {
		t.Fatalf("change source: %v", err)
	}
	if _, err := repDB.Exec(`START REPLICA`); err != nil {
		t.Fatalf("start replica: %v", err)
	}
	defer repDB.Exec(`STOP REPLICA`)

	// Wait for initial catch-up.
	waitFor := func(cond func() bool, msg string) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for {
			if cond() {
				return
			}
			if time.Now().After(deadline) {
				status := repDB.QueryStatement
				_ = status
				rs, qerr := repDB.Query(`SHOW REPLICA STATUS`)
				t.Fatalf("%s; replica status rows=%v err=%v", msg, func() any {
					if rs == nil {
						return nil
					}
					return rs.Rows
				}(), qerr)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	waitFor(func() bool {
		rs, qerr := repDB.Query(`SELECT v FROM repl_src WHERE id = 1`)
		return qerr == nil && len(rs.Rows) == 1 && rs.Rows[0][0] == int64(10)
	}, "replica did not catch up initial seed")

	if _, err := srcDB.Exec(`INSERT INTO repl_src VALUES (2, 20)`); err != nil {
		t.Fatal(err)
	}
	if _, err := srcDB.Exec(`UPDATE repl_src SET v = 25 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	waitFor(func() bool {
		rs, qerr := repDB.Query(`SELECT COUNT(*) FROM repl_src WHERE (id = 1 AND v = 25) OR (id = 2 AND v = 20)`)
		return qerr == nil && len(rs.Rows) == 1 && rs.Rows[0][0] == int64(2)
	}, "replica did not apply incremental changes")

	// GTID/binlog admin projections include executed GTIDs.
	ms := func() *mkddb.ResultSet {
		rs, qerr := srcDB.Query(`SHOW MASTER STATUS`)
		if qerr != nil {
			t.Fatalf("master status: %v", qerr)
		}
		return rs
	}
	rsMaster := ms()
	if len(rsMaster.Rows) != 1 || len(rsMaster.Rows[0]) < 5 {
		t.Fatalf("master status rows=%v", rsMaster.Rows)
	}
	events, err := srcDB.Query(`SHOW BINLOG EVENTS`)
	if err != nil || len(events.Rows) == 0 {
		t.Fatalf("binlog events rows=%d err=%v", len(events.Rows), err)
	}
}
