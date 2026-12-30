package mysqlwire

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"world.local/playground/internal/mkddb"
)

func copyDataDirFiles(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatalf("read src dir: %v", err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		in, err := os.Open(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out, err := os.Create(filepath.Join(dst, e.Name()))
		if err != nil {
			_ = in.Close()
			t.Fatal(err)
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = in.Close()
			_ = out.Close()
			t.Fatal(err)
		}
		_ = out.Sync()
		_ = out.Close()
		_ = in.Close()
	}
	return dst
}

func startReplicaWireServer(t *testing.T, db *mkddb.DB) (*Server, string, func()) {
	t.Helper()
	srv := NewServer(db, "127.0.0.1:0")
	if err := srv.Listen(); err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		close(done)
	}()
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		_ = srv.Close()
		<-done
	}
	return srv, srv.Addr(), stop
}

func replicaWirePort(t *testing.T, addr string) int {
	t.Helper()
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split addr %q: %v", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse port %q: %v", portStr, err)
	}
	return port
}

func TestExternalReplicaFailoverToPromotedCopy(t *testing.T) {
	srcDir := t.TempDir()
	srcDB, err := mkddb.Open(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	aSrv, aAddr, stopA := startReplicaWireServer(t, srcDB)
	_ = aSrv
	host, _, err := net.SplitHostPort(aAddr)
	if err != nil {
		t.Fatal(err)
	}
	aPort := replicaWirePort(t, aAddr)

	if _, err := srcDB.Exec(`CREATE TABLE failover_t (id BIGINT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := srcDB.Exec(`INSERT INTO failover_t VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}

	repDB, err := mkddb.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer repDB.Close()
	if _, err := repDB.Exec(`CHANGE REPLICATION SOURCE TO SOURCE_HOST='` + host + `', SOURCE_PORT=` + strconv.Itoa(aPort) + `, SOURCE_USER='root', SOURCE_PASSWORD=''`); err != nil {
		t.Fatalf("change source: %v", err)
	}
	if _, err := repDB.Exec(`START REPLICA`); err != nil {
		t.Fatalf("start replica: %v", err)
	}
	defer repDB.Exec(`STOP REPLICA`)

	waitFor := func(msg string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			if cond() {
				return
			}
			if time.Now().After(deadline) {
				rs, qerr := repDB.Query(`SHOW REPLICA STATUS`)
				var rows any
				if rs != nil {
					rows = rs.Rows
				}
				t.Fatalf("%s; replica status rows=%v err=%v", msg, rows, qerr)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	waitFor("replica did not catch up initial seed", func() bool {
		rs, qerr := repDB.Query(`SELECT v FROM failover_t WHERE id = 1`)
		return qerr == nil && len(rs.Rows) == 1 && rs.Rows[0][0] == int64(10)
	})
	if _, err := srcDB.Exec(`INSERT INTO failover_t VALUES (2, 20)`); err != nil {
		t.Fatal(err)
	}
	waitFor("replica did not apply row 2", func() bool {
		rs, qerr := repDB.Query(`SELECT COUNT(*) FROM failover_t WHERE id = 2 AND v = 20`)
		return qerr == nil && len(rs.Rows) == 1 && rs.Rows[0][0] == int64(1)
	})

	// Simulate primary A failure and promote a new primary from a copy of A's
	// data directory (binlog files/positions continue seamlessly).
	stopA()
	if err := srcDB.Close(); err != nil {
		t.Fatalf("close primary A: %v", err)
	}
	promotedDir := copyDataDirFiles(t, srcDir)
	promotedDB, err := mkddb.Open(promotedDir)
	if err != nil {
		t.Fatalf("open promoted primary: %v", err)
	}
	defer promotedDB.Close()
	_, bAddr, stopB := startReplicaWireServer(t, promotedDB)
	defer stopB()
	bPort := replicaWirePort(t, bAddr)

	// Stop the old channel, re-point the replica at the promoted primary, and
	// resume replication from the retained binlog position.
	if _, err := repDB.Exec(`STOP REPLICA`); err != nil {
		t.Fatalf("stop replica: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	if _, err := repDB.Exec(`CHANGE REPLICATION SOURCE TO SOURCE_HOST='` + host + `', SOURCE_PORT=` + strconv.Itoa(bPort) + `, SOURCE_USER='root', SOURCE_PASSWORD=''`); err != nil {
		t.Fatalf("re-point replica: %v", err)
	}
	if _, err := repDB.Exec(`START REPLICA`); err != nil {
		t.Fatalf("restart replica: %v", err)
	}

	// New writes on the promoted primary must reach the replica, and all
	// pre-failover rows must remain intact.
	if _, err := promotedDB.Exec(`INSERT INTO failover_t VALUES (3, 30)`); err != nil {
		t.Fatalf("write to promoted primary: %v", err)
	}
	if _, err := promotedDB.Exec(`UPDATE failover_t SET v = 11 WHERE id = 1`); err != nil {
		t.Fatalf("update promoted primary: %v", err)
	}
	waitFor("replica did not apply promoted-primary changes", func() bool {
		rs, qerr := repDB.Query(`SELECT COUNT(*) FROM failover_t WHERE (id = 1 AND v = 11) OR (id = 2 AND v = 20) OR (id = 3 AND v = 30)`)
		return qerr == nil && len(rs.Rows) == 1 && rs.Rows[0][0] == int64(3)
	})
	if got, qerr := repDB.Query(`SELECT COUNT(*) FROM failover_t`); qerr != nil || got.Rows[0][0] != int64(3) {
		t.Fatalf("replica final count=%v err=%v", func() any {
			if got == nil {
				return nil
			}
			return got.Rows
		}(), qerr)
	}
}
