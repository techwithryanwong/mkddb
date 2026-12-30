package mysqlwire

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestExternalMySQLClientCLI(t *testing.T) {
	path, err := exec.LookPath("mysql")
	if err != nil {
		t.Skip("mysql CLI not installed")
	}
	srv, db := startRawTestServer(t)
	if _, err := db.Exec(`CREATE TABLE ext_cli (id BIGINT PRIMARY KEY, name VARCHAR(16))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ext_cli VALUES (1, 'cli'), (2, 'ok')`); err != nil {
		t.Fatal(err)
	}
	addr := srv.Addr()
	i := strings.LastIndex(addr, ":")
	host, port := addr[:i], addr[i+1:]
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "--no-defaults", "--protocol=TCP", "-h", host, "-P", port, "-u", "root", "-N", "-B", "-e", "SELECT COUNT(*), SUM(id) FROM ext_cli WHERE name IN ('cli','ok'); SHOW VARIABLES LIKE 'binlog_checksum'")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("mysql CLI failed: %v output=%s", err, out)
	}
	text := string(out)
	if !strings.Contains(text, "2\t3") {
		t.Fatalf("external mysql CLI output missing result: %q", text)
	}
	if !strings.Contains(text, "binlog_checksum") || !strings.Contains(text, "CRC32") {
		t.Fatalf("external mysql CLI SHOW VARIABLES output: %q", text)
	}
}
