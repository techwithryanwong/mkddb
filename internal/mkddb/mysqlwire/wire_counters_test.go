package mysqlwire

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestWireNetworkSocketAndBufferCounters(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sqlDB, err := sql.Open("mysql", fmt.Sprintf("root@tcp(%s)/mkddb", addr))
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	sqlDB.SetMaxOpenConns(1)
	mustConnExec := func(q string, args ...any) {
		t.Helper()
		if _, err := sqlDB.ExecContext(ctx, q, args...); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	mustConnExec(`CREATE TABLE wire_ctr (id INT PRIMARY KEY, v INT)`)
	mustConnExec(`INSERT INTO wire_ctr VALUES (1, 10), (2, 20)`)
	var v int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT v FROM wire_ctr WHERE id = 2`).Scan(&v); err != nil || v != 20 {
		t.Fatalf("select v=%d err=%v", v, err)
	}

	statusNum := func(name string) int64 {
		t.Helper()
		var vn, val string
		if err := sqlDB.QueryRowContext(ctx, `SHOW STATUS LIKE '`+name+`'`).Scan(&vn, &val); err != nil {
			t.Fatalf("show status %s: %v", name, err)
		}
		if vn != name {
			t.Fatalf("show status %s returned variable %q", name, vn)
		}
		n, err := strconv.ParseInt(val, 10, 64)
		if err != nil {
			t.Fatalf("status %s value %q: %v", name, val, err)
		}
		return n
	}
	if got := statusNum("Bytes_received"); got <= 0 {
		t.Fatalf("wire Bytes_received=%d", got)
	}
	if got := statusNum("Bytes_sent"); got <= 0 {
		t.Fatalf("wire Bytes_sent=%d", got)
	}
	if got := statusNum("Connections"); got < 1 {
		t.Fatalf("Connections=%d", got)
	}
	if got := statusNum("Innodb_buffer_pool_read_requests"); got <= 0 {
		t.Fatalf("wire buffer read_requests=%d", got)
	}
	if got := statusNum("Innodb_buffer_pool_write_requests"); got <= 0 {
		t.Fatalf("wire buffer write_requests=%d", got)
	}

	// performance_schema global_status/session_status and socket tables use the
	// real wire byte/socket instrumentation.
	var sval int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT CAST(VARIABLE_VALUE AS SIGNED) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Bytes_received'`).Scan(&sval); err != nil || sval <= 0 {
		t.Fatalf("global_status Bytes_received=%d err=%v", sval, err)
	}
	if err := sqlDB.QueryRowContext(ctx, `SELECT CAST(VARIABLE_VALUE AS SIGNED) FROM performance_schema.session_status WHERE VARIABLE_NAME = 'Bytes_sent'`).Scan(&sval); err != nil || sval <= 0 {
		t.Fatalf("session_status Bytes_sent=%d err=%v", sval, err)
	}
	var sockCount int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM performance_schema.socket_instances`).Scan(&sockCount); err != nil || sockCount < 1 {
		t.Fatalf("socket_instances=%d err=%v", sockCount, err)
	}
	var readBytes, writeBytes int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT COALESCE(SUM(SUM_NUMBER_OF_BYTES_READ), 0), COALESCE(SUM(SUM_NUMBER_OF_BYTES_WRITE), 0) FROM performance_schema.socket_summary_by_instance`).Scan(&readBytes, &writeBytes); err != nil {
		t.Fatalf("socket_summary_by_instance: %v", err)
	}
	if readBytes <= 0 || writeBytes <= 0 {
		t.Fatalf("socket summary bytes read=%d write=%d", readBytes, writeBytes)
	}
	var evRead, evWrite int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT SUM_NUMBER_OF_BYTES_READ, SUM_NUMBER_OF_BYTES_WRITE FROM performance_schema.socket_summary_by_event_name LIMIT 1`).Scan(&evRead, &evWrite); err != nil {
		t.Fatalf("socket_summary_by_event_name: %v", err)
	}
	if evRead <= 0 || evWrite <= 0 {
		t.Fatalf("socket event bytes read=%d write=%d", evRead, evWrite)
	}

	// optimizer_trace works across wire snapshot sessions and information_schema.
	mustConnExec(`SET optimizer_trace = 'enabled=on'`)
	var ov int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT v FROM wire_ctr WHERE id = 1`).Scan(&ov); err != nil || ov != 10 {
		t.Fatalf("trace select v=%d err=%v", ov, err)
	}
	var traceQuery, traceText string
	if err := sqlDB.QueryRowContext(ctx, `SELECT QUERY, TRACE FROM information_schema.optimizer_trace`).Scan(&traceQuery, &traceText); err != nil {
		t.Fatalf("wire optimizer_trace: %v", err)
	}
	if traceQuery != `SELECT v FROM wire_ctr WHERE id = 1` || !strings.Contains(traceText, "join_optimization") || !strings.Contains(traceText, "table_access") {
		t.Fatalf("wire optimizer_trace query=%q content=%s", traceQuery, traceText)
	}
	var varVal string
	if err := sqlDB.QueryRowContext(ctx, `SHOW VARIABLES LIKE 'optimizer_trace'`).Scan(new(string), &varVal); err != nil || !strings.Contains(varVal, "enabled=on") {
		t.Fatalf("wire SHOW VARIABLES optimizer_trace=%q err=%v", varVal, err)
	}
}
