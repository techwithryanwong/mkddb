package mysqlwire

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"world.local/playground/internal/mkddb"
)

type discardConn struct{}

func (d *discardConn) Read([]byte) (int, error)         { return 0, net.ErrClosed }
func (d *discardConn) Write(p []byte) (int, error)      { return len(p), nil }
func (d *discardConn) Close() error                     { return nil }
func (d *discardConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (d *discardConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (d *discardConn) SetDeadline(time.Time) error      { return nil }
func (d *discardConn) SetReadDeadline(time.Time) error  { return nil }
func (d *discardConn) SetWriteDeadline(time.Time) error { return nil }

type bufferConn struct{ buf bytes.Buffer }

func (b *bufferConn) Read([]byte) (int, error)         { return 0, net.ErrClosed }
func (b *bufferConn) Write(p []byte) (int, error)      { return b.buf.Write(p) }
func (b *bufferConn) Close() error                     { return nil }
func (b *bufferConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (b *bufferConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (b *bufferConn) SetDeadline(time.Time) error      { return nil }
func (b *bufferConn) SetReadDeadline(time.Time) error  { return nil }
func (b *bufferConn) SetWriteDeadline(time.Time) error { return nil }

func TestReusableWireRowAndPacketBuffers(t *testing.T) {
	meta := []mkddb.ColumnMeta{}
	vals := []any{"abc", int64(12345), nil}
	rowBuf := make([]byte, 0, 128)
	allocs := testing.AllocsPerRun(200, func() {
		rowBuf = appendTextRowWithMeta(rowBuf[:0], vals, meta)
	})
	if allocs > 0.5 {
		t.Fatalf("text row encoding allocations per row = %.2f (row buffer not reused)", allocs)
	}
	cols := []columnDef{
		{Name: "a", Type: typeVarString, Charset: charsetUtf8mb4General},
		{Name: "b", Type: typeLongLong, Charset: charsetBinary},
		{Name: "c", Type: typeVarString, Charset: charsetUtf8mb4General},
	}
	binBuf := make([]byte, 0, 128)
	allocs = testing.AllocsPerRun(200, func() {
		binBuf = appendBinaryRow(binBuf[:0], cols, vals)
	})
	if allocs > 0.5 {
		t.Fatalf("binary row encoding allocations per row = %.2f", allocs)
	}

	// Packet framing reuse (non-compressed buffered response).
	dc := &discardConn{}
	pc := newPacketConn(dc)
	pc.autoFlush = false
	payload := []byte("rowdata")
	// Warm up outBuf capacity.
	for i := 0; i < 8; i++ {
		if err := pc.writePacket(0, payload); err != nil {
			t.Fatal(err)
		}
	}
	pc.outBuf = pc.outBuf[:0]
	allocs = testing.AllocsPerRun(100, func() {
		pc.outBuf = pc.outBuf[:0]
		_ = pc.writePacket(0, payload)
	})
	if allocs > 0.5 {
		t.Fatalf("framed packet buffering allocations per packet = %.2f", allocs)
	}
}

func TestWirePacketSplitAbove16MiB(t *testing.T) {
	bc := &bufferConn{}
	pc := newPacketConn(bc)
	pc.autoFlush = true
	const size = 17 << 20
	payload := make([]byte, size)
	for i := 0; i < 4096; i++ {
		payload[i] = byte(i)
	}
	if err := pc.writePacket(7, payload); err != nil {
		t.Fatal(err)
	}
	data := bc.buf.Bytes()
	if len(data) < 8 {
		t.Fatalf("short framed output %d", len(data))
	}
	l1 := int(data[0]) | int(data[1])<<8 | int(data[2])<<16
	if l1 != 0xffffff || data[3] != 7 {
		t.Fatalf("first header len=%x seq=%d", l1, data[3])
	}
	second := data[4+l1:]
	if len(second) < 4 {
		t.Fatalf("missing second packet header")
	}
	l2 := int(second[0]) | int(second[1])<<8 | int(second[2])<<16
	if l2 != size-0xffffff || second[3] != 8 {
		t.Fatalf("second header len=%d seq=%d want %d/8", l2, second[3], size-0xffffff)
	}
	if len(data) != 4+l1+4+l2 {
		t.Fatalf("framed total length=%d want %d", len(data), 4+l1+4+l2)
	}
	// Exact 0xffffff payload requires an empty continuation packet.
	bc2 := &bufferConn{}
	pc2 := newPacketConn(bc2)
	pc2.autoFlush = true
	exact := make([]byte, 0xffffff)
	if err := pc2.writePacket(3, exact); err != nil {
		t.Fatal(err)
	}
	exactData := bc2.buf.Bytes()
	if len(exactData) != 4+0xffffff+4 || exactData[3] != 3 || exactData[4+0xffffff] != 0 || exactData[4+0xffffff+1] != 0 || exactData[4+0xffffff+2] != 0 || exactData[4+0xffffff+3] != 4 {
		t.Fatalf("exact 16MiB-minus-1 packet framing invalid: len=%d", len(exactData))
	}
}

func TestWireSnapshotStreamingTextMetadata(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	dsn := fmt.Sprintf("root@tcp(%s)/mkddb?timeout=5s", addr)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `CREATE TABLE wsm (id BIGINT PRIMARY KEY, dt DATETIME NOT NULL, amount DECIMAL(10,2) NOT NULL, note VARCHAR(16) NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO wsm VALUES (1,'2026-12-20 12:34:56',12.50,'alpha'),(2,'2026-12-19 01:02:03',3.05,'beta')`); err != nil {
		t.Fatal(err)
	}
	query := `SELECT id, dt, amount, note FROM wsm`
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		t.Fatalf("streamed snapshot query: %v", err)
	}
	var lines []string
	for rows.Next() {
		var id int64
		var dt, amount, note string
		if err := rows.Scan(&id, &dt, &amount, &note); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		lines = append(lines, fmt.Sprintf("%d|%s|%s|%s", id, dt, amount, note))
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Fatal(err)
	}
	rows.Close()
	got := strings.Join(lines, ",")
	if got != "1|2026-12-20 12:34:56|12.50|alpha,2|2026-12-19 01:02:03|3.05|beta" {
		t.Fatalf("streamed text rows=%q", got)
	}
	// Materialized ordered path must produce equivalent formatted values.
	var dt, amount string
	if err := db.QueryRowContext(ctx, `SELECT dt, amount FROM wsm WHERE id = 2`).Scan(&dt, &amount); err != nil {
		t.Fatal(err)
	}
	if dt != "2026-12-19 01:02:03" || amount != "3.05" {
		t.Fatalf("materialized dt=%q amount=%q", dt, amount)
	}
}
