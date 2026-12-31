package protocol

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type sqlTestMsg struct {
	typ  byte
	data []byte
}

type sqlTestConn struct {
	t      testing.TB
	stream Stream
	reader *bufio.Reader
	errCh  chan error
	cancel context.CancelFunc
}

func newSQLTestConn(t testing.TB, cfg SQLConfig) *sqlTestConn {
	t.Helper()
	srvStream, cliStream := NewPipePair()
	_, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- ServeSQLConnectionWithConfig(srvStream, cfg) }()
	return &sqlTestConn{t: t, stream: cliStream, reader: bufio.NewReader(cliStream), errCh: errCh, cancel: cancel}
}

func (c *sqlTestConn) close() error {
	_ = c.stream.Close()
	c.cancel()
	select {
	case err := <-c.errCh:
		return err
	case <-time.After(2 * time.Second):
		return errors.New("SQL server did not exit")
	}
}

func (c *sqlTestConn) write(p []byte) {
	c.t.Helper()
	if _, err := c.stream.Write(p); err != nil {
		c.t.Fatalf("SQL write: %v", err)
	}
}

func (c *sqlTestConn) writeMsg(typ byte, payload []byte) {
	var hdr [5]byte
	hdr[0] = typ
	binary.BigEndian.PutUint32(hdr[1:], uint32(len(payload)+4))
	buf := append(hdr[:], payload...)
	c.write(buf)
}

func (c *sqlTestConn) readMsg() (sqlTestMsg, error) {
	typ, err := c.reader.ReadByte()
	if err != nil {
		return sqlTestMsg{}, err
	}
	var lenBuf [4]byte
	if _, err := io.ReadFull(c.reader, lenBuf[:]); err != nil {
		return sqlTestMsg{}, err
	}
	n := int(binary.BigEndian.Uint32(lenBuf[:]))
	if n < 4 {
		return sqlTestMsg{}, errors.New("bad length")
	}
	data := make([]byte, n-4)
	if _, err := io.ReadFull(c.reader, data); err != nil {
		return sqlTestMsg{}, err
	}
	return sqlTestMsg{typ: typ, data: data}, nil
}

func sqlTestWriteStartup(c *sqlTestConn, user, db string) {
	var b bytes.Buffer
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], 196608)
	b.Write(tmp[:])
	for _, kv := range [][2]string{{"user", user}, {"database", db}, {"application_name", "sql-test"}} {
		b.WriteString(kv[0])
		b.WriteByte(0)
		b.WriteString(kv[1])
		b.WriteByte(0)
	}
	b.WriteByte(0)
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], uint32(b.Len()+4))
	c.write(append(l[:], b.Bytes()...))
}

func (c *sqlTestConn) readUntilReady() []sqlTestMsg {
	c.t.Helper()
	var out []sqlTestMsg
	for {
		m, err := c.readMsg()
		if err != nil {
			c.t.Fatalf("read pgwire: %v", err)
		}
		out = append(out, m)
		if m.typ == 'Z' {
			return out
		}
		if m.typ == 'E' {
			// ErrorResponse may be followed by ReadyForQuery; keep reading.
		}
	}
}

func (c *sqlTestConn) startupTrust(user, db string) []sqlTestMsg {
	c.t.Helper()
	sqlTestWriteStartup(c, user, db)
	return c.readUntilReady()
}

func (c *sqlTestConn) simpleQuery(sql string) []sqlTestMsg {
	c.t.Helper()
	c.writeMsg('Q', append([]byte(sql), 0))
	return c.readUntilReady()
}

func sqlTestErrorFields(data []byte) map[string]string {
	out := map[string]string{}
	i := 0
	for i < len(data) && data[i] != 0 {
		code := data[i]
		i++
		start := i
		for i < len(data) && data[i] != 0 {
			i++
		}
		out[string(code)] = string(data[start:i])
		i++
	}
	return out
}

func sqlTestRowDescription(data []byte) []string {
	if len(data) < 2 {
		return nil
	}
	n := int(binary.BigEndian.Uint16(data[:2]))
	pos := 2
	var names []string
	for i := 0; i < n && pos < len(data); i++ {
		end := pos
		for end < len(data) && data[end] != 0 {
			end++
		}
		names = append(names, string(data[pos:end]))
		pos = end + 1 + 18
	}
	return names
}

func sqlTestDataRow(data []byte) []*string {
	if len(data) < 2 {
		return nil
	}
	n := int(binary.BigEndian.Uint16(data[:2]))
	pos := 2
	out := make([]*string, n)
	for i := 0; i < n; i++ {
		if pos+4 > len(data) {
			break
		}
		l := int(int32(binary.BigEndian.Uint32(data[pos : pos+4])))
		pos += 4
		if l < 0 {
			out[i] = nil
			continue
		}
		s := string(data[pos : pos+l])
		out[i] = &s
		pos += l
	}
	return out
}

type sqlTestResult struct {
	columns []string
	rows    [][]*string
	tags    []string
	err     map[string]string
	msgs    []sqlTestMsg
}

func sqlTestDecode(msgs []sqlTestMsg) sqlTestResult {
	var res sqlTestResult
	res.msgs = msgs
	for _, m := range msgs {
		switch m.typ {
		case 'T':
			res.columns = sqlTestRowDescription(m.data)
		case 'D':
			res.rows = append(res.rows, sqlTestDataRow(m.data))
		case 'C':
			tag := strings.TrimSuffix(string(m.data), "\x00")
			res.tags = append(res.tags, tag)
		case 'E':
			res.err = sqlTestErrorFields(m.data)
		}
	}
	return res
}

func TestSQLWireSimpleQueryAggregateAndDML(t *testing.T) {
	engine := newRestTestEngine()
	engine.addDoc("db", "c", core.Document{
		{Key: "_id", Value: restTestStr("o1")}, {Key: "name", Value: restTestStr("Alice")},
		{Key: "age", Value: core.Value{Kind: core.KindInt32, Int32: 35}}, {Key: "status", Value: restTestStr("new")},
	})
	engine.addDoc("db", "c", core.Document{
		{Key: "_id", Value: restTestStr("o2")}, {Key: "name", Value: restTestStr("Bob")},
		{Key: "age", Value: core.Value{Kind: core.KindInt32, Int32: 25}}, {Key: "status", Value: restTestStr("old")},
	})
	engine.addDoc("db", "c", core.Document{
		{Key: "_id", Value: restTestStr("o3")}, {Key: "name", Value: restTestStr("Carol")},
		{Key: "age", Value: core.Value{Kind: core.KindInt32, Int32: 40}}, {Key: "status", Value: restTestStr("new")},
	})
	c := newSQLTestConn(t, SQLConfig{Engine: engine})
	defer c.close()
	startup := c.startupTrust("alice", "db")
	var sawAuthOK bool
	for _, m := range startup {
		if m.typ == 'R' && len(m.data) == 4 && binary.BigEndian.Uint32(m.data) == 0 {
			sawAuthOK = true
		}
	}
	if !sawAuthOK {
		t.Fatalf("startup missing AuthenticationOk: %+v", startup)
	}

	// Simple SELECT with json path filter and LIMIT.
	res := sqlTestDecode(c.simpleQuery(`SELECT doc FROM c WHERE doc->>'status' = 'new' LIMIT 10;`))
	if res.err != nil {
		t.Fatalf("select error: %v", res.err)
	}
	if len(res.columns) != 1 || res.columns[0] != "doc" || len(res.rows) != 2 {
		t.Fatalf("select result cols=%v rows=%d msgs=%+v", res.columns, len(res.rows), res.msgs)
	}
	if len(res.tags) != 1 || res.tags[0] != "SELECT 2" {
		t.Fatalf("tags = %v", res.tags)
	}
	var foundAlice, foundCarol bool
	for _, row := range res.rows {
		if row[0] == nil {
			t.Fatal("null doc row")
		}
		d, err := codec.FromJSON(*row[0])
		if err != nil {
			t.Fatalf("doc JSON: %v", err)
		}
		name, _ := codec.Get(d, "name")
		if name.Str == "Alice" {
			foundAlice = true
		}
		if name.Str == "Carol" {
			foundCarol = true
		}
	}
	if !foundAlice || !foundCarol {
		t.Fatalf("missing rows: %+v", res.rows)
	}

	// Projection with cast + ORDER BY + LIMIT.
	res = sqlTestDecode(c.simpleQuery(`SELECT doc->>'name' AS name, doc->>'age' AS age FROM c WHERE doc->>'age'::int > 30 ORDER BY name LIMIT 10`))
	if res.err != nil {
		t.Fatalf("projection error: %v", res.err)
	}
	if len(res.columns) != 2 || res.columns[0] != "name" || res.columns[1] != "age" || len(res.rows) != 2 {
		t.Fatalf("projection cols=%v rows=%v", res.columns, res.rows)
	}
	if *res.rows[0][0] != "Alice" || *res.rows[0][1] != "35" || *res.rows[1][0] != "Carol" || *res.rows[1][1] != "40" {
		t.Fatalf("projection rows = %v %v", *res.rows[0][0], *res.rows[1][0])
	}

	// Group by + HAVING + ORDER BY aggregate.
	res = sqlTestDecode(c.simpleQuery(`SELECT doc->>'status' AS status, COUNT(*) AS n FROM c WHERE doc->>'status' <> 'cancelled' GROUP BY doc->>'status' HAVING COUNT(*) > 1 ORDER BY n DESC LIMIT 5`))
	if res.err != nil {
		t.Fatalf("aggregate error: %v", res.err)
	}
	if len(res.columns) != 2 || len(res.rows) != 1 || *res.rows[0][0] != "new" || *res.rows[0][1] != "2" {
		t.Fatalf("aggregate cols=%v rows=%v msgs=%+v", res.columns, res.rows, res.msgs)
	}

	// INSERT from JSON literal.
	res = sqlTestDecode(c.simpleQuery(`INSERT INTO c (doc) VALUES ('{"_id":"o4","name":"Dan","age":50,"status":"new"}')`))
	if res.err != nil || len(res.tags) != 1 || res.tags[0] != "INSERT 0 1" {
		t.Fatalf("insert res err=%v tags=%v", res.err, res.tags)
	}
	res = sqlTestDecode(c.simpleQuery(`SELECT doc->>'name' AS name FROM c WHERE doc->>'_id' = 'o4'`))
	if res.err != nil || len(res.rows) != 1 || *res.rows[0][0] != "Dan" {
		t.Fatalf("select inserted = err=%v rows=%v", res.err, res.rows)
	}

	// UPDATE with json_set + CAST(now()) + RETURNING doc.
	res = sqlTestDecode(c.simpleQuery(`UPDATE c SET doc = json_set(doc, '$.status', 'paid', '$.paidAt', CAST(now() AS TIMESTAMP)) WHERE doc->>'_id' = 'o1' RETURNING doc`))
	if res.err != nil {
		t.Fatalf("update error: %v", res.err)
	}
	if len(res.tags) != 1 || res.tags[0] != "UPDATE 1" || len(res.rows) != 1 {
		t.Fatalf("update tags=%v rows=%v", res.tags, res.rows)
	}
	updated, err := codec.FromJSON(*res.rows[0][0])
	if err != nil {
		t.Fatal(err)
	}
	st, _ := codec.Get(updated, "status")
	paidAt, hasPaidAt := codec.Get(updated, "paidAt")
	if st.Str != "paid" || !hasPaidAt || paidAt.Kind != core.KindDateTime {
		t.Fatalf("updated doc = %+v", updated)
	}

	// DELETE with RETURNING.
	res = sqlTestDecode(c.simpleQuery(`DELETE FROM c WHERE doc->>'status' = 'old' RETURNING doc`))
	if res.err != nil || len(res.tags) != 1 || res.tags[0] != "DELETE 1" || len(res.rows) != 1 {
		t.Fatalf("delete res err=%v tags=%v rows=%v", res.err, res.tags, res.rows)
	}
	deleted, _ := codec.FromJSON(*res.rows[0][0])
	idv, _ := codec.Get(deleted, "_id")
	if idv.Str != "o2" {
		t.Fatalf("deleted doc id = %q", idv.Str)
	}

	// Multiple statements in one simple query.
	res = sqlTestDecode(c.simpleQuery(`SELECT doc->>'name' AS name FROM c WHERE doc->>'_id' = 'o3'; SELECT doc->>'name' AS name FROM c WHERE doc->>'_id' = 'o4'`))
	if res.err != nil || len(res.tags) != 2 || len(res.rows) != 2 {
		t.Fatalf("multi statement err=%v tags=%v rows=%d", res.err, res.tags, len(res.rows))
	}
	// Empty query.
	if msgs := c.simpleQuery(`;`); len(msgs) != 2 || msgs[0].typ != 'I' || msgs[1].typ != 'Z' {
		t.Fatalf("empty query msgs = %+v", msgs)
	}
	// Syntax error -> 42601; connection continues.
	res = sqlTestDecode(c.simpleQuery(`SELEC syntax error`))
	if res.err == nil || res.err["C"] != "42601" {
		t.Fatalf("syntax error = %+v", res.err)
	}
	// Unsupported feature -> 0A000.
	res = sqlTestDecode(c.simpleQuery(`SELECT o.doc FROM c o INNER JOIN c x ON o.doc->>'_id' = x.doc->>'_id'`))
	if res.err == nil || res.err["C"] != "0A000" {
		t.Fatalf("unsupported join error = %+v", res.err)
	}
}

func TestSQLWireExtendedQueryAndParams(t *testing.T) {
	engine := newRestTestEngine()
	engine.addDoc("db", "c", core.Document{{Key: "_id", Value: restTestStr("1")}, {Key: "name", Value: restTestStr("Alice")}, {Key: "status", Value: restTestStr("new")}})
	engine.addDoc("db", "c", core.Document{{Key: "_id", Value: restTestStr("2")}, {Key: "name", Value: restTestStr("Carol")}, {Key: "status", Value: restTestStr("new")}})
	engine.addDoc("db", "c", core.Document{{Key: "_id", Value: restTestStr("3")}, {Key: "name", Value: restTestStr("Bob")}, {Key: "status", Value: restTestStr("old")}})
	c := newSQLTestConn(t, SQLConfig{Engine: engine})
	defer c.close()
	c.startupTrust("alice", "db")

	// Parse statement with one text parameter.
	parsePayload := append([]byte("s1"), 0)
	parsePayload = append(parsePayload, []byte(`SELECT doc->>'name' AS name FROM c WHERE doc->>'status' = $1 ORDER BY name`)...)
	parsePayload = append(parsePayload, 0, 0, 1)
	var oid [4]byte
	binary.BigEndian.PutUint32(oid[:], 25)
	parsePayload = append(parsePayload, oid[:]...)
	c.writeMsg('P', parsePayload)
	if m, err := c.readMsg(); err != nil || m.typ != '1' {
		t.Fatalf("Parse reply = %+v err=%v", m, err)
	}

	// Bind portal with parameter "new".
	var bind []byte
	bind = append(bind, []byte("p1")...)
	bind = append(bind, 0)
	bind = append(bind, []byte("s1")...)
	bind = append(bind, 0)
	bind = append(bind, 0, 0) // 0 param formats
	bind = append(bind, 0, 1) // 1 param
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], 3)
	bind = append(bind, l[:]...)
	bind = append(bind, []byte("new")...)
	bind = append(bind, 0, 0) // 0 result formats
	c.writeMsg('B', bind)
	if m, err := c.readMsg(); err != nil || m.typ != '2' {
		t.Fatalf("Bind reply = %+v err=%v", m, err)
	}

	// Describe portal -> RowDescription.
	c.writeMsg('D', append([]byte{'P'}, append([]byte("p1"), 0)...))
	descMsg, err := c.readMsg()
	if err != nil || descMsg.typ != 'T' {
		t.Fatalf("Describe portal = %+v err=%v", descMsg, err)
	}
	if cols := sqlTestRowDescription(descMsg.data); len(cols) != 1 || cols[0] != "name" {
		t.Fatalf("describe cols = %v", cols)
	}
	// Describe statement -> ParameterDescription + RowDescription.
	c.writeMsg('D', append([]byte{'S'}, append([]byte("s1"), 0)...))
	paramDesc, err := c.readMsg()
	if err != nil || paramDesc.typ != 't' || len(paramDesc.data) < 6 || binary.BigEndian.Uint32(paramDesc.data[2:6]) != 25 {
		t.Fatalf("ParameterDescription = %+v err=%v", paramDesc, err)
	}
	rowDesc, err := c.readMsg()
	if err != nil || rowDesc.typ != 'T' {
		t.Fatalf("Describe statement RowDescription = %+v err=%v", rowDesc, err)
	}

	// Execute with maxRows=1 -> one DataRow + PortalSuspended.
	execPayload := append([]byte("p1"), 0)
	var max1 [4]byte
	binary.BigEndian.PutUint32(max1[:], 1)
	execPayload = append(execPayload, max1[:]...)
	c.writeMsg('E', execPayload)
	m1, err := c.readMsg()
	if err != nil || m1.typ != 'D' {
		t.Fatalf("Execute 1 reply = %+v err=%v", m1, err)
	}
	if row := sqlTestDataRow(m1.data); len(row) != 1 || row[0] == nil || *row[0] != "Alice" {
		t.Fatalf("first row = %v", row)
	}
	m2, err := c.readMsg()
	if err != nil || m2.typ != 's' {
		t.Fatalf("expected PortalSuspended, got %+v err=%v", m2, err)
	}
	// Execute remaining maxRows=0 -> second row + CommandComplete.
	var max0 [4]byte
	c.writeMsg('E', append(append([]byte("p1"), 0), max0[:]...))
	rowMsg, err := c.readMsg()
	if err != nil || rowMsg.typ != 'D' {
		t.Fatalf("Execute remainder row = %+v err=%v", rowMsg, err)
	}
	row := sqlTestDataRow(rowMsg.data)
	if len(row) != 1 || row[0] == nil || *row[0] != "Carol" {
		t.Fatalf("second row = %v", row)
	}
	cmdMsg, err := c.readMsg()
	if err != nil || cmdMsg.typ != 'C' || strings.TrimSuffix(string(cmdMsg.data), "\x00") != "SELECT 2" {
		t.Fatalf("CommandComplete = %+v err=%v", cmdMsg, err)
	}
	// Sync -> Ready.
	c.writeMsg('S', nil)
	if m, err := c.readMsg(); err != nil || m.typ != 'Z' {
		t.Fatalf("Sync reply = %+v err=%v", m, err)
	}
	// Close statement and portal.
	c.writeMsg('C', append([]byte{'P'}, append([]byte("p1"), 0)...))
	if m, err := c.readMsg(); err != nil || m.typ != '3' {
		t.Fatalf("Close portal reply = %+v err=%v", m, err)
	}
	c.writeMsg('C', append([]byte{'S'}, append([]byte("s1"), 0)...))
	if m, err := c.readMsg(); err != nil || m.typ != '3' {
		t.Fatalf("Close statement reply = %+v err=%v", m, err)
	}
	// Bind to missing statement -> 26000, then Sync.
	bindBad := append([]byte("p2"), 0)
	bindBad = append(bindBad, []byte("missing")...)
	bindBad = append(bindBad, 0, 0, 0, 0, 0, 0)
	c.writeMsg('B', bindBad)
	errMsg, err := c.readMsg()
	if err != nil || errMsg.typ != 'E' {
		t.Fatalf("Bind missing stmt reply = %+v err=%v", errMsg, err)
	}
	if ef := sqlTestErrorFields(errMsg.data); ef["C"] != "26000" {
		t.Fatalf("Bind error fields = %v", ef)
	}
	c.writeMsg('S', nil)
	if m, err := c.readMsg(); err != nil || m.typ != 'Z' {
		t.Fatalf("Sync after error = %+v err=%v", m, err)
	}
}

func TestSQLWireAuthenticationSSLRequestAndSCRAM(t *testing.T) {
	engine := newRestTestEngine()
	engine.addDoc("db", "c", core.Document{{Key: "_id", Value: restTestStr("1")}, {Key: "name", Value: restTestStr("Alice")}})

	// Cleartext auth success + failure.
	cfg := SQLConfig{
		Engine:         engine,
		RequireAuth:    true,
		AllowCleartext: true,
		VerifyPassword: func(user, pass string) (bool, error) {
			return user == "alice" && pass == "secret", nil
		},
	}
	c := newSQLTestConn(t, cfg)
	defer c.close()
	// SSLRequest gets 'N'.
	var ssl [8]byte
	binary.BigEndian.PutUint32(ssl[:4], 8)
	binary.BigEndian.PutUint32(ssl[4:], 80877103)
	c.write(ssl[:])
	b, err := c.reader.ReadByte()
	if err != nil || b != 'N' {
		t.Fatalf("SSLRequest reply = %q err=%v", b, err)
	}
	sqlTestWriteStartup(c, "alice", "db")
	authMsg, err := c.readMsg()
	if err != nil || authMsg.typ != 'R' || binary.BigEndian.Uint32(authMsg.data) != 3 {
		t.Fatalf("cleartext auth request = %+v err=%v", authMsg, err)
	}
	c.writeMsg('p', []byte("secret\x00"))
	c.readUntilReady()
	// Query works.
	res := sqlTestDecode(c.simpleQuery(`SELECT doc->>'name' AS name FROM c`))
	if res.err != nil || len(res.rows) != 1 || *res.rows[0][0] != "Alice" {
		t.Fatalf("post-auth query = err=%v rows=%v", res.err, res.rows)
	}
	// Wrong password -> ErrorResponse 28P01 and connection closes.
	bad := newSQLTestConn(t, cfg)
	defer bad.close()
	sqlTestWriteStartup(bad, "alice", "db")
	if m, err := bad.readMsg(); err != nil || m.typ != 'R' {
		t.Fatalf("bad conn auth request = %+v err=%v", m, err)
	}
	bad.writeMsg('p', []byte("wrong\x00"))
	errMsg, err := bad.readMsg()
	if err != nil || errMsg.typ != 'E' {
		t.Fatalf("bad password reply = %+v err=%v", errMsg, err)
	}
	if ef := sqlTestErrorFields(errMsg.data); ef["C"] != "28P01" {
		t.Fatalf("bad password SQLSTATE = %v", ef)
	}

	// SCRAM-SHA-256 auth success.
	salt := []byte("0123456789abcdef")
	creds, err := deriveTestSCRAM("scrampass", salt, 4096)
	if err != nil {
		t.Fatal(err)
	}
	scramCfg := SQLConfig{
		Engine:      engine,
		RequireAuth: true,
		SCRAMLookup: func(user, source string) (SCRAMCredential, bool, error) {
			if user == "alice" && source == "admin" {
				return creds, true, nil
			}
			return SCRAMCredential{}, false, nil
		},
	}
	sc := newSQLTestConn(t, scramCfg)
	defer sc.close()
	sqlTestWriteStartup(sc, "alice", "db")
	saslReq, err := sc.readMsg()
	if err != nil || saslReq.typ != 'R' || binary.BigEndian.Uint32(saslReq.data[:4]) != 10 {
		t.Fatalf("SCRAM SASL request = %+v err=%v", saslReq, err)
	}
	clientNonce := "sqlClientNonce42"
	clientFirst := "n,,n=alice,r=" + clientNonce
	var initMsg bytes.Buffer
	initMsg.WriteString("SCRAM-SHA-256")
	initMsg.WriteByte(0)
	var il [4]byte
	binary.BigEndian.PutUint32(il[:], uint32(len(clientFirst)))
	initMsg.Write(il[:])
	initMsg.WriteString(clientFirst)
	sc.writeMsg('p', initMsg.Bytes())
	cont, err := sc.readMsg()
	if err != nil || cont.typ != 'R' || binary.BigEndian.Uint32(cont.data[:4]) != 11 {
		t.Fatalf("SCRAM continue = %+v err=%v", cont, err)
	}
	serverFirst := string(cont.data[4:])
	comma := strings.IndexByte(serverFirst, ',')
	combined := serverFirst[len("r="):comma]
	withoutProof := "c=biws,r=" + combined
	authMessage := "n=alice,r=" + clientNonce + "," + serverFirst + "," + withoutProof
	proof, _, _ := clientProof("scrampass", salt, 4096, authMessage)
	sc.writeMsg('p', []byte(withoutProof+",p="+proof))
	finalMsg, err := sc.readMsg()
	if err != nil || finalMsg.typ != 'R' || binary.BigEndian.Uint32(finalMsg.data[:4]) != 12 {
		t.Fatalf("SCRAM final = %+v err=%v", finalMsg, err)
	}
	if !strings.HasPrefix(string(finalMsg.data[4:]), "v=") {
		t.Fatalf("SCRAM server final = %q", string(finalMsg.data[4:]))
	}
	// Drain AuthenticationOk/ParameterStatus/BackendKeyData/Ready.
	rest := sc.readUntilReady()
	sawOK := false
	for _, m := range rest {
		if m.typ == 'R' && len(m.data) == 4 && binary.BigEndian.Uint32(m.data) == 0 {
			sawOK = true
		}
	}
	if !sawOK {
		t.Fatalf("SCRAM auth did not complete: %+v", rest)
	}
	res = sqlTestDecode(sc.simpleQuery(`SELECT doc->>'name' AS name FROM c`))
	if res.err != nil || len(res.rows) != 1 || *res.rows[0][0] != "Alice" {
		t.Fatalf("SCRAM post-auth query err=%v rows=%v", res.err, res.rows)
	}
}

var _ = net.Pipe
