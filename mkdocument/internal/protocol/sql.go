package protocol

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
)

// PostgreSQL wire protocol (pgwire v3 subset) frontend (task M12-15).
//
// Supported: startup (including SSLRequest refusal), trust / cleartext /
// SCRAM-SHA-256 authentication, simple query and extended query
// (Parse/Bind/Describe/Execute/Sync/Flush/Close), text-format RowDescription/
// DataRow, CommandComplete, EmptyQueryResponse, SQLSTATE-mapped ErrorResponse
// and ReadyForQuery. SQL statements are parsed/lowered by internal/query
// (ParseSQL); SELECT/WITH-free queries over a single collection are executed
// through the Engine seam using find, and simple INSERT/UPDATE/DELETE lower to
// insert/update/delete Engine commands. Unsupported SQL features (joins,
// windows, CTEs, etc.) return SQLSTATE 0A000 with a clear message.

// SQLConfig configures a pgwire server.
type SQLConfig struct {
	Engine Engine
	// SCRAMLookup enables SCRAM-SHA-256 authentication with stored verifiers.
	SCRAMLookup SCRAMLookup
	// AuthSource is the credential source/database for SCRAM (default admin).
	AuthSource string
	// VerifyPassword enables cleartext password authentication.
	VerifyPassword func(username, password string) (bool, error)
	// RequireAuth rejects startup without authentication (still true if any
	// credential callback is configured).
	RequireAuth bool
	// AllowCleartext permits cleartext password authentication on plaintext
	// streams. Loopback streams are always permitted for local tools.
	AllowCleartext bool
	Transport      AuthTransport
	Now            func() time.Time
}

// SQLServer serves pgwire connections.
type SQLServer struct {
	Config SQLConfig
	mu     sync.Mutex
}

// NewSQLServer creates a SQL wire server.
func NewSQLServer(cfg SQLConfig) *SQLServer { return &SQLServer{Config: cfg} }

// ServeSQLConnection serves a connection with default (no-auth) config.
func ServeSQLConnection(stream Stream) error {
	return NewSQLServer(SQLConfig{}).ServeSQLConnection(stream)
}

// ServeSQLConnection serves a connection with cfg.
func ServeSQLConnectionWithConfig(stream Stream, cfg SQLConfig) error {
	return NewSQLServer(cfg).ServeSQLConnection(stream)
}

// ServeSQLConnection handles one pgwire connection.
func (s *SQLServer) ServeSQLConnection(stream Stream) error {
	if stream == nil {
		return core.Newf(core.KindValidation, "nil SQL stream")
	}
	c := &sqlConn{
		cfg:     s.Config,
		stream:  stream,
		reader:  bufio.NewReaderSize(stream, 32*1024),
		writer:  bufio.NewWriterSize(stream, 32*1024),
		stmts:   make(map[string]*sqlPrepared),
		portals: make(map[string]*sqlPortal),
	}
	err := c.serve()
	if err != nil && errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

type sqlColumn struct {
	Name string
	OID  uint32
	Size int16
}

type sqlPrepared struct {
	name     string
	query    string
	paramOID []uint32
}

type sqlPortal struct {
	name          string
	stmt          *sqlPrepared
	sql           string
	params        []*string
	resultFormats []int16
	executed      bool
	rows          [][]core.Value
	columns       []sqlColumn
	tag           string
	hasRows       bool
	pos           int
}

type sqlConn struct {
	cfg    SQLConfig
	stream Stream
	reader *bufio.Reader
	writer *bufio.Writer

	user     string
	database string
	authOK   bool

	stmts   map[string]*sqlPrepared
	portals map[string]*sqlPortal
	extErr  bool
	closed  bool
}

func (c *sqlConn) now() time.Time {
	if c.cfg.Now != nil {
		return c.cfg.Now()
	}
	return time.Now()
}

func (c *sqlConn) serve() error {
	if err := c.startup(); err != nil {
		return err
	}
	for {
		typ, payload, err := c.readMessage()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		switch typ {
		case 'Q':
			if err := c.handleSimpleQuery(payload); err != nil {
				return err
			}
		case 'P':
			if err := c.handleParse(payload); err != nil {
				return err
			}
		case 'B':
			if err := c.handleBind(payload); err != nil {
				return err
			}
		case 'D':
			if err := c.handleDescribe(payload); err != nil {
				return err
			}
		case 'E':
			if err := c.handleExecute(payload); err != nil {
				return err
			}
		case 'C':
			if err := c.handleClose(payload); err != nil {
				return err
			}
		case 'S':
			c.extErr = false
			if err := c.writeReady(); err != nil {
				return err
			}
		case 'H':
			if err := c.writer.Flush(); err != nil {
				return err
			}
		case 'X':
			c.closed = true
			return nil
		default:
			_ = c.writeError(restBadRequest("unsupported frontend message %q", string(typ)))
			return nil
		}
	}
}

// --- wire primitives ---

func (c *sqlConn) readStartupPacket() (int32, []byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(c.reader, lenBuf[:]); err != nil {
		return 0, nil, err
	}
	n := int(int32(binary.BigEndian.Uint32(lenBuf[:])))
	if n < 8 || n > core.MaxMessageSizeBytes {
		return 0, nil, core.Newf(core.KindCorrupt, "invalid startup packet length %d", n)
	}
	payload := make([]byte, n-4)
	if _, err := io.ReadFull(c.reader, payload); err != nil {
		return 0, nil, core.Wrap(core.KindCorrupt, err, "truncated startup packet")
	}
	code := int32(binary.BigEndian.Uint32(payload[:4]))
	return code, payload[4:], nil
}

func (c *sqlConn) readMessage() (byte, []byte, error) {
	typ, err := c.reader.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	var lenBuf [4]byte
	if _, err := io.ReadFull(c.reader, lenBuf[:]); err != nil {
		return 0, nil, core.Wrap(core.KindCorrupt, err, "truncated pgwire message header")
	}
	n := int(int32(binary.BigEndian.Uint32(lenBuf[:])))
	if n < 4 || n > core.MaxMessageSizeBytes {
		return 0, nil, core.Newf(core.KindCorrupt, "invalid pgwire message length %d", n)
	}
	payload := make([]byte, n-4)
	if _, err := io.ReadFull(c.reader, payload); err != nil {
		return 0, nil, core.Wrap(core.KindCorrupt, err, "truncated pgwire message body")
	}
	return typ, payload, nil
}

func (c *sqlConn) writeMessage(typ byte, payload []byte) error {
	var hdr [5]byte
	hdr[0] = typ
	binary.BigEndian.PutUint32(hdr[1:], uint32(len(payload)+4))
	if _, err := c.writer.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := c.writer.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func (c *sqlConn) writeReady() error {
	if err := c.writeMessage('Z', []byte{'I'}); err != nil {
		return err
	}
	return c.writer.Flush()
}

func (c *sqlConn) writeAuth(code int32) error {
	var payload [4]byte
	binary.BigEndian.PutUint32(payload[:], uint32(code))
	return c.writeMessage('R', payload[:])
}

func (c *sqlConn) writeParameterStatus(name, value string) error {
	b := make([]byte, 0, len(name)+len(value)+2)
	b = append(b, name...)
	b = append(b, 0)
	b = append(b, value...)
	b = append(b, 0)
	return c.writeMessage('S', b)
}

func (c *sqlConn) writeError(err error) error {
	state := sqlStateFor(err)
	msg := "error"
	if ce, ok := core.AsError(err); ok && ce.Msg != "" {
		msg = ce.Msg
	} else if err != nil {
		msg = err.Error()
	}
	var b []byte
	appendField := func(code byte, val string) {
		b = append(b, code)
		b = append(b, val...)
		b = append(b, 0)
	}
	appendField('S', "ERROR")
	appendField('V', "ERROR")
	appendField('C', state)
	appendField('M', msg)
	b = append(b, 0)
	if werr := c.writeMessage('E', b); werr != nil {
		return werr
	}
	return c.writer.Flush()
}

func sqlStateFor(err error) string {
	if ce, ok := core.AsError(err); ok {
		if ce.Details != nil {
			if ce.Details["reason"] == "parse" {
				return "42601"
			}
			if ce.Details["sqlstate"] != "" {
				return ce.Details["sqlstate"]
			}
		}
		if ce.Kind == core.KindValidation && strings.HasPrefix(ce.Msg, "SQL syntax error") {
			return "42601"
		}
	}
	return SQLState(err)
}

// --- startup & auth ---

func (c *sqlConn) startup() error {
	for {
		code, rest, err := c.readStartupPacket()
		if err != nil {
			return err
		}
		switch code {
		case 80877103: // SSLRequest: TLS termination is outside this function.
			if _, werr := c.stream.Write([]byte{'N'}); werr != nil {
				return werr
			}
			continue
		case 80877102: // CancelRequest
			return nil
		case 196608:
			params, err := parseStartupParams(rest)
			if err != nil {
				_ = c.writeError(err)
				return err
			}
			c.user = params["user"]
			c.database = params["database"]
			if c.database == "" {
				c.database = c.user
			}
			appName := params["application_name"]
			if err := c.authenticate(); err != nil {
				_ = c.writeError(err)
				return nil
			}
			if err := c.writeAuth(0); err != nil { // AuthenticationOk
				return err
			}
			for _, kv := range [][2]string{
				{"server_version", "16.0 (mkdocument)"},
				{"server_encoding", "UTF8"},
				{"client_encoding", "UTF8"},
				{"DateStyle", "ISO, MDY"},
				{"TimeZone", "UTC"},
				{"standard_conforming_strings", "on"},
				{"integer_datetimes", "on"},
				{"application_name", appName},
			} {
				if err := c.writeParameterStatus(kv[0], kv[1]); err != nil {
					return err
				}
			}
			// BackendKeyData
			var key [8]byte
			binary.BigEndian.PutUint32(key[:4], 1)
			binary.BigEndian.PutUint32(key[4:], 1)
			if err := c.writeMessage('K', key[:]); err != nil {
				return err
			}
			return c.writeReady()
		default:
			return c.writeError(core.Newf(core.KindValidation, "unsupported protocol version %d", code))
		}
	}
}

func parseStartupParams(b []byte) (map[string]string, error) {
	out := map[string]string{}
	pos := 0
	for pos < len(b) {
		end := pos
		for end < len(b) && b[end] != 0 {
			end++
		}
		if end >= len(b) {
			return nil, core.Newf(core.KindValidation, "malformed startup parameters")
		}
		key := string(b[pos:end])
		pos = end + 1
		if key == "" {
			break
		}
		end = pos
		for end < len(b) && b[end] != 0 {
			end++
		}
		if end >= len(b) {
			return nil, core.Newf(core.KindValidation, "malformed startup parameter value")
		}
		out[key] = string(b[pos:end])
		pos = end + 1
	}
	return out, nil
}

func (c *sqlConn) authenticate() error {
	needAuth := c.cfg.RequireAuth || c.cfg.SCRAMLookup != nil || c.cfg.VerifyPassword != nil
	if !needAuth {
		c.authOK = true
		return nil
	}
	if c.user == "" {
		return sqlAuthError("startup user is required")
	}
	if c.cfg.SCRAMLookup != nil {
		// AuthenticationSASL (type 10) with mechanism list.
		var b []byte
		var code [4]byte
		binary.BigEndian.PutUint32(code[:], 10)
		b = append(b, code[:]...)
		b = append(b, []byte("SCRAM-SHA-256")...)
		b = append(b, 0, 0)
		if err := c.writeMessage('R', b); err != nil {
			return err
		}
		if err := c.writer.Flush(); err != nil {
			return err
		}
		// SASLInitialResponse is sent as a PasswordMessage ('p').
		typ, payload, err := c.readMessage()
		if err != nil {
			return err
		}
		if typ != 'p' {
			return sqlAuthError("expected SASL initial response")
		}
		mech, rest, ok := sqlReadCString(payload)
		if !ok || mech != "SCRAM-SHA-256" {
			return sqlAuthError("unsupported SASL mechanism")
		}
		if len(rest) < 4 {
			return sqlAuthError("malformed SASL initial response")
		}
		initLen := int(int32(binary.BigEndian.Uint32(rest[:4])))
		initResp := rest[4:]
		if initLen >= 0 {
			if initLen > len(initResp) {
				return sqlAuthError("truncated SASL initial response")
			}
			initResp = initResp[:initLen]
		} else {
			initResp = nil
		}
		source := c.cfg.AuthSource
		if source == "" {
			source = "admin"
		}
		scram := NewScramServerForSource(c.cfg.SCRAMLookup, source)
		serverFirst, err := scram.Start(MechScramSHA256, initResp)
		if err != nil {
			return sqlAuthError("password authentication failed")
		}
		buf := make([]byte, 0, 5+len(serverFirst))
		var cont [4]byte
		binary.BigEndian.PutUint32(cont[:], 11)
		buf = append(buf, cont[:]...)
		buf = append(buf, serverFirst...)
		if err := c.writeMessage('R', buf); err != nil {
			return err
		}
		if err := c.writer.Flush(); err != nil {
			return err
		}
		typ, payload, err = c.readMessage()
		if err != nil {
			return err
		}
		if typ != 'p' {
			return sqlAuthError("expected SASL response")
		}
		serverFinal, err := scram.ContinueSASL(payload)
		if err != nil || !scram.Done() {
			return sqlAuthError("password authentication failed")
		}
		buf = buf[:0]
		binary.BigEndian.PutUint32(cont[:], 12)
		buf = append(buf, cont[:]...)
		buf = append(buf, serverFinal...)
		if err := c.writeMessage('R', buf); err != nil {
			return err
		}
		c.authOK = true
		return nil
	}
	// Cleartext password authentication.
	if c.cfg.VerifyPassword == nil {
		return sqlAuthError("no authentication method configured")
	}
	if c.cfg.RequireAuth && !c.cfg.AllowCleartext && !c.cfg.Transport.AllowsPlain() && !c.cfg.Transport.Loopback {
		return sqlAuthError("cleartext password authentication requires TLS or loopback")
	}
	if err := c.writeAuth(3); err != nil { // AuthenticationCleartextPassword
		return err
	}
	if err := c.writer.Flush(); err != nil {
		return err
	}
	typ, payload, err := c.readMessage()
	if err != nil {
		return err
	}
	if typ != 'p' {
		return sqlAuthError("expected password response")
	}
	password, _, ok := sqlReadCString(payload)
	if !ok {
		return sqlAuthError("malformed password response")
	}
	okPass, verr := c.cfg.VerifyPassword(c.user, password)
	if verr != nil || !okPass {
		return sqlAuthError("password authentication failed")
	}
	c.authOK = true
	return nil
}

func sqlAuthError(msg string) error {
	return &core.Error{Kind: core.KindValidation, Msg: msg, Details: map[string]string{"sqlstate": "28P01"}}
}

func sqlReadCString(b []byte) (string, []byte, bool) {
	i := 0
	for i < len(b) && b[i] != 0 {
		i++
	}
	if i >= len(b) {
		return "", nil, false
	}
	return string(b[:i]), b[i+1:], true
}

// --- simple & extended query ---

func (c *sqlConn) handleSimpleQuery(payload []byte) error {
	text, _, ok := sqlReadCString(payload)
	if !ok {
		text = string(payload)
	}
	stmts := sqlSplitStatements(text)
	if len(stmts) == 0 {
		if err := c.writeMessage('I', nil); err != nil {
			return err
		}
		return c.writeReady()
	}
	for _, stmt := range stmts {
		res, err := c.executeSQL(context.Background(), stmt, nil)
		if err != nil {
			if werr := c.writeError(err); werr != nil {
				return werr
			}
			break
		}
		if err := c.writeResult(res, true); err != nil {
			return err
		}
	}
	return c.writeReady()
}

func (c *sqlConn) handleParse(payload []byte) error {
	name, rest, ok := sqlReadCString(payload)
	if !ok {
		return c.protocolError("malformed Parse message")
	}
	queryText, rest, ok := sqlReadCString(rest)
	if !ok {
		return c.protocolError("malformed Parse query")
	}
	if len(rest) < 2 {
		return c.protocolError("malformed Parse parameter count")
	}
	n := int(int16(binary.BigEndian.Uint16(rest[:2])))
	rest = rest[2:]
	if n < 0 || len(rest) < n*4 {
		return c.protocolError("malformed Parse parameter types")
	}
	oids := make([]uint32, n)
	for i := 0; i < n; i++ {
		oids[i] = binary.BigEndian.Uint32(rest[i*4:])
	}
	if _, err := query.ParseSQL(sqlSubstituteParams(queryText, sqlDummyParams(n, oids))); err != nil {
		// Parse validates SQL syntax and supported grammar up front.
		if isSQLSyntaxError(err) {
			if werr := c.writeError(err); werr != nil {
				return werr
			}
			c.extErr = true
			return nil
		}
	}
	c.stmts[name] = &sqlPrepared{name: name, query: queryText, paramOID: oids}
	c.extErr = false
	if err := c.writeMessage('1', nil); err != nil { // ParseComplete
		return err
	}
	return c.writer.Flush()
}

func isSQLSyntaxError(err error) bool {
	ce, ok := core.AsError(err)
	return ok && ce.Details != nil && ce.Details["reason"] == "parse"
}

func (c *sqlConn) handleBind(payload []byte) error {
	portalName, rest, ok := sqlReadCString(payload)
	if !ok {
		return c.protocolError("malformed Bind portal name")
	}
	stmtName, rest, ok := sqlReadCString(rest)
	if !ok {
		return c.protocolError("malformed Bind statement name")
	}
	stmt := c.stmts[stmtName]
	if stmt == nil {
		if werr := c.writeError(&core.Error{Kind: core.KindNotFound, Msg: "prepared statement does not exist", Details: map[string]string{"sqlstate": "26000"}}); werr != nil {
			return werr
		}
		c.extErr = true
		return c.writer.Flush()
	}
	if len(rest) < 2 {
		return c.protocolError("malformed Bind parameter format count")
	}
	nFmt := int(int16(binary.BigEndian.Uint16(rest[:2])))
	rest = rest[2:]
	if nFmt < 0 || len(rest) < nFmt*2 {
		return c.protocolError("malformed Bind parameter formats")
	}
	rest = rest[nFmt*2:]
	if len(rest) < 2 {
		return c.protocolError("malformed Bind parameter count")
	}
	nParams := int(int16(binary.BigEndian.Uint16(rest[:2])))
	rest = rest[2:]
	params := make([]*string, nParams)
	for i := 0; i < nParams; i++ {
		if len(rest) < 4 {
			return c.protocolError("malformed Bind parameter length")
		}
		l := int(int32(binary.BigEndian.Uint32(rest[:4])))
		rest = rest[4:]
		if l < 0 {
			params[i] = nil
			continue
		}
		if l > len(rest) {
			return c.protocolError("truncated Bind parameter")
		}
		s := string(rest[:l])
		rest = rest[l:]
		params[i] = &s
	}
	if len(rest) < 2 {
		return c.protocolError("malformed Bind result format count")
	}
	nRes := int(int16(binary.BigEndian.Uint16(rest[:2])))
	rest = rest[2:]
	if nRes < 0 || len(rest) < nRes*2 {
		return c.protocolError("malformed Bind result formats")
	}
	resFmt := make([]int16, nRes)
	for i := 0; i < nRes; i++ {
		resFmt[i] = int16(binary.BigEndian.Uint16(rest[i*2:]))
	}
	// Substitute at Bind time; parameters with missing OIDs default to text.
	sqlText := sqlSubstituteParamsWithValues(stmt.query, params, stmt.paramOID)
	c.portals[portalName] = &sqlPortal{name: portalName, stmt: stmt, sql: sqlText, params: params, resultFormats: resFmt}
	c.extErr = false
	if err := c.writeMessage('2', nil); err != nil { // BindComplete
		return err
	}
	return c.writer.Flush()
}

func (c *sqlConn) handleDescribe(payload []byte) error {
	if len(payload) < 2 {
		return c.protocolError("malformed Describe message")
	}
	kind := payload[0]
	name, _, ok := sqlReadCString(payload[1:])
	if !ok {
		return c.protocolError("malformed Describe name")
	}
	if c.extErr {
		return nil
	}
	switch kind {
	case 'S':
		stmt := c.stmts[name]
		if stmt == nil {
			_ = c.writeError(&core.Error{Kind: core.KindNotFound, Msg: "prepared statement does not exist", Details: map[string]string{"sqlstate": "26000"}})
			c.extErr = true
			return c.writer.Flush()
		}
		// ParameterDescription
		b := make([]byte, 2+4*len(stmt.paramOID))
		binary.BigEndian.PutUint16(b[:2], uint16(len(stmt.paramOID)))
		for i, oid := range stmt.paramOID {
			binary.BigEndian.PutUint32(b[2+i*4:], oid)
		}
		if err := c.writeMessage('t', b); err != nil {
			return err
		}
		cols, err := sqlDescribeColumns(stmt.query, sqlDummyParams(len(stmt.paramOID), stmt.paramOID))
		if err != nil || len(cols) == 0 {
			if err := c.writeMessage('n', nil); err != nil {
				return err
			}
		} else if err := c.writeRowDescription(cols, nil); err != nil {
			return err
		}
	case 'P':
		portal := c.portals[name]
		if portal == nil {
			_ = c.writeError(&core.Error{Kind: core.KindNotFound, Msg: "portal does not exist", Details: map[string]string{"sqlstate": "34000"}})
			c.extErr = true
			return c.writer.Flush()
		}
		cols, err := sqlDescribeColumns(portal.sql, nil)
		if err != nil || len(cols) == 0 {
			if err := c.writeMessage('n', nil); err != nil {
				return err
			}
		} else if err := c.writeRowDescription(cols, portal.resultFormats); err != nil {
			return err
		}
	default:
		return c.protocolError("invalid Describe target")
	}
	return c.writer.Flush()
}

func (c *sqlConn) handleExecute(payload []byte) error {
	portalName, rest, ok := sqlReadCString(payload)
	if !ok || len(rest) < 4 {
		return c.protocolError("malformed Execute message")
	}
	maxRows := int(int32(binary.BigEndian.Uint32(rest[:4])))
	if c.extErr {
		return nil
	}
	portal := c.portals[portalName]
	if portal == nil {
		_ = c.writeError(&core.Error{Kind: core.KindNotFound, Msg: "portal does not exist", Details: map[string]string{"sqlstate": "34000"}})
		c.extErr = true
		return c.writer.Flush()
	}
	if !portal.executed {
		res, err := c.executeSQL(context.Background(), portal.sql, nil)
		if err != nil {
			if werr := c.writeError(err); werr != nil {
				return werr
			}
			c.extErr = true
			return c.writer.Flush()
		}
		portal.executed = true
		portal.rows = res.rows
		portal.columns = res.columns
		portal.tag = res.tag
		portal.hasRows = res.hasRows
	}
	if !portal.hasRows {
		if err := c.writeCommandComplete(portal.tag); err != nil {
			return err
		}
		return c.writer.Flush()
	}
	start := portal.pos
	end := len(portal.rows)
	suspended := false
	if maxRows > 0 && start+maxRows < end {
		end = start + maxRows
		suspended = true
	}
	for _, row := range portal.rows[start:end] {
		if err := c.writeDataRow(row); err != nil {
			return err
		}
	}
	portal.pos = end
	if suspended {
		if err := c.writeMessage('s', nil); err != nil { // PortalSuspended
			return err
		}
	} else if err := c.writeCommandComplete(fmt.Sprintf("SELECT %d", len(portal.rows))); err != nil {
		return err
	}
	return c.writer.Flush()
}

func (c *sqlConn) handleClose(payload []byte) error {
	if len(payload) < 2 {
		return c.protocolError("malformed Close message")
	}
	kind := payload[0]
	name, _, ok := sqlReadCString(payload[1:])
	if !ok {
		return c.protocolError("malformed Close name")
	}
	switch kind {
	case 'S':
		if _, isStmt := c.stmts[name]; isStmt {
			delete(c.stmts, name)
			for pname, p := range c.portals {
				if p.stmt.name == name {
					delete(c.portals, pname)
				}
			}
		}
	case 'P':
		delete(c.portals, name)
	default:
		return c.protocolError("invalid Close target")
	}
	if err := c.writeMessage('3', nil); err != nil { // CloseComplete
		return err
	}
	return c.writer.Flush()
}

func (c *sqlConn) protocolError(msg string) error {
	_ = c.writeError(&core.Error{Kind: core.KindValidation, Msg: msg, Details: map[string]string{"sqlstate": "08P01"}})
	return nil
}

func (c *sqlConn) writeRowDescription(cols []sqlColumn, formats []int16) error {
	var b []byte
	var tmp [4]byte
	binary.BigEndian.PutUint16(tmp[:2], uint16(len(cols)))
	b = append(b, tmp[:2]...)
	for i, col := range cols {
		b = append(b, col.Name...)
		b = append(b, 0)
		var f [18]byte
		binary.BigEndian.PutUint32(f[0:4], 0) // table OID
		binary.BigEndian.PutUint16(f[4:6], 0)
		binary.BigEndian.PutUint32(f[6:10], col.OID)
		binary.BigEndian.PutUint16(f[10:12], uint16(col.Size))
		binary.BigEndian.PutUint32(f[12:16], ^uint32(0)) // typmod -1
		fmtCode := int16(0)
		if len(formats) == 1 && len(cols) > 0 {
			fmtCode = formats[0]
		} else if i < len(formats) {
			fmtCode = formats[i]
		}
		binary.BigEndian.PutUint16(f[16:18], uint16(fmtCode))
		b = append(b, f[:]...)
	}
	return c.writeMessage('T', b)
}

func (c *sqlConn) writeDataRow(values []core.Value) error {
	var b []byte
	var tmp [4]byte
	binary.BigEndian.PutUint16(tmp[:2], uint16(len(values)))
	b = append(b, tmp[:2]...)
	for _, v := range values {
		if v.Kind == core.KindNull {
			binary.BigEndian.PutUint32(tmp[:], 0xffffffff)
			b = append(b, tmp[:]...)
			continue
		}
		s := sqlFormatValue(v)
		binary.BigEndian.PutUint32(tmp[:], uint32(len(s)))
		b = append(b, tmp[:]...)
		b = append(b, s...)
	}
	return c.writeMessage('D', b)
}

func (c *sqlConn) writeCommandComplete(tag string) error {
	if tag == "" {
		tag = "OK"
	}
	b := append([]byte(tag), 0)
	return c.writeMessage('C', b)
}

func (c *sqlConn) writeResult(res *sqlExecResult, describe bool) error {
	if res == nil {
		return c.writeMessage('I', nil)
	}
	if res.hasRows {
		if describe {
			if err := c.writeRowDescription(res.columns, nil); err != nil {
				return err
			}
		}
		for _, row := range res.rows {
			if err := c.writeDataRow(row); err != nil {
				return err
			}
		}
	}
	return c.writeCommandComplete(res.tag)
}

func sqlFormatValue(v core.Value) string {
	switch v.Kind {
	case core.KindNull:
		return ""
	case core.KindString:
		return v.Str
	case core.KindBool:
		if v.Bool {
			return "t"
		}
		return "f"
	case core.KindInt32:
		return strconv.FormatInt(int64(v.Int32), 10)
	case core.KindInt64:
		return strconv.FormatInt(v.Int64, 10)
	case core.KindDouble:
		return strconv.FormatFloat(v.Double, 'g', -1, 64)
	case core.KindDecimal128:
		return v.Decimal.String()
	case core.KindDateTime:
		return time.UnixMilli(v.TimeMs).UTC().Format(time.RFC3339Nano)
	case core.KindObjectIDValue:
		return v.OID.Hex()
	case core.KindBinary:
		return string(v.Bytes)
	case core.KindDocument:
		s, err := codec.ToRelaxedJSON(v.Doc)
		if err != nil {
			return "{}"
		}
		return s
	case core.KindArray:
		d := core.Document{{Key: "a", Value: v}}
		s, err := codec.ToRelaxedJSON(d)
		if err != nil {
			return "[]"
		}
		// Extract the JSON array after `"a":`.
		if idx := strings.Index(s, ":"); idx >= 0 {
			return strings.TrimSpace(strings.TrimSuffix(s[idx+1:], "}"))
		}
		return "[]"
	default:
		return fmt.Sprintf("%v", v)
	}
}

// --- parameters / statement splitting ---

func sqlDummyParams(n int, oids []uint32) []*string {
	out := make([]*string, n)
	for i := range out {
		var lit string
		if i < len(oids) {
			switch oids[i] {
			case 20, 21, 23, 700, 701, 1700:
				lit = "0"
			case 16:
				lit = "FALSE"
			default:
				lit = "''"
			}
		} else {
			lit = "NULL"
		}
		out[i] = &lit
	}
	return out
}

func sqlSubstituteParams(q string, params []*string) string {
	return sqlSubstituteParamsWithValues(q, params, nil)
}

func sqlSubstituteParamsWithValues(q string, params []*string, oids []uint32) string {
	var b strings.Builder
	inQuote := false
	i := 0
	for i < len(q) {
		ch := q[i]
		if ch == '\'' {
			if inQuote && i+1 < len(q) && q[i+1] == '\'' {
				b.WriteString("''")
				i += 2
				continue
			}
			inQuote = !inQuote
			b.WriteByte(ch)
			i++
			continue
		}
		if !inQuote && ch == '$' && i+1 < len(q) && q[i+1] >= '0' && q[i+1] <= '9' {
			j := i + 1
			for j < len(q) && q[j] >= '0' && q[j] <= '9' {
				j++
			}
			idx, err := strconv.Atoi(q[i+1 : j])
			if err == nil && idx >= 1 && idx <= len(params) {
				b.WriteString(sqlParamLiteral(params[idx-1], oids, idx-1))
				i = j
				continue
			}
		}
		b.WriteByte(ch)
		i++
	}
	return b.String()
}

func sqlParamLiteral(p *string, oids []uint32, idx int) string {
	if p == nil {
		return "NULL"
	}
	val := *p
	var oid uint32
	if idx < len(oids) {
		oid = oids[idx]
	}
	switch oid {
	case 20, 21, 23, 700, 701, 1700:
		if _, err := strconv.ParseFloat(val, 64); err == nil {
			return val
		}
	case 16:
		if strings.EqualFold(val, "true") || val == "t" || val == "1" {
			return "TRUE"
		}
		return "FALSE"
	}
	return "'" + strings.ReplaceAll(val, "'", "''") + "'"
}

func sqlSplitStatements(text string) []string {
	var out []string
	start := 0
	inSingle, inDouble := false, false
	for i := 0; i < len(text); i++ {
		ch := text[i]
		if inSingle {
			if ch == '\'' {
				if i+1 < len(text) && text[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if inDouble {
			if ch == '"' {
				if i+1 < len(text) && text[i+1] == '"' {
					i++
					continue
				}
				inDouble = false
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case ';':
			stmt := strings.TrimSpace(text[start:i])
			if stmt != "" {
				out = append(out, stmt)
			}
			start = i + 1
		}
	}
	if stmt := strings.TrimSpace(text[start:]); stmt != "" {
		out = append(out, stmt)
	}
	return out
}

// --- SQL execution over Engine ---

type sqlExecResult struct {
	columns []sqlColumn
	rows    [][]core.Value
	tag     string
	hasRows bool
}

type sqlRow struct {
	doc      core.Document // current document (projected doc after Project)
	orig     core.Document // original raw document for field evaluation
	cols     []sqlColumn   // projected columns (after Project)
	values   []core.Value  // projected values
	group    []sqlRow      // source rows for aggregate context
	aggVals  map[string]core.Value
	hasAgg   bool
	sortHint map[string]core.Value
}

func (c *sqlConn) executeSQL(ctx context.Context, sqlText string, _ []*string) (*sqlExecResult, error) {
	trimmed := strings.TrimSpace(sqlText)
	if trimmed == "" {
		return nil, nil
	}
	plan, err := query.ParseSQL(trimmed)
	if err != nil {
		return nil, err
	}
	return c.execPlan(ctx, &plan)
}

func (c *sqlConn) execPlan(ctx context.Context, plan *query.LogicalPlan) (*sqlExecResult, error) {
	if plan == nil {
		return nil, nil
	}
	// DML command plans.
	if plan.Kind == query.PlanCommand && plan.Command != nil {
		return c.execCommandPlan(ctx, plan)
	}
	// Walk the chain to find unsupported nodes and collection.
	var chain []*query.LogicalPlan
	for cur := plan; cur != nil; cur = cur.Input {
		if cur.Kind == query.PlanLookup || cur.Kind == query.PlanMaterialize || cur.Kind == query.PlanWindow ||
			cur.Kind == query.PlanUnion || cur.Kind == query.PlanUnwind || cur.Kind == query.PlanTraverse {
			return nil, core.Newf(core.KindUnsupported, "SQL feature is not supported by the pgwire shim (%s)", cur.Kind.String())
		}
		chain = append(chain, cur)
	}
	// Reverse to execution order.
	for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
		chain[i], chain[j] = chain[j], chain[i]
	}
	var rows []sqlRow
	var cols []sqlColumn
	aggDone := false
	projected := false
	for _, node := range chain {
		switch node.Kind {
		case query.PlanScan, query.PlanIndexScan:
			docs, err := c.fetchDocs(ctx, node.Collection, core.Document{})
			if err != nil {
				return nil, err
			}
			rows = make([]sqlRow, len(docs))
			for i, d := range docs {
				rows[i] = sqlRow{doc: d, orig: d}
			}
			if len(cols) == 0 {
				cols = []sqlColumn{{Name: "doc", OID: 3802, Size: -1}}
			}
		case query.PlanFilter:
			filtered := rows[:0]
			for _, r := range rows {
				ok, err := sqlEvalTruthy(node.PredicateExpr, sqlEvalCtx{row: &r})
				if err != nil {
					return nil, err
				}
				if ok {
					filtered = append(filtered, r)
				}
			}
			rows = filtered
		case query.PlanAggregate:
			var err error
			rows, err = sqlAggregateRows(rows, node)
			if err != nil {
				return nil, err
			}
			aggDone = true
		case query.PlanProject:
			var err error
			cols, err = c.projectRows(rows, node)
			if err != nil {
				return nil, err
			}
			projected = true
		case query.PlanDistinct:
			rows = sqlDistinctRows(rows)
		case query.PlanSort:
			if err := sqlSortRows(rows, node.SortKeys); err != nil {
				return nil, err
			}
		case query.PlanTopK:
			if err := sqlSortRows(rows, node.SortKeys); err != nil {
				return nil, err
			}
			if node.Offset > 0 {
				if int(node.Offset) >= len(rows) {
					rows = nil
				} else {
					rows = rows[node.Offset:]
				}
			}
			if node.Limit > 0 && int(node.Limit) < len(rows) {
				rows = rows[:node.Limit]
			}
		case query.PlanSortByCount, query.PlanSample, query.PlanBucket, query.PlanBucketAuto:
			return nil, core.Newf(core.KindUnsupported, "SQL stage %s is not supported by the pgwire shim", node.Kind.String())
		case query.PlanLimit:
			if node.Limit > 0 && int(node.Limit) < len(rows) {
				rows = rows[:node.Limit]
			}
		case query.PlanSkip:
			if int(node.Offset) >= len(rows) {
				rows = nil
			} else if node.Offset > 0 {
				rows = rows[node.Offset:]
			}
		default:
		}
	}
	if !projected && len(cols) == 0 {
		cols = []sqlColumn{{Name: "doc", OID: 3802, Size: -1}}
	}
	out := make([][]core.Value, 0, len(rows))
	if projected {
		for _, r := range rows {
			out = append(out, r.values)
		}
	} else {
		for _, r := range rows {
			out = append(out, []core.Value{{Kind: core.KindDocument, Doc: r.doc}})
		}
	}
	_ = aggDone
	return &sqlExecResult{columns: cols, rows: out, tag: fmt.Sprintf("SELECT %d", len(out)), hasRows: true}, nil
}

func (c *sqlConn) resolveNamespace(collection string) (string, string) {
	if i := strings.IndexByte(collection, '.'); i > 0 {
		return collection[:i], collection[i+1:]
	}
	db := c.database
	if db == "" {
		db = "admin"
	}
	return db, collection
}

func (c *sqlConn) runCommand(ctx context.Context, db, cmd string, args core.Document) (core.Document, error) {
	if c.cfg.Engine == nil {
		return nil, core.Newf(core.KindInternal, "SQL engine is not configured")
	}
	if _, ok := codec.Get(args, "$db"); !ok {
		args = append(args, core.Field{Key: "$db", Value: core.Value{Kind: core.KindString, Str: db}})
	}
	raw, err := codec.EncodeBSON(args)
	if err != nil {
		return nil, err
	}
	sess := &Session{}
	reply, err := c.cfg.Engine.RunCommand(ctx, sess, db, cmd, WireDoc(raw))
	if err != nil {
		return nil, err
	}
	return codec.DecodeBSON(reply)
}

func (c *sqlConn) fetchDocs(ctx context.Context, collection string, filter core.Document) ([]core.Document, error) {
	db, coll := c.resolveNamespace(collection)
	if filter == nil {
		filter = core.Document{}
	}
	args := core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: filter}},
	}
	reply, err := c.runCommand(ctx, db, "find", args)
	if err != nil {
		return nil, err
	}
	docs, err := sqlExtractReplyDocs(reply)
	if err != nil {
		return nil, err
	}
	return docs, nil
}

func sqlExtractReplyDocs(reply core.Document) ([]core.Document, error) {
	if cv, ok := codec.Get(reply, "cursor"); ok && cv.Kind == core.KindDocument {
		for _, key := range []string{"firstBatch", "nextBatch"} {
			if bv, ok := codec.Get(cv.Doc, key); ok && bv.Kind == core.KindArray {
				return sqlDocsFromArray(bv.Array), nil
			}
		}
		return nil, nil
	}
	for _, key := range []string{"documents", "firstBatch"} {
		if bv, ok := codec.Get(reply, key); ok && bv.Kind == core.KindArray {
			return sqlDocsFromArray(bv.Array), nil
		}
	}
	return nil, nil
}

func sqlDocsFromArray(arr []core.Value) []core.Document {
	out := make([]core.Document, 0, len(arr))
	for _, item := range arr {
		if item.Kind == core.KindDocument {
			out = append(out, item.Doc.Clone())
		}
	}
	return out
}

// --- expression evaluation ---

type sqlEvalCtx struct {
	row *sqlRow
}

func sqlEvalTruthy(e query.Expr, ctx sqlEvalCtx) (bool, error) {
	if e == nil {
		return true, nil
	}
	v, err := sqlEvalExpr(e, ctx)
	if err != nil {
		return false, err
	}
	return sqlTruthyValue(v), nil
}

func sqlTruthyValue(v core.Value) bool {
	switch v.Kind {
	case core.KindNull, core.KindMinKey, core.KindMaxKey:
		return false
	case core.KindBool:
		return v.Bool
	case core.KindInt32:
		return v.Int32 != 0
	case core.KindInt64:
		return v.Int64 != 0
	case core.KindDouble:
		return v.Double != 0 && !math.IsNaN(v.Double)
	case core.KindString:
		return v.Str != ""
	case core.KindArray:
		return len(v.Array) > 0
	case core.KindDocument:
		return len(v.Doc) > 0
	default:
		return true
	}
}

func sqlLookupPath(doc core.Document, path string) (core.Value, bool) {
	path = strings.TrimSpace(path)
	path = strings.TrimPrefix(path, "$")
	path = strings.TrimPrefix(path, ".")
	if path == "" {
		return core.Value{Kind: core.KindDocument, Doc: doc}, true
	}
	p, err := codec.ParsePath(path)
	if err != nil {
		return core.Value{}, false
	}
	return codec.GetPath(doc, p)
}

func sqlEvalExpr(e query.Expr, ctx sqlEvalCtx) (core.Value, error) {
	if e == nil {
		return core.Value{Kind: core.KindNull}, nil
	}
	switch x := e.(type) {
	case query.Literal:
		return x.Value.Clone(), nil
	case *query.Literal:
		return x.Value.Clone(), nil
	case query.FieldPath:
		return sqlEvalField(x.Path, ctx), nil
	case *query.FieldPath:
		return sqlEvalField(x.Path, ctx), nil
	case query.Variable:
		return sqlEvalVariable(x.Name, ctx), nil
	case *query.Variable:
		return sqlEvalVariable(x.Name, ctx), nil
	case query.BinaryOp:
		return sqlEvalBinary(x.Op, x.Left, x.Right, ctx)
	case *query.BinaryOp:
		return sqlEvalBinary(x.Op, x.Left, x.Right, ctx)
	case query.UnaryOp:
		return sqlEvalUnary(x.Op, x.Operand, ctx)
	case *query.UnaryOp:
		return sqlEvalUnary(x.Op, x.Operand, ctx)
	case query.Call:
		return sqlEvalCall(x.Name, x.Args, ctx)
	case *query.Call:
		return sqlEvalCall(x.Name, x.Args, ctx)
	case query.AggRef:
		return sqlEvalAggRef(x, ctx)
	case *query.AggRef:
		return sqlEvalAggRef(*x, ctx)
	case query.IfNull:
		return sqlEvalIfNull(x.Args, ctx)
	case *query.IfNull:
		return sqlEvalIfNull(x.Args, ctx)
	case query.Cond:
		ok, err := sqlEvalTruthy(x.If, ctx)
		if err != nil {
			return core.Value{}, err
		}
		if ok {
			return sqlEvalExpr(x.Then, ctx)
		}
		return sqlEvalExpr(x.Else, ctx)
	case *query.Cond:
		return sqlEvalExpr(query.Cond(*x), ctx)
	case query.Switch:
		for _, br := range x.Branches {
			ok, err := sqlEvalTruthy(br.Case, ctx)
			if err != nil {
				return core.Value{}, err
			}
			if ok {
				return sqlEvalExpr(br.Then, ctx)
			}
		}
		if x.Default != nil {
			return sqlEvalExpr(x.Default, ctx)
		}
		return core.Value{Kind: core.KindNull}, nil
	case *query.Switch:
		return sqlEvalExpr(query.Switch(*x), ctx)
	case query.ArrayExpr:
		vals := make([]core.Value, len(x.Elements))
		for i, el := range x.Elements {
			v, err := sqlEvalExpr(el, ctx)
			if err != nil {
				return core.Value{}, err
			}
			vals[i] = v
		}
		return core.Value{Kind: core.KindArray, Array: vals}, nil
	case *query.ArrayExpr:
		return sqlEvalExpr(query.ArrayExpr(*x), ctx)
	case query.ObjectExpr:
		doc := core.Document{}
		for _, f := range x.Fields {
			v, err := sqlEvalExpr(f.Value, ctx)
			if err != nil {
				return core.Value{}, err
			}
			doc = append(doc, core.Field{Key: f.Key, Value: v})
		}
		return core.Value{Kind: core.KindDocument, Doc: doc}, nil
	default:
		return core.Value{}, core.Newf(core.KindUnsupported, "unsupported SQL expression %T", e)
	}
}

func sqlEvalField(path string, ctx sqlEvalCtx) core.Value {
	if ctx.row == nil {
		return core.Value{Kind: core.KindNull}
	}
	// Projected columns (aliases) take precedence in ORDER/HAVING contexts.
	for i, col := range ctx.row.cols {
		if col.Name == path && i < len(ctx.row.values) {
			return ctx.row.values[i]
		}
	}
	if ctx.row.sortHint != nil {
		if v, ok := ctx.row.sortHint[path]; ok {
			return v
		}
	}
	doc := ctx.row.doc
	if len(doc) == 0 {
		doc = ctx.row.orig
	}
	if v, ok := sqlLookupPath(doc, path); ok {
		return v
	}
	if v, ok := sqlLookupPath(ctx.row.orig, path); ok {
		return v
	}
	return core.Value{Kind: core.KindNull}
}

func sqlEvalVariable(name string, ctx sqlEvalCtx) core.Value {
	if ctx.row == nil {
		return core.Value{Kind: core.KindNull}
	}
	lower := strings.ToLower(name)
	if lower == "root" || lower == "current" || strings.HasSuffix(lower, ".doc") {
		if len(ctx.row.doc) > 0 {
			return core.Value{Kind: core.KindDocument, Doc: ctx.row.doc}
		}
		return core.Value{Kind: core.KindDocument, Doc: ctx.row.orig}
	}
	return core.Value{Kind: core.KindNull}
}

func sqlEvalBinary(op string, l, r query.Expr, ctx sqlEvalCtx) (core.Value, error) {
	switch op {
	case "$and":
		lv, err := sqlEvalTruthy(l, ctx)
		if err != nil {
			return core.Value{}, err
		}
		if !lv {
			return core.Value{Kind: core.KindBool, Bool: false}, nil
		}
		rv, err := sqlEvalTruthy(r, ctx)
		if err != nil {
			return core.Value{}, err
		}
		return core.Value{Kind: core.KindBool, Bool: rv}, nil
	case "$or":
		lv, err := sqlEvalTruthy(l, ctx)
		if err != nil {
			return core.Value{}, err
		}
		if lv {
			return core.Value{Kind: core.KindBool, Bool: true}, nil
		}
		rv, err := sqlEvalTruthy(r, ctx)
		if err != nil {
			return core.Value{}, err
		}
		return core.Value{Kind: core.KindBool, Bool: rv}, nil
	}
	lv, err := sqlEvalExpr(l, ctx)
	if err != nil {
		return core.Value{}, err
	}
	rv, err := sqlEvalExpr(r, ctx)
	if err != nil {
		return core.Value{}, err
	}
	// SQL NULL propagation for comparisons and arithmetic.
	if lv.Kind == core.KindNull || rv.Kind == core.KindNull {
		if op == "$eq" || op == "$ne" {
			eq := lv.Kind == core.KindNull && rv.Kind == core.KindNull
			if op == "$ne" {
				eq = !eq
			}
			return core.Value{Kind: core.KindBool, Bool: eq}, nil
		}
		return core.Value{Kind: core.KindNull}, nil
	}
	switch op {
	case "$eq":
		return core.Value{Kind: core.KindBool, Bool: sqlValuesEqual(lv, rv)}, nil
	case "$ne":
		return core.Value{Kind: core.KindBool, Bool: !sqlValuesEqual(lv, rv)}, nil
	case "$lt", "$lte", "$gt", "$gte":
		cmp := sqlCompareValues(lv, rv)
		ok := false
		switch op {
		case "$lt":
			ok = cmp < 0
		case "$lte":
			ok = cmp <= 0
		case "$gt":
			ok = cmp > 0
		case "$gte":
			ok = cmp >= 0
		}
		return core.Value{Kind: core.KindBool, Bool: ok}, nil
	case "$add", "$subtract", "$multiply", "$divide", "$mod":
		return sqlArith(op, lv, rv)
	case "$concat":
		return core.Value{Kind: core.KindString, Str: sqlText(lv) + sqlText(rv)}, nil
	default:
		return core.Value{}, core.Newf(core.KindUnsupported, "unsupported SQL operator %s", op)
	}
}

func sqlEvalUnary(op string, operand query.Expr, ctx sqlEvalCtx) (core.Value, error) {
	if op == "$not" {
		ok, err := sqlEvalTruthy(operand, ctx)
		if err != nil {
			return core.Value{}, err
		}
		return core.Value{Kind: core.KindBool, Bool: !ok}, nil
	}
	v, err := sqlEvalExpr(operand, ctx)
	if err != nil {
		return core.Value{}, err
	}
	switch op {
	case "$neg":
		if n, ok := sqlAsFloat(v); ok {
			if v.Kind == core.KindInt64 || v.Kind == core.KindInt32 {
				return core.Value{Kind: core.KindInt64, Int64: int64(-n)}, nil
			}
			return core.Value{Kind: core.KindDouble, Double: -n}, nil
		}
	case "$pos":
		return v, nil
	case "$abs":
		if n, ok := sqlAsFloat(v); ok {
			if n < 0 {
				n = -n
			}
			return core.Value{Kind: core.KindDouble, Double: n}, nil
		}
	}
	return core.Value{}, core.Newf(core.KindUnsupported, "unsupported SQL unary operator %s", op)
}

func sqlEvalCall(name string, args []query.Expr, ctx sqlEvalCtx) (core.Value, error) {
	low := strings.ToLower(name)
	switch low {
	case "json_text":
		if len(args) == 0 {
			return core.Value{Kind: core.KindNull}, nil
		}
		v, err := sqlEvalExpr(args[0], ctx)
		if err != nil {
			return core.Value{}, err
		}
		path := ""
		if len(args) > 1 {
			pv, err := sqlEvalExpr(args[1], ctx)
			if err != nil {
				return core.Value{}, err
			}
			path = pv.Str
		}
		if path == "" {
			if v.Kind == core.KindNull {
				return v, nil
			}
			if v.Kind == core.KindString {
				return v, nil
			}
			return core.Value{Kind: core.KindString, Str: sqlFormatValue(v)}, nil
		}
		var doc core.Document
		if v.Kind == core.KindDocument {
			doc = v.Doc
		} else if v.Kind == core.KindString {
			if parsed, err := codec.FromJSON(v.Str); err == nil {
				doc = parsed
			}
		}
		if got, ok := sqlLookupPath(doc, path); ok {
			if got.Kind == core.KindNull {
				return got, nil
			}
			if got.Kind == core.KindString {
				return got, nil
			}
			return core.Value{Kind: core.KindString, Str: sqlFormatValue(got)}, nil
		}
		return core.Value{Kind: core.KindNull}, nil
	case "json_get":
		if len(args) == 0 {
			return core.Value{Kind: core.KindNull}, nil
		}
		v, err := sqlEvalExpr(args[0], ctx)
		if err != nil {
			return core.Value{}, err
		}
		path := ""
		if len(args) > 1 {
			pv, err := sqlEvalExpr(args[1], ctx)
			if err != nil {
				return core.Value{}, err
			}
			path = pv.Str
		}
		if v.Kind == core.KindDocument {
			if got, ok := sqlLookupPath(v.Doc, path); ok {
				return got, nil
			}
		}
		return core.Value{Kind: core.KindNull}, nil
	case "json_exists":
		if len(args) < 2 {
			return core.Value{Kind: core.KindBool, Bool: false}, nil
		}
		v, err := sqlEvalExpr(args[0], ctx)
		if err != nil {
			return core.Value{}, err
		}
		pv, err := sqlEvalExpr(args[1], ctx)
		if err != nil {
			return core.Value{}, err
		}
		if v.Kind == core.KindDocument {
			_, ok := sqlLookupPath(v.Doc, pv.Str)
			return core.Value{Kind: core.KindBool, Bool: ok}, nil
		}
		return core.Value{Kind: core.KindBool, Bool: false}, nil
	case "$toint", "$tolong", "$todouble", "$todecimal", "$tobool", "$tostring", "$todate", "cast", "$convert":
		return sqlEvalCast(low, args, ctx)
	case "now", "current_timestamp":
		return core.Value{Kind: core.KindDateTime, TimeMs: time.Now().UTC().UnixMilli()}, nil
	case "lower":
		v, err := sqlEvalArg(args, 0, ctx)
		if err != nil {
			return core.Value{}, err
		}
		if v.Kind == core.KindNull {
			return v, nil
		}
		return core.Value{Kind: core.KindString, Str: strings.ToLower(sqlText(v))}, nil
	case "upper":
		v, err := sqlEvalArg(args, 0, ctx)
		if err != nil {
			return core.Value{}, err
		}
		if v.Kind == core.KindNull {
			return v, nil
		}
		return core.Value{Kind: core.KindString, Str: strings.ToUpper(sqlText(v))}, nil
	case "length", "char_length":
		v, err := sqlEvalArg(args, 0, ctx)
		if err != nil {
			return core.Value{}, err
		}
		return core.Value{Kind: core.KindInt64, Int64: int64(utf8.RuneCountInString(sqlText(v)))}, nil
	case "coalesce":
		for _, a := range args {
			v, err := sqlEvalExpr(a, ctx)
			if err != nil {
				return core.Value{}, err
			}
			if v.Kind != core.KindNull {
				return v, nil
			}
		}
		return core.Value{Kind: core.KindNull}, nil
	case "array_length", "json_array_length":
		v, err := sqlEvalArg(args, 0, ctx)
		if err != nil {
			return core.Value{}, err
		}
		if v.Kind == core.KindArray {
			return core.Value{Kind: core.KindInt64, Int64: int64(len(v.Array))}, nil
		}
		return core.Value{Kind: core.KindInt64, Int64: 0}, nil
	case "array_contains":
		if len(args) < 2 {
			return core.Value{Kind: core.KindBool, Bool: false}, nil
		}
		arr, err := sqlEvalExpr(args[0], ctx)
		if err != nil {
			return core.Value{}, err
		}
		needle, err := sqlEvalExpr(args[1], ctx)
		if err != nil {
			return core.Value{}, err
		}
		if arr.Kind == core.KindArray {
			for _, el := range arr.Array {
				if sqlValuesEqual(el, needle) {
					return core.Value{Kind: core.KindBool, Bool: true}, nil
				}
			}
		}
		return core.Value{Kind: core.KindBool, Bool: false}, nil
	case "$in":
		if len(args) < 2 {
			return core.Value{Kind: core.KindBool, Bool: false}, nil
		}
		lv, err := sqlEvalExpr(args[0], ctx)
		if err != nil {
			return core.Value{}, err
		}
		rv, err := sqlEvalExpr(args[1], ctx)
		if err != nil {
			return core.Value{}, err
		}
		if rv.Kind == core.KindArray {
			for _, el := range rv.Array {
				if sqlValuesEqual(lv, el) {
					return core.Value{Kind: core.KindBool, Bool: true}, nil
				}
			}
		}
		return core.Value{Kind: core.KindBool, Bool: false}, nil
	case "like", "ilike":
		if len(args) < 2 {
			return core.Value{Kind: core.KindBool, Bool: false}, nil
		}
		lv, err := sqlEvalExpr(args[0], ctx)
		if err != nil {
			return core.Value{}, err
		}
		rv, err := sqlEvalExpr(args[1], ctx)
		if err != nil {
			return core.Value{}, err
		}
		ok, err := sqlLike(sqlText(lv), sqlText(rv), low == "ilike")
		if err != nil {
			return core.Value{}, err
		}
		return core.Value{Kind: core.KindBool, Bool: ok}, nil
	case "json_set":
		// json_set(doc, path, value, ...) evaluated against current doc.
		if len(args) < 3 {
			return core.Value{Kind: core.KindNull}, nil
		}
		base, err := sqlEvalExpr(args[0], ctx)
		if err != nil {
			return core.Value{}, err
		}
		doc := core.Document{}
		if base.Kind == core.KindDocument {
			doc = base.Doc.Clone()
		}
		for i := 1; i+1 < len(args); i += 2 {
			pv, err := sqlEvalExpr(args[i], ctx)
			if err != nil {
				return core.Value{}, err
			}
			val, err := sqlEvalExpr(args[i+1], ctx)
			if err != nil {
				return core.Value{}, err
			}
			path, err := codec.ParsePath(strings.TrimPrefix(strings.TrimPrefix(pv.Str, "$"), "."))
			if err != nil {
				return core.Value{}, err
			}
			if err := codec.SetPath(&doc, path, val); err != nil {
				return core.Value{}, err
			}
		}
		return core.Value{Kind: core.KindDocument, Doc: doc}, nil
	default:
		// Try simple SQL scalar functions with evaluated args.
		return core.Value{}, core.Newf(core.KindUnsupported, "unsupported SQL function %q", name)
	}
}

func sqlEvalArg(args []query.Expr, i int, ctx sqlEvalCtx) (core.Value, error) {
	if i >= len(args) {
		return core.Value{Kind: core.KindNull}, nil
	}
	return sqlEvalExpr(args[i], ctx)
}

func sqlEvalCast(op string, args []query.Expr, ctx sqlEvalCtx) (core.Value, error) {
	if len(args) == 0 {
		return core.Value{Kind: core.KindNull}, nil
	}
	v, err := sqlEvalExpr(args[0], ctx)
	if err != nil {
		return core.Value{}, err
	}
	if v.Kind == core.KindNull {
		return v, nil
	}
	switch op {
	case "$toint", "$tolong":
		n, ok := sqlAsFloat(v)
		if !ok {
			if v.Kind == core.KindString {
				if parsed, err := strconv.ParseInt(strings.TrimSpace(v.Str), 10, 64); err == nil {
					return core.Value{Kind: core.KindInt64, Int64: parsed}, nil
				}
			}
			return core.Value{Kind: core.KindNull}, nil
		}
		return core.Value{Kind: core.KindInt64, Int64: int64(n)}, nil
	case "$todouble", "$todecimal":
		n, ok := sqlAsFloat(v)
		if !ok {
			if v.Kind == core.KindString {
				if parsed, err := strconv.ParseFloat(strings.TrimSpace(v.Str), 64); err == nil {
					return core.Value{Kind: core.KindDouble, Double: parsed}, nil
				}
			}
			return core.Value{Kind: core.KindNull}, nil
		}
		return core.Value{Kind: core.KindDouble, Double: n}, nil
	case "$tobool":
		if v.Kind == core.KindBool {
			return v, nil
		}
		if v.Kind == core.KindString {
			b, err := strconv.ParseBool(strings.ToLower(v.Str))
			if err == nil {
				return core.Value{Kind: core.KindBool, Bool: b}, nil
			}
		}
		return core.Value{Kind: core.KindBool, Bool: sqlTruthyValue(v)}, nil
	case "$tostring":
		return core.Value{Kind: core.KindString, Str: sqlFormatValue(v)}, nil
	case "$todate":
		if v.Kind == core.KindDateTime {
			return v, nil
		}
		if v.Kind == core.KindString {
			for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05", "2006-01-02"} {
				if t, err := time.Parse(layout, strings.TrimSpace(v.Str)); err == nil {
					return core.Value{Kind: core.KindDateTime, TimeMs: t.UTC().UnixMilli()}, nil
				}
			}
		}
		if n, ok := sqlAsFloat(v); ok {
			return core.Value{Kind: core.KindDateTime, TimeMs: int64(n)}, nil
		}
		return core.Value{Kind: core.KindNull}, nil
	default:
		return v, nil
	}
}

func sqlEvalIfNull(args []query.Expr, ctx sqlEvalCtx) (core.Value, error) {
	for _, a := range args {
		v, err := sqlEvalExpr(a, ctx)
		if err != nil {
			return core.Value{}, err
		}
		if v.Kind != core.KindNull {
			return v, nil
		}
	}
	return core.Value{Kind: core.KindNull}, nil
}

func sqlEvalAggRef(ref query.AggRef, ctx sqlEvalCtx) (core.Value, error) {
	if ctx.row == nil || ctx.row.aggVals == nil {
		return core.Value{Kind: core.KindNull}, nil
	}
	if v, ok := ctx.row.aggVals[sqlAggKey(ref.Name, ref.Args, ref.Distinct)]; ok {
		return v, nil
	}
	// Fallback: compute over the group if available.
	return core.Value{Kind: core.KindNull}, nil
}

func sqlAggKey(name string, args []query.Expr, distinct bool) string {
	parts := make([]string, len(args))
	for i, a := range args {
		parts[i] = query.ExplainString(a)
	}
	d := ""
	if distinct {
		d = "DISTINCT "
	}
	return name + "(" + d + strings.Join(parts, ",") + ")"
}

func sqlAsFloat(v core.Value) (float64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return float64(v.Int32), true
	case core.KindInt64:
		return float64(v.Int64), true
	case core.KindDouble:
		return v.Double, true
	case core.KindDecimal128:
		r, ok := core.NumericToDecimalValue(v)
		_ = r
		_ = ok
		if f, err := strconv.ParseFloat(v.Decimal.String(), 64); err == nil {
			return f, true
		}
	}
	return 0, false
}

func sqlText(v core.Value) string {
	if v.Kind == core.KindString {
		return v.Str
	}
	if v.Kind == core.KindNull {
		return ""
	}
	return sqlFormatValue(v)
}

func sqlValuesEqual(a, b core.Value) bool {
	if a.Kind == core.KindNull && b.Kind == core.KindNull {
		return true
	}
	return core.CompareBSON(a, b) == 0
}

func sqlCompareValues(a, b core.Value) int {
	return core.CompareBSON(a, b)
}

func sqlArith(op string, lv, rv core.Value) (core.Value, error) {
	lf, lok := sqlAsFloat(lv)
	rf, rok := sqlAsFloat(rv)
	if !lok || !rok {
		return core.Value{}, core.Newf(core.KindValidation, "non-numeric operand for %s", op)
	}
	bothInt := (lv.Kind == core.KindInt32 || lv.Kind == core.KindInt64) && (rv.Kind == core.KindInt32 || rv.Kind == core.KindInt64)
	var out float64
	switch op {
	case "$add":
		out = lf + rf
	case "$subtract":
		out = lf - rf
	case "$multiply":
		out = lf * rf
	case "$divide":
		if rf == 0 {
			return core.Value{}, core.Newf(core.KindValidation, "division by zero")
		}
		out = lf / rf
		bothInt = false
	case "$mod":
		if rf == 0 {
			return core.Value{}, core.Newf(core.KindValidation, "division by zero")
		}
		out = math.Mod(lf, rf)
	}
	if bothInt {
		return core.Value{Kind: core.KindInt64, Int64: int64(out)}, nil
	}
	return core.Value{Kind: core.KindDouble, Double: out}, nil
}

func sqlLike(s, pattern string, ci bool) (bool, error) {
	if ci {
		s = strings.ToLower(s)
		pattern = strings.ToLower(pattern)
	}
	// Convert SQL LIKE (%/_/\\) to a simple matcher with backtracking.
	var match func(si, pi int) bool
	match = func(si, pi int) bool {
		for pi < len(pattern) {
			ch := pattern[pi]
			if ch == '\\' && pi+1 < len(pattern) {
				pi++
				if si >= len(s) || s[si] != pattern[pi] {
					return false
				}
				si++
				pi++
				continue
			}
			if ch == '%' {
				for si <= len(s) {
					if match(si, pi+1) {
						return true
					}
					si++
				}
				return false
			}
			if si >= len(s) {
				return false
			}
			if ch != '_' && s[si] != ch {
				return false
			}
			si++
			pi++
		}
		return si == len(s)
	}
	return match(0, 0), nil
}

// --- aggregation / projection / sort ---

func sqlAggregateRows(rows []sqlRow, node *query.LogicalPlan) ([]sqlRow, error) {
	type groupState struct {
		key   core.Value
		rows  []sqlRow
		agg   map[string]core.Value
		first sqlRow
	}
	groupMap := map[string]*groupState{}
	var order []string
	for _, r := range rows {
		var key core.Value
		var err error
		if node.GroupExpr == nil {
			key = core.Value{Kind: core.KindString, Str: "__all__"}
		} else {
			key, err = sqlEvalExpr(node.GroupExpr, sqlEvalCtx{row: &r})
			if err != nil {
				return nil, err
			}
		}
		keyStr := sqlValueKey(key)
		gs, ok := groupMap[keyStr]
		if !ok {
			gs = &groupState{key: key, first: r, agg: map[string]core.Value{}}
			groupMap[keyStr] = gs
			order = append(order, keyStr)
		}
		gs.rows = append(gs.rows, r)
	}
	out := make([]sqlRow, 0, len(order))
	for _, keyStr := range order {
		gs := groupMap[keyStr]
		for _, spec := range node.AggregateSpecs {
			val, err := sqlComputeAggregate(spec, gs.rows)
			if err != nil {
				return nil, err
			}
			gs.agg[sqlAggKey(spec.Name, spec.Args, spec.Distinct)] = val
			// Also key via Expr form used by AggRef when spec.Expr set.
			if spec.Expr != nil && len(spec.Args) == 1 {
				gs.agg[sqlAggKey(spec.Name, []query.Expr{spec.Expr}, spec.Distinct)] = val
			}
		}
		row := sqlRow{
			doc:     gs.first.doc,
			orig:    gs.first.orig,
			group:   gs.rows,
			aggVals: gs.agg,
			hasAgg:  true,
		}
		// Materialize group key path if simple FieldPath/Call so downstream
		// projection/order expressions referencing the grouped field resolve.
		if node.GroupExpr != nil {
			row.doc = sqlInjectGroupKey(gs.first.doc, node.GroupExpr, gs.key)
		}
		out = append(out, row)
	}
	return out, nil
}

func sqlInjectGroupKey(doc core.Document, groupExpr query.Expr, key core.Value) core.Document {
	clone := doc.Clone()
	sqlAssignGroupExpression(&clone, groupExpr, key)
	return clone
}

func sqlAssignGroupExpression(doc *core.Document, e query.Expr, key core.Value) {
	switch x := e.(type) {
	case *query.ArrayExpr:
		if key.Kind == core.KindArray {
			for i, el := range x.Elements {
				if i < len(key.Array) {
					sqlAssignGroupExpression(doc, el, key.Array[i])
				}
			}
		}
	case query.ArrayExpr:
		if key.Kind == core.KindArray {
			for i, el := range x.Elements {
				if i < len(key.Array) {
					sqlAssignGroupExpression(doc, el, key.Array[i])
				}
			}
		}
	case query.FieldPath:
		if p, err := codec.ParsePath(x.Path); err == nil {
			_ = codec.SetPath(doc, p, key)
		}
	case *query.FieldPath:
		if p, err := codec.ParsePath(x.Path); err == nil {
			_ = codec.SetPath(doc, p, key)
		}
	case query.Call:
		if strings.EqualFold(x.Name, "json_text") && len(x.Args) > 0 {
			if fp, ok := x.Args[0].(query.FieldPath); ok {
				if p, err := codec.ParsePath(fp.Path); err == nil {
					_ = codec.SetPath(doc, p, key)
				}
			} else if fpp, ok := x.Args[0].(*query.FieldPath); ok {
				if p, err := codec.ParsePath(fpp.Path); err == nil {
					_ = codec.SetPath(doc, p, key)
				}
			}
		}
	}
}

func sqlComputeAggregate(spec query.AggSpec, rows []sqlRow) (core.Value, error) {
	name := strings.ToLower(spec.Name)
	var expr query.Expr
	if spec.Expr != nil {
		expr = spec.Expr
	} else if len(spec.Args) == 1 {
		expr = spec.Args[0]
	}
	// COUNT(*) has a nil/star argument.
	isStar := expr == nil || (len(spec.Args) == 1 && isStarExpr(spec.Args[0]))
	vals := make([]core.Value, 0, len(rows))
	for i := range rows {
		if isStar {
			vals = append(vals, core.Value{Kind: core.KindInt64, Int64: 1})
			continue
		}
		v, err := sqlEvalExpr(expr, sqlEvalCtx{row: &rows[i]})
		if err != nil {
			return core.Value{}, err
		}
		vals = append(vals, v)
	}
	if spec.Distinct {
		seen := map[string]bool{}
		var uniq []core.Value
		for _, v := range vals {
			k := sqlValueKey(v)
			if !seen[k] {
				seen[k] = true
				uniq = append(uniq, v)
			}
		}
		vals = uniq
	}
	switch name {
	case "$count":
		n := int64(0)
		for _, v := range vals {
			if v.Kind != core.KindNull {
				n++
			}
		}
		return core.Value{Kind: core.KindInt64, Int64: n}, nil
	case "$sum", "$avg":
		var nonNull []core.Value
		for _, v := range vals {
			if v.Kind != core.KindNull {
				nonNull = append(nonNull, v)
			}
		}
		if len(nonNull) == 0 {
			if name == "$count" {
				return core.Value{Kind: core.KindInt64, Int64: 0}, nil
			}
			return core.Value{Kind: core.KindNull}, nil
		}
		if name == "$sum" {
			if res, err := core.NumericAvg(nonNull); err == nil {
				// NumericAvg returns decimal; convert to float/int semantics below instead.
				_ = res
			}
			allInt := true
			var sumInt int64
			var sumF float64
			for _, v := range nonNull {
				switch v.Kind {
				case core.KindInt32:
					sumInt += int64(v.Int32)
					sumF += float64(v.Int32)
				case core.KindInt64:
					sumInt += v.Int64
					sumF += float64(v.Int64)
				case core.KindDouble:
					allInt = false
					sumF += v.Double
				default:
					if f, ok := sqlAsFloat(v); ok {
						allInt = false
						sumF += f
					}
				}
			}
			if allInt {
				return core.Value{Kind: core.KindInt64, Int64: sumInt}, nil
			}
			return core.Value{Kind: core.KindDouble, Double: sumF}, nil
		}
		var sum float64
		n := 0
		for _, v := range nonNull {
			if f, ok := sqlAsFloat(v); ok {
				sum += f
				n++
			}
		}
		if n == 0 {
			return core.Value{Kind: core.KindNull}, nil
		}
		return core.Value{Kind: core.KindDouble, Double: sum / float64(n)}, nil
	case "$min", "$max":
		var best core.Value
		have := false
		for _, v := range vals {
			if v.Kind == core.KindNull {
				continue
			}
			if !have {
				best = v
				have = true
				continue
			}
			cmp := core.CompareBSON(v, best)
			if (name == "$min" && cmp < 0) || (name == "$max" && cmp > 0) {
				best = v
			}
		}
		if !have {
			return core.Value{Kind: core.KindNull}, nil
		}
		return best, nil
	case "$arrayagg":
		vals = nonNullValues(vals)
		return core.Value{Kind: core.KindArray, Array: vals}, nil
	case "$stringagg":
		delim := ","
		if len(spec.Args) > 1 {
			if dv, err := sqlEvalExpr(spec.Args[1], sqlEvalCtx{}); err == nil && dv.Kind == core.KindString {
				delim = dv.Str
			}
		}
		parts := make([]string, 0, len(vals))
		for _, v := range vals {
			if v.Kind != core.KindNull {
				parts = append(parts, sqlText(v))
			}
		}
		return core.Value{Kind: core.KindString, Str: strings.Join(parts, delim)}, nil
	case "$first":
		if len(vals) > 0 {
			return vals[0], nil
		}
		return core.Value{Kind: core.KindNull}, nil
	case "$last":
		if len(vals) > 0 {
			return vals[len(vals)-1], nil
		}
		return core.Value{Kind: core.KindNull}, nil
	default:
		return core.Value{}, core.Newf(core.KindUnsupported, "unsupported SQL aggregate %s", spec.Name)
	}
}

func isStarExpr(e query.Expr) bool {
	if e == nil {
		return true
	}
	switch x := e.(type) {
	case query.FieldPath:
		return x.Path == "*" || x.Path == ""
	case *query.FieldPath:
		return x.Path == "*" || x.Path == ""
	case query.Literal:
		return x.Value.Kind == core.KindString && x.Value.Str == "*"
	}
	return false
}

func nonNullValues(vals []core.Value) []core.Value {
	out := make([]core.Value, 0, len(vals))
	for _, v := range vals {
		if v.Kind != core.KindNull {
			out = append(out, v)
		}
	}
	return out
}

func (c *sqlConn) projectRows(rows []sqlRow, node *query.LogicalPlan) ([]sqlColumn, error) {
	if len(node.Projection) == 0 && strings.TrimSpace(node.Spec) != "" {
		// Wildcard/FROM * projection: expose the whole document as one column.
		cols := []sqlColumn{{Name: "doc", OID: 3802, Size: -1}}
		for i := range rows {
			rows[i].cols = cols
			doc := rows[i].doc
			if len(doc) == 0 {
				doc = rows[i].orig
			}
			rows[i].values = []core.Value{{Kind: core.KindDocument, Doc: doc}}
			rows[i].doc = doc
		}
		return cols, nil
	}
	cols := make([]sqlColumn, len(node.Projection))
	for i, pf := range node.Projection {
		name := pf.Path
		if name == "" {
			if v, ok := pf.Expr.(query.Variable); ok && strings.EqualFold(v.Name, "ROOT") {
				name = "doc"
			} else if vp, ok := pf.Expr.(*query.Variable); ok && strings.EqualFold(vp.Name, "ROOT") {
				name = "doc"
			} else {
				name = fmt.Sprintf("col%d", i+1)
			}
		}
		oid := uint32(25)
		if _, ok := pf.Expr.(query.Variable); ok {
			oid = 3802
		}
		cols[i] = sqlColumn{Name: name, OID: oid, Size: -1}
	}
	for rIdx := range rows {
		r := &rows[rIdx]
		vals := make([]core.Value, len(node.Projection))
		for i, pf := range node.Projection {
			v, err := sqlEvalExpr(pf.Expr, sqlEvalCtx{row: r})
			if err != nil {
				return nil, err
			}
			vals[i] = v
		}
		r.cols = cols
		r.values = vals
		// Build row.doc from projected aliases for ORDER BY alias resolution.
		doc := core.Document{}
		for i, col := range cols {
			doc = append(doc, core.Field{Key: col.Name, Value: vals[i]})
		}
		r.doc = doc
	}
	return cols, nil
}

func sqlSortRows(rows []sqlRow, keys []query.SortField) error {
	if len(keys) == 0 {
		return nil
	}
	var sortErr error
	sort.SliceStable(rows, func(i, j int) bool {
		if sortErr != nil {
			return false
		}
		for _, key := range keys {
			a, aok := sqlRowSortValue(&rows[i], key.Path)
			b, bok := sqlRowSortValue(&rows[j], key.Path)
			if !aok && !bok {
				continue
			}
			if !aok {
				return key.Descending
			}
			if !bok {
				return !key.Descending
			}
			cmp := core.CompareBSON(a, b)
			if cmp == 0 {
				continue
			}
			if key.Descending {
				return cmp > 0
			}
			return cmp < 0
		}
		return false
	})
	return sortErr
}

func sqlRowSortValue(r *sqlRow, path string) (core.Value, bool) {
	for i, col := range r.cols {
		if col.Name == path && i < len(r.values) {
			return r.values[i], true
		}
	}
	if v, ok := sqlLookupPath(r.doc, path); ok {
		return v, true
	}
	if v, ok := sqlLookupPath(r.orig, path); ok {
		return v, true
	}
	return core.Value{}, false
}

func sqlDistinctRows(rows []sqlRow) []sqlRow {
	seen := map[string]bool{}
	out := rows[:0]
	for _, r := range rows {
		keyParts := make([]core.Value, len(r.values))
		copy(keyParts, r.values)
		key := sqlValueKey(core.Value{Kind: core.KindArray, Array: keyParts})
		if !seen[key] {
			seen[key] = true
			out = append(out, r)
		}
	}
	return out
}

func sqlValueKey(v core.Value) string {
	return fmt.Sprintf("%d:%d", v.Kind, core.HashValue(v))
}

// --- DML ---

func (c *sqlConn) execCommandPlan(ctx context.Context, plan *query.LogicalPlan) (*sqlExecResult, error) {
	cmd := plan.Command
	if cmd == nil {
		return nil, core.Newf(core.KindUnsupported, "SQL command plan is missing command payload")
	}
	db, coll := c.resolveNamespace(plan.Collection)
	switch strings.ToLower(cmd.CmdName) {
	case "insert":
		return c.execSQLInsert(ctx, db, coll, plan)
	case "update":
		return c.execSQLUpdate(ctx, db, coll, plan)
	case "delete":
		return c.execSQLDelete(ctx, db, coll, plan)
	default:
		return nil, core.Newf(core.KindUnsupported, "SQL command %q is not supported", cmd.CmdName)
	}
}

func (c *sqlConn) execSQLInsert(ctx context.Context, db, coll string, plan *query.LogicalPlan) (*sqlExecResult, error) {
	args := plan.Command.Args
	colsVal, _ := codec.Get(args, "columns")
	valsVal, ok := codec.Get(args, "values")
	if !ok || valsVal.Kind != core.KindArray {
		return nil, core.Newf(core.KindUnsupported, "INSERT without VALUES is not supported by the pgwire shim")
	}
	var columns []string
	if colsVal.Kind == core.KindArray {
		for _, cv := range colsVal.Array {
			if cv.Kind != core.KindString {
				return nil, core.Newf(core.KindValidation, "invalid INSERT column list")
			}
			columns = append(columns, cv.Str)
		}
	} else {
		columns = []string{"doc"}
	}
	rowCount := 0
	var inserted []core.Document
	for _, rowVal := range valsVal.Array {
		if rowVal.Kind != core.KindArray {
			return nil, core.Newf(core.KindValidation, "malformed INSERT VALUES row")
		}
		if len(rowVal.Array) != len(columns) {
			return nil, core.Newf(core.KindValidation, "INSERT column count does not match VALUES row")
		}
		var doc core.Document
		for i, exprVal := range rowVal.Array {
			if exprVal.Kind != core.KindString {
				return nil, core.Newf(core.KindValidation, "malformed INSERT expression")
			}
			v, err := sqlEvalLiteralString(exprVal.Str)
			if err != nil {
				return nil, err
			}
			col := columns[i]
			if strings.EqualFold(col, "doc") {
				if v.Kind == core.KindString {
					parsed, perr := codec.FromJSON(v.Str)
					if perr != nil {
						return nil, core.Newf(core.KindValidation, "invalid JSON document literal: %v", perr)
					}
					doc = parsed
				} else if v.Kind == core.KindDocument {
					doc = v.Doc
				} else {
					return nil, core.Newf(core.KindValidation, "doc column requires a JSON object")
				}
			} else {
				if doc == nil {
					doc = core.Document{}
				}
				p, err := codec.ParsePath(strings.Trim(col, "\"`"))
				if err != nil {
					return nil, err
				}
				if err := codec.SetPath(&doc, p, v); err != nil {
					return nil, err
				}
			}
		}
		doc = sqlEnsureDocID(doc)
		inserted = append(inserted, doc)
		rowCount++
	}
	vals := make([]core.Value, len(inserted))
	for i, d := range inserted {
		vals[i] = core.Value{Kind: core.KindDocument, Doc: d}
	}
	reply, err := c.runCommand(ctx, db, "insert", core.Document{
		{Key: "insert", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: vals}},
		{Key: "ordered", Value: core.Value{Kind: core.KindBool, Bool: true}},
	})
	if err != nil {
		return nil, err
	}
	n := rowCount
	if nv, ok := codec.Get(reply, "n"); ok {
		if f, ok := sqlAsFloat(nv); ok {
			n = int(f)
		}
	}
	_ = columns
	return &sqlExecResult{tag: fmt.Sprintf("INSERT 0 %d", n)}, nil
}

func sqlEnsureDocID(doc core.Document) core.Document {
	if _, ok := codec.Get(doc, "_id"); ok {
		return doc
	}
	return append(core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: core.NewObjectID().Hex()}}}, doc...)
}

func (c *sqlConn) execSQLUpdate(ctx context.Context, db, coll string, plan *query.LogicalPlan) (*sqlExecResult, error) {
	if plan.Command.Args == nil {
		return nil, core.Newf(core.KindUnsupported, "UPDATE is missing assignment metadata")
	}
	assignVal, ok := codec.Get(plan.Command.Args, "assignments")
	if !ok || assignVal.Kind != core.KindArray {
		return nil, core.Newf(core.KindUnsupported, "UPDATE requires assignments")
	}
	filter := sqlTranslateFilter(plan.PredicateExpr)
	docs, err := c.fetchDocs(ctx, plan.Collection, filter)
	if err != nil {
		return nil, err
	}
	// If the engine returned docs without applying the filter, re-apply locally.
	var matched []sqlRow
	for _, d := range docs {
		r := sqlRow{doc: d, orig: d}
		if plan.PredicateExpr != nil {
			ok, err := sqlEvalTruthy(plan.PredicateExpr, sqlEvalCtx{row: &r})
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		matched = append(matched, r)
	}
	count := 0
	var updatedDocs []core.Document
	for i := range matched {
		doc := matched[i].doc.Clone()
		for _, av := range assignVal.Array {
			if av.Kind != core.KindDocument {
				return nil, core.Newf(core.KindValidation, "malformed UPDATE assignment")
			}
			colV, _ := codec.Get(av.Doc, "column")
			exprV, _ := codec.Get(av.Doc, "expression")
			col := strings.Trim(sqlText(colV), "\"`")
			newVal, err := sqlEvalAssignment(exprV.Str, matched[i].doc)
			if err != nil {
				return nil, err
			}
			if strings.EqualFold(col, "doc") {
				if newVal.Kind == core.KindDocument {
					doc = newVal.Doc
				} else if newVal.Kind == core.KindString {
					parsed, perr := codec.FromJSON(newVal.Str)
					if perr != nil {
						return nil, core.Newf(core.KindValidation, "UPDATE doc requires a JSON object")
					}
					doc = parsed
				}
			} else {
				p, err := codec.ParsePath(col)
				if err != nil {
					return nil, err
				}
				if err := codec.SetPath(&doc, p, newVal); err != nil {
					return nil, err
				}
			}
		}
		q := core.Document{}
		if idv, ok := codec.Get(matched[i].doc, "_id"); ok {
			q = append(q, core.Field{Key: "_id", Value: idv})
		} else {
			q = filter
		}
		reply, err := c.runCommand(ctx, db, "update", core.Document{
			{Key: "update", Value: core.Value{Kind: core.KindString, Str: coll}},
			{Key: "updates", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindDocument, Doc: core.Document{
				{Key: "q", Value: core.Value{Kind: core.KindDocument, Doc: q}},
				{Key: "u", Value: core.Value{Kind: core.KindDocument, Doc: doc}},
				{Key: "multi", Value: core.Value{Kind: core.KindBool, Bool: false}},
			}}}}},
		})
		if err != nil {
			return nil, err
		}
		_ = reply
		count++
		updatedDocs = append(updatedDocs, doc)
	}
	if returning := sqlReturningRequested(plan); returning {
		cols, rows := sqlReturnDocs(updatedDocs, plan.Keys)
		return &sqlExecResult{columns: cols, rows: rows, tag: fmt.Sprintf("UPDATE %d", count), hasRows: true}, nil
	}
	return &sqlExecResult{tag: fmt.Sprintf("UPDATE %d", count)}, nil
}

func (c *sqlConn) execSQLDelete(ctx context.Context, db, coll string, plan *query.LogicalPlan) (*sqlExecResult, error) {
	filter := sqlTranslateFilter(plan.PredicateExpr)
	var docs []core.Document
	returning := sqlReturningRequested(plan)
	if returning || plan.PredicateExpr != nil {
		var err error
		docs, err = c.fetchDocs(ctx, plan.Collection, filter)
		if err != nil {
			return nil, err
		}
	}
	var matched []core.Document
	for _, d := range docs {
		if plan.PredicateExpr != nil {
			r := sqlRow{doc: d, orig: d}
			ok, err := sqlEvalTruthy(plan.PredicateExpr, sqlEvalCtx{row: &r})
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		matched = append(matched, d)
	}
	if plan.PredicateExpr == nil {
		// Delete all docs: fetch all to know count if engine does not report.
		all, err := c.fetchDocs(ctx, plan.Collection, core.Document{})
		if err != nil {
			return nil, err
		}
		matched = all
	}
	count := 0
	for _, d := range matched {
		q := core.Document{}
		if idv, ok := codec.Get(d, "_id"); ok {
			q = append(q, core.Field{Key: "_id", Value: idv})
		} else {
			q = filter
		}
		if _, err := c.runCommand(ctx, db, "delete", core.Document{
			{Key: "delete", Value: core.Value{Kind: core.KindString, Str: coll}},
			{Key: "deletes", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindDocument, Doc: core.Document{
				{Key: "q", Value: core.Value{Kind: core.KindDocument, Doc: q}},
				{Key: "limit", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
			}}}}},
		}); err != nil {
			return nil, err
		}
		count++
	}
	if returning {
		cols, rows := sqlReturnDocs(matched, plan.Keys)
		return &sqlExecResult{columns: cols, rows: rows, tag: fmt.Sprintf("DELETE %d", count), hasRows: true}, nil
	}
	return &sqlExecResult{tag: fmt.Sprintf("DELETE %d", count)}, nil
}

func sqlReturningRequested(plan *query.LogicalPlan) bool {
	if plan.Command == nil || plan.Command.Args == nil {
		return false
	}
	v, ok := codec.Get(plan.Command.Args, "returning")
	return ok && v.Kind == core.KindArray && len(v.Array) > 0
}

func sqlReturnDocs(docs []core.Document, keys string) ([]sqlColumn, [][]core.Value) {
	if strings.TrimSpace(keys) == "" || strings.EqualFold(strings.TrimSpace(keys), "doc") {
		cols := []sqlColumn{{Name: "doc", OID: 3802, Size: -1}}
		rows := make([][]core.Value, len(docs))
		for i, d := range docs {
			rows[i] = []core.Value{{Kind: core.KindDocument, Doc: d}}
		}
		return cols, rows
	}
	// RETURNING single simple column expression like doc->>'status'.
	spec := strings.TrimSpace(keys)
	if idx := strings.Index(strings.ToUpper(spec), " AS "); idx > 0 {
		spec = strings.TrimSpace(spec[:idx])
	}
	colName := spec
	if strings.HasPrefix(spec, "doc->>") || strings.HasPrefix(spec, "doc->") {
		p := strings.TrimPrefix(strings.TrimPrefix(spec, "doc->>"), "doc->")
		p = strings.Trim(strings.TrimSpace(p), "'\"")
		p = strings.TrimPrefix(strings.TrimPrefix(p, "$"), ".")
		colName = p
	}
	cols := []sqlColumn{{Name: colName, OID: 25, Size: -1}}
	rows := make([][]core.Value, len(docs))
	for i, d := range docs {
		var v core.Value
		if strings.HasPrefix(spec, "doc->>") || strings.HasPrefix(spec, "doc->") {
			p := strings.TrimPrefix(strings.TrimPrefix(spec, "doc->>"), "doc->")
			p = strings.Trim(strings.TrimSpace(p), "'\"")
			p = strings.TrimPrefix(strings.TrimPrefix(p, "$"), ".")
			if got, ok := sqlLookupPath(d, p); ok {
				v = got
			} else {
				v = core.Value{Kind: core.KindNull}
			}
		} else if strings.EqualFold(spec, "doc") {
			v = core.Value{Kind: core.KindDocument, Doc: d}
		} else {
			if got, ok := sqlLookupPath(d, spec); ok {
				v = got
			} else {
				v = core.Value{Kind: core.KindNull}
			}
		}
		rows[i] = []core.Value{v}
	}
	return cols, rows
}

// sqlEvalAssignment evaluates canonical SQL assignment expressions against doc.
func sqlEvalAssignment(expr string, doc core.Document) (core.Value, error) {
	s := strings.TrimSpace(expr)
	low := strings.ToLower(s)
	if low == "doc" {
		return core.Value{Kind: core.KindDocument, Doc: doc}, nil
	}
	if strings.HasPrefix(low, "json_set(") && strings.HasSuffix(s, ")") {
		inner := s[len("json_set(") : len(s)-1]
		parts, err := sqlSplitTopLevelArgs(inner)
		if err != nil {
			return core.Value{}, err
		}
		if len(parts) < 3 || (len(parts)-1)%2 != 0 {
			return core.Value{}, core.Newf(core.KindValidation, "json_set requires path/value pairs")
		}
		out := doc.Clone()
		for i := 1; i+1 < len(parts); i += 2 {
			pathLit, err := sqlEvalLiteralString(parts[i])
			if err != nil || pathLit.Kind != core.KindString {
				return core.Value{}, core.Newf(core.KindValidation, "json_set path must be a string literal")
			}
			val, err := sqlEvalAssignment(parts[i+1], doc)
			if err != nil {
				return core.Value{}, err
			}
			path, err := codec.ParsePath(strings.TrimPrefix(strings.TrimPrefix(pathLit.Str, "$"), "."))
			if err != nil {
				return core.Value{}, err
			}
			if err := codec.SetPath(&out, path, val); err != nil {
				return core.Value{}, err
			}
		}
		return core.Value{Kind: core.KindDocument, Doc: out}, nil
	}
	if strings.HasPrefix(low, "now(") && strings.HasSuffix(s, ")") {
		return core.Value{Kind: core.KindDateTime, TimeMs: time.Now().UTC().UnixMilli()}, nil
	}
	if strings.HasPrefix(low, "cast(") && strings.HasSuffix(s, ")") {
		inner := s[len("cast(") : len(s)-1]
		// Form: expr AS type
		up := strings.ToUpper(inner)
		if idx := strings.LastIndex(up, " AS "); idx > 0 {
			valExpr := strings.TrimSpace(inner[:idx])
			typ := strings.TrimSpace(inner[idx+4:])
			v, err := sqlEvalAssignment(valExpr, doc)
			if err != nil {
				return core.Value{}, err
			}
			return sqlEvalCast("$to"+sqlCastTypeFor(typ), []query.Expr{query.Literal{Value: v}}, sqlEvalCtx{})
		}
		return core.Value{}, core.Newf(core.KindValidation, "malformed CAST expression")
	}
	if strings.HasPrefix(low, "doc->>") || strings.HasPrefix(low, "doc->") {
		p := strings.TrimPrefix(strings.TrimPrefix(s, "doc->>"), "doc->")
		p = strings.Trim(strings.TrimSpace(p), "'\"")
		p = strings.TrimPrefix(strings.TrimPrefix(p, "$"), ".")
		if v, ok := sqlLookupPath(doc, p); ok {
			return v, nil
		}
		return core.Value{Kind: core.KindNull}, nil
	}
	return sqlEvalLiteralString(s)
}

func sqlCastTypeFor(typ string) string {
	up := strings.ToUpper(strings.TrimSpace(typ))
	if i := strings.IndexByte(up, '('); i >= 0 {
		up = up[:i]
	}
	switch up {
	case "INT", "INTEGER", "INT4":
		return "int"
	case "BIGINT", "LONG", "INT8":
		return "long"
	case "DOUBLE", "FLOAT", "REAL", "FLOAT8":
		return "double"
	case "DECIMAL", "NUMERIC":
		return "decimal"
	case "BOOLEAN", "BOOL":
		return "bool"
	case "TEXT", "VARCHAR", "CHAR":
		return "string"
	case "DATE", "TIMESTAMP", "TIMESTAMPTZ":
		return "date"
	default:
		return "string"
	}
}

func sqlSplitTopLevelArgs(s string) ([]string, error) {
	var parts []string
	depth := 0
	inSingle, inDouble := false, false
	start := 0
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inSingle {
			if ch == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if inDouble {
			if ch == '"' {
				inDouble = false
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return nil, core.Newf(core.KindValidation, "unbalanced parentheses in expression")
			}
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	if inSingle || inDouble || depth != 0 {
		return nil, core.Newf(core.KindValidation, "unterminated expression")
	}
	if rest := strings.TrimSpace(s[start:]); rest != "" {
		parts = append(parts, rest)
	}
	return parts, nil
}

func sqlEvalLiteralString(s string) (core.Value, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return core.Value{Kind: core.KindNull}, nil
	}
	switch strings.ToUpper(s) {
	case "NULL":
		return core.Value{Kind: core.KindNull}, nil
	case "TRUE":
		return core.Value{Kind: core.KindBool, Bool: true}, nil
	case "FALSE":
		return core.Value{Kind: core.KindBool, Bool: false}, nil
	}
	if s[0] == '\'' && len(s) >= 2 && s[len(s)-1] == '\'' {
		return core.Value{Kind: core.KindString, Str: strings.ReplaceAll(s[1:len(s)-1], "''", "'")}, nil
	}
	if s[0] == '"' && len(s) >= 2 && s[len(s)-1] == '"' {
		return core.Value{Kind: core.KindString, Str: strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)}, nil
	}
	if s[0] == '{' || s[0] == '[' {
		doc, err := codec.FromJSON(s)
		if err == nil {
			return core.Value{Kind: core.KindDocument, Doc: doc}, nil
		}
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		if i >= math.MinInt32 && i <= math.MaxInt32 {
			return core.Value{Kind: core.KindInt32, Int32: int32(i)}, nil
		}
		return core.Value{Kind: core.KindInt64, Int64: i}, nil
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return core.Value{Kind: core.KindDouble, Double: f}, nil
	}
	if s[0] == '(' && s[len(s)-1] == ')' {
		return sqlEvalLiteralString(s[1 : len(s)-1])
	}
	if strings.HasPrefix(strings.ToUpper(s), "CAST(") || strings.HasPrefix(strings.ToLower(s), "json_set(") || strings.HasPrefix(s, "now(") {
		return sqlEvalAssignment(s, core.Document{})
	}
	return core.Value{}, core.Newf(core.KindValidation, "unsupported SQL literal/expression %q", s)
}

// sqlTranslateFilter converts the supported typed SQL predicate AST into an
// MQL filter document for Engine find pushdown. If a construct cannot be
// translated, an empty filter is returned (evaluation is still applied locally).
func sqlTranslateFilter(e query.Expr) core.Document {
	doc, ok := sqlFilterExpr(e)
	if !ok {
		return core.Document{}
	}
	return doc
}

func sqlFilterExpr(e query.Expr) (core.Document, bool) {
	if e == nil {
		return core.Document{}, true
	}
	switch x := e.(type) {
	case query.BinaryOp:
		return sqlFilterBinary(x.Op, x.Left, x.Right)
	case *query.BinaryOp:
		return sqlFilterBinary(x.Op, x.Left, x.Right)
	case query.UnaryOp:
		if x.Op == "$not" {
			if _, ok := sqlFilterExpr(x.Operand); ok {
				// Negation of arbitrary predicate: wrap via $nor when inner is simple.
				if inner, ok2 := sqlFilterExpr(x.Operand); ok2 && len(inner) == 1 {
					return core.Document{{Key: "$nor", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindDocument, Doc: inner}}}}}, true
				}
			}
		}
	case *query.UnaryOp:
		return sqlFilterExpr(query.UnaryOp(*x))
	case query.Call:
		return sqlFilterCall(x.Name, x.Args)
	case *query.Call:
		return sqlFilterCall(x.Name, x.Args)
	case query.Literal:
		if x.Value.Kind == core.KindBool {
			if x.Value.Bool {
				return core.Document{}, true
			}
			return core.Document{{Key: "$expr", Value: core.Value{Kind: core.KindBool, Bool: false}}}, true
		}
	}
	return core.Document{}, false
}

func sqlFilterBinary(op string, l, r query.Expr) (core.Document, bool) {
	switch op {
	case "$and", "$or":
		ld, lok := sqlFilterExpr(l)
		rd, rok := sqlFilterExpr(r)
		if !lok || !rok {
			return core.Document{}, false
		}
		vals := []core.Value{}
		if len(ld) > 0 {
			vals = append(vals, core.Value{Kind: core.KindDocument, Doc: ld})
		}
		if len(rd) > 0 {
			vals = append(vals, core.Value{Kind: core.KindDocument, Doc: rd})
		}
		if len(vals) == 0 {
			return core.Document{}, true
		}
		if len(vals) == 1 && vals[0].Kind == core.KindDocument {
			return vals[0].Doc, true
		}
		return core.Document{{Key: op, Value: core.Value{Kind: core.KindArray, Array: vals}}}, true
	case "$eq", "$ne", "$lt", "$lte", "$gt", "$gte":
		field, fok := sqlFieldPathOf(l)
		valExpr, litOK := r, false
		if !fok {
			field, fok = sqlFieldPathOf(r)
			valExpr, litOK = l, true
		} else {
			litOK = true
		}
		if !fok || !litOK {
			return core.Document{}, false
		}
		v, ok := sqlExprLiteralValue(valExpr)
		if !ok {
			return core.Document{}, false
		}
		mop := map[string]string{"$eq": "$eq", "$ne": "$ne", "$lt": "$lt", "$lte": "$lte", "$gt": "$gt", "$gte": "$gte"}[op]
		if field == "" {
			return core.Document{}, false
		}
		if op == "$eq" {
			return core.Document{{Key: field, Value: v}}, true
		}
		return core.Document{{Key: field, Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: mop, Value: v}}}}}, true
	case "$in":
		field, fok := sqlFieldPathOf(l)
		if !fok {
			return core.Document{}, false
		}
		vals, ok := sqlExprLiteralArray(r)
		if !ok {
			return core.Document{}, false
		}
		return core.Document{{Key: field, Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "$in", Value: core.Value{Kind: core.KindArray, Array: vals}}}}}}, true
	}
	return core.Document{}, false
}

func sqlFilterCall(name string, args []query.Expr) (core.Document, bool) {
	low := strings.ToLower(name)
	switch low {
	case "json_exists":
		if len(args) < 2 {
			return core.Document{}, false
		}
		field, ok := sqlFieldPathOf(args[0])
		if !ok {
			return core.Document{}, false
		}
		pv, ok := sqlExprLiteralValue(args[1])
		if !ok || pv.Kind != core.KindString {
			return core.Document{}, false
		}
		path := strings.TrimPrefix(strings.TrimPrefix(pv.Str, "$"), ".")
		if field != "" {
			path = field + "." + path
		}
		return core.Document{{Key: path, Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "$exists", Value: core.Value{Kind: core.KindBool, Bool: true}}}}}}, true
	case "array_contains":
		if len(args) < 2 {
			return core.Document{}, false
		}
		field, ok := sqlFieldPathOf(args[0])
		if !ok {
			return core.Document{}, false
		}
		v, ok := sqlExprLiteralValue(args[1])
		if !ok {
			return core.Document{}, false
		}
		return core.Document{{Key: field, Value: v}}, true
	}
	return core.Document{}, false
}

func sqlFieldPathOf(e query.Expr) (string, bool) {
	switch x := e.(type) {
	case query.FieldPath:
		return x.Path, x.Path != ""
	case *query.FieldPath:
		return x.Path, x.Path != ""
	case query.Call:
		if strings.EqualFold(x.Name, "json_text") && len(x.Args) > 0 {
			return sqlFieldPathOf(x.Args[0])
		}
		low := strings.ToLower(x.Name)
		if low == "$tostring" || low == "$toint" || low == "$tolong" || low == "$todouble" || low == "$todecimal" {
			if len(x.Args) > 0 {
				return sqlFieldPathOf(x.Args[0])
			}
		}
	case *query.Call:
		return sqlFieldPathOf(query.Call(*x))
	case query.Variable:
		if strings.EqualFold(x.Name, "ROOT") {
			return "", false
		}
	}
	return "", false
}

func sqlExprLiteralValue(e query.Expr) (core.Value, bool) {
	switch x := e.(type) {
	case query.Literal:
		return x.Value.Clone(), true
	case *query.Literal:
		return x.Value.Clone(), true
	}
	return core.Value{}, false
}

func sqlExprLiteralArray(e query.Expr) ([]core.Value, bool) {
	switch x := e.(type) {
	case query.ArrayExpr:
		out := make([]core.Value, 0, len(x.Elements))
		for _, el := range x.Elements {
			v, ok := sqlExprLiteralValue(el)
			if !ok {
				return nil, false
			}
			out = append(out, v)
		}
		return out, true
	case *query.ArrayExpr:
		return sqlExprLiteralArray(query.ArrayExpr(*x))
	}
	return nil, false
}

// sqlDescribeColumns parses the statement to derive result columns for
// RowDescription / NoData. Non-row statements return nil.
func sqlDescribeColumns(sqlText string, params []*string) ([]sqlColumn, error) {
	plan, err := query.ParseSQL(sqlSubstituteParams(sqlText, params))
	if err != nil {
		return nil, err
	}
	if plan.Kind == query.PlanCommand {
		if sqlReturningRequested(&plan) {
			return []sqlColumn{{Name: "doc", OID: 3802, Size: -1}}, nil
		}
		return nil, nil
	}
	var project *query.LogicalPlan
	query.WalkPlan(&plan, func(p *query.LogicalPlan) bool {
		if p.Kind == query.PlanProject && project == nil {
			project = p
		}
		return true
	})
	if project == nil || len(project.Projection) == 0 {
		return []sqlColumn{{Name: "doc", OID: 3802, Size: -1}}, nil
	}
	cols := make([]sqlColumn, len(project.Projection))
	for i, pf := range project.Projection {
		name := pf.Path
		if name == "" {
			if _, ok := pf.Expr.(query.Variable); ok {
				name = "doc"
			} else if vp, ok := pf.Expr.(*query.Variable); ok && strings.EqualFold(vp.Name, "ROOT") {
				name = "doc"
			} else {
				name = fmt.Sprintf("col%d", i+1)
			}
		}
		cols[i] = sqlColumn{Name: name, OID: 25, Size: -1}
	}
	return cols, nil
}

var _ = sort.SliceStable
var _ = sqlSubstituteParamsWithValues
