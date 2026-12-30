package mysqlwire

import (
	"bufio"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	berTagBoolean     = 0x01
	berTagInteger     = 0x02
	berTagOctetString = 0x04
	berTagOID         = 0x06
	berTagEnumerated  = 0x0a
	berTagSequence    = 0x30

	ldapTagBindRequest       = 0x60
	ldapTagBindResponse      = 0x61
	ldapTagUnbindRequest     = 0x42
	ldapTagSearchRequest     = 0x63
	ldapTagSearchResultEntry = 0x64
	ldapTagSearchResultDone  = 0x65
	ldapTagSearchResultRef   = 0x73
	ldapTagExtendedRequest   = 0x77
	ldapTagExtendedResponse  = 0x78
	ldapTagSimpleAuth        = 0x80
	ldapTagSASLAuth          = 0xa3
	ldapTagEqualityMatch     = 0xa3
	ldapStartTLSOID          = "1.3.6.1.4.1.1466.20037"
)

// ---- minimal BER/DER codec ----

func berEncodeLength(n int) []byte {
	if n < 0 {
		n = 0
	}
	if n < 128 {
		return []byte{byte(n)}
	}
	var buf [4]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte(n)
		n >>= 8
	}
	out := make([]byte, 0, 1+len(buf)-i)
	out = append(out, 0x80|byte(len(buf)-i))
	out = append(out, buf[i:]...)
	return out
}

func berEncodeTLV(tag byte, content []byte) []byte {
	out := make([]byte, 0, 1+5+len(content))
	out = append(out, tag)
	out = append(out, berEncodeLength(len(content))...)
	out = append(out, content...)
	return out
}

func berIntegerContent(v int64) []byte {
	if v == 0 {
		return []byte{0}
	}
	if v > 0 {
		var b [8]byte
		i := len(b)
		for u := uint64(v); u > 0; u >>= 8 {
			i--
			b[i] = byte(u)
		}
		if b[i]&0x80 != 0 {
			out := make([]byte, 1+len(b)-i)
			out[0] = 0
			copy(out[1:], b[i:])
			return out
		}
		return append([]byte(nil), b[i:]...)
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(v))
	i := 0
	for i < len(b)-1 && b[i] == 0xff && b[i+1]&0x80 != 0 {
		i++
	}
	return append([]byte(nil), b[i:]...)
}

func berEncodeInt(v int64) []byte {
	return berEncodeTLV(berTagInteger, berIntegerContent(v))
}

func berEncodeEnum(v int64) []byte {
	return berEncodeTLV(berTagEnumerated, berIntegerContent(v))
}

func berEncodeBoolean(v bool) []byte {
	if v {
		return berEncodeTLV(berTagBoolean, []byte{0xff})
	}
	return berEncodeTLV(berTagBoolean, []byte{0x00})
}

func berDecodeInteger(content []byte) (int64, error) {
	if len(content) == 0 || len(content) > 8 {
		return 0, fmt.Errorf("ber: invalid integer length %d", len(content))
	}
	var v int64
	if content[0]&0x80 != 0 {
		v = -1
	}
	for _, c := range content {
		v = (v << 8) | int64(c)
	}
	return v, nil
}

func berEncodeOIDContent(oid string) ([]byte, error) {
	parts := strings.Split(strings.TrimSpace(oid), ".")
	if len(parts) < 2 {
		return nil, fmt.Errorf("ber: invalid OID %q", oid)
	}
	p0, err := strconv.Atoi(parts[0])
	if err != nil || p0 < 0 || p0 > 2 {
		return nil, fmt.Errorf("ber: invalid OID %q", oid)
	}
	p1, err := strconv.Atoi(parts[1])
	if err != nil || p1 < 0 || (p0 < 2 && p1 > 39) {
		return nil, fmt.Errorf("ber: invalid OID %q", oid)
	}
	content := []byte{byte(p0*40 + p1)}
	for _, part := range parts[2:] {
		n, err := strconv.ParseUint(part, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("ber: invalid OID %q", oid)
		}
		if n == 0 {
			content = append(content, 0)
			continue
		}
		var enc []byte
		for n > 0 {
			enc = append([]byte{byte(n & 0x7f)}, enc...)
			n >>= 7
		}
		for i := 0; i < len(enc)-1; i++ {
			enc[i] |= 0x80
		}
		content = append(content, enc...)
	}
	return content, nil
}

func berDecodeOIDContent(content []byte) (string, error) {
	if len(content) == 0 {
		return "", fmt.Errorf("ber: empty OID")
	}
	first := int(content[0])
	p0, p1 := first/40, first%40
	if p0 > 2 {
		p0 = 2
		p1 = first - 80
	}
	parts := []string{strconv.Itoa(p0), strconv.Itoa(p1)}
	var val uint64
	inProgress := false
	for _, c := range content[1:] {
		if val > 1<<50 {
			return "", fmt.Errorf("ber: OID arc overflow")
		}
		val = (val << 7) | uint64(c&0x7f)
		inProgress = true
		if c&0x80 == 0 {
			parts = append(parts, strconv.FormatUint(val, 10))
			val = 0
			inProgress = false
		}
	}
	if inProgress {
		return "", fmt.Errorf("ber: truncated OID")
	}
	return strings.Join(parts, "."), nil
}

func berReadTLV(b []byte) (tag byte, content, rest []byte, err error) {
	if len(b) < 2 {
		return 0, nil, nil, fmt.Errorf("ber: truncated")
	}
	tag = b[0]
	lb := b[1]
	idx := 2
	var length int
	if lb&0x80 == 0 {
		length = int(lb)
	} else {
		n := int(lb & 0x7f)
		if n == 0 || n > 4 || len(b) < 2+n {
			return 0, nil, nil, fmt.Errorf("ber: invalid length")
		}
		for i := 0; i < n; i++ {
			length = (length << 8) | int(b[2+i])
		}
		idx = 2 + n
	}
	if length < 0 || idx+length > len(b) {
		return 0, nil, nil, fmt.Errorf("ber: truncated value")
	}
	return tag, b[idx : idx+length], b[idx+length:], nil
}

func berReadTLVFromReader(r io.Reader) (tag byte, content []byte, err error) {
	var hdr [2]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	tag = hdr[0]
	lb := hdr[1]
	var length int
	if lb&0x80 == 0 {
		length = int(lb)
	} else {
		n := int(lb & 0x7f)
		if n == 0 || n > 4 {
			return 0, nil, fmt.Errorf("ber: invalid length")
		}
		var lbuf [4]byte
		if _, err = io.ReadFull(r, lbuf[:n]); err != nil {
			return 0, nil, err
		}
		for i := 0; i < n; i++ {
			length = (length << 8) | int(lbuf[i])
		}
	}
	if length < 0 || length > 16<<20 {
		return 0, nil, fmt.Errorf("ber: oversized value %d", length)
	}
	content = make([]byte, length)
	if _, err = io.ReadFull(r, content); err != nil {
		return 0, nil, err
	}
	return tag, content, nil
}

// ---- LDAP client ----

type ldapError struct {
	code       int
	diagnostic string
}

func (e *ldapError) Error() string {
	if e.diagnostic != "" {
		return fmt.Sprintf("ldap: result code %d: %s", e.code, e.diagnostic)
	}
	return fmt.Sprintf("ldap: result code %d", e.code)
}

type ldapConn struct {
	conn   net.Conn
	br     *bufio.Reader
	nextID int
}

func (c *ldapConn) close() {
	if c != nil && c.conn != nil {
		_ = c.conn.Close()
	}
}

func (c *ldapConn) next() int {
	c.nextID++
	if c.nextID <= 0 {
		c.nextID = 1
	}
	return c.nextID
}

func (c *ldapConn) send(msg []byte) error {
	_, err := c.conn.Write(msg)
	return err
}

func ldapMessage(msgID int, op []byte) []byte {
	body := append(berEncodeInt(int64(msgID)), op...)
	return berEncodeTLV(berTagSequence, body)
}

func (c *ldapConn) readMessage() (int, byte, []byte, error) {
	tag, content, err := berReadTLVFromReader(c.br)
	if err != nil {
		return 0, 0, nil, err
	}
	if tag != berTagSequence {
		return 0, 0, nil, fmt.Errorf("ldap: expected LDAPMessage SEQUENCE, got 0x%02x", tag)
	}
	idTag, idContent, rest, err := berReadTLV(content)
	if err != nil || idTag != berTagInteger {
		return 0, 0, nil, fmt.Errorf("ldap: malformed message ID")
	}
	id, err := berDecodeInteger(idContent)
	if err != nil {
		return 0, 0, nil, err
	}
	opTag, opContent, _, err := berReadTLV(rest)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("ldap: missing protocol op")
	}
	return int(id), opTag, opContent, nil
}

func ldapParseResult(opContent []byte) (int, string, error) {
	tag, codeContent, rest, err := berReadTLV(opContent)
	if err != nil || tag != berTagEnumerated {
		return 0, "", fmt.Errorf("ldap: malformed result code")
	}
	code, err := berDecodeInteger(codeContent)
	if err != nil {
		return 0, "", err
	}
	_, _, rest, err = berReadTLV(rest) // matchedDN
	if err != nil {
		return int(code), "", nil
	}
	_, diagContent, _, err := berReadTLV(rest)
	if err != nil {
		return int(code), "", nil
	}
	return int(code), string(diagContent), nil
}

func validateLDAPURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid LDAP URL %q: %w", raw, err)
	}
	switch strings.ToLower(u.Scheme) {
	case "ldap", "ldaps":
	default:
		return fmt.Errorf("invalid LDAP URL scheme in %q (want ldap:// or ldaps://)", raw)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("LDAP URL %q is missing a host", raw)
	}
	return nil
}

func parseLDAPEqualityFilter(f string) (string, bool) {
	f = strings.TrimSpace(f)
	if !strings.HasPrefix(f, "(") || !strings.HasSuffix(f, ")") {
		return "", false
	}
	inner := f[1 : len(f)-1]
	i := strings.Index(inner, "=")
	if i <= 0 {
		return "", false
	}
	attr := strings.TrimSpace(inner[:i])
	val := strings.TrimSpace(inner[i+1:])
	if attr == "" || val != "%s" {
		return "", false
	}
	return attr, true
}

func escapeLDAPDN(s string) string {
	runes := []rune(s)
	var b strings.Builder
	for i, r := range runes {
		switch {
		case r == '\x00':
			b.WriteString(`\00`)
		case r == '\\' || r == ',' || r == '+' || r == '"' || r == '<' || r == '>' || r == ';' || r == '=':
			b.WriteByte('\\')
			b.WriteRune(r)
		case (i == 0 && (r == ' ' || r == '#')) || (i == len(runes)-1 && r == ' '):
			b.WriteByte('\\')
			b.WriteRune(r)
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

func escapeLDAPFilter(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			b.WriteString(`\5c`)
		case '*':
			b.WriteString(`\2a`)
		case '(':
			b.WriteString(`\28`)
		case ')':
			b.WriteString(`\29`)
		case 0:
			b.WriteString(`\00`)
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func ldapTLSConfig(base *tls.Config, host string) *tls.Config {
	var cfg *tls.Config
	if base != nil {
		cfg = base.Clone()
	} else {
		cfg = &tls.Config{}
	}
	if cfg.MinVersion < tls.VersionTLS12 {
		cfg.MinVersion = tls.VersionTLS12
	}
	if cfg.ServerName == "" {
		cfg.ServerName = host
	}
	return cfg
}

func ldapOpen(cfg LDAPConfig, deadline time.Time) (*ldapConn, error) {
	var lastErr error
	for _, raw := range cfg.URLs {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil {
			lastErr = err
			continue
		}
		scheme := strings.ToLower(u.Scheme)
		host := u.Hostname()
		port := u.Port()
		if port == "" {
			if scheme == "ldaps" {
				port = "636"
			} else {
				port = "389"
			}
		}
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = 5 * time.Second
		}
		dialer := &net.Dialer{Timeout: timeout}
		var conn net.Conn
		if scheme == "ldaps" {
			conn, err = tls.DialWithDialer(dialer, "tcp", net.JoinHostPort(host, port), ldapTLSConfig(cfg.TLSConfig, host))
		} else {
			conn, err = dialer.Dial("tcp", net.JoinHostPort(host, port))
		}
		if err != nil {
			lastErr = err
			continue
		}
		if !deadline.IsZero() {
			_ = conn.SetDeadline(deadline)
		}
		lc := &ldapConn{conn: conn, br: bufio.NewReaderSize(conn, 32<<10)}
		if scheme == "ldap" && cfg.StartTLS {
			if err := lc.startTLS(cfg, host); err != nil {
				lc.close()
				lastErr = err
				continue
			}
		}
		return lc, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("ldap: no URLs configured")
	}
	return nil, lastErr
}

func (c *ldapConn) startTLS(cfg LDAPConfig, host string) error {
	oidContent, err := berEncodeOIDContent(ldapStartTLSOID)
	if err != nil {
		return err
	}
	reqContent := berEncodeTLV(0x80, oidContent)
	id := c.next()
	if err := c.send(ldapMessage(id, berEncodeTLV(ldapTagExtendedRequest, reqContent))); err != nil {
		return err
	}
	for {
		rid, opTag, opContent, err := c.readMessage()
		if err != nil {
			return err
		}
		if rid != id {
			continue
		}
		if opTag != ldapTagExtendedResponse {
			return fmt.Errorf("ldap: unexpected StartTLS response tag 0x%02x", opTag)
		}
		code, diag, err := ldapParseResult(opContent)
		if err != nil {
			return err
		}
		if code != 0 {
			return &ldapError{code: code, diagnostic: diag}
		}
		break
	}
	tc := tls.Client(c.conn, ldapTLSConfig(cfg.TLSConfig, host))
	if err := tc.Handshake(); err != nil {
		return err
	}
	c.conn = tc
	c.br = bufio.NewReaderSize(tc, 32<<10)
	return nil
}

func (c *ldapConn) bind(dn, password, saslMech string, saslCreds []byte) error {
	id := c.next()
	var auth []byte
	if saslMech != "" {
		var saslBody []byte
		saslBody = append(saslBody, berEncodeTLV(berTagOctetString, []byte(saslMech))...)
		if saslCreds != nil {
			saslBody = append(saslBody, berEncodeTLV(0x80, saslCreds)...)
		}
		auth = berEncodeTLV(ldapTagSASLAuth, saslBody)
	} else {
		auth = berEncodeTLV(ldapTagSimpleAuth, []byte(password))
	}
	body := append(berEncodeInt(3), berEncodeTLV(berTagOctetString, []byte(dn))...)
	body = append(body, auth...)
	if err := c.send(ldapMessage(id, berEncodeTLV(ldapTagBindRequest, body))); err != nil {
		return err
	}
	for {
		rid, opTag, opContent, err := c.readMessage()
		if err != nil {
			return err
		}
		if rid != id {
			continue
		}
		if opTag != ldapTagBindResponse {
			return fmt.Errorf("ldap: unexpected bind response tag 0x%02x", opTag)
		}
		code, diag, err := ldapParseResult(opContent)
		if err != nil {
			return err
		}
		if code != 0 {
			return &ldapError{code: code, diagnostic: diag}
		}
		return nil
	}
}

func (c *ldapConn) searchDNs(baseDN, attr, value string) ([]string, error) {
	id := c.next()
	body := berEncodeTLV(berTagOctetString, []byte(baseDN))
	body = append(body, berEncodeEnum(2)...) // wholeSubtree
	body = append(body, berEncodeEnum(0)...) // neverDerefAliases
	body = append(body, berEncodeInt(2)...)  // sizeLimit
	body = append(body, berEncodeInt(10)...) // timeLimit seconds
	body = append(body, berEncodeBoolean(false)...)
	assertion := append(berEncodeTLV(berTagOctetString, []byte(attr)), berEncodeTLV(berTagOctetString, []byte(value))...)
	body = append(body, berEncodeTLV(ldapTagEqualityMatch, assertion)...)
	body = append(body, berEncodeTLV(berTagSequence, nil)...) // all attributes
	if err := c.send(ldapMessage(id, berEncodeTLV(ldapTagSearchRequest, body))); err != nil {
		return nil, err
	}
	var dns []string
	for {
		rid, opTag, opContent, err := c.readMessage()
		if err != nil {
			return nil, err
		}
		if rid != id {
			continue
		}
		switch opTag {
		case ldapTagSearchResultEntry:
			dnTag, dnContent, _, err := berReadTLV(opContent)
			if err != nil || dnTag != berTagOctetString {
				return nil, fmt.Errorf("ldap: malformed search entry")
			}
			dns = append(dns, string(dnContent))
		case ldapTagSearchResultRef:
			continue
		case ldapTagSearchResultDone:
			code, diag, err := ldapParseResult(opContent)
			if err != nil {
				return nil, err
			}
			if code != 0 {
				return nil, &ldapError{code: code, diagnostic: diag}
			}
			return dns, nil
		default:
			return nil, fmt.Errorf("ldap: unexpected search response tag 0x%02x", opTag)
		}
	}
}

func (c *ldapConn) unbind() {
	id := c.next()
	_ = c.send(ldapMessage(id, berEncodeTLV(ldapTagUnbindRequest, nil)))
}

func ldapAuthenticate(cfg LDAPConfig, user, password string, useSASL bool) error {
	user = strings.TrimSpace(user)
	if user == "" {
		return fmt.Errorf("ldap: empty username")
	}
	if password == "" {
		return fmt.Errorf("ldap: empty password")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	lc, err := ldapOpen(cfg, time.Now().Add(timeout))
	if err != nil {
		return err
	}
	defer lc.close()
	if useSASL {
		mech := cfg.SASLMechanism
		if mech == "" {
			mech = "PLAIN"
		}
		creds := []byte("\x00" + user + "\x00" + password)
		if err := lc.bind("", "", mech, creds); err != nil {
			return err
		}
		lc.unbind()
		return nil
	}
	if cfg.UserDNTemplate == "" && cfg.BaseDN == "" {
		return fmt.Errorf("ldap: UserDNTemplate or BaseDN required for simple bind")
	}
	if cfg.UserDNTemplate != "" {
		dn := strings.ReplaceAll(cfg.UserDNTemplate, "%s", escapeLDAPDN(user))
		if err := lc.bind(dn, password, "", nil); err != nil {
			return err
		}
		lc.unbind()
		return nil
	}
	// Search for the user entry and then bind as that entry's DN.
	if err := lc.bind(cfg.BindDN, cfg.BindPassword, "", nil); err != nil {
		return err
	}
	dns, err := lc.searchDNs(cfg.BaseDN, cfg.UserAttribute, escapeLDAPFilter(user))
	if err != nil {
		return err
	}
	if len(dns) == 0 {
		return fmt.Errorf("ldap: user %q not found", user)
	}
	if len(dns) > 1 {
		return fmt.Errorf("ldap: user %q matched multiple entries", user)
	}
	if err := lc.bind(dns[0], password, "", nil); err != nil {
		return err
	}
	lc.unbind()
	return nil
}

type ldapSimpleAuthPlugin struct{}

func (ldapSimpleAuthPlugin) Name() string { return "authentication_ldap_simple" }

func (ldapSimpleAuthPlugin) ClientPluginName() string { return "mysql_clear_password" }

func (ldapSimpleAuthPlugin) Verify(s *Server, user string, scramble, response []byte) bool {
	pass := strings.TrimRight(string(response), "\x00")
	if cfg, configured := s.ldapConfig(); configured {
		return ldapAuthenticate(cfg, user, pass, false) == nil
	}
	return externalPasswordFallback(s, user, pass, "authentication_ldap_simple")
}

type ldapSASLAuthPlugin struct{}

func (ldapSASLAuthPlugin) Name() string { return "authentication_ldap_sasl" }

func (ldapSASLAuthPlugin) ClientPluginName() string { return "mysql_clear_password" }

func (ldapSASLAuthPlugin) Verify(s *Server, user string, scramble, response []byte) bool {
	pass := strings.TrimRight(string(response), "\x00")
	if cfg, configured := s.ldapConfig(); configured {
		return ldapAuthenticate(cfg, user, pass, true) == nil
	}
	return externalPasswordFallback(s, user, pass, "authentication_ldap_sasl")
}
