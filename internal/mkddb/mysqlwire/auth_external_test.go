package mysqlwire

import (
	"bufio"
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func rawDialServer(t *testing.T, srv *Server) *packetConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	return newPacketConn(conn)
}

func readRawHandshake(t *testing.T, pc *packetConn) (caps uint32, scramble []byte, plugin string) {
	t.Helper()
	seq, payload, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read handshake: %v", err)
	}
	if seq != 0 || len(payload) == 0 || payload[0] != 0x0a {
		t.Fatalf("unexpected handshake seq=%d", seq)
	}
	off := 1
	for off < len(payload) && payload[off] != 0 {
		off++
	}
	off++
	off += 4
	s1 := payload[off : off+8]
	off += 8
	off++
	low := binary.LittleEndian.Uint16(payload[off : off+2])
	off += 2
	off++
	off += 2
	high := binary.LittleEndian.Uint16(payload[off : off+2])
	off += 2
	authLen := int(payload[off])
	off++
	off += 10
	part2Len := 13
	if authLen-8 > 0 {
		part2Len = authLen - 8
	}
	if part2Len > 13 {
		part2Len = 13
	}
	part2 := payload[off : off+part2Len]
	off += part2Len
	scramble = append(append([]byte(nil), s1...), part2[:12]...)
	if off < len(payload) {
		end := off
		for end < len(payload) && payload[end] != 0 {
			end++
		}
		plugin = string(payload[off:end])
	}
	return uint32(low) | uint32(high)<<16, scramble, plugin
}

func authCaps() uint32 {
	return uint32(capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth | capPluginAuthLenencClientData)
}

func sendRawAuthResponse(t *testing.T, pc *packetConn, user, plugin string, authResp []byte) {
	t.Helper()
	writeHandshakeResponse(t, pc, authCaps(), user, plugin, authResp, nil, 0, false)
}

func readRawAuthPacket(t *testing.T, pc *packetConn) (byte, []byte) {
	t.Helper()
	seq, payload, err := pc.readPacket()
	if err != nil {
		t.Fatalf("read auth response: %v", err)
	}
	return seq, payload
}

func expectRawAuthOK(t *testing.T, pc *packetConn) {
	t.Helper()
	_, payload := readRawAuthPacket(t, pc)
	if len(payload) == 0 || payload[0] != 0x00 {
		t.Fatalf("expected auth OK, got %x", payload)
	}
}

func expectRawAuthDenied(t *testing.T, pc *packetConn) {
	t.Helper()
	_, payload := readRawAuthPacket(t, pc)
	if len(payload) < 3 || payload[0] != 0xff {
		t.Fatalf("expected auth ERR, got %x", payload)
	}
	code := binary.LittleEndian.Uint16(payload[1:3])
	if code != 1045 {
		t.Fatalf("expected error 1045, got %d (%s)", code, payload)
	}
}

func parseAuthSwitchPayload(t *testing.T, payload []byte) (plugin string, scramble []byte) {
	t.Helper()
	if len(payload) == 0 || payload[0] != 0xfe {
		t.Fatalf("expected AuthSwitchRequest 0xfe, got %x", payload)
	}
	rest := payload[1:]
	end := bytes.IndexByte(rest, 0)
	if end < 0 {
		t.Fatalf("malformed AuthSwitchRequest: %x", payload)
	}
	plugin = string(rest[:end])
	scramble = bytes.TrimRight(rest[end+1:], "\x00")
	return plugin, scramble
}

func sendAuthSwitchResponse(t *testing.T, pc *packetConn, seq byte, resp []byte) {
	t.Helper()
	if err := pc.writePacket(seq+1, resp); err != nil {
		t.Fatalf("write switch response: %v", err)
	}
	if err := pc.flush(); err != nil {
		t.Fatalf("flush switch response: %v", err)
	}
}

func TestPAMAuthPluginConfigAndCallback(t *testing.T) {
	srv, db := startRawTestServer(t)
	if err := srv.ConfigureAuthPlugin("authentication_pam"); err != nil {
		t.Fatalf("configure plugin: %v", err)
	}
	var mu sync.Mutex
	var calls []string
	if err := srv.ConfigurePAM(PAMConfig{
		Service: "custom-pam",
		Authenticator: func(service, user, password string) bool {
			mu.Lock()
			calls = append(calls, service+"|"+user+"|"+password)
			mu.Unlock()
			return service == "custom-pam" && user == "alice" && password == "pam-secret"
		},
	}); err != nil {
		t.Fatalf("configure pam: %v", err)
	}

	pc := rawDialServer(t, srv)
	_, _, advertised := readRawHandshake(t, pc)
	if advertised != "mysql_clear_password" {
		t.Fatalf("advertised plugin=%q want mysql_clear_password", advertised)
	}
	sendRawAuthResponse(t, pc, "alice", advertised, []byte("pam-secret\x00"))
	expectRawAuthOK(t, pc)
	mu.Lock()
	if len(calls) != 1 || calls[0] != "custom-pam|alice|pam-secret" {
		t.Fatalf("pam callback calls=%v", calls)
	}
	mu.Unlock()

	pc2 := rawDialServer(t, srv)
	readRawHandshake(t, pc2)
	sendRawAuthResponse(t, pc2, "alice", "mysql_clear_password", []byte("wrong\x00"))
	expectRawAuthDenied(t, pc2)

	pc3 := rawDialServer(t, srv)
	readRawHandshake(t, pc3)
	sendRawAuthResponse(t, pc3, "bob", "mysql_clear_password", []byte("pam-secret\x00"))
	expectRawAuthDenied(t, pc3)

	srv2, _ := startRawTestServer(t)
	if err := srv2.ConfigureAuthPlugin("authentication_pam"); err != nil {
		t.Fatal(err)
	}
	if err := srv2.ConfigurePAM(PAMConfig{Accounts: map[string]string{"carol": "acctpw"}}); err != nil {
		t.Fatal(err)
	}
	pc4 := rawDialServer(t, srv2)
	readRawHandshake(t, pc4)
	sendRawAuthResponse(t, pc4, "carol", "mysql_clear_password", []byte("acctpw\x00"))
	expectRawAuthOK(t, pc4)
	pc5 := rawDialServer(t, srv2)
	readRawHandshake(t, pc5)
	sendRawAuthResponse(t, pc5, "carol", "mysql_clear_password", []byte("wrong\x00"))
	expectRawAuthDenied(t, pc5)

	rs, err := db.Query("SELECT name FROM mysql.plugin WHERE name = 'authentication_pam'")
	if err != nil {
		t.Fatalf("query mysql.plugin: %v", err)
	}
	if len(rs.Rows) != 1 {
		t.Fatalf("mysql.plugin rows=%v", rs.Rows)
	}
}

func TestPAMPluginSwitchesSQLAccountToClearPassword(t *testing.T) {
	srv, db := startRawTestServer(t)
	if _, err := db.Exec(`CREATE USER 'pamuser'@'localhost' IDENTIFIED WITH authentication_pam BY 'sqlpw'`); err != nil {
		t.Fatalf("create pam user: %v", err)
	}

	pc := rawDialServer(t, srv)
	_, _, advertised := readRawHandshake(t, pc)
	if advertised != "mysql_native_password" {
		t.Fatalf("default advertised plugin=%q", advertised)
	}
	sendRawAuthResponse(t, pc, "pamuser", advertised, nil)
	seq, payload := readRawAuthPacket(t, pc)
	if plugin, _ := parseAuthSwitchPayload(t, payload); plugin != "mysql_clear_password" {
		t.Fatalf("auth switch plugin=%q want mysql_clear_password", plugin)
	}
	sendAuthSwitchResponse(t, pc, seq, []byte("sqlpw\x00"))
	expectRawAuthOK(t, pc)

	pc2 := rawDialServer(t, srv)
	readRawHandshake(t, pc2)
	sendRawAuthResponse(t, pc2, "pamuser", "mysql_native_password", nil)
	seq2, payload2 := readRawAuthPacket(t, pc2)
	if plugin, _ := parseAuthSwitchPayload(t, payload2); plugin != "mysql_clear_password" {
		t.Fatalf("switch plugin=%q", plugin)
	}
	sendAuthSwitchResponse(t, pc2, seq2, []byte("badpw\x00"))
	expectRawAuthDenied(t, pc2)
}

// ---- LDAP fake server ----

type fakeLDAPMode int

const (
	fakeLDAPPlain fakeLDAPMode = iota
	fakeLDAPLDAPS
	fakeLDAPStartTLS
)

type fakeLDAPConn struct {
	conn net.Conn
	br   *bufio.Reader
}

func (c *fakeLDAPConn) readRequest() (int64, byte, []byte, error) {
	tag, content, err := berReadTLVFromReader(c.br)
	if err != nil {
		return 0, 0, nil, err
	}
	if tag != berTagSequence {
		return 0, 0, nil, fmt.Errorf("ldap test: bad outer tag 0x%02x", tag)
	}
	idTag, idContent, rest, err := berReadTLV(content)
	if err != nil || idTag != berTagInteger {
		return 0, 0, nil, fmt.Errorf("ldap test: bad message id")
	}
	id, err := berDecodeInteger(idContent)
	if err != nil {
		return 0, 0, nil, err
	}
	opTag, opContent, _, err := berReadTLV(rest)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("ldap test: missing protocol op")
	}
	return id, opTag, opContent, nil
}

func (c *fakeLDAPConn) sendMsg(id int64, opTag byte, content []byte) error {
	_, err := c.conn.Write(ldapMessage(int(id), berEncodeTLV(opTag, content)))
	return err
}

func fakeLDAPResult(code int, diag string) []byte {
	var b []byte
	b = append(b, berEncodeEnum(int64(code))...)
	b = append(b, berEncodeTLV(berTagOctetString, nil)...)
	b = append(b, berEncodeTLV(berTagOctetString, []byte(diag))...)
	return b
}

type fakeBindReq struct {
	version   int
	name      string
	authTag   byte
	password  string
	saslMech  string
	saslCreds []byte
}

func parseFakeBindRequest(content []byte) (fakeBindReq, error) {
	var req fakeBindReq
	verTag, verContent, rest, err := berReadTLV(content)
	if err != nil || verTag != berTagInteger {
		return req, fmt.Errorf("ldap test: malformed bind version")
	}
	v, err := berDecodeInteger(verContent)
	if err != nil {
		return req, err
	}
	req.version = int(v)
	nameTag, nameContent, rest, err := berReadTLV(rest)
	if err != nil || nameTag != berTagOctetString {
		return req, fmt.Errorf("ldap test: malformed bind name")
	}
	req.name = string(nameContent)
	authTag, authContent, _, err := berReadTLV(rest)
	if err != nil {
		return req, fmt.Errorf("ldap test: missing bind auth")
	}
	req.authTag = authTag
	switch authTag {
	case ldapTagSimpleAuth:
		req.password = string(authContent)
	case ldapTagSASLAuth:
		mTag, mContent, mRest, err := berReadTLV(authContent)
		if err != nil || mTag != berTagOctetString {
			return req, fmt.Errorf("ldap test: malformed SASL mechanism")
		}
		req.saslMech = string(mContent)
		if len(mRest) > 0 {
			cTag, cContent, _, err := berReadTLV(mRest)
			if err != nil || cTag != ldapTagSimpleAuth {
				return req, fmt.Errorf("ldap test: malformed SASL credentials")
			}
			req.saslCreds = append([]byte(nil), cContent...)
		}
	}
	return req, nil
}

type fakeSearchReq struct {
	baseDN string
	attr   string
	value  string
}

func parseFakeSearchRequest(content []byte) (fakeSearchReq, error) {
	var req fakeSearchReq
	baseTag, baseContent, rest, err := berReadTLV(content)
	if err != nil || baseTag != berTagOctetString {
		return req, fmt.Errorf("ldap test: malformed search base")
	}
	req.baseDN = string(baseContent)
	for i := 0; i < 5; i++ { // scope, derefAliases, sizeLimit, timeLimit, typesOnly
		_, _, rest, err = berReadTLV(rest)
		if err != nil {
			return req, fmt.Errorf("ldap test: malformed search fields")
		}
	}
	filterTag, filterContent, _, err := berReadTLV(rest)
	if err != nil || filterTag != ldapTagEqualityMatch {
		return req, fmt.Errorf("ldap test: malformed search filter tag 0x%02x", filterTag)
	}
	attrTag, attrContent, fRest, err := berReadTLV(filterContent)
	if err != nil || attrTag != berTagOctetString {
		return req, fmt.Errorf("ldap test: malformed filter attr")
	}
	valTag, valContent, _, err := berReadTLV(fRest)
	if err != nil || valTag != berTagOctetString {
		return req, fmt.Errorf("ldap test: malformed filter value")
	}
	req.attr = string(attrContent)
	req.value = string(valContent)
	return req, nil
}

func startFakeLDAP(t *testing.T, mode fakeLDAPMode, cert *tls.Certificate, handler func(*fakeLDAPConn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ldap listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				hc := &fakeLDAPConn{conn: c, br: bufio.NewReader(c)}
				switch mode {
				case fakeLDAPLDAPS:
					if cert == nil {
						t.Errorf("ldaps fake server missing cert")
						return
					}
					tc := tls.Server(c, &tls.Config{Certificates: []tls.Certificate{*cert}})
					if err := tc.Handshake(); err != nil {
						return
					}
					hc = &fakeLDAPConn{conn: tc, br: bufio.NewReader(tc)}
				case fakeLDAPStartTLS:
					if cert == nil {
						t.Errorf("starttls fake server missing cert")
						return
					}
					id, opTag, opContent, err := hc.readRequest()
					if err != nil || opTag != ldapTagExtendedRequest {
						t.Errorf("starttls: expected ExtendedRequest, got tag=0x%02x err=%v", opTag, err)
						return
					}
					oidTag, oidContent, _, err := berReadTLV(opContent)
					if err != nil || oidTag != 0x80 {
						t.Errorf("starttls: malformed ExtendedRequest")
						return
					}
					oid, _ := berDecodeOIDContent(oidContent)
					if oid != ldapStartTLSOID {
						t.Errorf("starttls: OID=%q want %q", oid, ldapStartTLSOID)
						return
					}
					if err := hc.sendMsg(id, ldapTagExtendedResponse, fakeLDAPResult(0, "")); err != nil {
						return
					}
					tc := tls.Server(c, &tls.Config{Certificates: []tls.Certificate{*cert}})
					if err := tc.Handshake(); err != nil {
						return
					}
					hc = &fakeLDAPConn{conn: tc, br: bufio.NewReader(tc)}
				}
				handler(hc)
			}(conn)
		}
	}()
	return ln.Addr().String()
}

func makeTestTLSCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certPEM) {
		t.Fatal("failed to append test cert")
	}
	return cert, pool
}

func TestLDAPSimpleDirectBindAndTLS(t *testing.T) {
	cert, pool := makeTestTLSCert(t)
	const goodDN = `uid=alice,ou=people,dc=example,dc=com`
	for _, tc := range []struct {
		name   string
		mode   fakeLDAPMode
		scheme string
	}{
		{"plain", fakeLDAPPlain, "ldap"},
		{"ldaps", fakeLDAPLDAPS, "ldaps"},
		{"starttls", fakeLDAPStartTLS, "ldap"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var binds []fakeBindReq
			addr := startFakeLDAP(t, tc.mode, &cert, func(c *fakeLDAPConn) {
				for {
					id, op, content, err := c.readRequest()
					if err != nil {
						return
					}
					switch op {
					case ldapTagBindRequest:
						req, err := parseFakeBindRequest(content)
						if err != nil {
							t.Errorf("parse bind: %v", err)
							return
						}
						mu.Lock()
						binds = append(binds, req)
						mu.Unlock()
						if (req.name == goodDN || req.name == `uid=weird\,user,ou=people,dc=example,dc=com`) &&
							(req.password == "ldappw" || req.password == "weirdpw") {
							_ = c.sendMsg(id, ldapTagBindResponse, fakeLDAPResult(0, ""))
						} else {
							_ = c.sendMsg(id, ldapTagBindResponse, fakeLDAPResult(49, "invalid credentials"))
						}
					case ldapTagUnbindRequest:
						return
					default:
						t.Errorf("unexpected ldap op 0x%02x", op)
						return
					}
				}
			})
			srv, _ := startRawTestServer(t)
			cfg := LDAPConfig{
				URLs:           []string{tc.scheme + "://" + addr},
				UserDNTemplate: "uid=%s,ou=people,dc=example,dc=com",
				StartTLS:       tc.mode == fakeLDAPStartTLS,
				Timeout:        3 * time.Second,
			}
			if tc.scheme == "ldaps" || tc.mode == fakeLDAPStartTLS {
				cfg.TLSConfig = &tls.Config{RootCAs: pool}
			}
			if err := srv.ConfigureLDAP(cfg); err != nil {
				t.Fatalf("configure ldap: %v", err)
			}
			if err := srv.ConfigureAuthPlugin("authentication_ldap_simple"); err != nil {
				t.Fatal(err)
			}

			pc := rawDialServer(t, srv)
			_, _, advertised := readRawHandshake(t, pc)
			if advertised != "mysql_clear_password" {
				t.Fatalf("advertised plugin=%q want mysql_clear_password", advertised)
			}
			sendRawAuthResponse(t, pc, "alice", advertised, []byte("ldappw\x00"))
			expectRawAuthOK(t, pc)

			pc2 := rawDialServer(t, srv)
			readRawHandshake(t, pc2)
			sendRawAuthResponse(t, pc2, "alice", "mysql_clear_password", []byte("wrongpw\x00"))
			expectRawAuthDenied(t, pc2)

			pc3 := rawDialServer(t, srv)
			readRawHandshake(t, pc3)
			sendRawAuthResponse(t, pc3, `weird,user`, "mysql_clear_password", []byte("weirdpw\x00"))
			expectRawAuthOK(t, pc3)

			mu.Lock()
			defer mu.Unlock()
			foundEscaped := false
			for _, b := range binds {
				if b.name == goodDN && b.password == "ldappw" {
					foundEscaped = true
				}
			}
			if !foundEscaped {
				t.Fatalf("did not observe expected bind request; binds=%+v", binds)
			}
		})
	}
}

func TestLDAPSearchBindAndSASL(t *testing.T) {
	var mu sync.Mutex
	var searches []fakeSearchReq
	var saslSeen []fakeBindReq
	addr := startFakeLDAP(t, fakeLDAPPlain, nil, func(c *fakeLDAPConn) {
		state := 0 // 0=service bind, 1=search, 2=user bind
		for {
			id, op, content, err := c.readRequest()
			if err != nil {
				return
			}
			switch op {
			case ldapTagBindRequest:
				req, err := parseFakeBindRequest(content)
				if err != nil {
					t.Errorf("parse bind: %v", err)
					return
				}
				if req.saslMech != "" {
					mu.Lock()
					saslSeen = append(saslSeen, req)
					mu.Unlock()
					if req.saslMech == "PLAIN" && string(req.saslCreds) == "\x00alice\x00userpw" {
						_ = c.sendMsg(id, ldapTagBindResponse, fakeLDAPResult(0, ""))
					} else {
						_ = c.sendMsg(id, ldapTagBindResponse, fakeLDAPResult(49, "invalid credentials"))
					}
					continue
				}
				switch state {
				case 0:
					if req.name == "cn=admin,dc=example,dc=com" && req.password == "adminpw" {
						state = 1
						_ = c.sendMsg(id, ldapTagBindResponse, fakeLDAPResult(0, ""))
					} else {
						_ = c.sendMsg(id, ldapTagBindResponse, fakeLDAPResult(49, "access denied"))
					}
				case 2:
					if req.name == "uid=alice,ou=people,dc=example,dc=com" && req.password == "userpw" {
						_ = c.sendMsg(id, ldapTagBindResponse, fakeLDAPResult(0, ""))
					} else {
						_ = c.sendMsg(id, ldapTagBindResponse, fakeLDAPResult(49, "invalid credentials"))
					}
				default:
					_ = c.sendMsg(id, ldapTagBindResponse, fakeLDAPResult(53, "unwilling"))
				}
			case ldapTagSearchRequest:
				sr, err := parseFakeSearchRequest(content)
				if err != nil {
					t.Errorf("parse search: %v", err)
					return
				}
				mu.Lock()
				searches = append(searches, sr)
				mu.Unlock()
				if sr.baseDN == "dc=example,dc=com" && sr.attr == "uid" && sr.value == "alice" {
					entry := append(berEncodeTLV(berTagOctetString, []byte("uid=alice,ou=people,dc=example,dc=com")), berEncodeTLV(berTagSequence, nil)...)
					_ = c.sendMsg(id, ldapTagSearchResultEntry, entry)
				}
				_ = c.sendMsg(id, ldapTagSearchResultDone, fakeLDAPResult(0, ""))
				state = 2
			case ldapTagUnbindRequest:
				return
			default:
				t.Errorf("unexpected ldap op 0x%02x", op)
				return
			}
		}
	})

	srv, db := startRawTestServer(t)
	if err := srv.ConfigureLDAP(LDAPConfig{
		URLs:          []string{"ldap://" + addr},
		BaseDN:        "dc=example,dc=com",
		UserAttribute: "uid",
		BindDN:        "cn=admin,dc=example,dc=com",
		BindPassword:  "adminpw",
		SASLMechanism: "PLAIN",
		Timeout:       3 * time.Second,
	}); err != nil {
		t.Fatalf("configure ldap: %v", err)
	}
	if err := srv.ConfigureAuthPlugin("authentication_ldap_simple"); err != nil {
		t.Fatal(err)
	}

	pc := rawDialServer(t, srv)
	_, _, advertised := readRawHandshake(t, pc)
	sendRawAuthResponse(t, pc, "alice", advertised, []byte("userpw\x00"))
	expectRawAuthOK(t, pc)

	pc2 := rawDialServer(t, srv)
	readRawHandshake(t, pc2)
	sendRawAuthResponse(t, pc2, "alice", "mysql_clear_password", []byte("badpw\x00"))
	expectRawAuthDenied(t, pc2)

	// Unknown user: search returns no entry.
	pc3 := rawDialServer(t, srv)
	readRawHandshake(t, pc3)
	sendRawAuthResponse(t, pc3, "ghost", "mysql_clear_password", []byte("userpw\x00"))
	expectRawAuthDenied(t, pc3)

	// Filter value is escaped before being sent on the wire.
	pc4 := rawDialServer(t, srv)
	readRawHandshake(t, pc4)
	sendRawAuthResponse(t, pc4, "alice)(uid=*", "mysql_clear_password", []byte("userpw\x00"))
	expectRawAuthDenied(t, pc4)

	mu.Lock()
	escapedFound := false
	for _, s := range searches {
		if s.value == `alice\29\28uid=\2a` && s.attr == "uid" {
			escapedFound = true
		}
	}
	mu.Unlock()
	if !escapedFound {
		t.Fatalf("escaped LDAP filter value not observed: %+v", searches)
	}

	// SASL PLAIN plugin.
	if err := srv.ConfigureAuthPlugin("authentication_ldap_sasl"); err != nil {
		t.Fatal(err)
	}
	pc5 := rawDialServer(t, srv)
	_, _, advertised = readRawHandshake(t, pc5)
	if advertised != "mysql_clear_password" {
		t.Fatalf("sasl advertised=%q", advertised)
	}
	sendRawAuthResponse(t, pc5, "alice", advertised, []byte("userpw\x00"))
	expectRawAuthOK(t, pc5)

	pc6 := rawDialServer(t, srv)
	readRawHandshake(t, pc6)
	sendRawAuthResponse(t, pc6, "alice", "mysql_clear_password", []byte("badpw\x00"))
	expectRawAuthDenied(t, pc6)

	mu.Lock()
	if len(saslSeen) == 0 || saslSeen[0].saslMech != "PLAIN" || string(saslSeen[0].saslCreds) != "\x00alice\x00userpw" {
		t.Fatalf("sasl bind requests=%+v", saslSeen)
	}
	mu.Unlock()

	// SQL catalog accepts the new plugin names.
	for i, plugin := range []string{"authentication_ldap_simple", "authentication_ldap_sasl", "authentication_pam", "authentication_kerberos"} {
		if _, err := db.Exec(fmt.Sprintf("CREATE USER 'plug%d'@'localhost' IDENTIFIED WITH %s BY 'pw'", i, plugin)); err != nil {
			t.Fatalf("CREATE USER %s: %v", plugin, err)
		}
	}
}

func TestLDAPRejectsUnsafeConfig(t *testing.T) {
	if err := (&Server{}).ConfigureLDAP(LDAPConfig{}); err == nil {
		t.Fatal("expected error for empty URL list")
	}
	if err := (&Server{}).ConfigureLDAP(LDAPConfig{URLs: []string{"http://x"}, UserDNTemplate: "uid=%s"}); err == nil {
		t.Fatal("expected error for bad scheme")
	}
	if err := (&Server{}).ConfigureLDAP(LDAPConfig{URLs: []string{"ldap://127.0.0.1:1"}, UserDNTemplate: "uid=alice"}); err == nil {
		t.Fatal("expected error for template without placeholder")
	}
	if err := (&Server{}).ConfigureLDAP(LDAPConfig{URLs: []string{"ldap://127.0.0.1:1"}, BindPassword: "x", BaseDN: "dc=x"}); err == nil {
		t.Fatal("expected error for BindPassword without BindDN")
	}
	if err := (&Server{}).ConfigureLDAP(LDAPConfig{URLs: []string{"ldap://127.0.0.1:1"}, UserFilter: "uid=%s"}); err == nil {
		t.Fatal("expected error for malformed UserFilter")
	}
}

// ---- Kerberos / GSSAPI token tests ----

func testKerberosString(s string) []byte {
	return berEncodeTLV(0x1b, []byte(s))
}

func testPrincipalName(parts ...string) []byte {
	var names []byte
	for _, p := range parts {
		names = append(names, testKerberosString(p)...)
	}
	nameType := berEncodeTLV(0xa0, berEncodeTLV(0x02, []byte{1}))
	nameString := berEncodeTLV(0xa1, berEncodeTLV(berTagSequence, names))
	return berEncodeTLV(berTagSequence, append(nameType, nameString...))
}

func testKerberosAPReq(clientUser, realm string, serviceParts ...string) []byte {
	kdcOpts := berEncodeTLV(0xa0, berEncodeTLV(0x03, []byte{0x00, 0x40, 0x00, 0x00, 0x00}))
	cname := berEncodeTLV(0xa1, testPrincipalName(clientUser))
	realmTLV := berEncodeTLV(0xa2, testKerberosString(realm))
	sname := berEncodeTLV(0xa3, testPrincipalName(serviceParts...))
	body := append(append(append(kdcOpts, cname...), realmTLV...), sname...)
	reqBody := berEncodeTLV(0xa3, berEncodeTLV(berTagSequence, body))
	pvno := berEncodeTLV(0xa0, berEncodeTLV(0x02, []byte{5}))
	msgType := berEncodeTLV(0xa1, berEncodeTLV(0x02, []byte{14}))
	content := append(append(pvno, msgType...), reqBody...)
	return berEncodeTLV(0x6e, content)
}

func testKerberosGSSAPIToken(clientUser, realm string, serviceParts ...string) []byte {
	apReq := testKerberosAPReq(clientUser, realm, serviceParts...)
	oid, _ := berEncodeOIDContent(oidKerberosV5)
	inner := append([]byte{0x01, 0x00}, apReq...)
	content := append(berEncodeTLV(berTagOID, oid), inner...)
	return berEncodeTLV(0x60, content)
}

func testKerberosSPNEGOToken(clientUser, realm string, serviceParts ...string) []byte {
	gss := testKerberosGSSAPIToken(clientUser, realm, serviceParts...)
	oid, _ := berEncodeOIDContent(oidKerberosV5)
	mechTypes := berEncodeTLV(0xa0, berEncodeTLV(berTagSequence, berEncodeTLV(berTagOID, oid)))
	mechToken := berEncodeTLV(0xa2, berEncodeTLV(berTagOctetString, gss))
	negInit := berEncodeTLV(0xa0, berEncodeTLV(berTagSequence, append(mechTypes, mechToken...)))
	spnegoOID, _ := berEncodeOIDContent(oidSPNEGO)
	return berEncodeTLV(0x60, append(berEncodeTLV(berTagOID, spnegoOID), negInit...))
}

func TestParseGSSAPITokens(t *testing.T) {
	wantClient := "alice@EXAMPLE.COM"
	wantService := "mysql/localhost@EXAMPLE.COM"
	for _, tc := range []struct {
		name  string
		token []byte
	}{
		{"raw-apreq", testKerberosAPReq("alice", "EXAMPLE.COM", "mysql", "localhost")},
		{"gssapi", testKerberosGSSAPIToken("alice", "EXAMPLE.COM", "mysql", "localhost")},
		{"spnego", testKerberosSPNEGOToken("alice", "EXAMPLE.COM", "mysql", "localhost")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info, err := ParseGSSAPIToken(tc.token)
			if err != nil {
				t.Fatalf("ParseGSSAPIToken: %v", err)
			}
			if info.ClientPrincipal != wantClient {
				t.Fatalf("ClientPrincipal=%q want %q", info.ClientPrincipal, wantClient)
			}
			if info.ServicePrincipal != wantService {
				t.Fatalf("ServicePrincipal=%q want %q", info.ServicePrincipal, wantService)
			}
			if info.ClientRealm != "EXAMPLE.COM" {
				t.Fatalf("ClientRealm=%q", info.ClientRealm)
			}
		})
	}
	if _, err := ParseGSSAPIToken([]byte("not-a-token")); err == nil {
		t.Fatal("expected parse error for garbage token")
	}
}

func TestKerberosAuthPlugin(t *testing.T) {
	token := testKerberosGSSAPIToken("alice", "EXAMPLE.COM", "mysql", "localhost")
	spnego := testKerberosSPNEGOToken("alice", "EXAMPLE.COM", "mysql", "localhost")
	srv, db := startRawTestServer(t)
	var mu sync.Mutex
	verifyCalls := 0
	if err := srv.ConfigureKerberos(KerberosConfig{
		ServicePrincipal: "mysql/localhost@EXAMPLE.COM",
		Realm:            "EXAMPLE.COM",
		Verify: func(service, user string, tok []byte) (string, bool) {
			mu.Lock()
			verifyCalls++
			mu.Unlock()
			if !bytes.Equal(tok, token) && !bytes.Equal(tok, spnego) {
				return "", false
			}
			if user == "kerbuser" {
				return "kerbuser@EXAMPLE.COM", true
			}
			return "alice@EXAMPLE.COM", true
		},
	}); err != nil {
		t.Fatalf("configure kerberos: %v", err)
	}
	if err := srv.ConfigureAuthPlugin("authentication_kerberos"); err != nil {
		t.Fatalf("configure plugin: %v", err)
	}

	pc := rawDialServer(t, srv)
	_, _, advertised := readRawHandshake(t, pc)
	if advertised != "authentication_kerberos" {
		t.Fatalf("advertised plugin=%q want authentication_kerberos", advertised)
	}
	sendRawAuthResponse(t, pc, "alice", advertised, token)
	expectRawAuthOK(t, pc)

	pc2 := rawDialServer(t, srv)
	readRawHandshake(t, pc2)
	sendRawAuthResponse(t, pc2, "alice", "authentication_kerberos", spnego)
	expectRawAuthOK(t, pc2)

	pc3 := rawDialServer(t, srv)
	readRawHandshake(t, pc3)
	sendRawAuthResponse(t, pc3, "alice", "authentication_kerberos", []byte("bad-token"))
	expectRawAuthDenied(t, pc3)

	// Wrong user for verified principal.
	pc4 := rawDialServer(t, srv)
	readRawHandshake(t, pc4)
	sendRawAuthResponse(t, pc4, "mallory", "authentication_kerberos", token)
	expectRawAuthDenied(t, pc4)

	// Wrong service principal / realm must be rejected before the verifier.
	mu.Lock()
	before := verifyCalls
	mu.Unlock()
	wrongService := testKerberosGSSAPIToken("alice", "EXAMPLE.COM", "mysql", "other")
	pc5 := rawDialServer(t, srv)
	readRawHandshake(t, pc5)
	sendRawAuthResponse(t, pc5, "alice", "authentication_kerberos", wrongService)
	expectRawAuthDenied(t, pc5)
	wrongRealm := testKerberosGSSAPIToken("alice", "OTHER.COM", "mysql", "localhost")
	pc6 := rawDialServer(t, srv)
	readRawHandshake(t, pc6)
	sendRawAuthResponse(t, pc6, "alice", "authentication_kerberos", wrongRealm)
	expectRawAuthDenied(t, pc6)
	mu.Lock()
	if verifyCalls != before {
		t.Fatalf("verifier called for mismatched service/realm")
	}
	mu.Unlock()

	// SQL account plugin switches client to authentication_kerberos.
	if _, err := db.Exec(`CREATE USER 'kerbuser'@'localhost' IDENTIFIED WITH authentication_kerberos`); err != nil {
		t.Fatalf("create kerberos user: %v", err)
	}
	pc7 := rawDialServer(t, srv)
	readRawHandshake(t, pc7)
	sendRawAuthResponse(t, pc7, "kerbuser", "mysql_native_password", nil)
	seq, payload := readRawAuthPacket(t, pc7)
	if plugin, _ := parseAuthSwitchPayload(t, payload); plugin != "authentication_kerberos" {
		t.Fatalf("auth switch plugin=%q want authentication_kerberos", plugin)
	}
	sendAuthSwitchResponse(t, pc7, seq, token)
	expectRawAuthOK(t, pc7)
}

func TestKerberosVerifyCommand(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell helper script test is Unix only")
	}
	script := filepath.Join(t.TempDir(), "verify.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\ncat >/dev/null\necho alice@EXAMPLE.COM\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	token := testKerberosGSSAPIToken("alice", "EXAMPLE.COM", "mysql", "localhost")
	srv, _ := startRawTestServer(t)
	if err := srv.ConfigureKerberos(KerberosConfig{
		ServicePrincipal: "mysql/localhost@EXAMPLE.COM",
		VerifyCommand:    script,
	}); err != nil {
		t.Fatal(err)
	}
	if err := srv.ConfigureAuthPlugin("authentication_kerberos"); err != nil {
		t.Fatal(err)
	}
	pc := rawDialServer(t, srv)
	readRawHandshake(t, pc)
	sendRawAuthResponse(t, pc, "alice", "authentication_kerberos", token)
	expectRawAuthOK(t, pc)

	pc2 := rawDialServer(t, srv)
	readRawHandshake(t, pc2)
	sendRawAuthResponse(t, pc2, "bob", "authentication_kerberos", token)
	expectRawAuthDenied(t, pc2)
}

func TestExternalAuthPluginCatalogAndSQL(t *testing.T) {
	_, db := startRawTestServer(t)
	for i, plugin := range []string{"authentication_pam", "authentication_ldap_simple", "authentication_ldap_sasl", "authentication_kerberos"} {
		if _, err := db.Exec(fmt.Sprintf("CREATE USER 'u%d'@'localhost' IDENTIFIED WITH %s BY 'pw'", i, plugin)); err != nil {
			t.Fatalf("CREATE USER %s: %v", plugin, err)
		}
	}
	rs, err := db.Query("SELECT name FROM mysql.plugin")
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, row := range rs.Rows {
		if len(row) > 0 {
			names[strings.ToLower(fmt.Sprint(row[0]))] = true
		}
	}
	for _, plugin := range []string{"authentication_pam", "authentication_ldap_simple", "authentication_ldap_sasl", "authentication_kerberos"} {
		if !names[plugin] {
			t.Fatalf("mysql.plugin missing %s (have %v)", plugin, names)
		}
	}
}
