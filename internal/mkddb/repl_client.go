package mkddb

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	replCapLongPassword     = 0x00000001
	replCapProtocol41       = 0x00000200
	replCapTransactions     = 0x00002000
	replCapSecureConnection = 0x00008000
	replCapPluginAuth       = 0x00080000
	replCapPluginAuthLenenc = 0x00200000
	replCapConnectAttrs     = 0x00100000
	replCapMultiResults     = 0x00020000
	replCapSSL              = 0x00000800
)

type replClient struct {
	conn     net.Conn
	br       *bufio.Reader
	seq      byte
	semiSync bool
}

func (c *replClient) Close() error { return c.conn.Close() }

func (c *replClient) readPacket() ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return nil, err
	}
	n := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
	c.seq = hdr[3] + 1
	if n == 0 {
		return []byte{}, nil
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(c.br, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *replClient) writePacket(payload []byte) error {
	hdr := []byte{byte(len(payload)), byte(len(payload) >> 8), byte(len(payload) >> 16), c.seq}
	c.seq++
	if _, err := c.conn.Write(hdr); err != nil {
		return err
	}
	_, err := c.conn.Write(payload)
	return err
}

func replReadLenEnc(b []byte, off int) (uint64, int, bool) {
	if off >= len(b) {
		return 0, off, false
	}
	c := b[off]
	off++
	switch {
	case c < 0xfb:
		return uint64(c), off, true
	case c == 0xfc:
		if off+2 > len(b) {
			return 0, off, false
		}
		return uint64(binary.LittleEndian.Uint16(b[off:])), off + 2, true
	case c == 0xfd:
		if off+3 > len(b) {
			return 0, off, false
		}
		return uint64(b[off]) | uint64(b[off+1])<<8 | uint64(b[off+2])<<16, off + 3, true
	case c == 0xfe:
		if off+8 > len(b) {
			return 0, off, false
		}
		return binary.LittleEndian.Uint64(b[off:]), off + 8, true
	default:
		return 0, off, false
	}
}

func replReadNullString(b []byte, off int) (string, int, bool) {
	for i := off; i < len(b); i++ {
		if b[i] == 0 {
			return string(b[off:i]), i + 1, true
		}
	}
	return "", off, false
}

func replParseErr(payload []byte) error {
	if len(payload) < 3 {
		return errors.New("mysql error packet")
	}
	code := binary.LittleEndian.Uint16(payload[1:3])
	msg := ""
	if len(payload) > 9 && payload[3] == '#' {
		msg = string(payload[9:])
	} else if len(payload) > 3 {
		msg = string(payload[3:])
	}
	return fmt.Errorf("ERROR %d: %s", code, msg)
}

func replNativeToken(password string, scramble []byte) []byte {
	if password == "" {
		return nil
	}
	s1 := sha1.Sum([]byte(password))
	s2 := sha1.Sum(s1[:])
	h := sha1.New()
	h.Write(scramble)
	h.Write(s2[:])
	sc := h.Sum(nil)
	out := make([]byte, sha1.Size)
	for i := range out {
		out[i] = s1[i] ^ sc[i]
	}
	return out
}

func dialReplicaSource(cfg replChannelConfig) (*replClient, error) {
	port := cfg.Port
	if port == 0 {
		port = 3306
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(cfg.Host, strconv.Itoa(port)), 3*time.Second)
	if err != nil {
		return nil, err
	}
	c := &replClient{conn: conn, br: bufio.NewReaderSize(conn, 64<<10)}
	if err := c.handshake(cfg.User, cfg.Password); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

func replCachingSHA2Token(password string, scramble []byte) []byte {
	if password == "" {
		return nil
	}
	stage1 := sha256.Sum256([]byte(password))
	stage2 := sha256.Sum256(stage1[:])
	h := sha256.New()
	h.Write(stage2[:])
	h.Write(scramble)
	scrambleStage := h.Sum(nil)
	out := make([]byte, sha256.Size)
	for i := range out {
		out[i] = stage1[i] ^ scrambleStage[i]
	}
	return out
}

func replNormalizeScramble(b []byte) []byte {
	b = bytes.TrimRight(b, "\x00")
	out := make([]byte, 20)
	copy(out, b)
	return out
}

func replEncryptPasswordRSA(password string, scramble []byte, pemPacket []byte) ([]byte, error) {
	raw := pemPacket
	if len(raw) > 0 && raw[0] == 0x01 {
		raw = raw[1:]
	}
	if idx := bytes.Index(raw, []byte("-----BEGIN")); idx > 0 {
		raw = raw[idx:]
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, errors.New("server did not return a valid PEM public key")
	}
	var pub *rsa.PublicKey
	if k, err := x509.ParsePKIXPublicKey(block.Bytes); err == nil {
		rsaKey, ok := k.(*rsa.PublicKey)
		if !ok {
			return nil, errors.New("server public key is not RSA")
		}
		pub = rsaKey
	} else if rsaKey, err2 := x509.ParsePKCS1PublicKey(block.Bytes); err2 == nil {
		pub = rsaKey
	} else {
		return nil, fmt.Errorf("parse server public key: %v", err)
	}
	plain := append([]byte(password), 0)
	if len(scramble) == 0 {
		scramble = make([]byte, 20)
	}
	for i := 0; i < len(plain)-1; i++ {
		plain[i] ^= scramble[i%len(scramble)]
	}
	return rsa.EncryptOAEP(sha1.New(), rand.Reader, pub, plain, nil)
}

func (c *replClient) handshake(user, password string) error {
	hs, err := c.readPacket()
	if err != nil {
		return fmt.Errorf("read handshake: %w", err)
	}
	if len(hs) < 32 || hs[0] == 0xff {
		if len(hs) > 0 && hs[0] == 0xff {
			return replParseErr(hs)
		}
		return errors.New("malformed server handshake")
	}
	off := 1
	_, next, ok := replReadNullString(hs, off)
	if !ok {
		return errors.New("malformed handshake version")
	}
	off = next + 4 // connection id
	if off+8 > len(hs) {
		return errors.New("short handshake")
	}
	part1 := append([]byte(nil), hs[off:off+8]...)
	off += 8 + 1
	if off+2 > len(hs) {
		return errors.New("short handshake capabilities")
	}
	capLow := binary.LittleEndian.Uint16(hs[off : off+2])
	off += 2
	serverCaps := uint32(capLow)
	var part2 []byte
	serverPlugin := ""
	if off < len(hs) {
		off++ // charset
		if off+2 <= len(hs) {
			off += 2 // status
		}
		if off+2 <= len(hs) {
			serverCaps |= uint32(binary.LittleEndian.Uint16(hs[off:off+2])) << 16
			off += 2
		}
		if (serverCaps&replCapPluginAuth) != 0 && off < len(hs) {
			off++ // auth plugin data len
			if off+10 <= len(hs) {
				off += 10 // reserved
			}
			take := 13
			if off+take > len(hs) {
				take = len(hs) - off
			}
			if take > 0 {
				p2 := hs[off : off+take]
				p2 = bytes.TrimRight(p2, "\x00")
				part2 = append(part2, p2...)
				off += take
			}
			if off < len(hs) {
				plugin, _, ok := replReadNullString(hs, off)
				if ok {
					serverPlugin = plugin
				}
			}
		}
	}
	scramble := replNormalizeScramble(append(part1, part2...))
	if user == "" {
		user = "root"
	}
	authPlugin := "mysql_native_password"
	switch strings.ToLower(serverPlugin) {
	case "caching_sha2_password":
		authPlugin = "caching_sha2_password"
	case "sha256_password":
		authPlugin = "sha256_password"
	case "mysql_clear_password":
		authPlugin = "mysql_clear_password"
	}
	var token []byte
	switch authPlugin {
	case "caching_sha2_password":
		token = replCachingSHA2Token(password, scramble)
	case "mysql_clear_password":
		token = append([]byte(password), 0)
	default:
		token = replNativeToken(password, scramble)
	}
	clientCaps := uint32(replCapLongPassword | replCapProtocol41 | replCapSecureConnection | replCapPluginAuth | replCapPluginAuthLenenc)
	var payload []byte
	var tmp4 [4]byte
	binary.LittleEndian.PutUint32(tmp4[:], clientCaps)
	payload = append(payload, tmp4[:]...)
	binary.LittleEndian.PutUint32(tmp4[:], 16<<20)
	payload = append(payload, tmp4[:]...)
	payload = append(payload, 45) // utf8mb4 charset
	payload = append(payload, make([]byte, 23)...)
	payload = append(payload, []byte(user)...)
	payload = append(payload, 0)
	if token == nil {
		payload = append(payload, 0)
	} else {
		payload = append(payload, byte(len(token)))
		payload = append(payload, token...)
	}
	payload = append(payload, []byte(authPlugin)...)
	payload = append(payload, 0)
	if err := c.writePacket(payload); err != nil {
		return err
	}
	fullAuthRSA := func(requestByte byte) error {
		if password == "" {
			return c.writePacket([]byte{0})
		}
		if err := c.writePacket([]byte{requestByte}); err != nil {
			return err
		}
		pubPkt, err := c.readPacket()
		if err != nil {
			return err
		}
		enc, err := replEncryptPasswordRSA(password, scramble, pubPkt)
		if err != nil {
			return err
		}
		return c.writePacket(enc)
	}
	for {
		resp, err := c.readPacket()
		if err != nil {
			return err
		}
		if len(resp) == 0 {
			return errors.New("empty auth response")
		}
		switch resp[0] {
		case 0x00:
			return nil
		case 0xff:
			return replParseErr(resp)
		case 0xfe:
			// AuthSwitchRequest: plugin name + scramble.
			plugin, next, ok := replReadNullString(resp, 1)
			if !ok {
				return errors.New("malformed auth switch")
			}
			swScramble := replNormalizeScramble(resp[next:])
			scramble = swScramble
			switch strings.ToLower(plugin) {
			case "mysql_clear_password":
				if err := c.writePacket(append([]byte(password), 0)); err != nil {
					return err
				}
			case "caching_sha2_password":
				if err := c.writePacket(replCachingSHA2Token(password, scramble)); err != nil {
					return err
				}
			case "sha256_password":
				if err := fullAuthRSA(0x01); err != nil {
					return err
				}
			default:
				if err := c.writePacket(replNativeToken(password, scramble)); err != nil {
					return err
				}
			}
			continue
		case 0x01:
			// AuthMoreData: 0x03 fast auth success, 0x04 full auth required.
			if len(resp) < 2 {
				return errors.New("malformed auth more data")
			}
			switch resp[1] {
			case 0x03:
				continue
			case 0x04:
				if err := fullAuthRSA(0x02); err != nil {
					return err
				}
				continue
			default:
				return errors.New("authentication requires unsupported plugin exchange")
			}
		default:
			return fmt.Errorf("unexpected auth packet 0x%02x", resp[0])
		}
	}
}

// Query runs a simple COM_QUERY and returns text rows.
func (c *replClient) Query(sql string) ([][]any, error) {
	c.seq = 0
	payload := append([]byte{0x03}, []byte(sql)...)
	if err := c.writePacket(payload); err != nil {
		return nil, err
	}
	resp, err := c.readPacket()
	if err != nil {
		return nil, err
	}
	if len(resp) == 0 {
		return nil, errors.New("empty query response")
	}
	if resp[0] == 0x00 {
		return nil, nil
	}
	if resp[0] == 0xff {
		return nil, replParseErr(resp)
	}
	ncols, off, ok := replReadLenEnc(resp, 0)
	if !ok {
		return nil, errors.New("malformed column count")
	}
	_ = off
	for i := uint64(0); i < ncols; i++ {
		if _, err := c.readPacket(); err != nil {
			return nil, err
		}
	}
	// EOF after column definitions.
	if _, err := c.readPacket(); err != nil {
		return nil, err
	}
	var rows [][]any
	for {
		pkt, err := c.readPacket()
		if err != nil {
			return nil, err
		}
		if len(pkt) == 0 {
			return rows, nil
		}
		if pkt[0] == 0xff {
			return nil, replParseErr(pkt)
		}
		if pkt[0] == 0xfe && len(pkt) < 9 {
			return rows, nil
		}
		row := make([]any, 0, int(ncols))
		off := 0
		for i := uint64(0); i < ncols; i++ {
			if off >= len(pkt) {
				break
			}
			if pkt[off] == 0xfb {
				off++
				row = append(row, nil)
				continue
			}
			n, next, ok := replReadLenEnc(pkt, off)
			if !ok {
				return nil, errors.New("malformed row packet")
			}
			off = next
			if off+int(n) > len(pkt) {
				return nil, errors.New("truncated row packet")
			}
			row = append(row, string(pkt[off:off+int(n)]))
			off += int(n)
		}
		rows = append(rows, row)
	}
}

var _ = tls.VersionTLS12

// ExecSimple runs a statement and discards any result set.
func (c *replClient) ExecSimple(sql string) error {
	_, err := c.Query(sql)
	return err
}

// RegisterSlave sends COM_REGISTER_SLAVE with a minimal field set.
func (c *replClient) RegisterSlave(serverID uint32) error {
	c.seq = 0
	r := []byte{0x15}
	var u4 [4]byte
	binary.LittleEndian.PutUint32(u4[:], serverID)
	r = append(r, u4[:]...)
	r = append(r, 0, 0, 0) // hostname, user, password lengths = 0
	var u2 [2]byte
	binary.LittleEndian.PutUint16(u2[:], 3306) // port
	r = append(r, u2[:]...)
	binary.LittleEndian.PutUint32(u4[:], 0) // rank
	r = append(r, u4[:]...)
	r = append(r, u4[:]...) // master id
	if err := c.writePacket(r); err != nil {
		return err
	}
	resp, err := c.readPacket()
	if err != nil {
		return err
	}
	if len(resp) > 0 && resp[0] == 0xff {
		return replParseErr(resp)
	}
	return nil
}

// BinlogDump sends COM_BINLOG_DUMP and leaves the connection positioned at the
// start of the binlog event stream.
func (c *replClient) BinlogDump(serverID uint32, filename string, pos uint64, flags uint16) error {
	c.seq = 0
	payload := []byte{0x12}
	var u4 [4]byte
	binary.LittleEndian.PutUint32(u4[:], uint32(pos))
	payload = append(payload, u4[:]...)
	payload = append(payload, byte(flags), byte(flags>>8))
	binary.LittleEndian.PutUint32(u4[:], serverID)
	payload = append(payload, u4[:]...)
	payload = append(payload, []byte(filename)...)
	return c.writePacket(payload)
}

// BinlogDumpGTID sends COM_BINLOG_DUMP_GTID with an encoded SID list.
func (c *replClient) BinlogDumpGTID(serverID uint32, gtids *gtidSet, filename string, pos uint64, flags uint16) error {
	c.seq = 0
	payload := []byte{0x1e}
	payload = append(payload, byte(flags), byte(flags>>8))
	var u4 [4]byte
	binary.LittleEndian.PutUint32(u4[:], serverID)
	payload = append(payload, u4[:]...)
	binary.LittleEndian.PutUint32(u4[:], uint32(len(filename)))
	payload = append(payload, u4[:]...)
	payload = append(payload, []byte(filename)...)
	var u8 [8]byte
	binary.LittleEndian.PutUint64(u8[:], pos)
	payload = append(payload, u8[:]...)
	sids := gtids.gtidPayloadSIDs()
	binary.LittleEndian.PutUint32(u4[:], uint32(len(sids)))
	payload = append(payload, u4[:]...)
	payload = append(payload, sids...)
	return c.writePacket(payload)
}

// ReadBinlogEvent reads one binlog event packet from the source. The returned
// bool reports whether the source requested a semi-sync ACK after this event.
func (c *replClient) ReadBinlogEvent() ([]byte, bool, error) {
	pkt, err := c.readPacket()
	if err != nil {
		return nil, false, err
	}
	if len(pkt) == 0 {
		return nil, false, errors.New("empty binlog event packet")
	}
	if pkt[0] == 0xff {
		return nil, false, replParseErr(pkt)
	}
	if pkt[0] != 0x00 {
		return nil, false, fmt.Errorf("unexpected binlog packet header 0x%02x", pkt[0])
	}
	payload := pkt[1:]
	magic := false
	if len(payload) >= binlogHeader && c.semiSync {
		evSize := int(binary.LittleEndian.Uint32(payload[9:13]))
		if evSize+1 == len(payload) && payload[len(payload)-1] == 0xef {
			magic = true
			payload = payload[:len(payload)-1]
		}
	}
	return payload, magic, nil
}

// SendSemiSyncAck reports the received binlog position back to the source.
func (c *replClient) SendSemiSyncAck(pos uint64) error {
	payload := make([]byte, 9)
	payload[0] = 0xef
	binary.LittleEndian.PutUint64(payload[1:9], pos)
	return c.writePacket(payload)
}
