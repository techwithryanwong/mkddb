package main

import (
	"bufio"
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

// pgConn is a deliberately small PostgreSQL v3 simple-query client.  It only
// implements what the OLTP driver needs (startup, cleartext/md5 auth, simple
// query protocol, text result rows) so the benchmark driver has no external
// Postgres dependency beyond the existing Go module.
type pgConn struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func pgConnect(addr, user, pass, db string, timeout time.Duration) (*pgConn, error) {
	c, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	pc := &pgConn{conn: c, r: bufio.NewReaderSize(c, 64<<10), w: bufio.NewWriterSize(c, 16<<10)}
	params := []byte{
		'u', 's', 'e', 'r', 0,
	}
	params = append(params, user...)
	params = append(params, 0)
	params = append(params, []byte("database")...)
	params = append(params, 0)
	params = append(params, db...)
	params = append(params, 0, 0)
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, int32(196608))
	body.Write(params)
	var startup bytes.Buffer
	_ = binary.Write(&startup, binary.BigEndian, int32(4+body.Len()))
	startup.Write(body.Bytes())
	if _, err := pc.w.Write(startup.Bytes()); err != nil {
		c.Close()
		return nil, err
	}
	if err := pc.w.Flush(); err != nil {
		c.Close()
		return nil, err
	}
	for {
		typ, payload, err := pc.readMsg()
		if err != nil {
			c.Close()
			return nil, err
		}
		switch typ {
		case 'R':
			if len(payload) < 4 {
				c.Close()
				return nil, fmt.Errorf("postgres: short auth message")
			}
			code := binary.BigEndian.Uint32(payload[:4])
			switch code {
			case 0: // AuthenticationOk
			case 3: // cleartext password
				if err := pc.sendPassword(pass); err != nil {
					c.Close()
					return nil, err
				}
			case 5: // md5 password
				if len(payload) < 8 {
					c.Close()
					return nil, fmt.Errorf("postgres: short md5 auth message")
				}
				salt := payload[4:8]
				h1 := md5.Sum([]byte(pass + user))
				h2 := md5.Sum(append([]byte(hex.EncodeToString(h1[:])), salt...))
				if err := pc.sendPassword("md5" + hex.EncodeToString(h2[:])); err != nil {
					c.Close()
					return nil, err
				}
			default:
				c.Close()
				return nil, fmt.Errorf("postgres: unsupported auth code %d", code)
			}
		case 'E':
			c.Close()
			return nil, parsePgError(payload)
		case 'Z':
			return pc, nil
		}
	}
}

func (pc *pgConn) sendPassword(pass string) error {
	payload := append([]byte(pass), 0)
	if err := pc.writeMsg('p', payload); err != nil {
		return err
	}
	return pc.w.Flush()
}

func (pc *pgConn) Close() error {
	return pc.conn.Close()
}

func (pc *pgConn) writeMsg(typ byte, payload []byte) error {
	if err := pc.w.WriteByte(typ); err != nil {
		return err
	}
	var lb [4]byte
	binary.BigEndian.PutUint32(lb[:], uint32(len(payload)+4))
	if _, err := pc.w.Write(lb[:]); err != nil {
		return err
	}
	if _, err := pc.w.Write(payload); err != nil {
		return err
	}
	return nil
}

func (pc *pgConn) readMsg() (byte, []byte, error) {
	typ, err := pc.r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	var lb [4]byte
	if _, err := io.ReadFull(pc.r, lb[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(lb[:])) - 4
	if n < 0 || n > (256<<20) {
		return 0, nil, fmt.Errorf("postgres: invalid message length %d", n)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(pc.r, payload); err != nil {
		return 0, nil, err
	}
	return typ, payload, nil
}

func parsePgError(payload []byte) error {
	var msg, code, sev string
	for i := 0; i < len(payload); {
		ft := payload[i]
		if ft == 0 {
			break
		}
		i++
		j := i
		for j < len(payload) && payload[j] != 0 {
			j++
		}
		val := string(payload[i:j])
		switch ft {
		case 'M':
			msg = val
		case 'C':
			code = val
		case 'S':
			sev = val
		}
		i = j + 1
	}
	if sev == "" {
		sev = "ERROR"
	}
	if code != "" {
		return fmt.Errorf("postgres %s [%s]: %s", sev, code, msg)
	}
	return fmt.Errorf("postgres %s: %s", sev, msg)
}

func (pc *pgConn) query(sql string) ([][]string, string, error) {
	payload := append([]byte(sql), 0)
	if err := pc.writeMsg('Q', payload); err != nil {
		return nil, "", err
	}
	if err := pc.w.Flush(); err != nil {
		return nil, "", err
	}
	var rows [][]string
	var tag string
	var qerr error
	for {
		typ, msg, err := pc.readMsg()
		if err != nil {
			return nil, "", err
		}
		switch typ {
		case 'D':
			if len(msg) < 2 {
				return nil, "", fmt.Errorf("postgres: short DataRow")
			}
			ncols := int(int16(binary.BigEndian.Uint16(msg[:2])))
			off := 2
			row := make([]string, ncols)
			for i := 0; i < ncols; i++ {
				if off+4 > len(msg) {
					return nil, "", fmt.Errorf("postgres: truncated DataRow")
				}
				l := int(int32(binary.BigEndian.Uint32(msg[off : off+4])))
				off += 4
				if l < 0 {
					row[i] = ""
					continue
				}
				if off+l > len(msg) {
					return nil, "", fmt.Errorf("postgres: truncated DataRow value")
				}
				row[i] = string(msg[off : off+l])
				off += l
			}
			rows = append(rows, row)
		case 'C':
			tag = strings.TrimRight(string(msg), "\x00")
		case 'E':
			qerr = parsePgError(msg)
		case 'Z':
			if qerr != nil {
				return nil, "", qerr
			}
			return rows, tag, nil
		}
	}
}
