package mysqlwire

import (
	"encoding/binary"
	"net"
	"strings"
	"time"

	"world.local/playground/internal/mkddb"
)

func (sess *session) handleRegisterSlave(seq byte, data []byte) error {
	// Fields: server-id(4), hostname(1+len), user(1+len), password(1+len),
	// port(2), rank(4), master-id(4).
	if len(data) < 4 {
		return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to COM_REGISTER_SLAVE")
	}
	serverID := binary.LittleEndian.Uint32(data[0:4])
	sess.srv.mu.Lock()
	if sess.srv.replicas == nil {
		sess.srv.replicas = map[uint32]registeredReplica{}
	}
	sess.srv.replicas[serverID] = registeredReplica{serverID: serverID, user: sess.user}
	sess.srv.mu.Unlock()
	return sess.writeOK(seq, 0, 0)
}

type registeredReplica struct {
	serverID uint32
	user     string
}

func (sess *session) binlogSemiSyncOptIn() bool {
	if sess == nil || sess.db == nil {
		return false
	}
	for _, name := range []string{"rpl_semi_sync_slave", "rpl_semi_sync_replica"} {
		if v, ok := sess.db.UserVar(name); ok {
			switch x := v.(type) {
			case int64:
				if x != 0 {
					return true
				}
			case string:
				up := strings.ToUpper(strings.TrimSpace(x))
				if up == "1" || up == "ON" || up == "TRUE" {
					return true
				}
			}
		}
		if v, ok := sess.userVars[name]; ok {
			switch x := v.(type) {
			case int64:
				if x != 0 {
					return true
				}
			case string:
				up := strings.ToUpper(strings.TrimSpace(x))
				if up == "1" || up == "ON" || up == "TRUE" {
					return true
				}
			}
		}
	}
	return false
}

func (sess *session) handleBinlogDump(clientSeq byte, data []byte, gtidMode bool) error {
	seq := clientSeq + 1
	var filename string
	var binlogPos uint64
	var flags uint16
	var gtidSet *mkddb.GTIDSet
	if gtidMode {
		if len(data) < 18 {
			return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to COM_BINLOG_DUMP_GTID")
		}
		flags = binary.LittleEndian.Uint16(data[0:2])
		// server_id = data[2:6]
		fnameLen := binary.LittleEndian.Uint32(data[6:10])
		off := 10
		if int(fnameLen) > len(data)-off-12 {
			return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to COM_BINLOG_DUMP_GTID")
		}
		filename = string(data[off : off+int(fnameLen)])
		off += int(fnameLen)
		binlogPos = binary.LittleEndian.Uint64(data[off : off+8])
		off += 8
		dataSize := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if int(dataSize) > len(data)-off {
			return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to COM_BINLOG_DUMP_GTID")
		}
		parsed, perr := mkddb.ParseGTIDPayloadSIDs(data[off : off+int(dataSize)])
		if perr != nil {
			return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to COM_BINLOG_DUMP_GTID")
		}
		gtidSet = parsed
	} else {
		if len(data) < 10 {
			return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to COM_BINLOG_DUMP")
		}
		binlogPos = uint64(binary.LittleEndian.Uint32(data[0:4]))
		flags = binary.LittleEndian.Uint16(data[4:6])
		// server_id = data[6:10]
		filename = strings.TrimRight(string(data[10:]), "\x00")
	}
	if filename == "" {
		filename = "binlog.000001"
	}
	if binlogPos == 0 {
		binlogPos = 4
	}
	nonBlock := flags&1 != 0
	semiSync := sess.db.SemiSyncEnabled() && sess.binlogSemiSyncOptIn()
	if semiSync {
		sess.db.SemiSyncClientConnected()
		defer sess.db.SemiSyncClientDisconnected()
	}
	writeEvent := func(ev []byte) error {
		payload := make([]byte, 1+len(ev))
		payload[0] = 0x00 // OK header marker before every binlog event packet
		copy(payload[1:], ev)
		return sess.pc.writePacket(seq, payload)
	}
	flushEvent := func() error {
		seq++
		return sess.pc.flush()
	}
	started := false
	waitAck := func(endPos uint64, waitStart time.Time) error {
		timeout := sess.db.SemiSyncTimeout()
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		if conn := sess.pc.conn; conn != nil {
			_ = conn.SetReadDeadline(time.Now().Add(timeout))
		}
		aseq, payload, err := sess.pc.readPacket()
		_ = aseq
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				sess.db.SemiSyncNoteTimeout()
				sess.db.SemiSyncNoteTransaction(false)
				if conn := sess.pc.conn; conn != nil {
					_ = conn.SetReadDeadline(time.Time{})
				}
				return nil
			}
			return err
		}
		if conn := sess.pc.conn; conn != nil {
			_ = conn.SetReadDeadline(time.Time{})
		}
		if len(payload) >= 9 && payload[0] == 0xef {
			ackPos := binary.LittleEndian.Uint64(payload[1:9])
			if ackPos >= endPos {
				sess.db.SemiSyncNoteAck(time.Since(waitStart))
				sess.db.SemiSyncNoteTransaction(true)
			} else {
				sess.db.SemiSyncNoteTransaction(false)
			}
		}
		return nil
	}
	wrappedSend := func(ev []byte) error {
		started = true
		needAck := semiSync && len(ev) > 5 && (ev[4] == evXIDByte || (ev[4] == evQueryByte && isCommitQueryEvent(ev)))
		if needAck {
			payload := make([]byte, 1+len(ev)+1)
			payload[0] = 0x00
			copy(payload[1:], ev)
			payload[len(payload)-1] = 0xef
			if err := sess.pc.writePacket(seq, payload); err != nil {
				return err
			}
			seq++
			if err := sess.pc.flush(); err != nil {
				return err
			}
			waitStart := time.Now()
			evEnd := uint64(0)
			if len(ev) >= 17 {
				evEnd = uint64(binary.LittleEndian.Uint32(ev[13:17]))
			}
			return waitAck(evEnd, waitStart)
		}
		if err := writeEvent(ev); err != nil {
			return err
		}
		return flushEvent()
	}
	var streamErr error
	if gtidMode {
		streamErr = sess.db.StreamBinlogDumpGTID(filename, binlogPos, gtidSet, wrappedSend, func() bool {
			return sess.srv.isClosed()
		})
	} else if nonBlock {
		streamErr = sess.db.StreamBinlogDumpNonBlock(filename, binlogPos, wrappedSend)
	} else {
		streamErr = sess.db.StreamBinlogDump(filename, binlogPos, wrappedSend, func() bool {
			return sess.srv.isClosed()
		})
	}
	if streamErr != nil {
		if started || errProtocolErr(streamErr) {
			return streamErr
		}
		code, state := classifyWireError(streamErr)
		msg := canonicalWireErrorMessage(streamErr, code, sess.currentDB, "")
		return sess.writeErrPacket(seq, code, state, msg)
	}
	return nil
}

const (
	evXIDByte   = 16
	evQueryByte = 2
)

func isCommitQueryEvent(ev []byte) bool {
	if len(ev) < 20 {
		return false
	}
	dbLen := int(ev[19+8])
	statusLen := int(binary.LittleEndian.Uint16(ev[19+11 : 19+13]))
	off := 19 + 13 + statusLen + dbLen + 1
	if off >= len(ev) {
		return false
	}
	q := strings.ToUpper(strings.TrimSpace(string(ev[off:])))
	return q == "COMMIT" || strings.HasPrefix(q, "COMMIT ")
}

func errProtocolErr(err error) bool {
	// write errors on a closed connection terminate the connection loop.
	return err != nil && (strings.Contains(err.Error(), "closed") || strings.Contains(err.Error(), "broken pipe") || strings.Contains(err.Error(), "reset by peer"))
}
