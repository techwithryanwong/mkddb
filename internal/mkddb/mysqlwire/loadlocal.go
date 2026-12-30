package mysqlwire

import (
	"bytes"
	"fmt"
	"regexp"
	"strings"
)

var reLoadLocal = regexp.MustCompile(`(?is)^\s*load\s+data\s+local\s+infile\s+'((?:[^'\\]|\\.)*)'`)

func isLoadDataLocalSQL(sql string) bool {
	return reLoadLocal.MatchString(sql)
}

func unescapeLocalPath(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			switch s[i] {
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			case 'r':
				b.WriteByte('\r')
			case '0':
				b.WriteByte(0)
			default:
				b.WriteByte(s[i])
			}
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// handleLoadDataLocal implements the MySQL LOCAL INFILE request/response flow:
// server sends 0xfb + filename, client streams file chunks terminated by an
// empty packet, then the server executes LOAD DATA over the supplied bytes.
func (sess *session) handleLoadDataLocal(seq *byte, sql string) error {
	if !sess.srv.localInfileEnabled() {
		return sess.sqlError(seq, 1148, "42000", "The used command is not allowed with this MySQL version")
	}
	m := reLoadLocal.FindStringSubmatch(sql)
	if m == nil {
		return sess.sqlError(seq, 1064, "42000", "invalid LOAD DATA LOCAL INFILE statement")
	}
	filename := unescapeLocalPath(m[1])
	req := append([]byte{0xfb}, []byte(filename)...)
	if err := sess.pc.writePacket(*seq, req); err != nil {
		return err
	}
	*seq++
	if err := sess.pc.flush(); err != nil {
		return err
	}
	var data bytes.Buffer
	lastSeq := byte(*seq - 1)
	for {
		cseq, payload, err := sess.pc.readPacket()
		if err != nil {
			return err
		}
		lastSeq = cseq
		if len(payload) == 0 {
			break
		}
		if data.Len()+len(payload) > maxPacketPayload {
			resp := lastSeq + 1
			return sess.sqlError(&resp, 1153, "08S01", fmt.Sprintf("Got a packet bigger than 'max_allowed_packet' bytes (%d)", maxPacketPayload))
		}
		data.Write(payload)
	}
	respSeq := lastSeq + 1
	res, err := sess.db.ExecLoadDataWithBytes(sql, nil, data.Bytes())
	if err != nil {
		return sess.writeMappedError(&respSeq, err)
	}
	affected := uint64(0)
	if res.RowsAffected > 0 {
		affected = uint64(res.RowsAffected)
	}
	lastID := uint64(0)
	if res.LastInsertID > 0 {
		lastID = uint64(res.LastInsertID)
	}
	return sess.writeOKSeq(&respSeq, affected, lastID)
}
