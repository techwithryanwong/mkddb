package rediswire

import (
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/kv"
)

func (sess *session) writeStreamEntry(en kv.StreamEntry) {
	sess.writeArrayHeader(2)
	sess.writeBulkString(en.ID.String())
	sess.writeArrayHeader(len(en.Fields) * 2)
	for _, f := range en.Fields {
		sess.writeBulk(f[0])
		sess.writeBulk(f[1])
	}
}

func (sess *session) cmdXAdd(args [][]byte) {
	st := sess.srv.store
	if len(args) < 5 || (len(args)-3)%2 != 0 {
		sess.wrongArity("XADD")
		return
	}
	key := args[1]
	idx := 2
	nomkstream := false
	if parseUpper(args[idx]) == "NOMKSTREAM" {
		nomkstream = true
		idx++
	}
	if len(args)-idx < 3 || (len(args)-idx-1)%2 != 0 {
		sess.wrongArity("XADD")
		return
	}
	if nomkstream {
		if n, err := st.XLen(key); err != nil || n == 0 {
			if err != nil {
				sess.writeKVError(err)
			} else {
				sess.writeNullBulk()
			}
			return
		}
	}
	idSpec := string(args[idx])
	idx++
	fields := make([][2][]byte, 0, (len(args)-idx)/2)
	for ; idx+1 < len(args); idx += 2 {
		fields = append(fields, [2][]byte{args[idx], args[idx+1]})
	}
	id, err := st.XAdd(key, idSpec, fields)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeBulkString(id)
}

func (sess *session) cmdXLen(args [][]byte) {
	if len(args) != 2 {
		sess.wrongArity("XLEN")
		return
	}
	n, err := sess.srv.store.XLen(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeInt(n)
}

func (sess *session) cmdXRange(args [][]byte, rev bool) {
	st := sess.srv.store
	if len(args) < 4 || len(args) > 6 {
		sess.wrongArity("XRANGE")
		return
	}
	count := int64(-1)
	if len(args) > 4 {
		if len(args) != 6 || parseUpper(args[4]) != "COUNT" {
			sess.writeError("ERR syntax error")
			return
		}
		n, ok := parseI64(args[5])
		if !ok {
			sess.writeError("ERR value is not an integer or out of range")
			return
		}
		count = n
	}
	entries, err := st.XRange(args[1], string(args[2]), string(args[3]), count, rev)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeArrayHeader(len(entries))
	for _, en := range entries {
		sess.writeStreamEntry(en)
	}
}

func (sess *session) cmdXDel(args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity("XDEL")
		return
	}
	ids := make([]string, len(args)-2)
	for i, a := range args[2:] {
		ids[i] = string(a)
	}
	n, err := sess.srv.store.XDel(args[1], ids)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeInt(n)
}

func (sess *session) cmdXTrim(args [][]byte) {
	st := sess.srv.store
	if len(args) < 4 {
		sess.wrongArity("XTRIM")
		return
	}
	strategy := parseUpper(args[2])
	idx := 3
	// Optional approximate marker or '='.
	if idx < len(args) && (string(args[idx]) == "=" || string(args[idx]) == "~") {
		idx++
	}
	if idx >= len(args) {
		sess.writeError("ERR syntax error")
		return
	}
	switch strategy {
	case "MAXLEN":
		n, ok := parseI64(args[idx])
		if !ok || n < 0 {
			sess.writeError("ERR value is not an integer or out of range")
			return
		}
		removed, err := st.XTrimMaxLen(args[1], n)
		if err != nil {
			sess.writeKVError(err)
			return
		}
		sess.writeInt(removed)
	case "MINID":
		removed, err := st.XTrimMinID(args[1], string(args[idx]))
		if err != nil {
			sess.writeKVError(err)
			return
		}
		sess.writeInt(removed)
	default:
		sess.writeError("ERR syntax error")
	}
}

func (sess *session) cmdXRead(args [][]byte) {
	req, errMsg := parseStreamReadReq(args)
	if errMsg != "" {
		sess.writeStreamErr(errMsg)
		return
	}
	items, errMsg := sess.doStreamRead(req)
	if errMsg != "" {
		sess.writeStreamErr(errMsg)
		return
	}
	sess.writeStreamReadItems(items)
}

func (sess *session) cmdXInfo(args [][]byte) {
	if len(args) < 3 {
		sess.writeError("ERR syntax error")
		return
	}
	sub := parseUpper(args[1])
	if sub != "STREAM" {
		switch sub {
		case "GROUPS":
			groups, err := sess.srv.store.XInfoGroups(args[2])
			if err != nil {
				sess.writeKVError(err)
				return
			}
			sess.writeArrayHeader(len(groups))
			for _, g := range groups {
				sess.writeArrayHeader(12)
				sess.writeBulkString("name")
				sess.writeBulkString(g.Name)
				sess.writeBulkString("consumers")
				sess.writeInt(g.Consumers)
				sess.writeBulkString("pending")
				sess.writeInt(g.Pending)
				sess.writeBulkString("last-delivered-id")
				sess.writeBulkString(g.LastDeliveredID)
				sess.writeBulkString("entries-read")
				sess.writeNullBulk()
				sess.writeBulkString("lag")
				sess.writeNullBulk()
			}
			return
		case "CONSUMERS":
			if len(args) != 4 {
				sess.writeError("ERR syntax error")
				return
			}
			consumers, err := sess.srv.store.XInfoConsumers(args[2], string(args[3]))
			if err != nil {
				sess.writeGroupErr(err)
				return
			}
			sess.writeArrayHeader(len(consumers))
			for _, c := range consumers {
				sess.writeArrayHeader(8)
				sess.writeBulkString("name")
				sess.writeBulkString(c.Name)
				sess.writeBulkString("pending")
				sess.writeInt(c.Pending)
				sess.writeBulkString("idle")
				sess.writeInt(c.IdleMs)
				sess.writeBulkString("inactive")
				sess.writeInt(c.IdleMs)
			}
			return
		case "HELP":
			sess.writeArrayHeader(1)
			sess.writeBulkString("XINFO STREAM|GROUPS|CONSUMERS")
			return
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	length, lastID, first, last, err := sess.srv.store.StreamInfo(args[2])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if length == 0 && lastID == "" {
		sess.writeError("ERR no such key")
		return
	}
	sess.writeArrayHeader(8)
	sess.writeBulkString("length")
	sess.writeInt(length)
	sess.writeBulkString("last-generated-id")
	sess.writeBulkString(lastID)
	sess.writeBulkString("first-entry")
	if first != nil {
		sess.writeStreamEntry(*first)
	} else {
		sess.writeNullBulk()
	}
	sess.writeBulkString("last-entry")
	if last != nil {
		sess.writeStreamEntry(*last)
	} else {
		sess.writeNullBulk()
	}
}

// crc16XMODEM implements the CRC-16/XMODEM used by Redis Cluster key hashing.
func crc16XMODEM(data []byte) uint16 {
	var crc uint16
	for _, b := range data {
		crc ^= uint16(b) << 8
		for i := 0; i < 8; i++ {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

func clusterKeySlot(key []byte) int {
	// Hash tags: only the substring between the first '{' and following '}'.
	if i := strings.IndexByte(string(key), '{'); i >= 0 {
		if j := strings.IndexByte(string(key)[i+1:], '}'); j > 0 {
			key = []byte(string(key)[i+1 : i+1+j])
		}
	}
	return int(crc16XMODEM(key) % 16384)
}

var _ = strconv.Itoa
