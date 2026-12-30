package rediswire

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/kv"
)

type streamReadRequest struct {
	isGroup  bool
	group    string
	consumer string
	noack    bool
	count    int64
	blockMs  int64
	keys     [][]byte
	ids      []string
}

type streamReadItem struct {
	key     []byte
	entries []kv.StreamEntry
}

func streamBlockArg(args [][]byte) (int64, bool) {
	if len(args) == 0 {
		return 0, false
	}
	cmd := parseUpper(args[0])
	i := 1
	if cmd == "XREADGROUP" {
		if len(args) < 4 || parseUpper(args[1]) != "GROUP" {
			return 0, false
		}
		i = 4
	}
	for ; i < len(args); i++ {
		u := parseUpper(args[i])
		if u == "STREAMS" {
			return 0, false
		}
		if u == "BLOCK" {
			if i+1 >= len(args) {
				return 0, false
			}
			n, ok := parseI64(args[i+1])
			if !ok {
				return 0, false
			}
			return n, true
		}
	}
	return 0, false
}

func parseStreamReadReq(args [][]byte) (*streamReadRequest, string) {
	cmd := parseUpper(args[0])
	req := &streamReadRequest{count: -1, isGroup: cmd == "XREADGROUP"}
	i := 1
	if req.isGroup {
		if len(args) < 4 || parseUpper(args[1]) != "GROUP" {
			return nil, "ERR Missing GROUP keyword or consumer group name in XREADGROUP"
		}
		req.group = string(args[2])
		req.consumer = string(args[3])
		i = 4
	}
	streamsIdx := -1
	for i < len(args) {
		switch parseUpper(args[i]) {
		case "COUNT":
			if i+1 >= len(args) {
				return nil, "ERR syntax error"
			}
			n, ok := parseI64(args[i+1])
			if !ok {
				return nil, "ERR value is not an integer or out of range"
			}
			req.count = n
			i += 2
		case "BLOCK":
			if i+1 >= len(args) {
				return nil, "ERR syntax error"
			}
			n, ok := parseI64(args[i+1])
			if !ok {
				return nil, "ERR value is not an integer or out of range"
			}
			req.blockMs = n
			i += 2
		case "NOACK":
			if !req.isGroup {
				return nil, "ERR syntax error"
			}
			req.noack = true
			i++
		case "STREAMS":
			streamsIdx = i + 1
			i = len(args)
		default:
			return nil, "ERR syntax error"
		}
	}
	if streamsIdx < 0 {
		return nil, "ERR syntax error"
	}
	rest := args[streamsIdx:]
	if len(rest) < 2 || len(rest)%2 != 0 {
		lower := "xread"
		if req.isGroup {
			lower = "xreadgroup"
		}
		return nil, fmt.Sprintf("ERR Unbalanced '%s' list of streams: for each stream key an ID or '$' must be specified", lower)
	}
	half := len(rest) / 2
	req.keys = rest[:half]
	req.ids = make([]string, half)
	for j := 0; j < half; j++ {
		req.ids[j] = string(rest[half+j])
	}
	return req, ""
}

func (sess *session) writeStreamErr(msg string) {
	if strings.HasPrefix(msg, "NOGROUP") || strings.HasPrefix(msg, "BUSYGROUP") || strings.HasPrefix(msg, "ERR ") {
		sess.writeError(msg)
	} else {
		sess.writeError("ERR " + msg)
	}
}

func (sess *session) doStreamRead(req *streamReadRequest) ([]streamReadItem, string) {
	st := sess.srv.store
	var entries [][]kv.StreamEntry
	var err error
	if req.isGroup {
		entries, err = st.XReadGroup(req.group, req.consumer, req.keys, req.ids, req.count, req.noack)
	} else {
		entries, err = st.XRead(req.keys, req.ids, req.count)
	}
	if err != nil {
		return nil, err.Error()
	}
	var out []streamReadItem
	for i, got := range entries {
		if len(got) > 0 {
			out = append(out, streamReadItem{key: req.keys[i], entries: got})
		}
	}
	return out, ""
}

func (sess *session) writeStreamReadItems(items []streamReadItem) {
	if len(items) == 0 {
		sess.writeNullArray()
		return
	}
	sess.writeArrayHeader(len(items))
	for _, it := range items {
		sess.writeArrayHeader(2)
		sess.writeBulk(it.key)
		sess.writeArrayHeader(len(it.entries))
		for _, en := range it.entries {
			sess.writeStreamEntry(en)
		}
	}
}

func (sess *session) handleBlockingStreamRead(args [][]byte) {
	req, errMsg := parseStreamReadReq(args)
	if errMsg != "" {
		sess.writeStreamErr(errMsg)
		return
	}
	if req.blockMs < 0 {
		sess.writeError("ERR timeout is negative")
		return
	}
	if !req.isGroup {
		for i, id := range req.ids {
			if id == "$" {
				if last, ok, _ := sess.srv.store.StreamLastID(req.keys[i]); ok {
					req.ids[i] = last
				} else {
					req.ids[i] = "0-0"
				}
			}
		}
	}
	var deadline time.Time
	if req.blockMs > 0 {
		deadline = time.Now().Add(time.Duration(req.blockMs) * time.Millisecond)
	}
	for {
		unlock := sess.srv.lockCommand(args)
		items, errMsg := sess.doStreamRead(req)
		if errMsg == "" && req.isGroup && len(items) > 0 {
			keys, _ := commandAOFKeys(args)
			sess.persistAOF(keys, false)
			sess.propagateCommand(args)
		}
		unlock()
		if errMsg != "" {
			sess.writeStreamErr(errMsg)
			return
		}
		if len(items) > 0 {
			sess.writeStreamReadItems(items)
			return
		}
		var timer *time.Timer
		var timerC <-chan time.Time
		if req.blockMs > 0 {
			d := time.Until(deadline)
			if d <= 0 {
				sess.writeNullArray()
				return
			}
			timer = time.NewTimer(d)
			timerC = timer.C
		}
		select {
		case <-sess.srv.streamWaitCh():
			if timer != nil {
				timer.Stop()
			}
		case <-timerC:
			sess.writeNullArray()
			return
		}
	}
}

func (sess *session) cmdXReadGroup(args [][]byte) {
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

func (sess *session) writeGroupErr(err error) {
	msg := err.Error()
	if strings.HasPrefix(msg, "NOGROUP") || strings.HasPrefix(msg, "BUSYGROUP") {
		sess.writeError(msg)
		return
	}
	sess.writeKVError(err)
}

func (sess *session) cmdXGroup(args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity("XGROUP")
		return
	}
	st := sess.srv.store
	sub := parseUpper(args[1])
	switch sub {
	case "CREATE":
		if len(args) < 5 {
			sess.wrongArity("XGROUP")
			return
		}
		mkstream := false
		okSyntax := true
		for i := 5; i < len(args); i++ {
			switch parseUpper(args[i]) {
			case "MKSTREAM":
				mkstream = true
			case "ENTRIESREAD":
				if i+1 >= len(args) {
					okSyntax = false
				} else {
					i++
				}
			default:
				okSyntax = false
			}
		}
		if !okSyntax {
			sess.writeError("ERR syntax error")
			return
		}
		if err := st.XGroupCreate(args[2], string(args[3]), string(args[4]), mkstream); err != nil {
			sess.writeGroupErr(err)
			return
		}
		sess.writeSimple("OK")
	case "SETID":
		if len(args) != 5 {
			sess.wrongArity("XGROUP")
			return
		}
		if err := st.XGroupSetID(args[2], string(args[3]), string(args[4])); err != nil {
			sess.writeGroupErr(err)
			return
		}
		sess.writeSimple("OK")
	case "DESTROY":
		if len(args) != 4 {
			sess.wrongArity("XGROUP")
			return
		}
		n, err := st.XGroupDestroy(args[2], string(args[3]))
		if err != nil {
			sess.writeGroupErr(err)
			return
		}
		sess.writeInt(n)
	case "CREATECONSUMER":
		if len(args) != 5 {
			sess.wrongArity("XGROUP")
			return
		}
		n, err := st.XGroupCreateConsumer(args[2], string(args[3]), string(args[4]))
		if err != nil {
			sess.writeGroupErr(err)
			return
		}
		sess.writeInt(n)
	case "DELCONSUMER":
		if len(args) != 5 {
			sess.wrongArity("XGROUP")
			return
		}
		n, err := st.XGroupDelConsumer(args[2], string(args[3]), string(args[4]))
		if err != nil {
			sess.writeGroupErr(err)
			return
		}
		sess.writeInt(n)
	case "HELP":
		sess.writeArrayHeader(1)
		sess.writeBulkString("XGROUP CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER")
	default:
		sess.writeError("ERR Unknown subcommand or wrong number of arguments for '" + strings.ToLower(sub) + "'. Try XGROUP HELP.")
	}
}

func (sess *session) cmdXAck(args [][]byte) {
	if len(args) < 4 {
		sess.wrongArity("XACK")
		return
	}
	ids := make([]string, len(args)-3)
	for i, a := range args[3:] {
		ids[i] = string(a)
	}
	n, err := sess.srv.store.XAck(args[1], string(args[2]), ids)
	if err != nil {
		sess.writeGroupErr(err)
		return
	}
	sess.writeInt(n)
}

func (sess *session) cmdXPending(args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity("XPENDING")
		return
	}
	st := sess.srv.store
	key := args[1]
	group := string(args[2])
	if len(args) == 3 {
		sum, err := st.XPendingSummary(key, group)
		if err != nil {
			sess.writeGroupErr(err)
			return
		}
		sess.writeArrayHeader(4)
		sess.writeInt(sum.Total)
		if sum.MinID == "" {
			sess.writeNullBulk()
			sess.writeNullBulk()
			sess.writeArrayHeader(0)
			return
		}
		sess.writeBulkString(sum.MinID)
		sess.writeBulkString(sum.MaxID)
		sess.writeArrayHeader(len(sum.Consumers))
		for _, pair := range sum.Consumers {
			sess.writeArrayHeader(2)
			sess.writeBulkString(fmt.Sprint(pair[0]))
			sess.writeInt(trueInt(pair[1]))
		}
		return
	}
	// Extended form: [IDLE min-idle] start end count [consumer]
	i := 3
	minIdle := int64(-1)
	if parseUpper(args[i]) == "IDLE" {
		if i+1 >= len(args) {
			sess.writeError("ERR syntax error")
			return
		}
		n, ok := parseI64(args[i+1])
		if !ok {
			sess.writeError("ERR value is not an integer or out of range")
			return
		}
		minIdle = n
		i += 2
	}
	if len(args)-i < 3 || len(args)-i > 4 {
		sess.writeError("ERR syntax error")
		return
	}
	count, ok := parseI64(args[i+2])
	if !ok || count < 0 {
		sess.writeError("ERR value is not an integer or out of range")
		return
	}
	consumer := ""
	if len(args)-i == 4 {
		consumer = string(args[i+3])
	}
	now := time.Now().UnixMilli()
	entries, err := st.XPendingRange(key, group, string(args[i]), string(args[i+1]), count, consumer, now)
	if err != nil {
		sess.writeGroupErr(err)
		return
	}
	if minIdle >= 0 {
		filtered := entries[:0]
		for _, pe := range entries {
			idle := now - pe.DeliveryTime
			if idle >= minIdle {
				filtered = append(filtered, pe)
			}
		}
		entries = filtered
	}
	sess.writeArrayHeader(len(entries))
	for _, pe := range entries {
		idle := now - pe.DeliveryTime
		if idle < 0 {
			idle = 0
		}
		sess.writeArrayHeader(4)
		sess.writeBulkString(pe.ID.String())
		sess.writeBulkString(pe.Consumer)
		sess.writeInt(idle)
		sess.writeInt(pe.DeliveryCount)
	}
}

func trueInt(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case string:
		x, _ := strconv.ParseInt(n, 10, 64)
		return x
	}
	return 0
}

func (sess *session) cmdXClaim(args [][]byte) {
	if len(args) < 6 {
		sess.wrongArity("XCLAIM")
		return
	}
	key := args[1]
	group := string(args[2])
	consumer := string(args[3])
	minIdle, ok := parseI64(args[4])
	if !ok || minIdle < 0 {
		sess.writeError("ERR Invalid min-idle-time argument for XCLAIM")
		return
	}
	var ids []string
	opts := kv.StreamClaimOptions{}
	i := 5
	for ; i < len(args); i++ {
		u := parseUpper(args[i])
		if u == "IDLE" || u == "TIME" || u == "RETRYCOUNT" || u == "FORCE" || u == "JUSTID" || u == "LASTID" {
			break
		}
		ids = append(ids, string(args[i]))
	}
	for i < len(args) {
		switch parseUpper(args[i]) {
		case "IDLE":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			n, ok := parseI64(args[i+1])
			if !ok {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			opts.IdleMs, opts.HasIdle = n, true
			i += 2
		case "TIME":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			n, ok := parseI64(args[i+1])
			if !ok {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			opts.TimeMs, opts.HasTime = n, true
			i += 2
		case "RETRYCOUNT":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			n, ok := parseI64(args[i+1])
			if !ok {
				sess.writeError("ERR value is not an integer or out of range")
				return
			}
			opts.RetryCount, opts.HasRetry = n, true
			i += 2
		case "FORCE":
			opts.Force = true
			i++
		case "JUSTID":
			opts.JustID = true
			i++
		case "LASTID":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			i += 2
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	entries, idList, err := sess.srv.store.XClaim(args[1], group, consumer, minIdle, ids, opts)
	if err != nil {
		sess.writeGroupErr(err)
		return
	}
	if opts.JustID {
		out := make([][]byte, len(idList))
		for j, id := range idList {
			out[j] = []byte(id)
		}
		sess.writeBulkArray(out)
		return
	}
	sess.writeArrayHeader(len(entries))
	for _, en := range entries {
		sess.writeStreamEntry(en)
	}
	_ = key
}
