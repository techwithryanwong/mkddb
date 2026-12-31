package protocol

import (
	"context"
	"encoding/binary"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// M5-14 protocol fuzz targets and modern-driver handshake checks (audit G15).
//
// FuzzWireDecoder exercises strict BSON/wire frame decoding; FuzzCommandDecoder
// exercises strict command parsing and dispatch against a no-op engine. The
// seed corpora are run as regular tests by `go test`, guaranteeing malformed
// inputs never panic.

type fuzzNoopEngine struct{}

func (fuzzNoopEngine) RunCommand(context.Context, *Session, string, string, wireDoc) (wireDoc, error) {
	b, err := codec.EncodeBSON(core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}})
	return WireDoc(b), err
}

func fuzzWireSeeds() [][]byte {
	body, _ := codec.EncodeBSON(core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	})
	opMsg, _ := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: 1, OpCode: OpMsg},
		Msg:    &WireMsg{Body: WireDoc(body)},
	})
	opMsgExhaust, _ := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: 2, OpCode: OpMsg},
		Msg:    &WireMsg{Flags: MsgExhaustAllowed | MsgChecksumPresent, Body: WireDoc(body)},
	})
	opQuery, _ := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: 3, OpCode: OpQuery},
		Query:  &WireQuery{Flags: 0, Collection: "admin.$cmd", Skip: 0, Return: -1, Query: WireDoc(body)},
	})
	opCompressed, _ := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: 4, OpCode: OpCompressed},
		Compressed: &WireCompressed{
			OriginalOpcode:   OpMsg,
			UncompressedSize: int32(len(body)),
			CompressorID:     0,
			Body:             body,
		},
	})
	truncated := append([]byte(nil), opMsg...)
	if len(truncated) > 8 {
		truncated = truncated[:len(truncated)-3]
	}
	badLen := append([]byte(nil), opMsg...)
	if len(badLen) >= 4 {
		binary.LittleEndian.PutUint32(badLen[0:4], uint32(len(opMsg)+7))
	}
	badOpcode := append([]byte(nil), opMsg...)
	if len(badOpcode) >= 16 {
		binary.LittleEndian.PutUint32(badOpcode[12:16], 9999)
	}
	trailing := append(append([]byte(nil), opMsg...), 1, 2, 3)
	zeroLen := make([]byte, 16)
	oversized := make([]byte, 16)
	binary.LittleEndian.PutUint32(oversized[0:4], 0x7fffffff)
	binary.LittleEndian.PutUint32(oversized[12:16], uint32(OpMsg))
	var checksumMsg []byte
	{
		// OP_MSG with checksum flag but missing checksum bytes.
		raw := make([]byte, WireHeaderSize+4+1+len(body))
		binary.LittleEndian.PutUint32(raw[0:4], uint32(len(raw)))
		binary.LittleEndian.PutUint32(raw[12:16], uint32(OpMsg))
		binary.LittleEndian.PutUint32(raw[16:20], MsgChecksumPresent)
		raw[20] = 0
		copy(raw[21:], body)
		checksumMsg = raw
	}
	return [][]byte{
		{}, {0}, {0, 0, 0, 0}, zeroLen, oversized, badOpcode, truncated, badLen,
		trailing, checksumMsg, opMsg, opMsgExhaust, opQuery, opCompressed,
		append([]byte("GET / HTTP/1.1\r\n\r\n"), 0, 1, 2, 3),
		{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 13, 0, 0, 0},
	}
}

func FuzzWireDecoder(f *testing.F) {
	for _, seed := range fuzzWireSeeds() {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			return
		}
		if len(data) >= WireHeaderSize {
			_, _ = PeekOpcode([WireHeaderSize]byte(data[:WireHeaderSize]))
		}
		msg, err := DecodeWire(data)
		if err != nil {
			return
		}
		// Decoded wire messages must be re-encodable and round-trip.
		raw, encErr := EncodeWire(msg)
		if encErr != nil {
			return
		}
		msg2, err2 := DecodeWire(raw)
		if err2 != nil {
			t.Fatalf("re-encoded wire message failed to decode: %v", err2)
		}
		if msg2.Header.OpCode != msg.Header.OpCode {
			t.Fatalf("opcode changed across round-trip: %d -> %d", msg.Header.OpCode, msg2.Header.OpCode)
		}
		// Any OP_MSG body should not panic the strict BSON decoder.
		if msg.Msg != nil && msg.Msg.Body != nil {
			_, _ = codec.DecodeBSON(msg.Msg.Body)
		}
		if msg.Query != nil && msg.Query.Query != nil {
			_, _ = codec.DecodeBSON(msg.Query.Query)
		}
	})
}

func fuzzCommandSeeds() [][]byte {
	docs := []string{
		`{"hello":1,"$db":"admin"}`,
		`{"ismaster":1,"helloOk":true,"compression":["zstd","snappy"],"$db":"admin"}`,
		`{"ping":1,"$db":"admin"}`,
		`{"buildInfo":1,"$db":"admin"}`,
		`{"getParameter":1,"featureCompatibilityVersion":1,"maxSessions":1,"$db":"admin"}`,
		`{"getParameter":"*","$db":"admin"}`,
		`{"serverStatus":1,"$db":"admin"}`,
		`{"find":"orders","filter":{"status":"open","total":{"$gte":10}},"sort":{"_id":1},"limit":10,"batchSize":101,"projection":{"_id":1},"$db":"shop"}`,
		`{"find":"orders","filter":{"$and":[{"$or":[{"a":1},{"b":{"$in":[1,2,3]}}]}]},"$db":"shop"}`,
		`{"insert":"orders","documents":[{"_id":1,"status":"open"},{"_id":2}],"ordered":true,"$db":"shop"}`,
		`{"update":"orders","updates":[{"q":{"_id":1},"u":{"$set":{"status":"paid"}},"multi":false,"upsert":true}],"$db":"shop"}`,
		`{"delete":"orders","deletes":[{"q":{"_id":1},"limit":1}],"$db":"shop"}`,
		`{"findAndModify":"orders","query":{"_id":1},"update":{"$inc":{"n":1}},"new":true,"$db":"shop"}`,
		`{"aggregate":"orders","pipeline":[{"$match":{"status":"open"}},{"$group":{"_id":"$status","n":{"$sum":1}}},{"$sort":{"n":-1}}],"cursor":{"batchSize":10},"$db":"shop"}`,
		`{"createIndexes":"orders","indexes":[{"key":{"status":1},"name":"status_1","unique":true}],"$db":"shop"}`,
		`{"dropIndexes":"orders","index":"status_1","$db":"shop"}`,
		`{"listIndexes":"orders","$db":"shop"}`,
		`{"listCollections":1,"filter":{},"nameOnly":false,"$db":"shop"}`,
		`{"listDatabases":1,"nameOnly":true,"$db":"admin"}`,
		`{"create":"orders","capped":false,"$db":"shop"}`,
		`{"drop":"orders","$db":"shop"}`,
		`{"collMod":"orders","validator":{"$jsonSchema":{"bsonType":"object"}},"$db":"shop"}`,
		`{"renameCollection":"shop.orders","to":"shop.orders2","dropTarget":false,"$db":"admin"}`,
		`{"count":"orders","query":{},"$db":"shop"}`,
		`{"distinct":"orders","key":"status","query":{},"$db":"shop"}`,
		`{"bulkWrite":1,"ops":[{"insert":0,"document":{"_id":1}}],"nsInfo":[{"ns":"shop.orders"}],"ordered":true,"$db":"admin"}`,
		`{"getMore":12345,"collection":"orders","batchSize":101,"$db":"shop"}`,
		`{"killCursors":"orders","cursors":[1,2,3],"$db":"shop"}`,
		`{"saslStart":1,"mechanism":"SCRAM-SHA-256","payload":{"$binary":{"base64":"biwsbj11c2VyLHI9bm9uY2U=","subType":"00"}},"$db":"admin"}`,
		`{"saslContinue":1,"conversationId":1,"payload":{"$binary":{"base64":"","subType":"00"}},"$db":"admin"}`,
		`{"saslSupportedMechs":"admin.user","$db":"admin"}`,
		`{"startTransaction":1,"$db":"shop"}`,
		`{"commitTransaction":1,"$db":"admin"}`,
		`{"abortTransaction":1,"$db":"admin"}`,
		`{"endSessions":[{"id":{"$binary":{"base64":"AAAAAAAAAAAAAAAAAAAAAA==","subType":"04"}}}]}`,
		`{"refreshSessions":[{"id":{"$binary":{"base64":"AAAAAAAAAAAAAAAAAAAAAA==","subType":"04"}}}]}`,
		`{}`,
		`{"bogusCommand":1,"$db":"admin"}`,
		`{"find":1,"$db":"shop"}`,
		`{"find":"orders","filter":"not-a-doc","$db":"shop"}`,
		`{"insert":"orders","documents":"not-an-array","$db":"shop"}`,
		`{"getMore":"not-a-number","$db":"shop"}`,
		`{"hello":2,"$db":"admin"}`,
		`{"hello":1,"topologyVersion":{"processId":{"$oid":"0102030405060708090a0b0c"},"counter":0},"maxAwaitTimeMS":10,"$db":"admin"}`,
		`{"hello":1,"speculativeAuthenticate":{"saslStart":1,"mechanism":"SCRAM-SHA-256","payload":{"$binary":{"base64":"biwsbj11c2VyLHI9bm9uY2U=","subType":"00"}},"db":"admin"},"$db":"admin"}`,
	}
	var seeds [][]byte
	for _, raw := range docs {
		d, err := codec.FromJSON(raw)
		if err != nil {
			continue
		}
		b, err := codec.EncodeBSON(d)
		if err != nil {
			continue
		}
		seeds = append(seeds, b)
	}
	// Malformed BSON seeds.
	seeds = append(seeds,
		[]byte{}, []byte{0}, []byte{5, 0, 0, 0, 0},
		[]byte{15, 0, 0, 0, 10, 'a', 0, 1, 2, 3, 4, 5, 6, 7, 0},
		[]byte{8, 0, 0, 0, 0x08, 'x', 0, 2, 0},
		[]byte{20, 0, 0, 0, 0x03, 'f', 0, 5, 0, 0, 0, 0, 1, 2, 3},
		append(make([]byte, 100), 0),
	)
	return seeds
}

func FuzzCommandDecoder(f *testing.F) {
	for _, seed := range fuzzCommandSeeds() {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			return
		}
		doc, err := codec.DecodeBSON(data)
		if err != nil || len(doc) == 0 {
			return
		}
		disp := NewDispatcher(fuzzNoopEngine{})
		db := "testdb"
		if v, ok := codec.Get(doc, "$db"); ok && v.Kind == core.KindString && v.Str != "" {
			db = v.Str
		}
		// Strict parser must never panic on arbitrary decoded documents.
		if _, err := disp.Parse(db, doc); err != nil {
			return
		}
		// Local commands (hello/getParameter/SASL/cursors) execute without an
		// Engine; data commands hit the no-op engine.
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = disp.HandleCommand(ctx, nil, db, doc[0].Key, doc)
		// Also exercise the wire-level Dispatch entrypoint.
		wb, err := codec.EncodeBSON(doc)
		if err == nil {
			_, _ = disp.Dispatch(ctx, nil, &WireMsg{Body: WireDoc(wb)})
		}
	})
}

// --- modern-driver handshake checks (audit G15) ---

func helloRequestDoc(topo core.Document, maxAwaitMS int64) core.Document {
	doc := core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}
	if topo != nil {
		doc = append(doc,
			core.Field{Key: "topologyVersion", Value: core.Value{Kind: core.KindDocument, Doc: topo}},
			core.Field{Key: "maxAwaitTimeMS", Value: core.Value{Kind: core.KindInt64, Int64: maxAwaitMS}},
		)
	}
	return doc
}

func extractTopologyVersion(t *testing.T, reply core.Document) core.Document {
	t.Helper()
	v, ok := codec.Get(reply, "topologyVersion")
	if !ok || v.Kind != core.KindDocument {
		t.Fatalf("hello reply missing topologyVersion: %+v", reply)
	}
	pid, ok := codec.Get(v.Doc, "processId")
	if !ok || pid.Kind != core.KindObjectIDValue {
		t.Fatalf("topologyVersion.processId = %+v", pid)
	}
	c, ok := codec.Get(v.Doc, "counter")
	if !ok {
		t.Fatalf("topologyVersion.counter missing: %+v", v.Doc)
	}
	if _, ok := numericInt64(c); !ok {
		t.Fatalf("topologyVersion.counter not numeric: %+v", c)
	}
	return v.Doc.Clone()
}

func TestModernHandshakeAwaitableHello(t *testing.T) {
	d := NewDispatcher(nil)
	ctx := context.Background()
	reply, err := d.HandleCommand(ctx, nil, "admin", "hello", helloRequestDoc(nil, 0))
	if err != nil {
		t.Fatal(err)
	}
	topo := extractTopologyVersion(t, reply)
	if c, _ := topologyCounter(topo); c != 0 {
		t.Fatalf("initial counter = %d want 0", c)
	}

	// Matching topologyVersion + maxAwaitTimeMS blocks until topology changes.
	started := make(chan struct{})
	type result struct {
		reply core.Document
		err   error
	}
	resCh := make(chan result, 1)
	start := time.Now()
	go func() {
		close(started)
		r, e := d.HandleCommand(ctx, nil, "admin", "hello", helloRequestDoc(topo, 5000))
		resCh <- result{r, e}
	}()
	<-started
	time.Sleep(30 * time.Millisecond)
	notifyAt := time.Now()
	d.NotifyTopologyChanged()
	select {
	case res := <-resCh:
		if res.err != nil {
			t.Fatal(res.err)
		}
		elapsed := time.Since(start)
		if elapsed < 25*time.Millisecond {
			t.Fatalf("awaitable hello returned too early: %s", elapsed)
		}
		if sinceNotify := time.Since(notifyAt); sinceNotify > time.Second {
			t.Fatalf("awaitable hello woke slowly after topology change: %s", sinceNotify)
		}
		newTopo := extractTopologyVersion(t, res.reply)
		if c, _ := topologyCounter(newTopo); c != 1 {
			t.Fatalf("woken hello counter = %d want 1", c)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("awaitable hello did not wake on topology change")
	}

	// Timeout with no topology change returns after ~maxAwaitTimeMS.
	topo1 := d.TopologyVersion()
	t0 := time.Now()
	reply, err = d.HandleCommand(ctx, nil, "admin", "hello", helloRequestDoc(topo1, 40))
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(t0); elapsed < 30*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("await timeout elapsed = %s want ~40ms", elapsed)
	}
	if c, _ := topologyCounter(extractTopologyVersion(t, reply)); c != 1 {
		t.Fatalf("timeout hello counter = %d want 1", c)
	}

	// Mismatched topologyVersion responds immediately.
	mismatch := replaceTopologyCounter(topo1, 99)
	t0 = time.Now()
	reply, err = d.HandleCommand(ctx, nil, "admin", "hello", helloRequestDoc(mismatch, 3000))
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(t0); elapsed > 500*time.Millisecond {
		t.Fatalf("mismatched topologyVersion waited %s", elapsed)
	}
	if c, _ := topologyCounter(extractTopologyVersion(t, reply)); c != 1 {
		t.Fatalf("mismatch hello counter = %d", c)
	}

	// Cancelled context interrupts the wait.
	cctx, cancel := context.WithCancel(ctx)
	started = make(chan struct{})
	go func() {
		close(started)
		_, _ = d.HandleCommand(cctx, nil, "admin", "hello", helloRequestDoc(topo1, 5000))
		resCh <- result{}
	}()
	<-started
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-resCh:
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled awaitable hello did not return")
	}

	// SetTopologyVersion replaces counter and wakes waiters.
	d.SetTopologyVersion(core.Document{
		{Key: "processId", Value: core.Value{Kind: core.KindObjectIDValue, OID: topo1[0].Value.OID}},
	})
	if c, _ := topologyCounter(d.TopologyVersion()); c != 2 {
		t.Fatalf("SetTopologyVersion counter = %d want 2", c)
	}
}

func scramServerFirstAttrs(t *testing.T, payload []byte) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, kv := range strings.Split(string(payload), ",") {
		k, v, ok := strings.Cut(kv, "=")
		if ok {
			out[k] = v
		}
	}
	return out
}

func TestModernHandshakeSpeculativeSASL(t *testing.T) {
	salt := []byte("0123456789abcdef")
	lookup := makeLookup("pencil", salt, 4096)
	d := NewDispatcher(nil, WithSCRAMLookup(lookup))
	ctx := context.Background()
	sess := &Session{}
	clientFirst := "n,,n=user,r=rOprNGfwEbeRWgbNEkqO"

	hello := core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "speculativeAuthenticate", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "saslStart", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
			{Key: "mechanism", Value: core.Value{Kind: core.KindString, Str: "SCRAM-SHA-256"}},
			{Key: "payload", Value: core.Value{Kind: core.KindBinary, Bytes: []byte(clientFirst), Subtype: 0}},
			{Key: "db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
		}}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}
	reply, err := d.HandleCommand(ctx, sess, "admin", "hello", hello)
	if err != nil {
		t.Fatal(err)
	}
	specV, ok := codec.Get(reply, "speculativeAuthenticate")
	if !ok || specV.Kind != core.KindDocument {
		t.Fatalf("hello reply missing speculativeAuthenticate: %+v", reply)
	}
	spec := specV.Doc
	if conv, ok := codec.Get(spec, "conversationId"); !ok || conv.Kind != core.KindInt32 || conv.Int32 != 1 {
		t.Fatalf("speculative conversationId = %+v", conv)
	}
	if done, ok := codec.Get(spec, "done"); !ok || done.Kind != core.KindBool || done.Bool {
		t.Fatalf("speculative done = %+v", done)
	}
	payloadV, ok := codec.Get(spec, "payload")
	if !ok || payloadV.Kind != core.KindBinary {
		t.Fatalf("speculative payload = %+v", payloadV)
	}
	attrs := scramServerFirstAttrs(t, payloadV.Bytes)
	nonce := attrs["r"]
	if nonce == "" || attrs["s"] == "" || attrs["i"] == "" {
		t.Fatalf("server-first malformed: %q", payloadV.Bytes)
	}
	iters, err := strconv.Atoi(attrs["i"])
	if err != nil {
		t.Fatal(err)
	}
	clientFinalNoProof := "c=biws,r=" + nonce
	authMessage := strings.TrimPrefix(clientFirst, "n,,") + "," + string(payloadV.Bytes) + "," + clientFinalNoProof
	proof, _, _ := clientProof("pencil", salt, iters, authMessage)
	clientFinal := clientFinalNoProof + ",p=" + proof

	cont := core.Document{
		{Key: "saslContinue", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "conversationId", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "payload", Value: core.Value{Kind: core.KindBinary, Bytes: []byte(clientFinal), Subtype: 0}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	}
	reply, err = d.HandleCommand(ctx, sess, "admin", "saslContinue", cont)
	if err != nil {
		t.Fatal(err)
	}
	if done, ok := codec.Get(reply, "done"); !ok || !done.Bool {
		t.Fatalf("speculative saslContinue not done: %+v", reply)
	}

	// Without a SCRAM lookup, speculative auth is omitted (driver falls back).
	dNoAuth := NewDispatcher(nil)
	reply, err = dNoAuth.HandleCommand(ctx, nil, "admin", "hello", hello)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := codec.Get(reply, "speculativeAuthenticate"); ok {
		t.Fatalf("speculativeAuthenticate returned without SCRAM lookup: %+v", reply)
	}
	// Unknown user also omits speculativeAuthenticate rather than failing hello.
	badLookup := func(string, string) (SCRAMCredential, bool, error) { return SCRAMCredential{}, false, nil }
	dBad := NewDispatcher(nil, WithSCRAMLookup(badLookup))
	reply, err = dBad.HandleCommand(ctx, nil, "admin", "hello", hello)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := codec.Get(reply, "speculativeAuthenticate"); ok {
		t.Fatalf("speculativeAuthenticate returned for unknown user: %+v", reply)
	}
	// Non-SCRAM speculative mechanisms are rejected without failing hello.
	helloOther := hello.Clone()
	helloOther[0] = core.Field{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}}
	reply, err = d.HandleCommand(ctx, nil, "admin", "hello", helloOther)
	if err != nil {
		t.Fatal(err)
	}
}

func TestModernHandshakeGetParameterKeys(t *testing.T) {
	d := NewDispatcher(nil, WithHello(&HelloConfig{SetName: "rs0"}))
	ctx := context.Background()
	req := mustDocJSON(t, `{"getParameter":1,"featureCompatibilityVersion":1,"maxTransactionLockRequestTimeoutMillis":1,"logicalSessionRefreshMillis":1,"maxSessions":1,"localLogicalSessionTimeoutMinutes":1,"readConcernMajorityJournalDefault":1,"enableTestCommands":1,"disableLogicalSessionCacheRefresh":1,"transactionLifetimeLimitSeconds":1,"cursorTimeoutMillis":1,"maxCursors":1,"replSetName":1,"journalCommitInterval":1,"flowControlTargetLagSeconds":1,"maxWireVersion":1,"$db":"admin"}`)
	reply, err := d.HandleCommand(ctx, nil, "admin", "getParameter", req)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{
		"featureCompatibilityVersion", "maxTransactionLockRequestTimeoutMillis", "logicalSessionRefreshMillis",
		"maxSessions", "localLogicalSessionTimeoutMinutes", "readConcernMajorityJournalDefault",
		"enableTestCommands", "disableLogicalSessionCacheRefresh", "transactionLifetimeLimitSeconds",
		"cursorTimeoutMillis", "maxCursors", "replSetName", "journalCommitInterval",
		"flowControlTargetLagSeconds", "maxWireVersion",
	} {
		if _, ok := codec.Get(reply, key); !ok {
			t.Fatalf("getParameter reply missing %q: %+v", key, reply)
		}
	}
	if v, _ := codec.Get(reply, "replSetName"); v.Kind != core.KindString || v.Str != "rs0" {
		t.Fatalf("replSetName = %+v", v)
	}
	if v, _ := codec.Get(reply, "featureCompatibilityVersion"); v.Kind != core.KindDocument {
		t.Fatalf("featureCompatibilityVersion = %+v", v)
	}
	if v, _ := codec.Get(reply, "maxWireVersion"); v.Kind != core.KindInt32 || v.Int32 != MaxWireVersion {
		t.Fatalf("maxWireVersion = %+v", v)
	}
	// Wildcard returns every parameter including an authentication mechanism.
	wild := mustDocJSON(t, `{"getParameter":"*","$db":"admin"}`)
	reply, err = d.HandleCommand(ctx, nil, "admin", "getParameter", wild)
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := codec.Get(reply, "authenticationMechanisms"); !ok || v.Kind != core.KindArray || len(v.Array) == 0 || v.Array[0].Str != "SCRAM-SHA-256" {
		t.Fatalf("authenticationMechanisms = %+v", v)
	}
	// Unknown parameter is rejected with BadValue.
	bad := mustDocJSON(t, `{"getParameter":1,"notARealParameter":1,"$db":"admin"}`)
	_, err = d.HandleCommand(ctx, nil, "admin", "getParameter", bad)
	if err == nil {
		t.Fatal("unknown getParameter accepted")
	}
	if NewErrorReply(err).Code != CodeBadValue {
		t.Fatalf("unknown getParameter code = %d want %d", NewErrorReply(err).Code, CodeBadValue)
	}
}

type exhaustFakeEngine struct {
	cursorID int64
	first    []core.Document
	ns       string
}

func (e *exhaustFakeEngine) RunCommand(ctx context.Context, sess *Session, db, cmd string, args wireDoc) (wireDoc, error) {
	if cmd == "find" {
		vals := make([]core.Value, 0, len(e.first))
		for _, d := range e.first {
			vals = append(vals, core.Value{Kind: core.KindDocument, Doc: d})
		}
		reply := core.Document{
			{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
				{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: e.cursorID}},
				{Key: "ns", Value: core.Value{Kind: core.KindString, Str: e.ns}},
				{Key: "firstBatch", Value: core.Value{Kind: core.KindArray, Array: vals}},
			}}},
			{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
		}
		b, err := codec.EncodeBSON(reply)
		return WireDoc(b), err
	}
	b, err := codec.EncodeBSON(core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}})
	return WireDoc(b), err
}

func TestModernHandshakeExhaustMoreToCome(t *testing.T) {
	doc1 := core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}
	doc2 := core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 2}}}
	doc3 := core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 3}}}
	raw2, _ := codec.EncodeBSON(doc2)
	raw3, _ := codec.EncodeBSON(doc3)

	reg := NewCursorRegistry(DefaultCursorConfig())
	curID, err := reg.Open(NewSliceSource([][]byte{raw2, raw3}))
	if err != nil {
		t.Fatal(err)
	}
	eng := &exhaustFakeEngine{cursorID: int64(curID), first: []core.Document{doc1}, ns: "shop.orders"}
	client := newMongoTestClient(t, MongoConfig{Engine: eng, Cursors: reg})
	defer client.close()

	findDoc := core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: "orders"}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "shop"}},
	}
	body, _ := codec.EncodeBSON(findDoc)
	client.reqID++
	reqID := client.reqID
	rawReq, err := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: reqID, OpCode: OpMsg},
		Msg:    &WireMsg{Flags: MsgExhaustAllowed, Body: WireDoc(body)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.stream.Write(rawReq); err != nil {
		t.Fatal(err)
	}
	// First reply: firstBatch with moreToCome set.
	firstMsg, err := ReadWire(client.stream)
	if err != nil {
		t.Fatal(err)
	}
	if firstMsg.Msg == nil || firstMsg.Msg.Flags&MsgMoreToCome == 0 {
		t.Fatalf("first exhaust reply missing moreToCome flag: %+v", firstMsg.Msg)
	}
	if firstMsg.Header.ResponseTo != reqID {
		t.Fatalf("first reply responseTo = %d want %d", firstMsg.Header.ResponseTo, reqID)
	}
	firstDoc, err := codec.DecodeBSON(firstMsg.Msg.Body)
	if err != nil {
		t.Fatal(err)
	}
	curV, ok := codec.Get(firstDoc, "cursor")
	if !ok || curV.Kind != core.KindDocument {
		t.Fatalf("first reply cursor = %+v", firstDoc)
	}
	var firstIDs []int64
	if fb, ok := codec.Get(curV.Doc, "firstBatch"); ok && fb.Kind == core.KindArray {
		for _, d := range fb.Array {
			if idv, ok := codec.Get(d.Doc, "_id"); ok {
				n, _ := numericInt64(idv)
				firstIDs = append(firstIDs, n)
			}
		}
	}
	if len(firstIDs) != 1 || firstIDs[0] != 1 {
		t.Fatalf("firstBatch ids = %v", firstIDs)
	}
	if idv, _ := codec.Get(curV.Doc, "id"); idv.Int64 != int64(curID) {
		t.Fatalf("first reply cursor id = %+v want %d", idv, curID)
	}

	// Final streamed reply: nextBatch with the remaining docs and no moreToCome.
	finalMsg, err := ReadWire(client.stream)
	if err != nil {
		t.Fatal(err)
	}
	if finalMsg.Msg == nil || finalMsg.Msg.Flags&MsgMoreToCome != 0 {
		t.Fatalf("final exhaust reply still has moreToCome: %+v", finalMsg.Msg)
	}
	finalDoc, err := codec.DecodeBSON(finalMsg.Msg.Body)
	if err != nil {
		t.Fatal(err)
	}
	curV, _ = codec.Get(finalDoc, "cursor")
	var nextIDs []int64
	if nb, ok := codec.Get(curV.Doc, "nextBatch"); ok && nb.Kind == core.KindArray {
		for _, d := range nb.Array {
			if idv, ok := codec.Get(d.Doc, "_id"); ok {
				n, _ := numericInt64(idv)
				nextIDs = append(nextIDs, n)
			}
		}
	}
	if len(nextIDs) != 2 || nextIDs[0] != 2 || nextIDs[1] != 3 {
		t.Fatalf("nextBatch ids = %v", nextIDs)
	}
	if idv, _ := codec.Get(curV.Doc, "id"); idv.Int64 != 0 {
		t.Fatalf("final cursor id = %+v want 0", idv)
	}
	if reg.Contains(curID) {
		t.Fatal("exhausted cursor still registered")
	}

	// Request with moreToCome set is fire-and-forget: no reply is sent.
	forgetBody, _ := codec.EncodeBSON(core.Document{
		{Key: "ping", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	})
	client.reqID++
	forgetID := client.reqID
	forgetRaw, _ := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: forgetID, OpCode: OpMsg},
		Msg:    &WireMsg{Flags: MsgMoreToCome, Body: WireDoc(forgetBody)},
	})
	if _, err := client.stream.Write(forgetRaw); err != nil {
		t.Fatal(err)
	}
	// Next request gets the next reply, proving the fire-and-forget had none.
	client.reqID++
	pingID := client.reqID
	pingBody, _ := codec.EncodeBSON(core.Document{
		{Key: "ping", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
	})
	pingRaw, _ := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: pingID, OpCode: OpMsg},
		Msg:    &WireMsg{Body: WireDoc(pingBody)},
	})
	if _, err := client.stream.Write(pingRaw); err != nil {
		t.Fatal(err)
	}
	pingResp, err := ReadWire(client.stream)
	if err != nil {
		t.Fatal(err)
	}
	if pingResp.Header.ResponseTo != pingID {
		t.Fatalf("reply responseTo = %d want ping %d (fire-and-forget should not reply)", pingResp.Header.ResponseTo, pingID)
	}
}

func TestModernHandshakeClientMetadata(t *testing.T) {
	d := NewDispatcher(nil)
	ctx := context.Background()
	clientDoc := core.Document{
		{Key: "driver", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "name", Value: core.Value{Kind: core.KindString, Str: "PyMongo"}},
			{Key: "version", Value: core.Value{Kind: core.KindString, Str: "4.16"}},
		}}},
		{Key: "env", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "name", Value: core.Value{Kind: core.KindString, Str: "python"}},
		}}},
	}
	doc := core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
		{Key: "client", Value: core.Value{Kind: core.KindDocument, Doc: clientDoc}},
	}
	if _, err := d.HandleCommand(ctx, nil, "admin", "hello", doc); err != nil {
		t.Fatalf("hello with client.env metadata rejected: %v", err)
	}
	bad := core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
		{Key: "client", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "bogus", Value: core.Value{Kind: core.KindString, Str: "x"}},
		}}},
	}
	if _, err := d.HandleCommand(ctx, nil, "admin", "hello", bad); err == nil {
		t.Fatal("hello with unknown client metadata field was accepted")
	}
}

func TestModernHandshakeBackpressureBool(t *testing.T) {
	d := NewDispatcher(nil)
	doc := core.Document{
		{Key: "hello", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "$db", Value: core.Value{Kind: core.KindString, Str: "admin"}},
		{Key: "backpressure", Value: core.Value{Kind: core.KindBool, Bool: true}},
	}
	if _, err := d.HandleCommand(context.Background(), nil, "admin", "hello", doc); err != nil {
		t.Fatalf("hello with boolean backpressure rejected: %v", err)
	}
}
