package protocol

import (
	"context"
	"crypto/pbkdf2"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type mongoTestCall struct {
	DB   string
	Cmd  string
	Args core.Document
	Sess *Session
}

type mongoFakeEngine struct {
	mu      sync.Mutex
	calls   []mongoTestCall
	handler func(ctx context.Context, sess *Session, db, cmd string, args core.Document) (core.Document, error)
}

func (e *mongoFakeEngine) RunCommand(ctx context.Context, sess *Session, db, cmd string, args wireDoc) (wireDoc, error) {
	doc, err := codec.DecodeBSON(args)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.calls = append(e.calls, mongoTestCall{DB: db, Cmd: cmd, Args: doc, Sess: sess})
	h := e.handler
	e.mu.Unlock()
	var reply core.Document
	if h != nil {
		reply, err = h(ctx, sess, db, cmd, doc)
		if err != nil {
			return nil, err
		}
	} else {
		reply = core.Document{
			{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
			{Key: "command", Value: core.Value{Kind: core.KindString, Str: cmd}},
			{Key: "db", Value: core.Value{Kind: core.KindString, Str: db}},
		}
	}
	b, err := codec.EncodeBSON(reply)
	if err != nil {
		return nil, err
	}
	return WireDoc(b), nil
}

func (e *mongoFakeEngine) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.calls)
}

func (e *mongoFakeEngine) lastCall() mongoTestCall {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.calls) == 0 {
		return mongoTestCall{}
	}
	return e.calls[len(e.calls)-1]
}

type mongoTestClient struct {
	t      testing.TB
	stream Stream
	reqID  int32
	errCh  chan error
	cancel context.CancelFunc
}

func newMongoTestClient(t testing.TB, cfg MongoConfig) *mongoTestClient {
	t.Helper()
	srvStream, cliStream := NewPipePair()
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- ServeMongoConnection(ctx, srvStream, cfg)
	}()
	return &mongoTestClient{t: t, stream: cliStream, errCh: errCh, cancel: cancel}
}

func (c *mongoTestClient) close() error {
	_ = c.stream.Close()
	c.cancel()
	select {
	case err := <-c.errCh:
		return err
	case <-time.After(2 * time.Second):
		return errors.New("server did not exit")
	}
}

func (c *mongoTestClient) sendRaw(raw []byte) WireMessage {
	c.t.Helper()
	if _, err := c.stream.Write(raw); err != nil {
		c.t.Fatalf("write wire: %v", err)
	}
	msg, err := ReadWire(c.stream)
	if err != nil {
		c.t.Fatalf("read wire: %v", err)
	}
	return msg
}

func (c *mongoTestClient) buildMsg(doc core.Document, seqs ...WireSequence) []byte {
	c.t.Helper()
	body, err := codec.EncodeBSON(doc)
	if err != nil {
		c.t.Fatalf("encode BSON: %v", err)
	}
	c.reqID++
	raw, err := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: c.reqID, OpCode: OpMsg},
		Msg:    &WireMsg{Body: WireDoc(body), Sequences: seqs},
	})
	if err != nil {
		c.t.Fatalf("encode wire: %v", err)
	}
	return raw
}

func (c *mongoTestClient) decodeReplyDoc(m WireMessage) core.Document {
	c.t.Helper()
	if m.Header.OpCode == OpCompressed {
		comp := m.Compressed
		algo, err := CompressorFromID(comp.CompressorID)
		if err != nil {
			c.t.Fatalf("decompress algo: %v", err)
		}
		body, err := Decompress(algo, comp.Body, int(comp.UncompressedSize))
		if err != nil {
			c.t.Fatalf("decompress: %v", err)
		}
		if comp.OriginalOpcode == OpMsg {
			// OP_MSG body = flags(4) | kind(1) | doc
			if len(body) < 5 || body[4] != 0 {
				c.t.Fatalf("bad compressed OP_MSG body")
			}
			doc, err := codec.DecodeBSON(body[5:])
			if err != nil {
				c.t.Fatalf("decode compressed OP_MSG doc: %v", err)
			}
			return doc
		}
		if comp.OriginalOpcode == OpReply {
			if len(body) < 25 {
				c.t.Fatalf("short compressed OP_REPLY")
			}
			doc, err := codec.DecodeBSON(body[20:])
			if err != nil {
				c.t.Fatalf("decode compressed OP_REPLY doc: %v", err)
			}
			return doc
		}
		c.t.Fatalf("unexpected compressed opcode %d", comp.OriginalOpcode)
	}
	switch m.Header.OpCode {
	case OpMsg:
		doc, err := codec.DecodeBSON(m.Msg.Body)
		if err != nil {
			c.t.Fatalf("decode reply BSON: %v", err)
		}
		return doc
	case OpReply:
		if len(m.Reply.Documents) == 0 {
			c.t.Fatalf("empty OP_REPLY")
		}
		doc, err := codec.DecodeBSON(m.Reply.Documents[0])
		if err != nil {
			c.t.Fatalf("decode OP_REPLY BSON: %v", err)
		}
		return doc
	default:
		c.t.Fatalf("unexpected reply opcode %d", m.Header.OpCode)
		return nil
	}
}

func (c *mongoTestClient) command(doc core.Document) (core.Document, WireMessage) {
	c.t.Helper()
	msg := c.sendRaw(c.buildMsg(doc))
	return c.decodeReplyDoc(msg), msg
}

func mongoTestStr(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }
func mongoTestInt(n int32) core.Value  { return core.Value{Kind: core.KindInt32, Int32: n} }
func mongoTestDoc(d core.Document) core.Value {
	return core.Value{Kind: core.KindDocument, Doc: d}
}

func TestMongoConnectionHandshakeLegacyAndCRUD(t *testing.T) {
	engine := &mongoFakeEngine{}
	client := newMongoTestClient(t, MongoConfig{Engine: engine})
	defer client.close()

	// Modern OP_MSG hello handshake.
	reply, msg := client.command(core.Document{
		{Key: "hello", Value: mongoTestInt(1)},
		{Key: "helloOk", Value: core.Value{Kind: core.KindBool, Bool: true}},
		{Key: "saslSupportedMechs", Value: mongoTestStr("admin.user")},
		{Key: "$db", Value: mongoTestStr("admin")},
	})
	if msg.Header.OpCode != OpMsg {
		t.Fatalf("hello reply opcode = %d", msg.Header.OpCode)
	}
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		t.Fatalf("hello ok = %+v", v)
	}
	if v, _ := codec.Get(reply, "helloOk"); v.Kind != core.KindBool || !v.Bool {
		t.Fatalf("helloOk missing: %+v", reply)
	}
	if v, _ := codec.Get(reply, "isWritablePrimary"); v.Kind != core.KindBool || !v.Bool {
		t.Fatalf("isWritablePrimary missing")
	}
	for _, key := range []string{"maxBsonObjectSize", "maxMessageSizeBytes", "maxWriteBatchSize", "logicalSessionTimeoutMinutes", "minWireVersion", "maxWireVersion"} {
		if _, ok := codec.Get(reply, key); !ok {
			t.Errorf("hello missing %s", key)
		}
	}
	if v, ok := codec.Get(reply, "saslSupportedMechs"); !ok || v.Kind != core.KindArray || len(v.Array) == 0 || v.Array[0].Str != "SCRAM-SHA-256" {
		t.Fatalf("saslSupportedMechs = %+v", v)
	}
	if engine.callCount() != 0 {
		t.Fatalf("hello should not hit engine")
	}

	// buildInfo / getParameter / ping are local commands.
	if bi, _ := client.command(core.Document{{Key: "buildInfo", Value: mongoTestInt(1)}, {Key: "$db", Value: mongoTestStr("admin")}}); bi[0].Key != "version" {
		t.Fatalf("buildInfo reply unexpected: %+v", bi)
	}
	gpDoc := core.Document{{Key: "getParameter", Value: mongoTestInt(1)}, {Key: "featureCompatibilityVersion", Value: mongoTestInt(1)}, {Key: "$db", Value: mongoTestStr("admin")}}
	if gp, _ := client.command(gpDoc); gp[0].Key != "featureCompatibilityVersion" {
		t.Fatalf("getParameter reply unexpected: %+v", gp)
	}
	if p, _ := client.command(core.Document{{Key: "ping", Value: mongoTestInt(1)}, {Key: "$db", Value: mongoTestStr("admin")}}); p[0].Key != "ok" {
		t.Fatalf("ping reply unexpected: %+v", p)
	}

	// Folder CRUD command routed through Engine seam with document sequences.
	seqDoc, _ := codec.EncodeBSON(core.Document{{Key: "x", Value: mongoTestInt(7)}})
	reply, _ = client.commandWithSeq(core.Document{
		{Key: "insert", Value: mongoTestStr("widgets")},
		{Key: "$db", Value: mongoTestStr("shop")},
	}, WireSequence{Identifier: "documents", Documents: []WireDoc{WireDoc(seqDoc)}})
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		t.Fatalf("insert reply = %+v", reply)
	}
	last := engine.lastCall()
	if last.Cmd != "insert" || last.DB != "shop" {
		t.Fatalf("engine saw cmd=%q db=%q", last.Cmd, last.DB)
	}
	docsVal, ok := codec.Get(last.Args, "documents")
	if !ok || docsVal.Kind != core.KindArray || len(docsVal.Array) != 1 {
		t.Fatalf("document sequence was not merged into engine args: %+v", last.Args)
	}

	// Legacy OP_QUERY isMaster handshake supported and answered with OP_REPLY.
	c := newMongoTestClient(t, MongoConfig{Engine: engine})
	defer c.close()
	qdoc, _ := codec.EncodeBSON(core.Document{{Key: "ismaster", Value: mongoTestInt(1)}})
	c.reqID = 42
	raw, err := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: 42, OpCode: OpQuery},
		Query:  &WireQuery{Collection: "admin.$cmd", Return: -1, Query: WireDoc(qdoc)},
	})
	if err != nil {
		t.Fatal(err)
	}
	legacyMsg := c.sendRaw(raw)
	if legacyMsg.Header.OpCode != OpReply {
		t.Fatalf("legacy reply opcode = %d", legacyMsg.Header.OpCode)
	}
	legacyReply := c.decodeReplyDoc(legacyMsg)
	if v, _ := codec.Get(legacyReply, "ismaster"); v.Kind != core.KindBool || !v.Bool {
		t.Fatalf("legacy ismaster reply = %+v", legacyReply)
	}
	// Legacy OP_QUERY for unsupported data command returns 115.
	qdoc2, _ := codec.EncodeBSON(core.Document{{Key: "find", Value: mongoTestStr("c")}, {Key: "$db", Value: mongoTestStr("admin")}})
	raw2, _ := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: 43, OpCode: OpQuery},
		Query:  &WireQuery{Collection: "admin.$cmd", Return: -1, Query: WireDoc(qdoc2)},
	})
	unsup := c.decodeReplyDoc(c.sendRaw(raw2))
	if code, _ := codec.Get(unsup, "code"); code.Kind != core.KindInt32 || code.Int32 != CodeUnsupportedOpQueryCommand {
		t.Fatalf("legacy unsupported find code = %+v reply=%+v", code, unsup)
	}
}

// commandWithSeq is command() with OP_MSG document sequences.
func (c *mongoTestClient) commandWithSeq(doc core.Document, seqs ...WireSequence) (core.Document, WireMessage) {
	c.t.Helper()
	msg := c.sendRaw(c.buildMsg(doc, seqs...))
	return c.decodeReplyDoc(msg), msg
}

func mongoTestSCRAM(t testing.TB, c *mongoTestClient, user, password string, good bool) core.Document {
	t.Helper()
	salt := []byte("0123456789abcdef")
	clientNonce := "testClientNonce123"
	first := "n,,n=" + user + ",r=" + clientNonce
	payload := []byte(first)
	reply, _ := c.command(core.Document{
		{Key: "saslStart", Value: mongoTestInt(1)},
		{Key: "mechanism", Value: mongoTestStr("SCRAM-SHA-256")},
		{Key: "payload", Value: core.Value{Kind: core.KindBinary, Bytes: payload, Subtype: 0}},
		{Key: "$db", Value: mongoTestStr("admin")},
	})
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		return reply
	}
	sfVal, _ := codec.Get(reply, "payload")
	serverFirst := string(sfVal.Bytes)
	comma := -1
	for i := 0; i < len(serverFirst); i++ {
		if serverFirst[i] == ',' {
			comma = i
			break
		}
	}
	if comma < 0 {
		t.Fatalf("bad server-first %q", serverFirst)
	}
	combined := serverFirst[len("r="):comma]
	withoutProof := "c=biws,r=" + combined
	authMessage := "n=" + user + ",r=" + clientNonce + "," + serverFirst + "," + withoutProof
	proof := "AAAA"
	if good {
		proof, _, _ = clientProof(password, salt, 4096, authMessage)
	}
	reply2, _ := c.command(core.Document{
		{Key: "saslContinue", Value: mongoTestInt(1)},
		{Key: "conversationId", Value: mongoTestInt(1)},
		{Key: "payload", Value: core.Value{Kind: core.KindBinary, Bytes: []byte(withoutProof + ",p=" + proof), Subtype: 0}},
		{Key: "$db", Value: mongoTestStr("admin")},
	})
	return reply2
}

func TestMongoConnectionSCRAMAuthAndGate(t *testing.T) {
	salt := []byte("0123456789abcdef")
	creds, err := deriveTestSCRAM("secret", salt, 4096)
	if err != nil {
		t.Fatal(err)
	}
	lookup := func(username, source string) (SCRAMCredential, bool, error) {
		if username != "alice" || source != "admin" {
			return SCRAMCredential{}, false, nil
		}
		return creds, true, nil
	}
	engine := &mongoFakeEngine{}
	client := newMongoTestClient(t, MongoConfig{Engine: engine, Auth: &AuthConfig{Required: true, Lookup: lookup}})
	defer client.close()

	// Pre-auth find is rejected with Unauthorized (13).
	reply, _ := client.command(core.Document{{Key: "find", Value: mongoTestStr("c")}, {Key: "$db", Value: mongoTestStr("db")}})
	if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 != CodeUnauthorized {
		t.Fatalf("pre-auth find code = %+v reply=%+v", code, reply)
	}
	if engine.callCount() != 0 {
		t.Fatalf("engine called before auth")
	}
	// Failed SASL reports authentication failure (18).
	badClient := newMongoTestClient(t, MongoConfig{Engine: engine, Auth: &AuthConfig{Required: true, Lookup: lookup}})
	defer badClient.close()
	// Perform manual failed flow with wrong password.
	salt2 := []byte("0123456789abcdef")
	_ = salt2
	badReply := mongoTestSCRAM(t, badClient, "alice", "wrong", true)
	if code, ok := codec.Get(badReply, "code"); !ok || code.Kind != core.KindInt32 || code.Int32 != 18 {
		t.Fatalf("bad password reply = %+v", badReply)
	}
	// Successful SCRAM flow then command succeeds.
	okReply := mongoTestSCRAM(t, client, "alice", "secret", true)
	if v, _ := codec.Get(okReply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		t.Fatalf("saslContinue reply = %+v", okReply)
	}
	reply, _ = client.command(core.Document{{Key: "find", Value: mongoTestStr("c")}, {Key: "$db", Value: mongoTestStr("db")}})
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 || engine.callCount() != 1 {
		t.Fatalf("post-auth find = %+v calls=%d", reply, engine.callCount())
	}
}

func TestMongoConnectionCompressionNegotiation(t *testing.T) {
	engine := &mongoFakeEngine{}
	for _, algo := range []Compressor{CompZstd, CompSnappy, CompZlib} {
		client := newMongoTestClient(t, MongoConfig{Engine: engine})
		hello, _ := client.command(core.Document{
			{Key: "hello", Value: mongoTestInt(1)},
			{Key: "compression", Value: core.Value{Kind: core.KindArray, Array: []core.Value{mongoTestStr(algo.String())}}},
			{Key: "$db", Value: mongoTestStr("admin")},
		})
		compVal, ok := codec.Get(hello, "compression")
		if !ok || compVal.Kind != core.KindArray || len(compVal.Array) != 1 || compVal.Array[0].Str != algo.String() {
			t.Fatalf("%s negotiation reply = %+v", algo, hello)
		}
		// Send a genuinely compressed OP_MSG request and expect a compressed reply.
		body, _ := codec.EncodeBSON(core.Document{{Key: "find", Value: mongoTestStr("c")}, {Key: "$db", Value: mongoTestStr("db")}})
		inner, _ := EncodeWire(WireMessage{Header: WireHeader{RequestID: 7, OpCode: OpMsg}, Msg: &WireMsg{Body: WireDoc(body)}})
		innerBody := inner[WireHeaderSize:]
		compressed, err := Compress(algo, innerBody)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := EncodeWire(WireMessage{
			Header: WireHeader{RequestID: 7, OpCode: OpCompressed},
			Compressed: &WireCompressed{
				OriginalOpcode:   OpMsg,
				UncompressedSize: int32(len(innerBody)),
				CompressorID:     algo.ID(),
				Body:             compressed,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		client.reqID = 7
		msg := client.sendRaw(raw)
		if msg.Header.OpCode != OpCompressed {
			t.Fatalf("%s reply not compressed: opcode=%d", algo, msg.Header.OpCode)
		}
		if msg.Compressed.CompressorID != algo.ID() {
			t.Fatalf("%s reply compressor=%d", algo, msg.Compressed.CompressorID)
		}
		reply := client.decodeReplyDoc(msg)
		if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
			t.Fatalf("%s reply = %+v", algo, reply)
		}
		_ = client.close()
	}
	// Connection without compression gets plain OP_MSG reply.
	client := newMongoTestClient(t, MongoConfig{Engine: engine})
	defer client.close()
	client.command(core.Document{{Key: "hello", Value: mongoTestInt(1)}, {Key: "$db", Value: mongoTestStr("admin")}})
	_, msg := client.command(core.Document{{Key: "ping", Value: mongoTestInt(1)}, {Key: "$db", Value: mongoTestStr("admin")}})
	if msg.Header.OpCode != OpMsg {
		t.Fatalf("unexpected compressed reply without negotiation")
	}
}

func TestMongoConnectionMalformedPanicAndConcurrency(t *testing.T) {
	// Malformed frame: connection closes with error, no panic.
	srvStream, cliStream := NewPipePair()
	errCh := make(chan error, 1)
	go func() {
		errCh <- ServeMongoConnection(context.Background(), srvStream, MongoConfig{Engine: &mongoFakeEngine{}})
	}()
	bad, _ := EncodeWire(WireMessage{Header: WireHeader{RequestID: 1, OpCode: OpMsg}, Msg: &WireMsg{Body: WireDoc{5, 0, 0, 0, 0}}})
	bad[0] = 0xff // corrupt declared length to force malformed frame
	_, _ = cliStream.Write(bad)
	_ = cliStream.Close()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected malformed frame error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not close malformed connection")
	}

	// Panic inside Engine is recovered per connection and returns an error reply.
	panicEngine := &mongoFakeEngine{handler: func(ctx context.Context, sess *Session, db, cmd string, args core.Document) (core.Document, error) {
		if cmd == "find" {
			panic("engine exploded")
		}
		return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, nil
	}}
	client := newMongoTestClient(t, MongoConfig{Engine: panicEngine})
	reply, _ := client.command(core.Document{{Key: "find", Value: mongoTestStr("c")}, {Key: "$db", Value: mongoTestStr("db")}})
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 0 {
		t.Fatalf("panic reply = %+v", reply)
	}
	if code, _ := codec.Get(reply, "code"); code.Kind != core.KindInt32 || code.Int32 != CodeLocation1105 {
		t.Fatalf("panic code = %+v", code)
	}
	// Connection remains usable.
	reply, _ = client.command(core.Document{{Key: "ping", Value: mongoTestInt(1)}, {Key: "$db", Value: mongoTestStr("db")}})
	if v, _ := codec.Get(reply, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
		t.Fatalf("connection unusable after panic: %+v", reply)
	}
	_ = client.close()

	// Concurrent connections under -race.
	var wg sync.WaitGroup
	errC := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := newMongoTestClient(t, MongoConfig{Engine: &mongoFakeEngine{}})
			for j := 0; j < 5; j++ {
				r, _ := c.command(core.Document{{Key: "find", Value: mongoTestStr("c")}, {Key: "$db", Value: mongoTestStr("db")}})
				if v, _ := codec.Get(r, "ok"); v.Kind != core.KindDouble || v.Double != 1 {
					errC <- errors.New("concurrent command failed")
					break
				}
			}
			if err := c.close(); err != nil {
				errC <- err
			}
		}()
	}
	wg.Wait()
	close(errC)
	for err := range errC {
		t.Fatal(err)
	}
}

func TestMongoConnectionCloseKillsCursors(t *testing.T) {
	var captured *CursorRegistry
	var source *SliceSource
	engine := &mongoFakeEngine{}
	engine.handler = func(ctx context.Context, sess *Session, db, cmd string, args core.Document) (core.Document, error) {
		if cmd == "find" && captured != nil {
			source = NewSliceSource([][]byte{[]byte("{}")})
			id, err := captured.Open(source)
			if err != nil {
				return nil, err
			}
			return core.Document{
				{Key: "cursor", Value: mongoTestDoc(core.Document{
					{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: int64(id)}},
					{Key: "ns", Value: mongoTestStr("db.c")},
					{Key: "firstBatch", Value: core.Value{Kind: core.KindArray, Array: []core.Value{}}},
				})},
				{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
			}, nil
		}
		return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, nil
	}
	client := newMongoTestClient(t, MongoConfig{Engine: engine, OnSession: func(s *Session, cursors *CursorRegistry) {
		captured = cursors
	}})
	if _, _ = client.command(core.Document{{Key: "find", Value: mongoTestStr("c")}, {Key: "$db", Value: mongoTestStr("db")}}); source == nil {
		t.Fatal("cursor was not opened")
	}
	if captured.ActiveCount() != 1 {
		t.Fatalf("active cursors = %d", captured.ActiveCount())
	}
	_ = client.close()
	if !source.Closed() || captured.ActiveCount() != 0 {
		t.Fatalf("cursor not killed on connection close")
	}
}

// deriveTestSCRAM builds SCRAM-SHA-256 verifier keys for the test credential.
func deriveTestSCRAM(password string, salt []byte, iterations int) (SCRAMCredential, error) {
	salted, err := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	if err != nil {
		return SCRAMCredential{}, err
	}
	clientKey := hmacSHA256Bytes(salted, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	serverKey := hmacSHA256Bytes(salted, []byte("Server Key"))
	return SCRAMCredential{Salt: salt, Iterations: iterations, StoredKey: storedKey[:], ServerKey: serverKey}, nil
}

var _ = binary.LittleEndian
