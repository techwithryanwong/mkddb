package protocol

import (
	"context"
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type fakeEngineCall struct {
	Session *Session
	DB      string
	Cmd     string
	Args    core.Document
}

type fakeEngine struct {
	calls []fakeEngineCall
	fn    func(call fakeEngineCall) (core.Document, error)
}

func (f *fakeEngine) RunCommand(ctx context.Context, session *Session, db, cmd string, args wireDoc) (wireDoc, error) {
	doc, err := codec.DecodeBSON(args)
	if err != nil {
		return nil, err
	}
	call := fakeEngineCall{Session: session, DB: db, Cmd: cmd, Args: doc}
	f.calls = append(f.calls, call)
	if f.fn != nil {
		reply, err := f.fn(call)
		if err != nil {
			return nil, err
		}
		b, err := codec.EncodeBSON(reply)
		return WireDoc(b), err
	}
	reply := core.Document{
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
		{Key: "engineCmd", Value: core.Value{Kind: core.KindString, Str: cmd}},
		{Key: "engineDB", Value: core.Value{Kind: core.KindString, Str: db}},
	}
	b, err := codec.EncodeBSON(reply)
	return WireDoc(b), err
}

func mustDocJSON(t *testing.T, s string) core.Document {
	t.Helper()
	d, err := codec.FromJSON(s)
	if err != nil {
		t.Fatalf("bad test JSON %s: %v", s, err)
	}
	return d
}

func mustWireDoc(t *testing.T, d core.Document) WireDoc {
	t.Helper()
	b, err := codec.EncodeBSON(d)
	if err != nil {
		t.Fatal(err)
	}
	return WireDoc(b)
}

func decodeWireReply(t *testing.T, raw WireDoc) core.Document {
	t.Helper()
	d, err := codec.DecodeBSON(raw)
	if err != nil {
		t.Fatalf("decode reply: %v", err)
	}
	return d
}

func docValue(t *testing.T, d core.Document, key string) core.Value {
	t.Helper()
	v, ok := codec.Get(d, key)
	if !ok {
		t.Fatalf("missing field %q in %v", key, d)
	}
	return v
}

func testUUID(t *testing.T, seed byte) []byte {
	t.Helper()
	b := make([]byte, 16)
	for i := range b {
		b[i] = seed + byte(i)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return b
}

func lsidDoc(t *testing.T, seed byte) core.Document {
	return core.Document{{Key: "id", Value: core.Value{Kind: core.KindBinary, Bytes: testUUID(t, seed), Subtype: 4}}}
}

func TestDispatchHelloBuildInfoParametersAndPing(t *testing.T) {
	d := NewDispatcher(nil, WithHello(&HelloConfig{
		Version: "8.0.1-test", GitVersion: "abc123",
		SetName: "rs0", Me: "host1:27017", Primary: "host1:27017",
		Hosts: []string{"host1:27017", "host2:27017"},
	}))
	ctx := context.Background()

	// hello with sasl spec and compression negotiation.
	req := mustDocJSON(t, `{"hello":1,"helloOk":true,"saslSupportedMechs":"admin.user","compression":["zstd","bogus"],"$db":"admin"}`)
	reply, err := d.HandleCommand(ctx, nil, "admin", "hello", req)
	if err != nil {
		t.Fatal(err)
	}
	if okv := docValue(t, reply, "ok"); okv.Kind != core.KindDouble || okv.Double != 1 {
		t.Fatalf("hello ok = %+v", okv)
	}
	if v := docValue(t, reply, "isWritablePrimary"); v.Kind != core.KindBool || !v.Bool {
		t.Fatalf("isWritablePrimary = %+v", v)
	}
	if v := docValue(t, reply, "helloOk"); !v.Bool {
		t.Fatalf("helloOk = %+v", v)
	}
	if v := docValue(t, reply, "maxBsonObjectSize"); v.Kind != core.KindInt32 || int(v.Int32) != core.MaxDocumentBytes {
		t.Fatalf("maxBsonObjectSize = %+v", v)
	}
	if v := docValue(t, reply, "maxMessageSizeBytes"); int(v.Int32) != core.MaxMessageSizeBytes {
		t.Fatalf("maxMessageSizeBytes = %+v", v)
	}
	if v := docValue(t, reply, "maxWriteBatchSize"); int(v.Int32) != core.MaxWriteBatchSize {
		t.Fatalf("maxWriteBatchSize = %+v", v)
	}
	if v := docValue(t, reply, "logicalSessionTimeoutMinutes"); v.Kind != core.KindInt32 || v.Int32 != 30 {
		t.Fatalf("logicalSessionTimeoutMinutes = %+v", v)
	}
	if v := docValue(t, reply, "minWireVersion"); v.Int32 != MinWireVersion {
		t.Fatalf("minWireVersion = %+v", v)
	}
	if v := docValue(t, reply, "maxWireVersion"); v.Int32 != MaxWireVersion {
		t.Fatalf("maxWireVersion = %+v", v)
	}
	if v := docValue(t, reply, "saslSupportedMechs"); len(v.Array) != 1 || v.Array[0].Str != "SCRAM-SHA-256" {
		t.Fatalf("saslSupportedMechs = %+v", v)
	}
	if v := docValue(t, reply, "compression"); len(v.Array) != 1 || v.Array[0].Str != "zstd" {
		t.Fatalf("compression = %+v", v)
	}
	if v := docValue(t, reply, "setName"); v.Str != "rs0" {
		t.Fatalf("setName = %+v", v)
	}
	if v := docValue(t, reply, "hosts"); len(v.Array) != 2 {
		t.Fatalf("hosts = %+v", v)
	}

	// Legacy isMaster alias.
	legacy := mustDocJSON(t, `{"isMaster":1,"helloOk":true,"$db":"admin"}`)
	lreply, err := d.HandleCommand(ctx, nil, "admin", "isMaster", legacy)
	if err != nil {
		t.Fatal(err)
	}
	if v := docValue(t, lreply, "ismaster"); !v.Bool {
		t.Fatalf("ismaster = %+v", v)
	}

	// buildInfo / getParameter / ping / serverStatus.
	bi, err := d.HandleCommand(ctx, nil, "admin", "buildInfo", mustDocJSON(t, `{"buildInfo":1,"$db":"admin"}`))
	if err != nil {
		t.Fatal(err)
	}
	if v := docValue(t, bi, "version"); v.Str != "8.0.1-test" {
		t.Fatalf("buildInfo version = %+v", v)
	}
	if v := docValue(t, bi, "gitVersion"); v.Str != "abc123" {
		t.Fatalf("buildInfo gitVersion = %+v", v)
	}
	gp, err := d.HandleCommand(ctx, nil, "admin", "getParameter", mustDocJSON(t, `{"getParameter":1,"featureCompatibilityVersion":1,"authenticationMechanisms":1,"$db":"admin"}`))
	if err != nil {
		t.Fatal(err)
	}
	if v := docValue(t, gp, "featureCompatibilityVersion"); v.Kind != core.KindDocument {
		t.Fatalf("fCV = %+v", v)
	}
	if v := docValue(t, gp, "authenticationMechanisms"); len(v.Array) != 1 || v.Array[0].Str != "SCRAM-SHA-256" {
		t.Fatalf("auth mechs = %+v", v)
	}
	if v, ok := codec.Get(gp, "serverStatus"); ok {
		t.Fatalf("unexpected field %v", v)
	}
	gpa, err := d.HandleCommand(ctx, nil, "admin", "getParameter", mustDocJSON(t, `{"getParameter":"*","$db":"admin"}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"featureCompatibilityVersion", "authenticationMechanisms", "maxSessions", "logicalSessionRefreshMillis"} {
		docValue(t, gpa, key)
	}
	ping, err := d.HandleCommand(ctx, nil, "admin", "ping", mustDocJSON(t, `{"ping":1,"$db":"admin"}`))
	if err != nil {
		t.Fatal(err)
	}
	docValue(t, ping, "ok")
	ss, err := d.HandleCommand(ctx, nil, "admin", "serverStatus", mustDocJSON(t, `{"serverStatus":1,"connections":1,"$db":"admin"}`))
	if err != nil {
		t.Fatal(err)
	}
	if v := docValue(t, ss, "connections"); v.Kind != core.KindDocument {
		t.Fatalf("connections = %+v", v)
	}
}

func TestDispatchCRUDAndAdminForwardingTable(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		cmd   string
		db    string
		json  string
		check func(t *testing.T, req *Request, args core.Document)
		alias string
	}{
		{
			name: "find", cmd: "find", db: "app",
			json: `{"find":"users","filter":{"age":{"$gte":18}},"sort":{"age":-1},"projection":{"name":1},"skip":2,"limit":10,"batchSize":50,"allowDiskUse":true,"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.Find.Collection != "users" || req.Find.Skip != 2 || req.Find.Limit != 10 || req.Find.BatchSize == nil || *req.Find.BatchSize != 50 {
					t.Fatalf("find = %+v", req.Find)
				}
				if len(req.Find.Filter) != 1 || req.Find.Sort == nil || req.Find.Projection == nil {
					t.Fatalf("find clauses = %+v", req.Find)
				}
			},
		},
		{
			name: "insert with sequence", cmd: "insert", db: "app",
			json: `{"insert":"users","ordered":false,"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.Insert.Collection != "users" || req.Insert.Ordered || len(req.Insert.Documents) != 2 {
					t.Fatalf("insert = %+v", req.Insert)
				}
				if _, ok := codec.Get(args, "documents"); !ok {
					t.Fatalf("insert args missing merged documents: %v", args)
				}
			},
		},
		{
			name: "update", cmd: "update", db: "app",
			json: `{"update":"users","updates":[{"q":{"_id":1},"u":{"$set":{"x":2}},"multi":true,"upsert":true}],"ordered":true,"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.Update.Collection != "users" || len(req.Update.Updates) != 1 || !req.Update.Updates[0].Multi || !req.Update.Updates[0].Upsert {
					t.Fatalf("update = %+v", req.Update)
				}
			},
		},
		{
			name: "delete", cmd: "delete", db: "app",
			json: `{"delete":"users","deletes":[{"q":{"x":1},"limit":1}],"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.Delete.Collection != "users" || len(req.Delete.Deletes) != 1 || req.Delete.Deletes[0].Limit != 1 {
					t.Fatalf("delete = %+v", req.Delete)
				}
			},
		},
		{
			name: "findAndModify", cmd: "findAndModify", db: "app",
			json: `{"findAndModify":"users","query":{"_id":1},"update":{"$inc":{"n":1}},"new":true,"upsert":true,"fields":{"n":1},"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.FindAndModify.Collection != "users" || !req.FindAndModify.New || !req.FindAndModify.Upsert || req.FindAndModify.Fields == nil {
					t.Fatalf("findAndModify = %+v", req.FindAndModify)
				}
			},
		},
		{
			name: "count", cmd: "count", db: "app",
			json: `{"count":"users","query":{"active":true},"skip":1,"limit":5,"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.Count.Collection != "users" || req.Count.Skip != 1 || req.Count.Limit != 5 {
					t.Fatalf("count = %+v", req.Count)
				}
			},
		},
		{
			name: "distinct", cmd: "distinct", db: "app",
			json: `{"distinct":"users","key":"role","query":{"active":true},"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.Distinct.Key != "role" || req.Distinct.Collection != "users" {
					t.Fatalf("distinct = %+v", req.Distinct)
				}
			},
		},
		{
			name: "aggregate", cmd: "aggregate", db: "app",
			json: `{"aggregate":"orders","pipeline":[{"$match":{"paid":true}},{"$group":{"_id":"$customer","n":{"$sum":1}}}],"cursor":{"batchSize":10},"allowDiskUse":true,"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.Aggregate.Collection != "orders" || len(req.Aggregate.Pipeline) != 2 || !req.Aggregate.HasCursor || req.Aggregate.AllowDiskUse == nil {
					t.Fatalf("aggregate = %+v", req.Aggregate)
				}
			},
		},
		{
			name: "createIndexes", cmd: "createIndexes", db: "app",
			json: `{"createIndexes":"users","indexes":[{"key":{"email":1},"name":"email_1","unique":true,"sparse":false},{"key":{"tags":1},"name":"tags_1","expireAfterSeconds":60}],"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if len(req.CreateIndexes.Indexes) != 2 || req.CreateIndexes.Indexes[0].Name != "email_1" || !req.CreateIndexes.Indexes[0].Unique || req.CreateIndexes.Indexes[1].ExpireAfter == nil || *req.CreateIndexes.Indexes[1].ExpireAfter != 60 {
					t.Fatalf("createIndexes = %+v", req.CreateIndexes)
				}
			},
		},
		{
			name: "dropIndexes", cmd: "dropIndexes", db: "app",
			json: `{"dropIndexes":"users","index":"email_1","$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.DropIndexes.Collection != "users" || req.DropIndexes.Index.Str != "email_1" {
					t.Fatalf("dropIndexes = %+v", req.DropIndexes)
				}
			},
		},
		{
			name: "listIndexes", cmd: "listIndexes", db: "app",
			json: `{"listIndexes":"users","cursor":{"batchSize":20},"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.ListIndexes.Collection != "users" || !req.ListIndexes.HasCursor {
					t.Fatalf("listIndexes = %+v", req.ListIndexes)
				}
			},
		},
		{
			name: "listCollections", cmd: "listCollections", db: "app",
			json: `{"listCollections":1,"filter":{"name":"users"},"nameOnly":true,"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if !req.ListCollections.NameOnly || len(req.ListCollections.Filter) != 1 {
					t.Fatalf("listCollections = %+v", req.ListCollections)
				}
			},
		},
		{
			name: "listDatabases", cmd: "listDatabases", db: "admin",
			json: `{"listDatabases":1,"nameOnly":true,"$db":"admin"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if !req.ListDatabases.NameOnly {
					t.Fatalf("listDatabases = %+v", req.ListDatabases)
				}
			},
		},
		{
			name: "drop", cmd: "drop", db: "app",
			json: `{"drop":"users","$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.Drop.Collection != "users" {
					t.Fatalf("drop = %+v", req.Drop)
				}
			},
		},
		{
			name: "create", cmd: "create", db: "app",
			json: `{"create":"events","capped":true,"size":1024,"max":10,"validator":{"x":{"$exists":true}},"validationLevel":"moderate","validationAction":"warn","$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.Create.Collection != "events" || !req.Create.Capped || req.Create.Size != 1024 || req.Create.Max != 10 || req.Create.Validator == nil || req.Create.ValidationLevel != "moderate" {
					t.Fatalf("create = %+v", req.Create)
				}
			},
		},
		{
			name: "collMod", cmd: "collMod", db: "app",
			json: `{"collMod":"users","index":{"name":"email_1","hidden":true},"validator":{"x":1},"$db":"app"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.CollMod.Collection != "users" || len(req.CollMod.Options) != 2 {
					t.Fatalf("collMod = %+v", req.CollMod)
				}
			},
		},
		{
			name: "renameCollection", cmd: "renameCollection", db: "admin",
			json: `{"renameCollection":"app.users","to":"app.users_old","dropTarget":true,"$db":"admin"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.RenameCollection.FromDB != "app" || req.RenameCollection.FromColl != "users" || req.RenameCollection.ToDB != "app" || req.RenameCollection.ToColl != "users_old" || !req.RenameCollection.DropTarget {
					t.Fatalf("renameCollection = %+v", req.RenameCollection)
				}
			},
		},
		{
			name: "bulkWrite", cmd: "bulkWrite", db: "admin",
			json: `{"bulkWrite":1,"nsInfo":[{"ns":"app.users"}],"ops":[{"insertOne":{"document":{"_id":1}}},{"updateOne":{"filter":{"_id":1},"update":{"$set":{"x":2}},"upsert":true}},{"deleteMany":{"filter":{"x":2}}}],"ordered":false,"$db":"admin"}`,
			check: func(t *testing.T, req *Request, args core.Document) {
				if len(req.BulkWrite.Ops) != 3 || req.BulkWrite.Ops[0].Kind != "insertOne" || req.BulkWrite.Ops[1].Kind != "updateOne" || !req.BulkWrite.Ops[1].Upsert || req.BulkWrite.Ops[2].Kind != "deleteMany" || req.BulkWrite.Ordered {
					t.Fatalf("bulkWrite = %+v", req.BulkWrite)
				}
				if len(req.BulkWrite.Namespaces) != 1 || req.BulkWrite.Namespaces[0] != "app.users" {
					t.Fatalf("bulkWrite namespaces = %+v", req.BulkWrite.Namespaces)
				}
			},
		},
		{
			name: "commitTransaction", cmd: "commitTransaction", db: "app",
			json: fmt.Sprintf(`{"commitTransaction":1,"lsid":{"id":%s},"txnNumber":1,"autocommit":false,"$db":"app"}`, bsonBinJSON(t, testUUID(t, 9))),
			check: func(t *testing.T, req *Request, args core.Document) {
				if req.Transaction == nil || req.Transaction.Operation != "commitTransaction" {
					t.Fatalf("transaction = %+v", req.Transaction)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eng := &fakeEngine{}
			d := NewDispatcher(eng)
			doc := mustDocJSON(t, tc.json)
			parseDoc := doc
			var msg *WireMsg
			if tc.name == "insert with sequence" {
				docs := []WireDoc{
					mustWireDoc(t, mustDocJSON(t, `{"_id":1,"name":"a"}`)),
					mustWireDoc(t, mustDocJSON(t, `{"_id":2,"name":"b"}`)),
				}
				msg = &WireMsg{Body: mustWireDoc(t, doc), Sequences: []WireSequence{{Identifier: "documents", Documents: docs}}}
				replyRaw, err := d.Dispatch(ctx, nil, msg)
				if err != nil {
					t.Fatal(err)
				}
				reply := decodeWireReply(t, replyRaw)
				if v := docValue(t, reply, "engineCmd"); v.Str != "insert" {
					t.Fatalf("reply = %v", reply)
				}
				seqVals := []core.Value{
					{Kind: core.KindDocument, Doc: mustDocJSON(t, `{"_id":1,"name":"a"}`)},
					{Kind: core.KindDocument, Doc: mustDocJSON(t, `{"_id":2,"name":"b"}`)},
				}
				parseDoc = append(append(core.Document(nil), doc...), core.Field{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: seqVals}})
			} else {
				reply, err := d.HandleCommand(ctx, nil, tc.db, tc.name, doc)
				if err != nil {
					t.Fatalf("handle: %v", err)
				}
				if v := docValue(t, reply, "engineCmd"); v.Str != tc.cmd {
					t.Fatalf("engine cmd = %q want %q", v.Str, tc.cmd)
				}
				if v := docValue(t, reply, "engineDB"); v.Str != tc.db {
					t.Fatalf("engine db = %q want %q", v.Str, tc.db)
				}
			}
			if len(eng.calls) != 1 {
				t.Fatalf("engine calls = %d want 1", len(eng.calls))
			}
			call := eng.calls[0]
			if call.Cmd != tc.cmd || call.DB != tc.db {
				t.Fatalf("call = %+v", call)
			}
			if _, ok := codec.Get(call.Args, "$db"); ok {
				t.Fatalf("engine args must not include $db: %v", call.Args)
			}
			req, err := d.Parse(tc.db, parseDoc)
			if err != nil {
				t.Fatal(err)
			}
			if tc.check != nil {
				tc.check(t, req, call.Args)
			}
		})
	}
}

func bsonBinJSON(t *testing.T, b []byte) string {
	// codec JSON doesn't need hex encoding; construct directly for JSON literal.
	t.Helper()
	return fmt.Sprintf(`{"$binary":{"base64":"%s","subType":"04"}}`, base64Std(b))
}

func base64Std(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func TestDispatchUnknownAndMalformedCommandErrors(t *testing.T) {
	ctx := context.Background()
	d := NewDispatcher(nil)
	// Unknown command returns code 59 both directly and on wire.
	_, err := d.Parse("app", mustDocJSON(t, `{"totallyUnknown":1,"$db":"app"}`))
	if err == nil {
		t.Fatal("expected unknown command error")
	}
	if code, name, _ := MapError(err); code != CodeCommandNotFound || name != "CommandNotFound" {
		t.Fatalf("unknown command map = %d %s", code, name)
	}
	replyRaw, err := d.Dispatch(ctx, nil, &WireMsg{Body: mustWireDoc(t, mustDocJSON(t, `{"notACommand":1,"$db":"app"}`))})
	if err != nil {
		t.Fatal(err)
	}
	reply := decodeWireReply(t, replyRaw)
	if v := docValue(t, reply, "code"); v.Int32 != CodeCommandNotFound {
		t.Fatalf("wire unknown code = %+v", v)
	}
	if v := docValue(t, reply, "ok"); v.Kind != core.KindDouble || v.Double != 0 {
		t.Fatalf("wire unknown ok = %+v", v)
	}

	bad := []struct {
		name string
		json string
		code int
	}{
		{"empty doc", ``, CodeFailedToParse},
		{"missing find collection", `{"find":1,"$db":"app"}`, CodeTypeMismatch},
		{"missing documents", `{"insert":"c","$db":"app"}`, CodeFailedToParse},
		{"empty documents", `{"insert":"c","documents":[],"$db":"app"}`, CodeBadValue},
		{"unknown find option", `{"find":"c","bogus":1,"$db":"app"}`, CodeBadValue},
		{"bad skip type", `{"find":"c","skip":"1","$db":"app"}`, CodeTypeMismatch},
		{"negative skip", `{"find":"c","skip":-1,"$db":"app"}`, CodeBadValue},
		{"bad sort value", `{"find":"c","sort":{"a":2},"$db":"app"}`, CodeBadValue},
		{"update missing q", `{"update":"c","updates":[{"u":{"$set":{"a":1}}}],"$db":"app"}`, CodeFailedToParse},
		{"update unknown stmt field", `{"update":"c","updates":[{"q":{},"u":{"$set":{"a":1}},"bogus":1}],"$db":"app"}`, CodeBadValue},
		{"delete bad limit", `{"delete":"c","deletes":[{"q":{},"limit":2}],"$db":"app"}`, CodeBadValue},
		{"delete unknown option", `{"delete":"c","deletes":[{"q":{},"limit":1}],"bogus":1,"$db":"app"}`, CodeBadValue},
		{"findAndModify neither", `{"findAndModify":"c","query":{},"$db":"app"}`, CodeBadValue},
		{"findAndModify both", `{"findAndModify":"c","remove":true,"update":{"$set":{"a":1}},"$db":"app"}`, CodeBadValue},
		{"getMore missing collection", `{"getMore":5,"$db":"app"}`, CodeFailedToParse},
		{"getMore bad id", `{"getMore":0,"collection":"c","$db":"app"}`, CodeBadValue},
		{"killCursors bad type", `{"killCursors":"c","cursors":"x","$db":"app"}`, CodeTypeMismatch},
		{"distinct bad key", `{"distinct":"c","key":"$bad","$db":"app"}`, CodeBadValue},
		{"aggregate bad stage", `{"aggregate":"c","pipeline":[{"match":{}}],"$db":"app"}`, CodeBadValue},
		{"aggregate empty stage", `{"aggregate":"c","pipeline":[{}],"$db":"app"}`, CodeBadValue},
		{"createIndexes missing name", `{"createIndexes":"c","indexes":[{"key":{"a":1}}],"$db":"app"}`, CodeFailedToParse},
		{"createIndexes bad key", `{"createIndexes":"c","indexes":[{"key":{"a":2},"name":"a_1"}],"$db":"app"}`, CodeBadValue},
		{"createIndexes unknown", `{"createIndexes":"c","indexes":[{"key":{"a":1},"name":"a_1","bogus":1}],"$db":"app"}`, CodeBadValue},
		{"dropIndexes missing index", `{"dropIndexes":"c","$db":"app"}`, CodeFailedToParse},
		{"listCollections bad value", `{"listCollections":2,"$db":"app"}`, CodeBadValue},
		{"create capped no size", `{"create":"c","capped":true,"$db":"app"}`, CodeBadValue},
		{"collMod empty", `{"collMod":"c","$db":"app"}`, CodeBadValue},
		{"collMod unknown", `{"collMod":"c","bogus":1,"$db":"app"}`, CodeBadValue},
		{"rename bad from", `{"renameCollection":"nodot","to":"app.b","$db":"admin"}`, CodeBadValue},
		{"bulkWrite bad value", `{"bulkWrite":2,"nsInfo":[{"ns":"a.b"}],"ops":[{"deleteOne":{"filter":{}}}],"$db":"admin"}`, CodeBadValue},
		{"bulkWrite missing ns", `{"bulkWrite":1,"ops":[{"deleteOne":{"filter":{}}}],"$db":"admin"}`, CodeFailedToParse},
		{"bulkWrite unknown op", `{"bulkWrite":1,"nsInfo":[{"ns":"a.b"}],"ops":[{"noop":{}}],"$db":"admin"}`, CodeBadValue},
		{"transaction missing txnNumber", `{"commitTransaction":1,"$db":"app"}`, CodeBadValue},
		{"bad lsid subtype", `{"insert":"c","documents":[{"_id":1}],"lsid":{"id":{"$binary":{"base64":"AAAAAAAAAAAAAAAAAAAAAA==","subType":"00"}}},"$db":"app"}`, CodeBadValue},
		{"txnNumber without lsid", `{"insert":"c","documents":[{"_id":1}],"txnNumber":1,"$db":"app"}`, CodeBadValue},
		{"startTransaction autocommit true", `{"insert":"c","documents":[{"_id":1}],"lsid":{"id":{"$binary":{"base64":"AAAAAAAAAAAAAAAAAAAAAA==","subType":"04"}}},"txnNumber":1,"autocommit":true,"startTransaction":true,"$db":"app"}`, CodeBadValue},
		{"bad writeConcern", `{"insert":"c","documents":[{"_id":1}],"writeConcern":{"w":"majority","j":true,"fsync":true},"$db":"app"}`, CodeBadValue},
		{"duplicate field", `{"find":"c","find":"d","$db":"app"}`, CodeBadValue},
		{"bad hello option", `{"hello":1,"bogus":1,"$db":"admin"}`, CodeBadValue},
		{"bad getParameter name", `{"getParameter":1,"bogus":1,"$db":"admin"}`, CodeBadValue},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			doc := core.Document{}
			if tc.json != "" {
				doc = mustDocJSON(t, tc.json)
			}
			_, err := d.Parse("app", doc)
			if err == nil {
				t.Fatal("expected error")
			}
			code, _, _ := MapError(err)
			if code != tc.code {
				t.Fatalf("code = %d want %d (err=%v)", code, tc.code, err)
			}
		})
	}
}

func TestDispatchGetMoreKillCursorsRouting(t *testing.T) {
	ctx := context.Background()
	reg := NewCursorRegistry(DefaultCursorConfig())
	d := NewDispatcher(nil, WithCursors(reg))
	docs := [][]byte{
		mustWireDoc(t, mustDocJSON(t, `{"_id":1}`)),
		mustWireDoc(t, mustDocJSON(t, `{"_id":2}`)),
		mustWireDoc(t, mustDocJSON(t, `{"_id":3}`)),
	}
	id, err := reg.Open(NewSliceSource(docs))
	if err != nil {
		t.Fatal(err)
	}
	getMore := func(batch int) core.Document {
		body := mustWireDoc(t, mustDocJSON(t, fmt.Sprintf(`{"getMore":%d,"collection":"users","batchSize":%d,"$db":"app"}`, int64(id), batch)))
		raw, err := d.Dispatch(ctx, nil, &WireMsg{Body: body})
		if err != nil {
			t.Fatal(err)
		}
		return decodeWireReply(t, raw)
	}
	r1 := getMore(2)
	cur := docValue(t, r1, "cursor").Doc
	if got := docValue(t, cur, "id").Int64; got != int64(id) {
		t.Fatalf("first batch cursor id = %d want %d", got, id)
	}
	if got := docValue(t, cur, "ns").Str; got != "app.users" {
		t.Fatalf("ns = %q", got)
	}
	if batch := docValue(t, cur, "nextBatch").Array; len(batch) != 2 || batch[0].Doc[0].Value.Int32 != 1 {
		t.Fatalf("first batch = %+v", batch)
	}
	r2 := getMore(2)
	cur2 := docValue(t, r2, "cursor").Doc
	if batch := docValue(t, cur2, "nextBatch").Array; len(batch) != 1 {
		t.Fatalf("second batch = %+v", batch)
	}
	if got := docValue(t, cur2, "id").Int64; got != 0 {
		t.Fatalf("exhausted cursor id = %d want 0", got)
	}
	// Unknown cursor -> error 43.
	raw, err := d.Dispatch(ctx, nil, &WireMsg{Body: mustWireDoc(t, mustDocJSON(t, `{"getMore":99999,"collection":"users","$db":"app"}`))})
	if err != nil {
		t.Fatal(err)
	}
	er := decodeWireReply(t, raw)
	if v := docValue(t, er, "code"); v.Int32 != CodeCursorNotFound {
		t.Fatalf("unknown cursor code = %+v", v)
	}
	// killCursors reports killed and not found ids.
	openID, err := reg.Open(NewSliceSource(docs))
	if err != nil {
		t.Fatal(err)
	}
	killRaw, err := d.Dispatch(ctx, nil, &WireMsg{Body: mustWireDoc(t, mustDocJSON(t, fmt.Sprintf(`{"killCursors":"users","cursors":[%d,123456],"$db":"app"}`, int64(openID))))})
	if err != nil {
		t.Fatal(err)
	}
	kr := decodeWireReply(t, killRaw)
	if killed := docValue(t, kr, "cursorsKilled").Array; len(killed) != 1 || killed[0].Int64 != int64(openID) {
		t.Fatalf("killed = %+v", killed)
	}
	if nf := docValue(t, kr, "cursorsNotFound").Array; len(nf) != 1 || nf[0].Int64 != 123456 {
		t.Fatalf("notFound = %+v", nf)
	}
}

func TestDispatchSessionsAndRetryableWrites(t *testing.T) {
	ctx := context.Background()
	eng := &fakeEngine{}
	sm := NewSessionManager(30 * 60 * 1e9)
	d := NewDispatcher(eng, WithSessions(sm))
	idJSON := bsonBinJSON(t, testUUID(t, 33))
	doc1 := mustDocJSON(t, fmt.Sprintf(`{"insert":"c","documents":[{"_id":1}],"lsid":{"id":%s},"txnNumber":1,"$db":"app"}`, idJSON))
	doc2 := mustDocJSON(t, fmt.Sprintf(`{"insert":"c","documents":[{"_id":2}],"lsid":{"id":%s},"txnNumber":1,"$db":"app"}`, idJSON))
	doc3 := mustDocJSON(t, fmt.Sprintf(`{"insert":"c","documents":[{"_id":3}],"lsid":{"id":%s},"txnNumber":2,"$db":"app"}`, idJSON))
	r1, err := d.HandleCommand(ctx, nil, "app", "insert", doc1)
	if err != nil {
		t.Fatal(err)
	}
	if len(eng.calls) != 1 {
		t.Fatalf("calls = %d", len(eng.calls))
	}
	// Same lsid+txnNumber replays cached result without re-executing.
	r2, err := d.HandleCommand(ctx, nil, "app", "insert", doc2)
	if err != nil {
		t.Fatal(err)
	}
	if len(eng.calls) != 1 {
		t.Fatalf("retry executed engine again: %d calls", len(eng.calls))
	}
	if len(r1) != len(r2) {
		t.Fatalf("retry reply differs: %v vs %v", r1, r2)
	}
	// New txnNumber executes.
	if _, err := d.HandleCommand(ctx, nil, "app", "insert", doc3); err != nil {
		t.Fatal(err)
	}
	if len(eng.calls) != 2 {
		t.Fatalf("new txnNumber calls = %d want 2", len(eng.calls))
	}
	// Old txnNumber returns error 251 NoSuchTransaction.
	_, err = d.HandleCommand(ctx, nil, "app", "insert", doc1)
	if err == nil {
		t.Fatal("expected stale txnNumber error")
	}
	if code, _, _ := MapError(err); code != CodeNoSuchTransaction {
		t.Fatalf("stale txn code = %d", code)
	}
	// endSessions removes the session from manager.
	if _, err := d.HandleCommand(ctx, nil, "app", "endSessions", mustDocJSON(t, fmt.Sprintf(`{"endSessions":[{"id":%s}],"$db":"admin"}`, idJSON))); err != nil {
		t.Fatal(err)
	}
}

func TestDispatchSaslStartContinueAndUnknownSequence(t *testing.T) {
	ctx := context.Background()
	salt := []byte("0123456789abcdef")
	lookup := makeLookup("pencil", salt, 4096)
	d := NewDispatcher(nil, WithSCRAMLookup(lookup))
	start := mustDocJSON(t, `{"saslStart":1,"mechanism":"SCRAM-SHA-256","payload":{"$binary":{"base64":"biwsbj11c2VyLHI9ck9wck5HZndFYmVSV2diTkVrcU8=","subType":"00"}},"$db":"admin"}`)
	reply, err := d.HandleCommand(ctx, &Session{}, "admin", "saslStart", start)
	if err != nil {
		t.Fatal(err)
	}
	if v := docValue(t, reply, "done"); v.Bool {
		t.Fatalf("saslStart done should be false")
	}
	if v := docValue(t, reply, "payload"); v.Kind != core.KindBinary || len(v.Bytes) == 0 {
		t.Fatalf("saslStart payload = %+v", v)
	}
	// Unknown mechanism rejected.
	if _, err := d.HandleCommand(ctx, &Session{}, "admin", "saslStart", mustDocJSON(t, `{"saslStart":1,"mechanism":"BOGUS","payload":{"$binary":{"base64":"","subType":"00"}},"$db":"admin"}`)); err == nil {
		t.Fatal("expected bad mechanism error")
	}
	// Duplicate document sequence rejected by Dispatch.
	body := mustWireDoc(t, mustDocJSON(t, `{"insert":"c","$db":"app"}`))
	msg := &WireMsg{Body: body, Sequences: []WireSequence{{Identifier: "documents", Documents: []WireDoc{mustWireDoc(t, mustDocJSON(t, `{"_id":1}`))}}, {Identifier: "documents", Documents: []WireDoc{mustWireDoc(t, mustDocJSON(t, `{"_id":2}`))}}}}
	if _, err := d.Dispatch(ctx, nil, msg); err == nil {
		t.Fatal("expected duplicate sequence error")
	}
}
