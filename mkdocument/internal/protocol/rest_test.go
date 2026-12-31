package protocol

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type restTestEngine struct {
	mu          sync.Mutex
	docs        map[string][]core.Document
	indexes     map[string][]core.Document
	changes     []core.Document
	calls       int
	lastArgs    core.Document
	lastCmd     string
	nextID      int
	changesDone bool
}

func newRestTestEngine() *restTestEngine {
	return &restTestEngine{docs: map[string][]core.Document{}, indexes: map[string][]core.Document{}}
}

func restTestStr(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }

func restTestKey(db, coll string) string { return db + "." + coll }

func (e *restTestEngine) addDoc(db, coll string, doc core.Document) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := codec.Get(doc, "_version"); !ok {
		doc = append(doc, core.Field{Key: "_version", Value: core.Value{Kind: core.KindInt64, Int64: 1}})
	}
	e.docs[restTestKey(db, coll)] = append(e.docs[restTestKey(db, coll)], doc)
}

func (e *restTestEngine) RunCommand(ctx context.Context, sess *Session, db, cmd string, args wireDoc) (wireDoc, error) {
	doc, err := codec.DecodeBSON(args)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	e.lastArgs = doc
	e.lastCmd = cmd
	okDoc := func(extra ...core.Field) core.Document {
		d := core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}
		return append(d, extra...)
	}
	switch cmd {
	case "find":
		coll := restTestStrArg(doc, "find")
		key := restTestKey(db, coll)
		all := e.docs[key]
		var out []core.Document
		filter := core.Document{}
		if fv, ok := codec.Get(doc, "filter"); ok && fv.Kind == core.KindDocument {
			filter = fv.Doc
		}
		for _, d := range all {
			if restTestMatch(d, filter) {
				out = append(out, d.Clone())
			}
		}
		vals := make([]core.Value, len(out))
		for i, d := range out {
			vals[i] = core.Value{Kind: core.KindDocument, Doc: d}
		}
		return restTestEncode(okDoc(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
			{Key: "ns", Value: restTestStr(key)},
			{Key: "firstBatch", Value: core.Value{Kind: core.KindArray, Array: vals}},
		}}}))
	case "insert":
		coll := restTestStrArg(doc, "insert")
		key := restTestKey(db, coll)
		var inserted []core.Value
		if dv, ok := codec.Get(doc, "documents"); ok && dv.Kind == core.KindArray {
			for _, item := range dv.Array {
				if item.Kind != core.KindDocument {
					continue
				}
				d := item.Doc.Clone()
				if _, ok := codec.Get(d, "_id"); !ok {
					e.nextID++
					d = append(core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: fmt.Sprintf("auto%d", e.nextID)}}}, d...)
				}
				if _, ok := codec.Get(d, "_version"); !ok {
					d = append(d, core.Field{Key: "_version", Value: core.Value{Kind: core.KindInt64, Int64: 1}})
				}
				// duplicate _id check
				for _, existing := range e.docs[key] {
					if id, ok := codec.Get(existing, "_id"); ok {
						if nid, ok := codec.Get(d, "_id"); ok && core.CompareBSON(id, nid) == 0 {
							return nil, core.Newf(core.KindDuplicateKey, "duplicate key")
						}
					}
				}
				e.docs[key] = append(e.docs[key], d)
				idv, _ := codec.Get(d, "_id")
				inserted = append(inserted, idv)
			}
		}
		return restTestEncode(okDoc(
			core.Field{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(len(inserted))}},
			core.Field{Key: "insertedIds", Value: core.Value{Kind: core.KindArray, Array: inserted}},
		))
	case "update":
		coll := restTestStrArg(doc, "update")
		key := restTestKey(db, coll)
		modified := int64(0)
		if uv, ok := codec.Get(doc, "updates"); ok && uv.Kind == core.KindArray {
			for _, item := range uv.Array {
				if item.Kind != core.KindDocument {
					continue
				}
				q := core.Document{}
				if qv, ok := codec.Get(item.Doc, "q"); ok && qv.Kind == core.KindDocument {
					q = qv.Doc
				}
				uVal, _ := codec.Get(item.Doc, "u")
				upsert := false
				if bv, ok := codec.Get(item.Doc, "upsert"); ok && bv.Kind == core.KindBool {
					upsert = bv.Bool
				}
				matched := false
				for i := range e.docs[key] {
					if !restTestMatch(e.docs[key][i], q) {
						continue
					}
					matched = true
					if uVal.Kind == core.KindDocument {
						e.docs[key][i] = restTestApplyUpdate(e.docs[key][i], uVal.Doc)
						modified++
					}
					break
				}
				if !matched && upsert && uVal.Kind == core.KindDocument {
					d := restTestApplyUpdate(core.Document{}, uVal.Doc)
					if _, ok := codec.Get(d, "_id"); !ok {
						if idv, ok := codec.Get(q, "_id"); ok {
							d = append(core.Document{{Key: "_id", Value: idv}}, d...)
						}
					}
					if _, ok := codec.Get(d, "_version"); !ok {
						d = append(d, core.Field{Key: "_version", Value: core.Value{Kind: core.KindInt64, Int64: 1}})
					}
					e.docs[key] = append(e.docs[key], d)
					modified++
				}
			}
		}
		return restTestEncode(okDoc(core.Field{Key: "modifiedCount", Value: core.Value{Kind: core.KindInt64, Int64: modified}}))
	case "delete":
		coll := restTestStrArg(doc, "delete")
		key := restTestKey(db, coll)
		deleted := int64(0)
		if dv, ok := codec.Get(doc, "deletes"); ok && dv.Kind == core.KindArray {
			for _, item := range dv.Array {
				if item.Kind != core.KindDocument {
					continue
				}
				q := core.Document{}
				if qv, ok := codec.Get(item.Doc, "q"); ok && qv.Kind == core.KindDocument {
					q = qv.Doc
				}
				kept := e.docs[key][:0]
				for _, d := range e.docs[key] {
					if restTestMatch(d, q) {
						deleted++
						continue
					}
					kept = append(kept, d)
				}
				e.docs[key] = kept
			}
		}
		return restTestEncode(okDoc(core.Field{Key: "deletedCount", Value: core.Value{Kind: core.KindInt64, Int64: deleted}}))
	case "aggregate":
		coll := restTestStrArg(doc, "aggregate")
		key := restTestKey(db, coll)
		out := make([]core.Value, 0, len(e.docs[key]))
		for _, d := range e.docs[key] {
			out = append(out, core.Value{Kind: core.KindDocument, Doc: d.Clone()})
		}
		return restTestEncode(okDoc(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
			{Key: "ns", Value: restTestStr(key)},
			{Key: "firstBatch", Value: core.Value{Kind: core.KindArray, Array: out}},
		}}}))
	case "listIndexes":
		coll := restTestStrArg(doc, "listIndexes")
		idx := e.indexes[restTestKey(db, coll)]
		if len(idx) == 0 {
			idx = []core.Document{core.Document{{Key: "name", Value: restTestStr("_id_")}}}
		}
		out := make([]core.Value, len(idx))
		for i, d := range idx {
			out[i] = core.Value{Kind: core.KindDocument, Doc: d.Clone()}
		}
		return restTestEncode(okDoc(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
			{Key: "firstBatch", Value: core.Value{Kind: core.KindArray, Array: out}},
		}}}))
	case "createIndexes":
		coll := restTestStrArg(doc, "createIndexes")
		key := restTestKey(db, coll)
		if iv, ok := codec.Get(doc, "indexes"); ok && iv.Kind == core.KindArray {
			for _, item := range iv.Array {
				if item.Kind == core.KindDocument {
					e.indexes[key] = append(e.indexes[key], item.Doc.Clone())
				}
			}
		}
		return restTestEncode(okDoc())
	case "dropIndexes":
		return restTestEncode(okDoc())
	case "listCollections":
		out := []core.Value{}
		seen := map[string]bool{}
		for k := range e.docs {
			if strings.HasPrefix(k, db+".") {
				name := strings.TrimPrefix(k, db+".")
				if !seen[name] {
					seen[name] = true
					out = append(out, core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "name", Value: restTestStr(name)}}})
				}
			}
		}
		return restTestEncode(okDoc(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
			{Key: "firstBatch", Value: core.Value{Kind: core.KindArray, Array: out}},
		}}}))
	case "create", "drop", "collStats":
		return restTestEncode(okDoc(core.Field{Key: "count", Value: core.Value{Kind: core.KindInt32, Int32: 1}}))
	case "changes":
		if len(e.changes) > 0 {
			ev := e.changes[0]
			e.changes = e.changes[1:]
			return restTestEncode(okDoc(
				core.Field{Key: "events", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindDocument, Doc: ev}}}},
				core.Field{Key: "nextToken", Value: restTestStr("tok2")},
				core.Field{Key: "done", Value: core.Value{Kind: core.KindBool, Bool: e.changesDone}},
			))
		}
		return restTestEncode(okDoc(
			core.Field{Key: "events", Value: core.Value{Kind: core.KindArray, Array: []core.Value{}}},
			core.Field{Key: "done", Value: core.Value{Kind: core.KindBool, Bool: e.changesDone}},
		))
	default:
		return nil, core.Newf(core.KindUnsupported, "unsupported test command %s", cmd)
	}
}

func restTestStrArg(doc core.Document, key string) string {
	v, ok := codec.Get(doc, key)
	if !ok || v.Kind != core.KindString {
		return ""
	}
	return v.Str
}

func restTestMatch(doc, filter core.Document) bool {
	for _, f := range filter {
		if f.Key == "$and" && f.Value.Kind == core.KindArray {
			for _, item := range f.Value.Array {
				if item.Kind == core.KindDocument && !restTestMatch(doc, item.Doc) {
					return false
				}
			}
			continue
		}
		v, ok := codec.Get(doc, f.Key)
		if !ok {
			return false
		}
		if f.Value.Kind == core.KindDocument && len(f.Value.Doc) > 0 && strings.HasPrefix(f.Value.Doc[0].Key, "$") {
			for _, op := range f.Value.Doc {
				switch op.Key {
				case "$gt":
					if core.CompareBSON(v, op.Value) <= 0 {
						return false
					}
				case "$gte":
					if core.CompareBSON(v, op.Value) < 0 {
						return false
					}
				case "$lt":
					if core.CompareBSON(v, op.Value) >= 0 {
						return false
					}
				case "$eq":
					if core.CompareBSON(v, op.Value) != 0 {
						return false
					}
				case "$in":
					found := false
					if op.Value.Kind == core.KindArray {
						for _, item := range op.Value.Array {
							if core.CompareBSON(v, item) == 0 {
								found = true
							}
						}
					}
					if !found {
						return false
					}
				}
			}
			continue
		}
		if core.CompareBSON(v, f.Value) != 0 {
			return false
		}
	}
	return true
}

func restTestApplyUpdate(doc, update core.Document) core.Document {
	if len(update) > 0 && !strings.HasPrefix(update[0].Key, "$") {
		// replacement document
		out := update.Clone()
		if idv, ok := codec.Get(doc, "_id"); ok {
			if _, has := codec.Get(out, "_id"); !has {
				out = append(core.Document{{Key: "_id", Value: idv}}, out...)
			}
		}
		out = restTestBumpVersion(out)
		return out
	}
	out := doc.Clone()
	for _, f := range update {
		switch f.Key {
		case "$set":
			if f.Value.Kind == core.KindDocument {
				for _, sf := range f.Value.Doc {
					out = restTestSet(out, sf.Key, sf.Value)
				}
			}
		case "$inc":
			if f.Value.Kind == core.KindDocument {
				for _, sf := range f.Value.Doc {
					cur, _ := codec.Get(out, sf.Key)
					var delta int64
					if cur.Kind == core.KindInt64 {
						delta = cur.Int64
					} else if cur.Kind == core.KindInt32 {
						delta = int64(cur.Int32)
					}
					var add int64
					if sf.Value.Kind == core.KindInt64 {
						add = sf.Value.Int64
					} else if sf.Value.Kind == core.KindInt32 {
						add = int64(sf.Value.Int32)
					}
					out = restTestSet(out, sf.Key, core.Value{Kind: core.KindInt64, Int64: delta + add})
				}
			}
		}
	}
	return restTestBumpVersion(out)
}

func restTestBumpVersion(doc core.Document) core.Document {
	v, _ := codec.Get(doc, "_version")
	var n int64 = 1
	if v.Kind == core.KindInt64 {
		n = v.Int64 + 1
	} else if v.Kind == core.KindInt32 {
		n = int64(v.Int32) + 1
	}
	return restTestSet(doc, "_version", core.Value{Kind: core.KindInt64, Int64: n})
}

func restTestSet(doc core.Document, key string, v core.Value) core.Document {
	for i := range doc {
		if doc[i].Key == key {
			doc[i].Value = v
			return doc
		}
	}
	return append(doc, core.Field{Key: key, Value: v})
}

func restTestEncode(doc core.Document) (wireDoc, error) {
	b, err := codec.EncodeBSON(doc)
	if err != nil {
		return nil, err
	}
	return wireDoc(b), nil
}

func restTestDo(t *testing.T, h http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func restTestJSON(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("invalid JSON response %q: %v", rec.Body.String(), err)
	}
	return m
}

func TestRESTDocumentsCRUDAndErrors(t *testing.T) {
	engine := newRestTestEngine()
	srv := NewRESTServer(engine)
	h := srv.Handler()

	// Insert with idempotency key.
	rec := restTestDo(t, h, http.MethodPost, "/v1/db/shop/collections/orders/documents",
		`{"_id":"o1","status":"new","total":10}`, map[string]string{"Idempotency-Key": "key-1"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("insert status=%d body=%s", rec.Code, rec.Body.String())
	}
	resp := restTestJSON(t, rec)
	if ids, ok := resp["insertedIds"].([]any); !ok || len(ids) != 1 || ids[0] != "o1" {
		t.Fatalf("insertedIds = %v", resp["insertedIds"])
	}
	callsAfterInsert := engine.calls
	// Replay same key returns same result without re-applying.
	rec2 := restTestDo(t, h, http.MethodPost, "/v1/db/shop/collections/orders/documents",
		`{"_id":"o1","status":"new","total":10}`, map[string]string{"Idempotency-Key": "key-1"})
	if rec2.Code != http.StatusCreated || rec2.Body.String() != rec.Body.String() {
		t.Fatalf("idempotent replay mismatch: %d %s", rec2.Code, rec2.Body.String())
	}
	if engine.calls != callsAfterInsert {
		t.Fatalf("idempotent replay executed engine: %d -> %d", callsAfterInsert, engine.calls)
	}

	// GET document + ETag.
	rec = restTestDo(t, h, http.MethodGet, "/v1/db/shop/collections/orders/documents/o1", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get status=%d body=%s", rec.Code, rec.Body.String())
	}
	etag := rec.Header().Get("ETag")
	if etag != `"1"` {
		t.Fatalf("etag = %q", etag)
	}
	doc := restTestJSON(t, rec)["document"].(map[string]any)
	if doc["status"] != "new" {
		t.Fatalf("doc = %v", doc)
	}

	// PATCH with matching If-Match.
	rec = restTestDo(t, h, http.MethodPatch, "/v1/db/shop/collections/orders/documents/o1",
		`{"update":{"$set":{"status":"paid"},"$inc":{"total":5}}}`, map[string]string{"If-Match": etag})
	if rec.Code != http.StatusOK {
		t.Fatalf("patch status=%d body=%s", rec.Code, rec.Body.String())
	}
	patched := restTestJSON(t, rec)
	if patched["modified"] != true {
		t.Fatalf("modified = %v", patched["modified"])
	}
	doc = patched["document"].(map[string]any)
	if doc["status"] != "paid" || doc["total"].(float64) != 15 {
		t.Fatalf("patched doc = %v", doc)
	}
	newETag := rec.Header().Get("ETag")
	if newETag != `"2"` {
		t.Fatalf("new etag = %q", newETag)
	}
	// PATCH with stale If-Match returns 409 with current document.
	rec = restTestDo(t, h, http.MethodPatch, "/v1/db/shop/collections/orders/documents/o1",
		`{"update":{"$set":{"status":"stale"}}}`, map[string]string{"If-Match": etag})
	if rec.Code != http.StatusConflict {
		t.Fatalf("stale patch status=%d body=%s", rec.Code, rec.Body.String())
	}
	conflict := restTestJSON(t, rec)
	if conflict["error"].(map[string]any)["code"] != "conflict" || conflict["document"] == nil {
		t.Fatalf("conflict body = %v", conflict)
	}

	// PUT replace existing and upsert create.
	rec = restTestDo(t, h, http.MethodPut, "/v1/db/shop/collections/orders/documents/o1",
		`{"_id":"o1","status":"shipped"}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("put existing status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = restTestDo(t, h, http.MethodPut, "/v1/db/shop/collections/orders/documents/o2?upsert=true",
		`{"status":"new"}`, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("put upsert status=%d body=%s", rec.Code, rec.Body.String())
	}
	// PUT mismatch id rejected.
	rec = restTestDo(t, h, http.MethodPut, "/v1/db/shop/collections/orders/documents/o2",
		`{"_id":"other"}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("put id mismatch status=%d", rec.Code)
	}

	// DELETE with If-Match and then GET 404.
	rec = restTestDo(t, h, http.MethodGet, "/v1/db/shop/collections/orders/documents/o1", "", nil)
	etag = rec.Header().Get("ETag")
	rec = restTestDo(t, h, http.MethodDelete, "/v1/db/shop/collections/orders/documents/o1", "",
		map[string]string{"If-Match": etag})
	if rec.Code != http.StatusOK {
		t.Fatalf("delete status=%d body=%s", rec.Code, rec.Body.String())
	}
	if restTestJSON(t, rec)["deletedCount"].(float64) != 1 {
		t.Fatalf("delete response = %s", rec.Body.String())
	}
	rec = restTestDo(t, h, http.MethodGet, "/v1/db/shop/collections/orders/documents/o1", "", nil)
	if rec.Code != http.StatusNotFound || restTestJSON(t, rec)["error"].(map[string]any)["code"] != "not_found" {
		t.Fatalf("missing get status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Duplicate insert maps to 409 duplicate_key.
	rec = restTestDo(t, h, http.MethodPost, "/v1/db/shop/collections/orders/documents", `{"_id":"o2","status":"dup"}`, nil)
	if rec.Code != http.StatusConflict || restTestJSON(t, rec)["error"].(map[string]any)["code"] != "duplicate_key" {
		t.Fatalf("duplicate insert status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Malformed JSON -> 400 bad_request; unknown query field -> 400; over-limit -> 413.
	rec = restTestDo(t, h, http.MethodPost, "/v1/db/shop/collections/orders/documents", `{bad json`, nil)
	if rec.Code != http.StatusBadRequest || restTestJSON(t, rec)["error"].(map[string]any)["code"] != "bad_request" {
		t.Fatalf("malformed JSON status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = restTestDo(t, h, http.MethodPost, "/v1/db/shop/collections/orders/documents/query", `{"bogus":1}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown query field status=%d body=%s", rec.Code, rec.Body.String())
	}
	small := NewRESTServer(engine)
	small.MaxBodyBytes = 8
	rec = restTestDo(t, small.Handler(), http.MethodPost, "/v1/db/shop/collections/orders/documents", `{"_id":"too-long-doc"}`, nil)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("large body status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestRESTQueryPaginationAggregateIndexesAndSchema(t *testing.T) {
	engine := newRestTestEngine()
	for i := 1; i <= 5; i++ {
		engine.addDoc("db", "items", core.Document{
			{Key: "_id", Value: restTestStr(fmt.Sprintf("i%d", i))},
			{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(i)}},
			{Key: "group", Value: restTestStr("g")},
		})
	}
	engine.addDoc("db", "items", core.Document{
		{Key: "_id", Value: restTestStr("i6")},
		{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: 100}},
	})
	srv := NewRESTServer(engine)
	h := srv.Handler()

	// Query limit=2 -> first page + nextCursor.
	rec := restTestDo(t, h, http.MethodPost, "/v1/db/db/collections/items/documents/query",
		`{"filter":{"group":"g"},"limit":2,"sort":{"n":1}}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("query status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := restTestJSON(t, rec)
	docs := body["documents"].([]any)
	if len(docs) != 2 {
		t.Fatalf("page1 docs=%d body=%s", len(docs), rec.Body.String())
	}
	cursor := body["nextCursor"]
	if cursor == nil || cursor.(string) == "" {
		t.Fatalf("expected nextCursor, body=%s", rec.Body.String())
	}
	// Drain remaining pages using cursor.
	seen := len(docs)
	cur := cursor.(string)
	for page := 0; page < 5 && cur != ""; page++ {
		rec = restTestDo(t, h, http.MethodPost, "/v1/db/db/collections/items/documents/query",
			fmt.Sprintf(`{"limit":2,"cursor":%q}`, cur), nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("cursor query status=%d body=%s", rec.Code, rec.Body.String())
		}
		pageBody := restTestJSON(t, rec)
		pageDocs := pageBody["documents"].([]any)
		seen += len(pageDocs)
		if pageBody["nextCursor"] == nil {
			cur = ""
		} else {
			cur = pageBody["nextCursor"].(string)
		}
	}
	if seen < 5 {
		t.Fatalf("pagination only saw %d docs (filter ignored?)", seen)
	}
	// Invalid cursor token -> 400.
	rec = restTestDo(t, h, http.MethodPost, "/v1/db/db/collections/items/documents/query", `{"cursor":"not-a-cursor"}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid cursor status=%d", rec.Code)
	}

	// Aggregate.
	rec = restTestDo(t, h, http.MethodPost, "/v1/db/db/collections/items/aggregate", `{"pipeline":[{"$match":{}}]}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("aggregate status=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(restTestJSON(t, rec)["documents"].([]any)) != 6 {
		t.Fatalf("aggregate body=%s", rec.Body.String())
	}

	// Indexes.
	rec = restTestDo(t, h, http.MethodGet, "/v1/db/db/collections/items/indexes", "", nil)
	if rec.Code != http.StatusOK || len(restTestJSON(t, rec)["indexes"].([]any)) == 0 {
		t.Fatalf("list indexes status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = restTestDo(t, h, http.MethodPost, "/v1/db/db/collections/items/indexes", `{"keys":{"n":1},"name":"n_1"}`, nil)
	if rec.Code != http.StatusCreated || restTestJSON(t, rec)["name"] != "n_1" {
		t.Fatalf("create index status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = restTestDo(t, h, http.MethodPost, "/v1/db/db/collections/items/indexes", `{"name":"missing_keys"}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("create index missing keys status=%d", rec.Code)
	}
	rec = restTestDo(t, h, http.MethodDelete, "/v1/db/db/collections/items/indexes/n_1", "", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("drop index status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Stats.
	rec = restTestDo(t, h, http.MethodGet, "/v1/db/db/collections/items/stats", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stats status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Collections list/create/schema/drop.
	rec = restTestDo(t, h, http.MethodGet, "/v1/db/db/collections", "", nil)
	if rec.Code != http.StatusOK || len(restTestJSON(t, rec)["collections"].([]any)) == 0 {
		t.Fatalf("list collections status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = restTestDo(t, h, http.MethodPost, "/v1/db/db/collections", `{"name":"newcoll","schemaVersion":2}`, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create collection status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = restTestDo(t, h, http.MethodGet, "/v1/db/db/collections/items/schema", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("schema status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = restTestDo(t, h, http.MethodDelete, "/v1/db/db/collections/items", "", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("drop collection status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestRESTAuthCORSChangesSSEAndStream(t *testing.T) {
	engine := newRestTestEngine()
	engine.addDoc("shop", "orders", core.Document{{Key: "_id", Value: restTestStr("o1")}})
	engine.changes = []core.Document{
		{{Key: "_id", Value: restTestStr("tok1")}, {Key: "operationType", Value: restTestStr("insert")}},
	}
	engine.changesDone = true
	srv := NewRESTServer(engine)
	srv.RequireAuth = true
	srv.AllowedOrigins = []string{"https://app.example"}
	srv.Authenticate = func(ctx context.Context, token string) (Session, error) {
		if token != "good" {
			return Session{}, core.Newf(core.KindValidation, "bad token")
		}
		return Session{ID: txnTestSessionID()}, nil
	}
	h := srv.Handler()

	rec := restTestDo(t, h, http.MethodGet, "/v1/db/shop/collections/orders/documents/o1", "", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing auth status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = restTestDo(t, h, http.MethodGet, "/v1/db/shop/collections/orders/documents/o1", "",
		map[string]string{"Authorization": "Bearer bad"})
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad auth status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = restTestDo(t, h, http.MethodGet, "/v1/db/shop/collections/orders/documents/o1", "",
		map[string]string{"Authorization": "Bearer good", "Origin": "https://app.example"})
	if rec.Code != http.StatusOK {
		t.Fatalf("good auth status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Access-Control-Allow-Origin") != "https://app.example" {
		t.Fatalf("CORS header missing: %v", rec.Header())
	}
	// OPTIONS preflight.
	req := httptest.NewRequest(http.MethodOptions, "/v1/db/shop/collections/orders/documents/o1", nil)
	req.Header.Set("Origin", "https://app.example")
	pre := httptest.NewRecorder()
	h.ServeHTTP(pre, req)
	if pre.Code != http.StatusNoContent || pre.Header().Get("Access-Control-Allow-Methods") == "" {
		t.Fatalf("preflight status=%d headers=%v", pre.Code, pre.Header())
	}

	// SSE changes stream with a single event then handler closes (done:true).
	req = httptest.NewRequest(http.MethodGet, "/v1/db/shop/collections/orders/changes?since=start", nil)
	req.Header.Set("Authorization", "Bearer good")
	sse := httptest.NewRecorder()
	h.ServeHTTP(sse, req)
	if sse.Code != http.StatusOK || !strings.Contains(sse.Header().Get("Content-Type"), "text/event-stream") {
		t.Fatalf("SSE status=%d headers=%v", sse.Code, sse.Header())
	}
	sseBody := sse.Body.String()
	if !strings.Contains(sseBody, "event: change") || !strings.Contains(sseBody, `"operationType":"insert"`) || !strings.Contains(sseBody, "id: tok1") {
		t.Fatalf("SSE body = %q", sseBody)
	}
	// Engine saw the since token.
	if !strings.Contains(fmt.Sprint(engine.lastArgs), "start") {
		t.Fatalf("changes args did not include since: %+v", engine.lastArgs)
	}

	// ServeRESTConnection over a Stream (minimal HTTP client).
	srv.RequireAuth = false
	srvStream, cliStream := NewPipePair()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ServeRESTConnection(srvStream) }()
	_, _ = io.WriteString(cliStream, "GET /v1/db/shop/collections/orders/documents/o1 HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
	br := bufio.NewReader(cliStream)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read HTTP response: %v", err)
	}
	data, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	_ = cliStream.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), `"o1"`) {
		t.Fatalf("stream REST response status=%d body=%s", resp.StatusCode, string(data))
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("ServeRESTConnection: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ServeRESTConnection did not return")
	}
}
