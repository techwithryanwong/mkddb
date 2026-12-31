package observe

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

// Admin HTTP API (task M12-10). Full contract: docs/OPERATIONS.md §5.
//
// The API is served under /api/v1 and is consumed only by the admin web UI
// (admin-ui/) and operators. Authentication is a bearer token (API key or
// short-lived session token) or an admin session cookie
// (HttpOnly; Secure; SameSite=Strict). Mutating requests authenticated by
// cookie must carry the double-submit CSRF token (cookie mkdocument_admin_csrf and
// header X-CSRF-Token). RBAC/tenant checks are applied per endpoint via the
// configured authorizer. Every mutating call is audited (who/when/what without
// request payload bodies). Errors use {"error":{"code":"...","message":"..."}}.

// --- service DTOs and interface ---

type CollectionInfo struct {
	Database string
	Name     string
	Stats    core.Document
}

type DocumentQuery struct {
	Filter     core.Document
	Projection *core.Document
	Sort       *core.Document
	Skip       int64
	Limit      int64
}

type InsertResult struct {
	InsertedIDs []core.Value
}

type DocumentUpdate struct {
	Filter core.Document
	Update core.Value
	Multi  bool
	Upsert bool
}

type UpdateResult struct {
	MatchedCount  int64
	ModifiedCount int64
	UpsertedID    *core.Value
}

type DocumentDelete struct {
	Filter core.Document
	Multi  bool
}

type DeleteResult struct {
	DeletedCount int64
}

type ExplainRequest struct {
	Filter    core.Document
	Pipeline  []core.Document
	Verbosity string
}

type ChangesRequest struct {
	Collection string
	Since      string
	Limit      int
}

type ChangesResult struct {
	Events    []core.Document
	NextToken string
	Done      bool
}

type ProfileRequest struct {
	Filter string
	Limit  int
}

type CreateUserRequest struct {
	Username   string
	Source     string
	Password   string
	Roles      []string
	CustomData json.RawMessage
}

type UserInfo struct {
	ID         string
	Username   string
	Source     string
	Roles      []string
	AuthzEpoch uint64
	Devices    []string
}

type DeviceInfo struct {
	ID       string
	Username string
	Source   string
	Type     string
	Revoked  bool
}

type AdvisorApplyRequest struct {
	Collection string
	Action     string
	Spec       core.Document
}

// AdminService is the backend seam for the admin HTTP API. Tests inject fakes;
// EngineAdminService adapts the protocol Engine command surface.
type AdminService interface {
	ListCollections(ctx context.Context, p security.Principal, db string) ([]CollectionInfo, error)
	QueryDocuments(ctx context.Context, p security.Principal, collection string, req DocumentQuery) ([]core.Document, error)
	InsertDocuments(ctx context.Context, p security.Principal, collection string, docs []core.Document) (InsertResult, error)
	UpdateDocuments(ctx context.Context, p security.Principal, collection string, req DocumentUpdate) (UpdateResult, error)
	DeleteDocuments(ctx context.Context, p security.Principal, collection string, req DocumentDelete) (DeleteResult, error)
	ListIndexes(ctx context.Context, p security.Principal, collection string) ([]core.Document, error)
	CreateIndex(ctx context.Context, p security.Principal, collection string, spec core.Document) (core.Document, error)
	DropIndex(ctx context.Context, p security.Principal, collection string, name string) error
	Aggregate(ctx context.Context, p security.Principal, collection string, pipeline []core.Document) ([]core.Document, error)
	Explain(ctx context.Context, p security.Principal, collection string, req ExplainRequest) (core.Document, error)
	Stats(ctx context.Context, p security.Principal) (core.Document, error)
	ClusterStatus(ctx context.Context, p security.Principal) (core.Document, error)
	ClusterAction(ctx context.Context, p security.Principal, action string, args core.Document) (core.Document, error)
	Changes(ctx context.Context, p security.Principal, req ChangesRequest) (ChangesResult, error)
	Backup(ctx context.Context, p security.Principal, opts core.Document) (core.Document, error)
	Restore(ctx context.Context, p security.Principal, opts core.Document) (core.Document, error)
	Advisor(ctx context.Context, p security.Principal) ([]Recommendation, error)
	ApplyAdvisor(ctx context.Context, p security.Principal, req AdvisorApplyRequest) (core.Document, error)
	Profile(ctx context.Context, p security.Principal, req ProfileRequest) ([]SlowQueryEntry, error)
	AuditSearch(ctx context.Context, p security.Principal, filter security.AuditFilter) ([]security.AuditEntry, error)
	AuditVerify(ctx context.Context, p security.Principal) (bool, error)
	ListUsers(ctx context.Context, p security.Principal) ([]UserInfo, error)
	CreateUser(ctx context.Context, p security.Principal, req CreateUserRequest) (UserInfo, error)
	ListDevices(ctx context.Context, p security.Principal) ([]DeviceInfo, error)
	RevokeDevice(ctx context.Context, p security.Principal, deviceID string) (core.Document, error)
	SyncScopes(ctx context.Context, p security.Principal) (core.Document, error)
}

// UnimplementedAdminService provides default "unsupported" implementations so
// tests and partial backends only override what they exercise.
type UnimplementedAdminService struct{}

func unsupportedAdmin(op string) error {
	return core.Newf(core.KindUnsupported, "admin service %s is not configured", op)
}

func (UnimplementedAdminService) ListCollections(context.Context, security.Principal, string) ([]CollectionInfo, error) {
	return nil, unsupportedAdmin("list collections")
}
func (UnimplementedAdminService) QueryDocuments(context.Context, security.Principal, string, DocumentQuery) ([]core.Document, error) {
	return nil, unsupportedAdmin("query documents")
}
func (UnimplementedAdminService) InsertDocuments(context.Context, security.Principal, string, []core.Document) (InsertResult, error) {
	return InsertResult{}, unsupportedAdmin("insert documents")
}
func (UnimplementedAdminService) UpdateDocuments(context.Context, security.Principal, string, DocumentUpdate) (UpdateResult, error) {
	return UpdateResult{}, unsupportedAdmin("update documents")
}
func (UnimplementedAdminService) DeleteDocuments(context.Context, security.Principal, string, DocumentDelete) (DeleteResult, error) {
	return DeleteResult{}, unsupportedAdmin("delete documents")
}
func (UnimplementedAdminService) ListIndexes(context.Context, security.Principal, string) ([]core.Document, error) {
	return nil, unsupportedAdmin("list indexes")
}
func (UnimplementedAdminService) CreateIndex(context.Context, security.Principal, string, core.Document) (core.Document, error) {
	return nil, unsupportedAdmin("create index")
}
func (UnimplementedAdminService) DropIndex(context.Context, security.Principal, string, string) error {
	return unsupportedAdmin("drop index")
}
func (UnimplementedAdminService) Aggregate(context.Context, security.Principal, string, []core.Document) ([]core.Document, error) {
	return nil, unsupportedAdmin("aggregate")
}
func (UnimplementedAdminService) Explain(context.Context, security.Principal, string, ExplainRequest) (core.Document, error) {
	return nil, unsupportedAdmin("explain")
}
func (UnimplementedAdminService) Stats(context.Context, security.Principal) (core.Document, error) {
	return nil, unsupportedAdmin("stats")
}
func (UnimplementedAdminService) ClusterStatus(context.Context, security.Principal) (core.Document, error) {
	return nil, unsupportedAdmin("cluster status")
}
func (UnimplementedAdminService) ClusterAction(context.Context, security.Principal, string, core.Document) (core.Document, error) {
	return nil, unsupportedAdmin("cluster action")
}
func (UnimplementedAdminService) Changes(context.Context, security.Principal, ChangesRequest) (ChangesResult, error) {
	return ChangesResult{}, unsupportedAdmin("changes")
}
func (UnimplementedAdminService) Backup(context.Context, security.Principal, core.Document) (core.Document, error) {
	return nil, unsupportedAdmin("backup")
}
func (UnimplementedAdminService) Restore(context.Context, security.Principal, core.Document) (core.Document, error) {
	return nil, unsupportedAdmin("restore")
}
func (UnimplementedAdminService) Advisor(context.Context, security.Principal) ([]Recommendation, error) {
	return nil, unsupportedAdmin("advisor")
}
func (UnimplementedAdminService) ApplyAdvisor(context.Context, security.Principal, AdvisorApplyRequest) (core.Document, error) {
	return nil, unsupportedAdmin("apply advisor")
}
func (UnimplementedAdminService) Profile(context.Context, security.Principal, ProfileRequest) ([]SlowQueryEntry, error) {
	return nil, unsupportedAdmin("profile")
}
func (UnimplementedAdminService) AuditSearch(context.Context, security.Principal, security.AuditFilter) ([]security.AuditEntry, error) {
	return nil, unsupportedAdmin("audit search")
}
func (UnimplementedAdminService) AuditVerify(context.Context, security.Principal) (bool, error) {
	return false, unsupportedAdmin("audit verify")
}
func (UnimplementedAdminService) ListUsers(context.Context, security.Principal) ([]UserInfo, error) {
	return nil, unsupportedAdmin("list users")
}
func (UnimplementedAdminService) CreateUser(context.Context, security.Principal, CreateUserRequest) (UserInfo, error) {
	return UserInfo{}, unsupportedAdmin("create user")
}
func (UnimplementedAdminService) ListDevices(context.Context, security.Principal) ([]DeviceInfo, error) {
	return nil, unsupportedAdmin("list devices")
}
func (UnimplementedAdminService) RevokeDevice(context.Context, security.Principal, string) (core.Document, error) {
	return nil, unsupportedAdmin("revoke device")
}
func (UnimplementedAdminService) SyncScopes(context.Context, security.Principal) (core.Document, error) {
	return nil, unsupportedAdmin("sync scopes")
}

// --- EngineAdminService: protocol.Engine backed default backend ---

// EngineAdminService translates admin API calls into Mongo wire-style commands
// forwarded to an Engine. Backup/restore, cluster and sync hooks are optional
// callbacks supplied by the server wiring (M13/M8/M11).
type EngineAdminService struct {
	Engine       protocol.Engine
	Audit        *security.AuditLog
	Auth         *security.AuthService
	Store        *security.UserStore
	SlowLog      *SlowLog
	IndexAdvisor *Advisor
	DefaultDB    string
	BackupFunc   func(ctx context.Context, p security.Principal, opts core.Document) (core.Document, error)
	RestoreFunc  func(ctx context.Context, p security.Principal, opts core.Document) (core.Document, error)
	ClusterFunc  func(ctx context.Context, p security.Principal) (core.Document, error)
	ActionFunc   func(ctx context.Context, p security.Principal, action string, args core.Document) (core.Document, error)
	ScopesFunc   func(ctx context.Context, p security.Principal) (core.Document, error)
	ApplyAdvFunc func(ctx context.Context, p security.Principal, req AdvisorApplyRequest) (core.Document, error)
}

func NewEngineAdminService(engine protocol.Engine) *EngineAdminService {
	return &EngineAdminService{Engine: engine, DefaultDB: "default"}
}

func (e *EngineAdminService) splitCollection(db, coll string) (string, string) {
	if db == "" && strings.Contains(coll, ".") {
		left, right, ok := strings.Cut(coll, ".")
		if ok && left != "" && right != "" {
			return left, right
		}
	}
	if db == "" {
		db = e.DefaultDB
		if db == "" {
			db = "default"
		}
	}
	return db, coll
}

func adminZeroOK(v core.Value) bool {
	switch v.Kind {
	case core.KindBool:
		return !v.Bool
	case core.KindInt32:
		return v.Int32 == 0
	case core.KindInt64:
		return v.Int64 == 0
	case core.KindDouble:
		return v.Double == 0
	case core.KindNull:
		return true
	}
	return false
}

func (e *EngineAdminService) run(ctx context.Context, db, cmd string, args core.Document) (core.Document, error) {
	if e == nil || e.Engine == nil {
		return nil, core.Newf(core.KindInternal, "admin engine is not configured")
	}
	raw, err := codec.EncodeBSON(args)
	if err != nil {
		return nil, err
	}
	replyBytes, err := e.Engine.RunCommand(ctx, &protocol.Session{}, db, cmd, protocol.WireDoc(raw))
	if err != nil {
		return nil, err
	}
	reply, err := codec.DecodeBSON(replyBytes)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "engine returned malformed BSON reply")
	}
	if okv, ok := codec.Get(reply, "ok"); ok && adminZeroOK(okv) {
		msg := "command " + cmd + " failed"
		if mv, ok := codec.Get(reply, "errmsg"); ok && mv.Kind == core.KindString && mv.Str != "" {
			msg = mv.Str
		}
		code := ""
		if cv, ok := codec.Get(reply, "code"); ok {
			if n, ok := adminInt(cv); ok {
				code = strconv.FormatInt(n, 10)
			}
		}
		ce := core.Newf(core.KindInternal, "%s", msg)
		if code != "" {
			ce = ce.WithDetail("mongo_code", code)
		}
		return nil, ce
	}
	return reply, nil
}

func adminInt(v core.Value) (int64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	case core.KindDouble:
		if v.Double == float64(int64(v.Double)) {
			return int64(v.Double), true
		}
	}
	return 0, false
}

func adminDocGet(doc core.Document, key string) (core.Value, bool) {
	for i := range doc {
		if doc[i].Key == key {
			return doc[i].Value, true
		}
	}
	return core.Value{}, false
}

func adminExtractBatch(reply core.Document, keys ...string) []core.Document {
	var out []core.Document
	if cv, ok := adminDocGet(reply, "cursor"); ok && cv.Kind == core.KindDocument {
		for _, key := range keys {
			if bv, ok := adminDocGet(cv.Doc, key); ok && bv.Kind == core.KindArray {
				for _, item := range bv.Array {
					if item.Kind == core.KindDocument {
						out = append(out, item.Doc.Clone())
					}
				}
				return out
			}
		}
	}
	for _, key := range keys {
		if bv, ok := adminDocGet(reply, key); ok && bv.Kind == core.KindArray {
			for _, item := range bv.Array {
				if item.Kind == core.KindDocument {
					out = append(out, item.Doc.Clone())
				}
			}
			return out
		}
	}
	return out
}

func adminStringArrayVals(vals []string) core.Value {
	arr := make([]core.Value, len(vals))
	for i, s := range vals {
		arr[i] = core.Value{Kind: core.KindString, Str: s}
	}
	return core.Value{Kind: core.KindArray, Array: arr}
}

func (e *EngineAdminService) ListCollections(ctx context.Context, _ security.Principal, db string) ([]CollectionInfo, error) {
	var dbs []string
	if db != "" {
		dbs = []string{db}
	} else {
		reply, err := e.run(ctx, "admin", "listDatabases", core.Document{{Key: "listDatabases", Value: core.Value{Kind: core.KindInt32, Int32: 1}}, {Key: "nameOnly", Value: core.Value{Kind: core.KindBool, Bool: true}}})
		if err != nil {
			dbs = []string{e.DefaultDB}
		} else if arr, ok := adminDocGet(reply, "databases"); ok && arr.Kind == core.KindArray {
			for _, item := range arr.Array {
				if item.Kind == core.KindDocument {
					if nv, ok := adminDocGet(item.Doc, "name"); ok && nv.Kind == core.KindString {
						dbs = append(dbs, nv.Str)
					}
				}
			}
		}
		if len(dbs) == 0 {
			dbs = []string{"default"}
		}
	}
	var out []CollectionInfo
	for _, name := range dbs {
		reply, err := e.run(ctx, name, "listCollections", core.Document{{Key: "listCollections", Value: core.Value{Kind: core.KindInt32, Int32: 1}}})
		if err != nil {
			return nil, err
		}
		for _, d := range adminExtractBatch(reply, "firstBatch", "collections") {
			ci := CollectionInfo{Database: name, Stats: d}
			if nv, ok := adminDocGet(d, "name"); ok && nv.Kind == core.KindString {
				ci.Name = nv.Str
			}
			out = append(out, ci)
		}
	}
	return out, nil
}

func (e *EngineAdminService) QueryDocuments(ctx context.Context, _ security.Principal, collection string, req DocumentQuery) ([]core.Document, error) {
	db, coll := e.splitCollection("", collection)
	filter := req.Filter
	if filter == nil {
		filter = core.Document{}
	}
	args := core.Document{
		{Key: "find", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: filter}},
		{Key: "skip", Value: core.Value{Kind: core.KindInt64, Int64: req.Skip}},
	}
	if req.Limit > 0 {
		args = append(args, core.Field{Key: "limit", Value: core.Value{Kind: core.KindInt64, Int64: req.Limit}})
	}
	if req.Projection != nil {
		args = append(args, core.Field{Key: "projection", Value: core.Value{Kind: core.KindDocument, Doc: *req.Projection}})
	}
	if req.Sort != nil {
		args = append(args, core.Field{Key: "sort", Value: core.Value{Kind: core.KindDocument, Doc: *req.Sort}})
	}
	reply, err := e.run(ctx, db, "find", args)
	if err != nil {
		return nil, err
	}
	docs := adminExtractBatch(reply, "firstBatch", "documents")
	if req.Limit > 0 && int64(len(docs)) > req.Limit {
		docs = docs[:req.Limit]
	}
	return docs, nil
}

func (e *EngineAdminService) InsertDocuments(ctx context.Context, _ security.Principal, collection string, docs []core.Document) (InsertResult, error) {
	db, coll := e.splitCollection("", collection)
	vals := make([]core.Value, len(docs))
	for i, d := range docs {
		vals[i] = core.Value{Kind: core.KindDocument, Doc: d}
	}
	args := core.Document{
		{Key: "insert", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: vals}},
		{Key: "ordered", Value: core.Value{Kind: core.KindBool, Bool: true}},
	}
	reply, err := e.run(ctx, db, "insert", args)
	if err != nil {
		return InsertResult{}, err
	}
	var res InsertResult
	if iv, ok := adminDocGet(reply, "insertedIds"); ok && iv.Kind == core.KindArray {
		res.InsertedIDs = append([]core.Value(nil), iv.Array...)
	} else {
		for _, d := range docs {
			if id, ok := adminDocGet(d, "_id"); ok {
				res.InsertedIDs = append(res.InsertedIDs, id)
			} else {
				res.InsertedIDs = append(res.InsertedIDs, core.Value{Kind: core.KindNull})
			}
		}
	}
	return res, nil
}

func (e *EngineAdminService) UpdateDocuments(ctx context.Context, _ security.Principal, collection string, req DocumentUpdate) (UpdateResult, error) {
	db, coll := e.splitCollection("", collection)
	filter := req.Filter
	if filter == nil {
		filter = core.Document{}
	}
	u := req.Update
	if u.Kind == 0 && len(u.Doc) == 0 {
		return UpdateResult{}, core.Newf(core.KindValidation, "update document is required")
	}
	upd := core.Document{
		{Key: "q", Value: core.Value{Kind: core.KindDocument, Doc: filter}},
		{Key: "u", Value: u},
		{Key: "multi", Value: core.Value{Kind: core.KindBool, Bool: req.Multi}},
		{Key: "upsert", Value: core.Value{Kind: core.KindBool, Bool: req.Upsert}},
	}
	args := core.Document{
		{Key: "update", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "updates", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindDocument, Doc: upd}}}},
		{Key: "ordered", Value: core.Value{Kind: core.KindBool, Bool: true}},
	}
	reply, err := e.run(ctx, db, "update", args)
	if err != nil {
		return UpdateResult{}, err
	}
	var res UpdateResult
	if v, ok := adminDocGet(reply, "matchedCount"); ok {
		res.MatchedCount, _ = adminInt(v)
	}
	if v, ok := adminDocGet(reply, "modifiedCount"); ok {
		res.ModifiedCount, _ = adminInt(v)
	}
	if v, ok := adminDocGet(reply, "n"); ok && res.MatchedCount == 0 && res.ModifiedCount == 0 {
		res.MatchedCount, _ = adminInt(v)
	}
	if v, ok := adminDocGet(reply, "upsertedId"); ok && v.Kind != core.KindNull {
		id := v.Clone()
		res.UpsertedID = &id
	}
	return res, nil
}

func (e *EngineAdminService) DeleteDocuments(ctx context.Context, _ security.Principal, collection string, req DocumentDelete) (DeleteResult, error) {
	db, coll := e.splitCollection("", collection)
	filter := req.Filter
	if filter == nil {
		filter = core.Document{}
	}
	limit := int32(1)
	if req.Multi {
		limit = 0
	}
	del := core.Document{
		{Key: "q", Value: core.Value{Kind: core.KindDocument, Doc: filter}},
		{Key: "limit", Value: core.Value{Kind: core.KindInt32, Int32: limit}},
	}
	args := core.Document{
		{Key: "delete", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "deletes", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindDocument, Doc: del}}}},
		{Key: "ordered", Value: core.Value{Kind: core.KindBool, Bool: true}},
	}
	reply, err := e.run(ctx, db, "delete", args)
	if err != nil {
		return DeleteResult{}, err
	}
	var res DeleteResult
	if v, ok := adminDocGet(reply, "deletedCount"); ok {
		res.DeletedCount, _ = adminInt(v)
	}
	return res, nil
}

func (e *EngineAdminService) ListIndexes(ctx context.Context, _ security.Principal, collection string) ([]core.Document, error) {
	db, coll := e.splitCollection("", collection)
	reply, err := e.run(ctx, db, "listIndexes", core.Document{{Key: "listIndexes", Value: core.Value{Kind: core.KindString, Str: coll}}})
	if err != nil {
		return nil, err
	}
	return adminExtractBatch(reply, "firstBatch", "indexes"), nil
}

func (e *EngineAdminService) CreateIndex(ctx context.Context, _ security.Principal, collection string, spec core.Document) (core.Document, error) {
	db, coll := e.splitCollection("", collection)
	args := core.Document{
		{Key: "createIndexes", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "indexes", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindDocument, Doc: spec}}}},
	}
	return e.run(ctx, db, "createIndexes", args)
}

func (e *EngineAdminService) DropIndex(ctx context.Context, _ security.Principal, collection string, name string) error {
	db, coll := e.splitCollection("", collection)
	_, err := e.run(ctx, db, "dropIndexes", core.Document{
		{Key: "dropIndexes", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "index", Value: core.Value{Kind: core.KindString, Str: name}},
	})
	return err
}

func (e *EngineAdminService) Aggregate(ctx context.Context, _ security.Principal, collection string, pipeline []core.Document) ([]core.Document, error) {
	db, coll := e.splitCollection("", collection)
	vals := make([]core.Value, len(pipeline))
	for i, d := range pipeline {
		vals[i] = core.Value{Kind: core.KindDocument, Doc: d}
	}
	args := core.Document{
		{Key: "aggregate", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "pipeline", Value: core.Value{Kind: core.KindArray, Array: vals}},
		{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
	}
	reply, err := e.run(ctx, db, "aggregate", args)
	if err != nil {
		return nil, err
	}
	return adminExtractBatch(reply, "firstBatch", "documents"), nil
}

type emptyExplainStats struct{}

func (emptyExplainStats) CollectionStats(string) (query.CollectionStats, bool) {
	return query.CollectionStats{}, false
}

func valueJSON(v core.Value) (json.RawMessage, error) {
	s, err := codec.ToRelaxedJSON(core.Document{{Key: "v", Value: v}})
	if err != nil {
		return nil, err
	}
	var wrap map[string]json.RawMessage
	if err := json.Unmarshal([]byte(s), &wrap); err != nil {
		return nil, err
	}
	return wrap["v"], nil
}

func (e *EngineAdminService) Explain(ctx context.Context, _ security.Principal, collection string, req ExplainRequest) (core.Document, error) {
	db, coll := e.splitCollection("", collection)
	args := core.Document{{Key: "explain", Value: core.Value{Kind: core.KindString, Str: coll}}}
	if len(req.Pipeline) > 0 {
		vals := make([]core.Value, len(req.Pipeline))
		for i, d := range req.Pipeline {
			vals[i] = core.Value{Kind: core.KindDocument, Doc: d}
		}
		args = append(args, core.Field{Key: "pipeline", Value: core.Value{Kind: core.KindArray, Array: vals}})
	} else if req.Filter != nil {
		args = append(args, core.Field{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: req.Filter}})
	}
	if req.Verbosity != "" {
		args = append(args, core.Field{Key: "verbosity", Value: core.Value{Kind: core.KindString, Str: req.Verbosity}})
	}
	if reply, err := e.run(ctx, db, "explain", args); err == nil {
		return reply, nil
	}
	// Fall back to the planner's local explain tree when the engine has no
	// explain command implemented.
	var plan query.LogicalPlan
	var err error
	if len(req.Pipeline) > 0 {
		vals := make([]core.Value, len(req.Pipeline))
		for i, d := range req.Pipeline {
			vals[i] = core.Value{Kind: core.KindDocument, Doc: d}
		}
		cmdDoc := core.Document{
			{Key: "aggregate", Value: core.Value{Kind: core.KindString, Str: coll}},
			{Key: "pipeline", Value: core.Value{Kind: core.KindArray, Array: vals}},
			{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}},
		}
		raw, jerr := codec.ToExtendedJSON(cmdDoc)
		if jerr != nil {
			return nil, jerr
		}
		plan, err = query.ParseAggregate(raw)
	} else {
		cmdDoc := core.Document{
			{Key: "find", Value: core.Value{Kind: core.KindString, Str: coll}},
			{Key: "filter", Value: core.Value{Kind: core.KindDocument, Doc: req.Filter}},
		}
		raw, jerr := codec.ToExtendedJSON(cmdDoc)
		if jerr != nil {
			return nil, jerr
		}
		plan, err = query.ParseFind(raw)
	}
	if err != nil {
		return nil, err
	}
	explain, err := query.BuildExplain(&plan, emptyExplainStats{}, nil, nil)
	if err != nil {
		return nil, err
	}
	raw, err := explain.JSON()
	if err != nil {
		return nil, err
	}
	return codec.FromJSON(string(raw))
}

func (e *EngineAdminService) Stats(ctx context.Context, _ security.Principal) (core.Document, error) {
	reply, err := e.run(ctx, "admin", "serverStatus", core.Document{{Key: "serverStatus", Value: core.Value{Kind: core.KindInt32, Int32: 1}}})
	if err == nil {
		return reply, nil
	}
	return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindBool, Bool: true}}}, nil
}

func (e *EngineAdminService) ClusterStatus(ctx context.Context, p security.Principal) (core.Document, error) {
	if e.ClusterFunc != nil {
		return e.ClusterFunc(ctx, p)
	}
	if reply, err := e.run(ctx, "admin", "replSetGetStatus", core.Document{{Key: "replSetGetStatus", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}); err == nil {
		return reply, nil
	}
	if reply, err := e.run(ctx, "admin", "clusterStatus", core.Document{{Key: "clusterStatus", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}); err == nil {
		return reply, nil
	}
	return core.Document{{Key: "mode", Value: core.Value{Kind: core.KindString, Str: "standalone"}}}, nil
}

func (e *EngineAdminService) ClusterAction(ctx context.Context, p security.Principal, action string, args core.Document) (core.Document, error) {
	if e.ActionFunc != nil {
		return e.ActionFunc(ctx, p, action, args)
	}
	cmd := action
	switch strings.ToLower(action) {
	case "initiate":
		cmd = "replSetInitiate"
	case "reconfig":
		cmd = "replSetReconfig"
	case "stepdown":
		cmd = "replSetStepDown"
	case "reshard":
		cmd = "reshardCollection"
	}
	call := core.Document{{Key: cmd, Value: core.Value{Kind: core.KindInt32, Int32: 1}}}
	for _, f := range args {
		if f.Key == cmd {
			continue
		}
		call = append(call, f)
	}
	return e.run(ctx, "admin", cmd, call)
}

func (e *EngineAdminService) Changes(ctx context.Context, _ security.Principal, req ChangesRequest) (ChangesResult, error) {
	db, coll := e.splitCollection("", req.Collection)
	args := core.Document{
		{Key: "changes", Value: core.Value{Kind: core.KindString, Str: coll}},
		{Key: "since", Value: core.Value{Kind: core.KindString, Str: req.Since}},
	}
	if req.Limit > 0 {
		args = append(args, core.Field{Key: "limit", Value: core.Value{Kind: core.KindInt32, Int32: int32(req.Limit)}})
	}
	reply, err := e.run(ctx, db, "changes", args)
	if err != nil {
		return ChangesResult{}, err
	}
	res := ChangesResult{Events: adminExtractBatch(reply, "events", "documents")}
	if v, ok := adminDocGet(reply, "nextToken"); ok && v.Kind == core.KindString {
		res.NextToken = v.Str
	} else if v, ok := adminDocGet(reply, "lastToken"); ok && v.Kind == core.KindString {
		res.NextToken = v.Str
	}
	if v, ok := adminDocGet(reply, "done"); ok && v.Kind == core.KindBool {
		res.Done = v.Bool
	}
	return res, nil
}

func (e *EngineAdminService) Backup(ctx context.Context, p security.Principal, opts core.Document) (core.Document, error) {
	if e.BackupFunc != nil {
		return e.BackupFunc(ctx, p, opts)
	}
	return nil, core.Newf(core.KindUnsupported, "backup hook is not configured")
}

func (e *EngineAdminService) Restore(ctx context.Context, p security.Principal, opts core.Document) (core.Document, error) {
	if e.RestoreFunc != nil {
		return e.RestoreFunc(ctx, p, opts)
	}
	return nil, core.Newf(core.KindUnsupported, "restore hook is not configured")
}

func (e *EngineAdminService) Advisor(context.Context, security.Principal) ([]Recommendation, error) {
	if e.IndexAdvisor == nil {
		return []Recommendation{}, nil
	}
	return e.IndexAdvisor.Analyze()
}

func (e *EngineAdminService) ApplyAdvisor(ctx context.Context, p security.Principal, req AdvisorApplyRequest) (core.Document, error) {
	if e.ApplyAdvFunc != nil {
		return e.ApplyAdvFunc(ctx, p, req)
	}
	if len(req.Spec) == 0 {
		return nil, core.Newf(core.KindValidation, "advisor apply requires an index spec")
	}
	if req.Collection == "" {
		return nil, core.Newf(core.KindValidation, "advisor apply requires a collection")
	}
	return e.CreateIndex(ctx, p, req.Collection, req.Spec)
}

func (e *EngineAdminService) Profile(_ context.Context, _ security.Principal, req ProfileRequest) ([]SlowQueryEntry, error) {
	if e.SlowLog == nil {
		return []SlowQueryEntry{}, nil
	}
	entries := e.SlowLog.Recent(0)
	if req.Filter != "" {
		filtered := entries[:0]
		for _, en := range entries {
			if en.Namespace == req.Filter || en.PlanSummary == req.Filter {
				filtered = append(filtered, en)
			}
		}
		entries = filtered
	}
	return entries, nil
}

func (e *EngineAdminService) AuditSearch(_ context.Context, _ security.Principal, filter security.AuditFilter) ([]security.AuditEntry, error) {
	if e.Audit == nil {
		return []security.AuditEntry{}, nil
	}
	return e.Audit.Search(filter)
}

func (e *EngineAdminService) AuditVerify(context.Context, security.Principal) (bool, error) {
	if e.Audit == nil {
		return false, core.Newf(core.KindUnsupported, "audit log is not configured")
	}
	return e.Audit.Verify()
}

func (e *EngineAdminService) store() *security.UserStore {
	if e.Store != nil {
		return e.Store
	}
	if e.Auth != nil {
		return e.Auth.Store
	}
	return nil
}

func adminUserInfo(u security.User) UserInfo {
	ui := UserInfo{ID: u.ID, Username: u.Username, Source: u.Source, Roles: append([]string(nil), u.Roles...), AuthzEpoch: u.AuthzEpoch}
	seen := map[string]bool{}
	for _, k := range u.APIKeys {
		if k.DeviceID != "" && !seen[k.DeviceID] {
			seen[k.DeviceID] = true
			ui.Devices = append(ui.Devices, k.DeviceID)
		}
	}
	return ui
}

func (e *EngineAdminService) ListUsers(_ context.Context, _ security.Principal) ([]UserInfo, error) {
	store := e.store()
	if store == nil {
		return []UserInfo{}, nil
	}
	users, err := store.UsersInfo("*")
	if err != nil {
		return nil, err
	}
	out := make([]UserInfo, 0, len(users))
	for _, u := range users {
		out = append(out, adminUserInfo(u))
	}
	return out, nil
}

func (e *EngineAdminService) CreateUser(_ context.Context, _ security.Principal, req CreateUserRequest) (UserInfo, error) {
	store := e.store()
	if store == nil {
		return UserInfo{}, core.Newf(core.KindUnsupported, "user store is not configured")
	}
	if strings.TrimSpace(req.Username) == "" {
		return UserInfo{}, core.Newf(core.KindValidation, "username is required")
	}
	if req.Password == "" {
		return UserInfo{}, core.Newf(core.KindValidation, "password is required")
	}
	source := req.Source
	if source == "" {
		source = "admin"
	}
	u, err := store.CreateUserWithPassword(req.Username, source, req.Password, req.Roles)
	if err != nil {
		return UserInfo{}, err
	}
	return adminUserInfo(*u), nil
}

func (e *EngineAdminService) ListDevices(_ context.Context, _ security.Principal) ([]DeviceInfo, error) {
	store := e.store()
	if store == nil {
		return []DeviceInfo{}, nil
	}
	users, err := store.UsersInfo("*")
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	out := []DeviceInfo{}
	for _, u := range users {
		for _, k := range u.APIKeys {
			if k.DeviceID == "" || seen[k.DeviceID] {
				continue
			}
			seen[k.DeviceID] = true
			out = append(out, DeviceInfo{ID: k.DeviceID, Username: u.Username, Source: u.Source, Type: "api_key", Revoked: k.Revoked})
		}
	}
	return out, nil
}

func (e *EngineAdminService) RevokeDevice(_ context.Context, _ security.Principal, deviceID string) (core.Document, error) {
	if strings.TrimSpace(deviceID) == "" {
		return nil, core.Newf(core.KindValidation, "device id is required")
	}
	if e.Auth == nil {
		return nil, core.Newf(core.KindUnsupported, "authentication service is not configured")
	}
	store := e.store()
	if store == nil {
		return nil, core.Newf(core.KindUnsupported, "user store is not configured")
	}
	users, err := store.UsersInfo("*")
	if err != nil {
		return nil, err
	}
	found := false
	for _, u := range users {
		for _, k := range u.APIKeys {
			if k.DeviceID == deviceID {
				found = true
				break
			}
		}
		if found {
			if err := e.Auth.RevokeDevice(security.Credential{Username: u.Username, Source: u.Source}, deviceID); err != nil {
				return nil, err
			}
			break
		}
	}
	if !found {
		return nil, core.Newf(core.KindNotFound, "device %q not found", deviceID)
	}
	return core.Document{
		{Key: "deviceId", Value: core.Value{Kind: core.KindString, Str: deviceID}},
		{Key: "revoked", Value: core.Value{Kind: core.KindBool, Bool: true}},
	}, nil
}

func (e *EngineAdminService) SyncScopes(ctx context.Context, p security.Principal) (core.Document, error) {
	if e.ScopesFunc != nil {
		return e.ScopesFunc(ctx, p)
	}
	return core.Document{
		{Key: "scopes", Value: core.Value{Kind: core.KindArray, Array: []core.Value{}}},
	}, nil
}

// --- authentication and authorization ---

// AdminAuthenticator validates bearer tokens and session cookies and performs
// admin UI login/logout. Tests supply a fake.
type AdminAuthenticator interface {
	AuthenticateBearer(ctx context.Context, token string, r *http.Request) (security.Principal, error)
	AuthenticateSession(ctx context.Context, token string, r *http.Request) (security.Principal, error)
	Login(ctx context.Context, username, password string, r *http.Request) (sessionToken string, principal security.Principal, err error)
	Logout(ctx context.Context, sessionToken string, r *http.Request) error
}

// AuthFuncs adapts function fields to AdminAuthenticator (handy for tests).
type AuthFuncs struct {
	Bearer   func(ctx context.Context, token string, r *http.Request) (security.Principal, error)
	Session  func(ctx context.Context, token string, r *http.Request) (security.Principal, error)
	LoginFn  func(ctx context.Context, username, password string, r *http.Request) (string, security.Principal, error)
	LogoutFn func(ctx context.Context, sessionToken string, r *http.Request) error
}

func (a AuthFuncs) AuthenticateBearer(ctx context.Context, token string, r *http.Request) (security.Principal, error) {
	if a.Bearer == nil {
		return security.Principal{}, core.Newf(core.KindValidation, "bearer authentication is not configured")
	}
	return a.Bearer(ctx, token, r)
}

func (a AuthFuncs) AuthenticateSession(ctx context.Context, token string, r *http.Request) (security.Principal, error) {
	if a.Session == nil {
		return security.Principal{}, core.Newf(core.KindValidation, "session authentication is not configured")
	}
	return a.Session(ctx, token, r)
}

func (a AuthFuncs) Login(ctx context.Context, username, password string, r *http.Request) (string, security.Principal, error) {
	if a.LoginFn == nil {
		return "", security.Principal{}, core.Newf(core.KindUnsupported, "admin login is not configured")
	}
	return a.LoginFn(ctx, username, password, r)
}

func (a AuthFuncs) Logout(ctx context.Context, sessionToken string, r *http.Request) error {
	if a.LogoutFn != nil {
		return a.LogoutFn(ctx, sessionToken, r)
	}
	return nil
}

// SecurityAuthenticator adapts security.AuthService to AdminAuthenticator.
type SecurityAuthenticator struct {
	Auth *security.AuthService
	TTL  time.Duration
}

func (a *SecurityAuthenticator) ip(r *http.Request) string {
	if r == nil {
		return ""
	}
	return clientIP(r)
}

func (a *SecurityAuthenticator) AuthenticateBearer(ctx context.Context, token string, r *http.Request) (security.Principal, error) {
	if a == nil || a.Auth == nil {
		return security.Principal{}, core.Newf(core.KindUnsupported, "authentication service is not configured")
	}
	if strings.HasPrefix(token, "mk_") {
		return a.Auth.AuthenticateAPIKey(token, a.ip(r))
	}
	if p, err := a.Auth.AuthenticateSession(token, a.ip(r)); err == nil {
		return p, nil
	}
	return a.Auth.AuthenticateAPIKey(token, a.ip(r))
}

func (a *SecurityAuthenticator) AuthenticateSession(ctx context.Context, token string, r *http.Request) (security.Principal, error) {
	if a == nil || a.Auth == nil {
		return security.Principal{}, core.Newf(core.KindUnsupported, "authentication service is not configured")
	}
	return a.Auth.AuthenticateSession(token, a.ip(r))
}

func (a *SecurityAuthenticator) Login(ctx context.Context, username, password string, r *http.Request) (string, security.Principal, error) {
	if a == nil || a.Auth == nil || a.Auth.Store == nil {
		return "", security.Principal{}, core.Newf(core.KindUnsupported, "authentication service is not configured")
	}
	source := "admin"
	if _, found, err := a.Auth.Store.Lookup(username, source); err != nil {
		return "", security.Principal{}, err
	} else if !found {
		// Try the other authentication sources for the username.
		p, perr := a.Auth.Authenticate(security.Credential{Username: username, Source: source}, []byte(password))
		if perr == nil {
			tok, terr := a.Auth.IssueSession(security.Credential{Username: username, Source: source}, "admin-ui", a.ttl())
			return tok, p, terr
		}
		return "", security.Principal{}, perr
	}
	cred := security.Credential{Username: username, Source: source}
	p, err := a.Auth.Authenticate(cred, []byte(password))
	if err != nil {
		return "", security.Principal{}, err
	}
	tok, err := a.Auth.IssueSession(cred, "admin-ui", a.ttl())
	if err != nil {
		return "", security.Principal{}, err
	}
	return tok, p, nil
}

func (a *SecurityAuthenticator) ttl() time.Duration {
	if a.TTL > 0 {
		return a.TTL
	}
	return 12 * time.Hour
}

func (a *SecurityAuthenticator) Logout(ctx context.Context, sessionToken string, r *http.Request) error {
	if a == nil || a.Auth == nil || a.Auth.Store == nil || sessionToken == "" {
		return nil
	}
	users, err := a.Auth.Store.UsersInfo("*")
	if err != nil {
		return nil
	}
	for _, u := range users {
		_ = a.Auth.Store.RevokeSession(security.Credential{Username: u.Username, Source: u.Source}, sessionToken)
	}
	return nil
}

// AdminAuthorizer checks RBAC permission for an admin request.
type AdminAuthorizer func(principal security.Principal, resource string, action security.Action) bool

// RoleRegistryAuthorizer builds an AdminAuthorizer from a security.RoleRegistry.
func RoleRegistryAuthorizer(reg *security.RoleRegistry) AdminAuthorizer {
	if reg == nil {
		reg = security.NewRoleRegistry()
	}
	return func(p security.Principal, resource string, action security.Action) bool {
		return reg.Allows(p, resource, action)
	}
}

// --- AdminServer configuration and request plumbing ---

type AdminConfig struct {
	Service     AdminService
	Auth        AdminAuthenticator
	Authorizer  AdminAuthorizer
	Audit       *security.AuditLog
	RateLimiter *security.RateLimiter
	Metrics     *MetricsRegistry
	SlowLog     *SlowLog

	AllowedOrigins        []string
	AllowInsecureRemote   bool
	AllowUnauthenticated  bool
	Now                   func() time.Time
	ChangePollInterval    time.Duration
	HeartbeatInterval     time.Duration
	MaxBodyBytes          int64
	SessionCookieName     string
	CSRFCookieName        string
	SessionTTL            time.Duration
	EnablePprof           bool
	RequireCSRFForCookies bool
}

type AdminServer struct {
	cfg AdminConfig

	initOnce sync.Once
	mux      *http.ServeMux
}

// NewAdminServer creates the admin HTTP API server.
func NewAdminServer(cfg AdminConfig) *AdminServer {
	return &AdminServer{cfg: cfg}
}

func (s *AdminServer) now() time.Time {
	if s.cfg.Now != nil {
		return s.cfg.Now()
	}
	return time.Now()
}

func (s *AdminServer) sessionCookieName() string {
	if s.cfg.SessionCookieName != "" {
		return s.cfg.SessionCookieName
	}
	return "mkdocument_admin_session"
}

func (s *AdminServer) csrfCookieName() string {
	if s.cfg.CSRFCookieName != "" {
		return s.cfg.CSRFCookieName
	}
	return "mkdocument_admin_csrf"
}

func (s *AdminServer) init() {
	s.initOnce.Do(func() {
		mux := http.NewServeMux()
		mux.HandleFunc("POST /api/v1/session", s.handleLogin)
		mux.HandleFunc("GET /api/v1/session", s.handleSessionInfo)
		mux.HandleFunc("DELETE /api/v1/session", s.handleLogout)

		mux.HandleFunc("GET /api/v1/collections", s.handleListCollections)
		mux.HandleFunc("GET /api/v1/collections/{c}/documents", s.handleListDocuments)
		mux.HandleFunc("POST /api/v1/collections/{c}/documents", s.handleDocumentsAction)
		mux.HandleFunc("GET /api/v1/collections/{c}/indexes", s.handleListIndexes)
		mux.HandleFunc("POST /api/v1/collections/{c}/indexes", s.handleCreateIndex)
		mux.HandleFunc("DELETE /api/v1/collections/{c}/indexes", s.handleDropIndex)
		mux.HandleFunc("POST /api/v1/collections/{c}/aggregate", s.handleAggregate)
		mux.HandleFunc("POST /api/v1/collections/{c}/explain", s.handleExplain)

		mux.HandleFunc("GET /api/v1/stats", s.handleStats)
		mux.HandleFunc("GET /api/v1/metrics", s.handleMetrics)
		mux.HandleFunc("GET /api/v1/cluster", s.handleClusterStatus)
		mux.HandleFunc("POST /api/v1/cluster/{action}", s.handleClusterAction)
		mux.HandleFunc("GET /api/v1/changes", s.handleChanges)
		mux.HandleFunc("POST /api/v1/backup", s.handleBackup)
		mux.HandleFunc("POST /api/v1/restore", s.handleRestore)
		mux.HandleFunc("GET /api/v1/advisor", s.handleAdvisor)
		mux.HandleFunc("POST /api/v1/advisor/apply", s.handleApplyAdvisor)
		mux.HandleFunc("GET /api/v1/profile", s.handleProfile)
		mux.HandleFunc("GET /api/v1/audit", s.handleAudit)
		mux.HandleFunc("POST /api/v1/audit/verify", s.handleAuditVerify)
		mux.HandleFunc("GET /api/v1/users", s.handleListUsers)
		mux.HandleFunc("POST /api/v1/users", s.handleCreateUser)
		mux.HandleFunc("GET /api/v1/devices", s.handleListDevices)
		mux.HandleFunc("POST /api/v1/devices/{id}/revoke", s.handleRevokeDevice)
		mux.HandleFunc("GET /api/v1/sync/scopes", s.handleSyncScopes)
		if s.cfg.EnablePprof {
			mux.HandleFunc("GET /debug/pprof/", s.handlePprof(pprof.Index))
			mux.HandleFunc("POST /debug/pprof/symbol", s.handlePprof(pprof.Symbol))
			mux.HandleFunc("GET /debug/pprof/cmdline", s.handlePprof(pprof.Cmdline))
			mux.HandleFunc("GET /debug/pprof/profile", s.handlePprof(pprof.Profile))
			mux.HandleFunc("GET /debug/pprof/trace", s.handlePprof(pprof.Trace))
			for _, name := range []string{"allocs", "block", "goroutine", "heap", "mutex", "threadcreate"} {
				mux.HandleFunc("GET /debug/pprof/"+name, s.handlePprof(pprof.Handler(name).ServeHTTP))
			}
		}
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			s.writeErrorStatus(w, http.StatusNotFound, "not_found", "admin API route not found")
		})
		s.mux = mux
	})
}

type ctxKey int

const (
	ctxPrincipal ctxKey = iota
	ctxAuthMethod
	ctxSessionToken
)

type authMethod string

const (
	authBearer authMethod = "bearer"
	authCookie authMethod = "cookie"
	authNone   authMethod = "none"
)

func principalFrom(r *http.Request) security.Principal {
	if p, ok := r.Context().Value(ctxPrincipal).(security.Principal); ok {
		return p
	}
	return security.Principal{}
}

func authMethodFrom(r *http.Request) authMethod {
	if m, ok := r.Context().Value(ctxAuthMethod).(authMethod); ok {
		return m
	}
	return authNone
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

func isLoopbackAddr(addr string) bool {
	host := addr
	if h, _, err := net.SplitHostPort(addr); err == nil {
		host = h
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Handler returns the HTTP handler serving the admin API.
func (s *AdminServer) Handler() http.Handler {
	s.init()
	return http.HandlerFunc(s.serveHTTP)
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, core.Newf(core.KindUnsupported, "connection does not support hijacking")
	}
	return h.Hijack()
}

func (s *AdminServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	sw := &statusWriter{ResponseWriter: w}
	defer func() {
		if rec := recover(); rec != nil {
			s.writeError(sw, core.Newf(core.KindInternal, "admin handler panic: %v", rec))
		}
	}()
	if s.handleCORS(sw, r) {
		return
	}
	if !s.cfg.AllowInsecureRemote && r.TLS == nil && !isLoopbackAddr(r.RemoteAddr) {
		s.writeErrorStatus(sw, http.StatusForbidden, "tls_required", "admin API requires TLS for non-loopback connections")
		return
	}
	// Session login is the only unauthenticated API call.
	isLogin := r.Method == http.MethodPost && r.URL.Path == "/api/v1/session"
	if isLogin {
		if !s.allowRate(sw, r, "anonymous:"+clientIP(r), 0) {
			return
		}
		s.mux.ServeHTTP(sw, r)
		return
	}
	principal, method, token, err := s.authenticate(r)
	if err != nil {
		s.writeError(sw, err)
		return
	}
	if !s.cfg.AllowUnauthenticated && method == authNone {
		s.writeErrorStatus(sw, http.StatusUnauthorized, "unauthorized", "authentication required")
		return
	}
	// CSRF: cookie-authenticated mutations require the double-submit token.
	unsafe := r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodPatch || r.Method == http.MethodDelete
	if method == authCookie && unsafe && s.cfg.RequireCSRFForCookies {
		if !s.validCSRF(r) {
			s.writeErrorStatus(sw, http.StatusForbidden, "csrf_failed", "missing or invalid CSRF token")
			return
		}
	}
	if !s.allowRate(sw, r, rateLimitKey(principal, clientIP(r)), 0) {
		return
	}
	ctx := context.WithValue(r.Context(), ctxPrincipal, principal)
	ctx = context.WithValue(ctx, ctxAuthMethod, method)
	ctx = context.WithValue(ctx, ctxSessionToken, token)
	req := r.WithContext(ctx)

	// Audit every mutating call (success or failure) without the payload body.
	if unsafe && s.cfg.Audit != nil {
		defer func() {
			outcome := "success"
			if sw.status >= 400 || sw.status == 0 {
				outcome = "failure"
			}
			resource := r.URL.Path
			details := map[string]any{"method": r.Method, "path": r.URL.Path, "status": sw.status}
			_ = s.cfg.Audit.EmitAdmin(principal.Name, clientIP(r), "admin", resource, outcome, details)
		}()
	}
	s.mux.ServeHTTP(sw, req)
}

func rateLimitKey(p security.Principal, ip string) string {
	if p.Name != "" {
		return p.Name
	}
	return "ip:" + ip
}

func (s *AdminServer) allowRate(w http.ResponseWriter, r *http.Request, key string, extraBytes int64) bool {
	if s.cfg.RateLimiter == nil {
		return true
	}
	n := int64(r.ContentLength)
	if n < 0 {
		n = extraBytes
	}
	ok, waitMS := s.cfg.RateLimiter.Allow("admin", key, 1, uint64(max(n, 0)), s.now().UnixMilli())
	if ok {
		return true
	}
	secs := (waitMS + 999) / 1000
	if secs < 1 {
		secs = 1
	}
	w.Header().Set("Retry-After", strconv.FormatInt(secs, 10))
	s.writeErrorStatus(w, http.StatusTooManyRequests, "rate_limited", "admin API rate limit exceeded")
	return false
}

func (s *AdminServer) validCSRF(r *http.Request) bool {
	header := strings.TrimSpace(r.Header.Get("X-CSRF-Token"))
	if header == "" {
		return false
	}
	cookie, err := r.Cookie(s.csrfCookieName())
	if err != nil || cookie.Value == "" {
		return false
	}
	if len(header) != len(cookie.Value) {
		return false
	}
	var diff byte
	for i := range header {
		diff |= header[i] ^ cookie.Value[i]
	}
	return diff == 0
}

func (s *AdminServer) authenticate(r *http.Request) (security.Principal, authMethod, string, error) {
	if s.cfg.Auth == nil {
		if s.cfg.AllowUnauthenticated {
			return security.Principal{Name: "anonymous"}, authNone, "", nil
		}
		return security.Principal{}, authNone, "", core.Newf(core.KindUnsupported, "admin authentication is not configured")
	}
	if h := r.Header.Get("Authorization"); h != "" {
		tok, ok := bearerToken(h)
		if !ok {
			return security.Principal{}, authBearer, "", &core.Error{Kind: core.KindValidation, Msg: "invalid Authorization header", Details: map[string]string{"reason": "unauthorized"}}
		}
		p, err := s.cfg.Auth.AuthenticateBearer(r.Context(), tok, r)
		if err != nil {
			return security.Principal{}, authBearer, "", &core.Error{Kind: core.KindValidation, Msg: "invalid or expired bearer token", Details: map[string]string{"reason": "unauthorized"}}
		}
		return p, authBearer, tok, nil
	}
	if c, err := r.Cookie(s.sessionCookieName()); err == nil && c.Value != "" {
		p, aerr := s.cfg.Auth.AuthenticateSession(r.Context(), c.Value, r)
		if aerr != nil {
			return security.Principal{}, authCookie, "", &core.Error{Kind: core.KindValidation, Msg: "invalid or expired session", Details: map[string]string{"reason": "unauthorized"}}
		}
		return p, authCookie, c.Value, nil
	}
	if s.cfg.AllowUnauthenticated {
		return security.Principal{Name: "anonymous"}, authNone, "", nil
	}
	return security.Principal{}, authNone, "", &core.Error{Kind: core.KindValidation, Msg: "authentication required", Details: map[string]string{"reason": "unauthorized"}}
}

func bearerToken(h string) (string, bool) {
	const prefix = "bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return "", false
	}
	tok := strings.TrimSpace(h[len(prefix):])
	return tok, tok != ""
}

func (s *AdminServer) authorize(w http.ResponseWriter, r *http.Request, resource string, action security.Action) bool {
	p := principalFrom(r)
	if s.cfg.Authorizer == nil {
		return true
	}
	if !s.cfg.Authorizer(p, resource, action) {
		s.writeErrorStatus(w, http.StatusForbidden, "forbidden", "principal is not authorized for this operation")
		return false
	}
	return true
}

func (s *AdminServer) handleCORS(w http.ResponseWriter, r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return false
	}
	allowed := ""
	for _, o := range s.cfg.AllowedOrigins {
		if o == "*" || o == origin {
			allowed = o
			if o == "*" {
				allowed = origin
			}
			break
		}
	}
	if allowed == "" {
		// Disallowed origin: do not reflect CORS headers and refuse preflight.
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusForbidden)
			return true
		}
		return false
	}
	w.Header().Set("Access-Control-Allow-Origin", allowed)
	w.Header().Add("Vary", "Origin")
	w.Header().Set("Access-Control-Allow-Credentials", "true")
	w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, X-CSRF-Token, Last-Event-ID")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return true
	}
	return false
}

// --- response helpers ---

func docJSON(doc core.Document) (json.RawMessage, error) {
	raw, err := codec.ToRelaxedJSON(doc)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(raw), nil
}

func docsJSON(docs []core.Document) ([]json.RawMessage, error) {
	out := make([]json.RawMessage, len(docs))
	for i, d := range docs {
		raw, err := docJSON(d)
		if err != nil {
			return nil, err
		}
		out[i] = raw
	}
	return out, nil
}

func (s *AdminServer) writeJSON(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		s.writeErrorStatus(w, http.StatusInternalServerError, "internal", "failed to encode response")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

type apiErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (s *AdminServer) writeError(w http.ResponseWriter, err error) {
	status, code := adminStatusAndCode(err)
	msg := "request failed"
	if ce, ok := core.AsError(err); ok && ce.Msg != "" {
		msg = ce.Msg
	} else if err != nil {
		msg = err.Error()
	}
	s.writeErrorStatus(w, status, code, msg)
}

func (s *AdminServer) writeErrorStatus(w http.ResponseWriter, status int, code, msg string) {
	body := map[string]any{"error": apiErrorBody{Code: code, Message: msg}}
	b, _ := json.Marshal(body)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

func adminStatusAndCode(err error) (int, string) {
	if err == nil {
		return http.StatusOK, "ok"
	}
	if ce, ok := core.AsError(err); ok && ce.Details != nil {
		switch ce.Details["reason"] {
		case "unauthorized":
			return http.StatusUnauthorized, "unauthorized"
		case "forbidden":
			return http.StatusForbidden, "forbidden"
		case "bad_request":
			return http.StatusBadRequest, "bad_request"
		case "payload_too_large":
			return http.StatusRequestEntityTooLarge, "payload_too_large"
		case "rate_limited":
			return http.StatusTooManyRequests, "rate_limited"
		case "tls_required":
			return http.StatusForbidden, "tls_required"
		case "csrf_failed":
			return http.StatusForbidden, "csrf_failed"
		case "mongo_code":
			// fall through to kind mapping
		}
		if ce.Details["mongo_code"] == "18" || ce.Details["mongo_code"] == "13" {
			return http.StatusUnauthorized, "unauthorized"
		}
	}
	switch core.KindOf(err) {
	case core.KindDuplicateKey:
		return http.StatusConflict, "duplicate_key"
	case core.KindConflict, core.KindDeadlock, core.KindLockTimeout:
		return http.StatusConflict, "conflict"
	case core.KindNotFound:
		return http.StatusNotFound, "not_found"
	case core.KindValidation:
		return http.StatusBadRequest, "bad_request"
	case core.KindTimeout:
		return http.StatusGatewayTimeout, "timeout"
	case core.KindOverloaded:
		return http.StatusServiceUnavailable, "overloaded"
	case core.KindStorageFull:
		return http.StatusServiceUnavailable, "storage_full"
	case core.KindUnsupported:
		return http.StatusNotImplemented, "unsupported"
	default:
		return http.StatusInternalServerError, "internal"
	}
}

func (s *AdminServer) readBody(w http.ResponseWriter, r *http.Request) (core.Document, error) {
	maxBody := s.cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = core.MaxDocumentBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	data, err := io.ReadAll(r.Body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, core.Newf(core.KindValidation, "request body too large").WithDetail("reason", "payload_too_large")
		}
		return nil, core.Newf(core.KindValidation, "failed to read request body: %v", err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return core.Document{}, nil
	}
	doc, err := codec.FromJSON(string(data))
	if err != nil {
		return nil, core.Newf(core.KindValidation, "invalid JSON body: %v", err)
	}
	return doc, nil
}

// --- pagination helpers ---

type adminPageToken struct {
	V      int `json:"v"`
	Offset int `json:"o"`
}

func encodeAdminCursor(offset int) string {
	b, _ := json.Marshal(adminPageToken{V: 1, Offset: offset})
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeAdminCursor(token string) (int, error) {
	if token == "" {
		return 0, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, core.Newf(core.KindValidation, "invalid cursor")
	}
	var tok adminPageToken
	if err := json.Unmarshal(raw, &tok); err != nil || tok.V != 1 || tok.Offset < 0 {
		return 0, core.Newf(core.KindValidation, "invalid cursor")
	}
	return tok.Offset, nil
}

func parseAdminLimit(r *http.Request, def, maxLimit int) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("limit"))
	if raw == "" {
		return def, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0, core.Newf(core.KindValidation, "limit must be a positive integer")
	}
	if n > maxLimit {
		return 0, core.Newf(core.KindValidation, "limit %d exceeds maximum %d", n, maxLimit)
	}
	return n, nil
}

func paginateBound(offset, limit, total int) (start, end int, next string, err error) {
	if offset < 0 || limit <= 0 {
		return 0, 0, "", core.Newf(core.KindValidation, "invalid pagination bounds")
	}
	if offset > total {
		return 0, 0, "", core.Newf(core.KindValidation, "cursor is out of range")
	}
	start = offset
	end = min(offset+limit, total)
	if end < total {
		next = encodeAdminCursor(end)
	}
	return start, end, next, nil
}

func parseQueryDoc(r *http.Request, name string) (*core.Document, error) {
	raw := r.URL.Query().Get(name)
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	d, err := codec.FromJSON(raw)
	if err != nil {
		return nil, core.Newf(core.KindValidation, "invalid %s: %v", name, err)
	}
	return &d, nil
}

func parseCollection(r *http.Request) (string, string) {
	coll := r.PathValue("c")
	db := r.URL.Query().Get("db")
	if db == "" && strings.Contains(coll, ".") {
		left, right, ok := strings.Cut(coll, ".")
		if ok && left != "" && right != "" {
			return left, right
		}
	}
	return db, coll
}

// --- session/login handlers ---

func (s *AdminServer) setAuthCookies(w http.ResponseWriter, sessionToken, csrfToken string) {
	maxAge := int(s.sessionTTL().Seconds())
	if maxAge <= 0 {
		maxAge = 12 * 3600
	}
	http.SetCookie(w, &http.Cookie{
		Name:     s.sessionCookieName(),
		Value:    sessionToken,
		Path:     "/",
		HttpOnly: true,
		Secure:   true,
		SameSite: http.SameSiteStrictMode,
		MaxAge:   maxAge,
	})
	http.SetCookie(w, &http.Cookie{
		Name:     s.csrfCookieName(),
		Value:    csrfToken,
		Path:     "/",
		HttpOnly: false,
		Secure:   true,
		SameSite: http.SameSiteStrictMode,
		MaxAge:   maxAge,
	})
}

func (s *AdminServer) sessionTTL() time.Duration {
	if s.cfg.SessionTTL > 0 {
		return s.cfg.SessionTTL
	}
	return 12 * time.Hour
}

func (s *AdminServer) clearAuthCookies(w http.ResponseWriter) {
	for _, name := range []string{s.sessionCookieName(), s.csrfCookieName()} {
		http.SetCookie(w, &http.Cookie{Name: name, Value: "", Path: "/", HttpOnly: name == s.sessionCookieName(), Secure: true, SameSite: http.SameSiteStrictMode, MaxAge: -1})
	}
}

func (s *AdminServer) handleLogin(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Auth == nil {
		s.writeErrorStatus(w, http.StatusNotImplemented, "unsupported", "admin login is not configured")
		return
	}
	body, err := s.readBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	username := adminString(body, "username")
	if username == "" {
		username = adminString(body, "name")
	}
	password := adminString(body, "password")
	if username == "" || password == "" {
		s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "username and password are required")
		return
	}
	token, principal, err := s.cfg.Auth.Login(r.Context(), username, password, r)
	if err != nil {
		if s.cfg.Audit != nil {
			_ = s.cfg.Audit.EmitAuth(username, clientIP(r), "failure", map[string]any{"mechanism": "admin_session"})
		}
		s.writeErrorStatus(w, http.StatusUnauthorized, "unauthorized", "invalid credentials")
		return
	}
	csrf := randomToken(24)
	s.setAuthCookies(w, token, csrf)
	if s.cfg.Audit != nil {
		_ = s.cfg.Audit.EmitAuth(principal.Name, clientIP(r), "success", map[string]any{"mechanism": "admin_session"})
	}
	s.writeJSON(w, http.StatusOK, map[string]any{
		"ok":        true,
		"user":      adminPrincipalJSON(principal),
		"csrfToken": csrf,
		"expiresIn": int64(s.sessionTTL().Seconds()),
	})
}

func (s *AdminServer) handleSessionInfo(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]any{
		"ok":   true,
		"user": adminPrincipalJSON(principalFrom(r)),
		"auth": string(authMethodFrom(r)),
	})
}

func (s *AdminServer) handleLogout(w http.ResponseWriter, r *http.Request) {
	tok, _ := r.Context().Value(ctxSessionToken).(string)
	if s.cfg.Auth != nil && tok != "" {
		_ = s.cfg.Auth.Logout(r.Context(), tok, r)
	}
	s.clearAuthCookies(w)
	w.WriteHeader(http.StatusNoContent)
}

func adminPrincipalJSON(p security.Principal) map[string]any {
	return map[string]any{"name": p.Name, "roles": append([]string(nil), p.Roles...)}
}

func adminString(doc core.Document, key string) string {
	if v, ok := adminDocGet(doc, key); ok && v.Kind == core.KindString {
		return v.Str
	}
	return ""
}

func randomToken(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		now := time.Now().UnixNano()
		for i := range b {
			b[i] = byte(now >> (uint(i%8) * 8))
		}
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

// --- collections & documents ---

func (s *AdminServer) handleListCollections(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionFind) {
		return
	}
	p := principalFrom(r)
	cols, err := s.cfg.Service.ListCollections(r.Context(), p, r.URL.Query().Get("db"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	limit, err := parseAdminLimit(r, 100, 1000)
	if err != nil {
		s.writeError(w, err)
		return
	}
	offset, err := decodeAdminCursor(r.URL.Query().Get("cursor"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	start, end, next, err := paginateBound(offset, limit, len(cols))
	if err != nil {
		s.writeError(w, err)
		return
	}
	items := make([]map[string]any, 0, end-start)
	for _, c := range cols[start:end] {
		item := map[string]any{"database": c.Database, "name": c.Name}
		if len(c.Stats) > 0 {
			if raw, derr := docJSON(c.Stats); derr == nil {
				item["stats"] = raw
			}
		}
		items = append(items, item)
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"collections": items, "nextCursor": nullableCursor(next)})
}

func nullableCursor(next string) any {
	if next == "" {
		return nil
	}
	return next
}

func (s *AdminServer) handleListDocuments(w http.ResponseWriter, r *http.Request) {
	db, coll := parseCollection(r)
	if !s.authorize(w, r, coll, security.ActionFind) {
		return
	}
	limit, err := parseAdminLimit(r, 50, 1000)
	if err != nil {
		s.writeError(w, err)
		return
	}
	offset, err := decodeAdminCursor(r.URL.Query().Get("cursor"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	var filter core.Document
	if f, err := parseQueryDoc(r, "filter"); err != nil {
		s.writeError(w, err)
		return
	} else if f != nil {
		filter = *f
	}
	projection, err := parseQueryDoc(r, "projection")
	if err != nil {
		s.writeError(w, err)
		return
	}
	sortDoc, err := parseQueryDoc(r, "sort")
	if err != nil {
		s.writeError(w, err)
		return
	}
	qreq := DocumentQuery{Filter: filter, Projection: projection, Sort: sortDoc, Skip: int64(offset), Limit: int64(limit + 1)}
	docs, err := s.cfg.Service.QueryDocuments(r.Context(), principalFrom(r), qualifiedCollection(db, coll), qreq)
	if err != nil {
		s.writeError(w, err)
		return
	}
	next := ""
	if len(docs) > limit {
		docs = docs[:limit]
		next = encodeAdminCursor(offset + limit)
	}
	raw, err := docsJSON(docs)
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"documents": raw, "nextCursor": nullableCursor(next)})
}

func qualifiedCollection(db, coll string) string {
	if db != "" && !strings.Contains(coll, ".") {
		return db + "." + coll
	}
	return coll
}

func (s *AdminServer) handleDocumentsAction(w http.ResponseWriter, r *http.Request) {
	db, coll := parseCollection(r)
	body, err := s.readBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	action := strings.ToLower(strings.TrimPrefix(adminString(body, "action"), "_"))
	if action == "" {
		action = "insert"
	}
	qcoll := qualifiedCollection(db, coll)
	switch action {
	case "insert":
		if !s.authorize(w, r, coll, security.ActionInsert) {
			return
		}
		docs, err := extractInsertDocs(body)
		if err != nil {
			s.writeError(w, err)
			return
		}
		if len(docs) == 0 {
			s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "no documents supplied")
			return
		}
		res, err := s.cfg.Service.InsertDocuments(r.Context(), principalFrom(r), qcoll, docs)
		if err != nil {
			s.writeError(w, err)
			return
		}
		ids := make([]json.RawMessage, len(res.InsertedIDs))
		for i, id := range res.InsertedIDs {
			raw, jerr := valueJSON(id)
			if jerr != nil {
				s.writeError(w, jerr)
				return
			}
			ids[i] = raw
		}
		s.writeJSON(w, http.StatusCreated, map[string]any{"inserted": len(docs), "insertedIds": ids})
	case "query":
		if !s.authorize(w, r, coll, security.ActionFind) {
			return
		}
		if _, ok := adminDocGet(body, "action"); !ok {
			// unreachable for action=query, but keeps symmetry
		}
		limit, err := adminBodyLimit(body, 50, 1000)
		if err != nil {
			s.writeError(w, err)
			return
		}
		offset, err := decodeAdminCursor(adminString(body, "cursor"))
		if err != nil {
			s.writeError(w, err)
			return
		}
		var filter core.Document
		if v, ok := adminDocGet(body, "filter"); ok && v.Kind == core.KindDocument {
			filter = v.Doc
		}
		var proj, sortDoc *core.Document
		if v, ok := adminDocGet(body, "projection"); ok && v.Kind == core.KindDocument {
			d := v.Doc
			proj = &d
		}
		if v, ok := adminDocGet(body, "sort"); ok && v.Kind == core.KindDocument {
			d := v.Doc
			sortDoc = &d
		}
		docs, err := s.cfg.Service.QueryDocuments(r.Context(), principalFrom(r), qcoll, DocumentQuery{
			Filter: filter, Projection: proj, Sort: sortDoc, Skip: int64(offset), Limit: int64(limit + 1),
		})
		if err != nil {
			s.writeError(w, err)
			return
		}
		next := ""
		if len(docs) > limit {
			docs = docs[:limit]
			next = encodeAdminCursor(offset + limit)
		}
		raw, err := docsJSON(docs)
		if err != nil {
			s.writeError(w, err)
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]any{"documents": raw, "nextCursor": nullableCursor(next)})
	case "update":
		if !s.authorize(w, r, coll, security.ActionUpdate) {
			return
		}
		var filter core.Document
		if v, ok := adminDocGet(body, "filter"); ok && v.Kind == core.KindDocument {
			filter = v.Doc
		} else if v, ok := adminDocGet(body, "q"); ok && v.Kind == core.KindDocument {
			filter = v.Doc
		}
		u, ok := adminDocGet(body, "update")
		if !ok {
			u, ok = adminDocGet(body, "u")
		}
		if !ok || u.Kind == core.KindNull || (u.Kind == 0 && len(u.Doc) == 0 && len(u.Array) == 0) {
			s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "update document is required")
			return
		}
		multi := adminBool(body, "multi")
		upsert := adminBool(body, "upsert")
		res, err := s.cfg.Service.UpdateDocuments(r.Context(), principalFrom(r), qcoll, DocumentUpdate{Filter: filter, Update: u, Multi: multi, Upsert: upsert})
		if err != nil {
			s.writeError(w, err)
			return
		}
		out := map[string]any{"matchedCount": res.MatchedCount, "modifiedCount": res.ModifiedCount}
		if res.UpsertedID != nil {
			if raw, jerr := valueJSON(*res.UpsertedID); jerr == nil {
				out["upsertedId"] = raw
			}
		}
		s.writeJSON(w, http.StatusOK, out)
	case "delete":
		if !s.authorize(w, r, coll, security.ActionRemove) {
			return
		}
		var filter core.Document
		if v, ok := adminDocGet(body, "filter"); ok && v.Kind == core.KindDocument {
			filter = v.Doc
		} else if v, ok := adminDocGet(body, "q"); ok && v.Kind == core.KindDocument {
			filter = v.Doc
		}
		res, err := s.cfg.Service.DeleteDocuments(r.Context(), principalFrom(r), qcoll, DocumentDelete{Filter: filter, Multi: adminBool(body, "multi")})
		if err != nil {
			s.writeError(w, err)
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]any{"deletedCount": res.DeletedCount})
	default:
		s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "unknown document action "+action)
	}
}

func adminBool(doc core.Document, key string) bool {
	if v, ok := adminDocGet(doc, key); ok && v.Kind == core.KindBool {
		return v.Bool
	}
	return false
}

func adminBodyLimit(body core.Document, def, maxLimit int) (int, error) {
	v, ok := adminDocGet(body, "limit")
	if !ok || v.Kind == core.KindNull {
		return def, nil
	}
	n, ok := adminInt(v)
	if !ok || n <= 0 || n > int64(maxLimit) {
		return 0, core.Newf(core.KindValidation, "limit must be between 1 and %d", maxLimit)
	}
	return int(n), nil
}

func extractInsertDocs(body core.Document) ([]core.Document, error) {
	if v, ok := adminDocGet(body, "documents"); ok {
		if v.Kind != core.KindArray {
			return nil, core.Newf(core.KindValidation, "documents must be an array")
		}
		out := make([]core.Document, 0, len(v.Array))
		for _, item := range v.Array {
			if item.Kind != core.KindDocument {
				return nil, core.Newf(core.KindValidation, "documents array must contain objects")
			}
			out = append(out, item.Doc.Clone())
		}
		return out, nil
	}
	if v, ok := adminDocGet(body, "document"); ok {
		if v.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "document must be an object")
		}
		return []core.Document{v.Doc.Clone()}, nil
	}
	// A bare document body inserts the document itself, ignoring the optional
	// "action" selector if present.
	doc := core.Document{}
	for _, f := range body {
		if f.Key == "action" {
			continue
		}
		doc = append(doc, f)
	}
	if len(doc) == 0 {
		return nil, nil
	}
	return []core.Document{doc}, nil
}

// --- indexes, aggregate, explain ---

func (s *AdminServer) handleListIndexes(w http.ResponseWriter, r *http.Request) {
	db, coll := parseCollection(r)
	if !s.authorize(w, r, coll, security.ActionView) {
		return
	}
	idx, err := s.cfg.Service.ListIndexes(r.Context(), principalFrom(r), qualifiedCollection(db, coll))
	if err != nil {
		s.writeError(w, err)
		return
	}
	limit, err := parseAdminLimit(r, 100, 1000)
	if err != nil {
		s.writeError(w, err)
		return
	}
	offset, err := decodeAdminCursor(r.URL.Query().Get("cursor"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	start, end, next, err := paginateBound(offset, limit, len(idx))
	if err != nil {
		s.writeError(w, err)
		return
	}
	raw, err := docsJSON(idx[start:end])
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"indexes": raw, "nextCursor": nullableCursor(next)})
}

func (s *AdminServer) handleCreateIndex(w http.ResponseWriter, r *http.Request) {
	db, coll := parseCollection(r)
	if !s.authorize(w, r, coll, security.ActionCreateIndex) {
		return
	}
	body, err := s.readBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	if len(body) == 0 {
		s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "index spec is required")
		return
	}
	res, err := s.cfg.Service.CreateIndex(r.Context(), principalFrom(r), qualifiedCollection(db, coll), body)
	if err != nil {
		s.writeError(w, err)
		return
	}
	out := map[string]any{"ok": true}
	if len(res) > 0 {
		if raw, derr := docJSON(res); derr == nil {
			out["result"] = raw
		}
	}
	if name := adminString(body, "name"); name != "" {
		out["name"] = name
	}
	s.writeJSON(w, http.StatusCreated, out)
}

func (s *AdminServer) handleDropIndex(w http.ResponseWriter, r *http.Request) {
	db, coll := parseCollection(r)
	if !s.authorize(w, r, coll, security.ActionCreateIndex) {
		return
	}
	name := r.URL.Query().Get("name")
	if name == "" {
		body, err := s.readBody(w, r)
		if err == nil {
			name = adminString(body, "name")
		}
	}
	if name == "" {
		s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "index name is required")
		return
	}
	if err := s.cfg.Service.DropIndex(r.Context(), principalFrom(r), qualifiedCollection(db, coll), name); err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"ok": true, "dropped": name})
}

func (s *AdminServer) handleAggregate(w http.ResponseWriter, r *http.Request) {
	db, coll := parseCollection(r)
	if !s.authorize(w, r, coll, security.ActionFind) {
		return
	}
	body, err := s.readBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	pv, ok := adminDocGet(body, "pipeline")
	if !ok || pv.Kind != core.KindArray {
		s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "pipeline must be an array")
		return
	}
	pipeline := make([]core.Document, 0, len(pv.Array))
	for _, item := range pv.Array {
		if item.Kind != core.KindDocument {
			s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "pipeline stages must be objects")
			return
		}
		pipeline = append(pipeline, item.Doc.Clone())
	}
	docs, err := s.cfg.Service.Aggregate(r.Context(), principalFrom(r), qualifiedCollection(db, coll), pipeline)
	if err != nil {
		s.writeError(w, err)
		return
	}
	raw, err := docsJSON(docs)
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"documents": raw})
}

func (s *AdminServer) handleExplain(w http.ResponseWriter, r *http.Request) {
	db, coll := parseCollection(r)
	if !s.authorize(w, r, coll, security.ActionFind) {
		return
	}
	body, err := s.readBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	req := ExplainRequest{Verbosity: adminString(body, "verbosity")}
	if req.Verbosity == "" {
		req.Verbosity = "queryPlanner"
	}
	if v, ok := adminDocGet(body, "filter"); ok && v.Kind == core.KindDocument {
		req.Filter = v.Doc.Clone()
	} else if v, ok := adminDocGet(body, "query"); ok && v.Kind == core.KindDocument {
		req.Filter = v.Doc.Clone()
	}
	if pv, ok := adminDocGet(body, "pipeline"); ok && pv.Kind == core.KindArray {
		for _, item := range pv.Array {
			if item.Kind == core.KindDocument {
				req.Pipeline = append(req.Pipeline, item.Doc.Clone())
			}
		}
	}
	res, err := s.cfg.Service.Explain(r.Context(), principalFrom(r), qualifiedCollection(db, coll), req)
	if err != nil {
		s.writeError(w, err)
		return
	}
	raw, err := docJSON(res)
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"explain": raw})
}

// --- stats, metrics, cluster ---

func (s *AdminServer) handleStats(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionView) {
		return
	}
	stats, err := s.cfg.Service.Stats(r.Context(), principalFrom(r))
	if err != nil {
		s.writeError(w, err)
		return
	}
	out := map[string]any{}
	if len(stats) > 0 {
		if raw, derr := docJSON(stats); derr == nil {
			var m map[string]any
			if json.Unmarshal(raw, &m) == nil {
				out = m
			}
		}
	}
	if s.cfg.Metrics != nil {
		counters := map[string]uint64{}
		for _, name := range s.cfg.Metrics.MetricNames() {
			counters[name] = s.cfg.Metrics.CounterValue(name)
		}
		out["metrics"] = counters
	}
	s.writeJSON(w, http.StatusOK, out)
}

func (s *AdminServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionView) {
		return
	}
	var body string
	if s.cfg.Metrics != nil {
		body = s.cfg.Metrics.RenderPrometheus()
	}
	if body == "" {
		body = "# no metrics registered\n"
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, body)
}

func (s *AdminServer) handleClusterStatus(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionView) {
		return
	}
	res, err := s.cfg.Service.ClusterStatus(r.Context(), principalFrom(r))
	if err != nil {
		s.writeError(w, err)
		return
	}
	raw, err := docJSON(res)
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"cluster": raw})
}

func (s *AdminServer) handleClusterAction(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionAdmin) {
		return
	}
	action := strings.TrimSpace(r.PathValue("action"))
	if action == "" {
		s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "cluster action is required")
		return
	}
	body, err := s.readBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	res, err := s.cfg.Service.ClusterAction(r.Context(), principalFrom(r), action, body)
	if err != nil {
		s.writeError(w, err)
		return
	}
	out := map[string]any{"ok": true, "action": action}
	if len(res) > 0 {
		if raw, derr := docJSON(res); derr == nil {
			out["result"] = raw
		}
	}
	s.writeJSON(w, http.StatusOK, out)
}

// --- changes (SSE / WebSocket) ---

func (s *AdminServer) handleChanges(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionChangeStream) {
		return
	}
	since := r.URL.Query().Get("since")
	if since == "" {
		since = r.Header.Get("Last-Event-ID")
	}
	collection := r.URL.Query().Get("collection")
	if collection == "" {
		collection = r.URL.Query().Get("c")
	}
	if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		s.handleChangesWS(w, r, collection, since)
		return
	}
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	if flusher != nil {
		flusher.Flush()
	}
	poll := s.cfg.ChangePollInterval
	if poll <= 0 {
		poll = 100 * time.Millisecond
	}
	heartbeat := s.cfg.HeartbeatInterval
	if heartbeat <= 0 {
		heartbeat = 15 * time.Second
	}
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	hb := time.NewTicker(heartbeat)
	defer hb.Stop()
	token := since
	for {
		res, err := s.cfg.Service.Changes(r.Context(), principalFrom(r), ChangesRequest{Collection: collection, Since: token, Limit: 100})
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			errJSON, _ := json.Marshal(map[string]any{"error": apiErrorBody{Code: "internal", Message: err.Error()}})
			_, _ = io.WriteString(w, "event: error\ndata: "+string(errJSON)+"\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
		if res.NextToken != "" {
			token = res.NextToken
		}
		for _, ev := range res.Events {
			evToken := token
			for _, key := range []string{"_id", "token", "resumeToken", "seq"} {
				if v, ok := adminDocGet(ev, key); ok {
					switch v.Kind {
					case core.KindString:
						if v.Str != "" {
							evToken = v.Str
						}
					case core.KindInt64:
						evToken = strconv.FormatInt(v.Int64, 10)
					case core.KindInt32:
						evToken = strconv.FormatInt(int64(v.Int32), 10)
					}
					break
				}
			}
			token = evToken
			data, jerr := docJSON(ev)
			if jerr != nil {
				continue
			}
			_, _ = io.WriteString(w, "id: "+evToken+"\nevent: change\ndata: "+string(data)+"\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		}
		if res.Done {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-hb.C:
			_, _ = io.WriteString(w, ": heartbeat\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		case <-ticker.C:
		}
	}
}

func (s *AdminServer) handleChangesWS(w http.ResponseWriter, r *http.Request, collection, since string) {
	key := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if key == "" {
		s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "missing Sec-WebSocket-Key")
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		s.writeErrorStatus(w, http.StatusNotImplemented, "unsupported", "websocket upgrade unsupported")
		return
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	accept := base64.StdEncoding.EncodeToString(sum[:])
	_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n")
	_ = rw.Flush()
	token := since
	poll := s.cfg.ChangePollInterval
	if poll <= 0 {
		poll = 100 * time.Millisecond
	}
	for {
		res, err := s.cfg.Service.Changes(r.Context(), principalFrom(r), ChangesRequest{Collection: collection, Since: token, Limit: 100})
		if err != nil {
			return
		}
		if res.NextToken != "" {
			token = res.NextToken
		}
		for _, ev := range res.Events {
			evToken := token
			for _, key := range []string{"_id", "token", "resumeToken", "seq"} {
				if v, ok := adminDocGet(ev, key); ok && v.Kind == core.KindString && v.Str != "" {
					evToken = v.Str
					break
				}
			}
			token = evToken
			payload, jerr := docJSON(ev)
			if jerr != nil {
				continue
			}
			if err := wsWriteFrame(rw, 0x1, payload); err != nil {
				return
			}
			if err := rw.Flush(); err != nil {
				return
			}
		}
		if res.Done {
			_ = wsWriteFrame(rw, 0x8, nil)
			_ = rw.Flush()
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(poll):
			_ = rw.Flush()
		}
	}
}

func wsWriteFrame(w io.Writer, opcode byte, payload []byte) error {
	var header [10]byte
	header[0] = 0x80 | opcode
	n := len(payload)
	switch {
	case n < 126:
		header[1] = byte(n)
		if _, err := w.Write(header[:2]); err != nil {
			return err
		}
	case n <= 0xFFFF:
		header[1] = 126
		header[2] = byte(n >> 8)
		header[3] = byte(n)
		if _, err := w.Write(header[:4]); err != nil {
			return err
		}
	default:
		header[1] = 127
		for i := 0; i < 8; i++ {
			header[2+i] = byte(uint64(n) >> (56 - 8*i))
		}
		if _, err := w.Write(header[:10]); err != nil {
			return err
		}
	}
	if n > 0 {
		_, err := w.Write(payload)
		return err
	}
	return nil
}

// --- backup / restore ---

func (s *AdminServer) handleBackup(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionAdmin) {
		return
	}
	body, err := s.readBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	res, err := s.cfg.Service.Backup(r.Context(), principalFrom(r), body)
	if err != nil {
		s.writeError(w, err)
		return
	}
	out := map[string]any{"ok": true}
	if len(res) > 0 {
		if raw, derr := docJSON(res); derr == nil {
			out["result"] = raw
		}
	}
	s.writeJSON(w, http.StatusOK, out)
}

func (s *AdminServer) handleRestore(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionAdmin) {
		return
	}
	body, err := s.readBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	res, err := s.cfg.Service.Restore(r.Context(), principalFrom(r), body)
	if err != nil {
		s.writeError(w, err)
		return
	}
	out := map[string]any{"ok": true}
	if len(res) > 0 {
		if raw, derr := docJSON(res); derr == nil {
			out["result"] = raw
		}
	}
	s.writeJSON(w, http.StatusOK, out)
}

// --- advisor / profile / audit ---

func recommendationJSON(recs []Recommendation) []map[string]any {
	out := make([]map[string]any, len(recs))
	for i, rec := range recs {
		out[i] = map[string]any{
			"collection":                rec.Collection,
			"action":                    rec.Action,
			"estimated_improvement_pct": rec.EstimatedImprovementPct,
			"rationale":                 rec.Rationale,
		}
	}
	return out
}

func (s *AdminServer) handleAdvisor(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionView) {
		return
	}
	recs, err := s.cfg.Service.Advisor(r.Context(), principalFrom(r))
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"recommendations": recommendationJSON(recs)})
}

func (s *AdminServer) handleApplyAdvisor(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionAdmin) {
		return
	}
	body, err := s.readBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	req := AdvisorApplyRequest{Collection: adminString(body, "collection"), Action: adminString(body, "action")}
	if v, ok := adminDocGet(body, "spec"); ok && v.Kind == core.KindDocument {
		req.Spec = v.Doc.Clone()
	} else if v, ok := adminDocGet(body, "index"); ok && v.Kind == core.KindDocument {
		req.Spec = v.Doc.Clone()
	} else if _, ok := adminDocGet(body, "key"); ok {
		req.Spec = body.Clone()
	}
	if req.Action == "" {
		req.Action = "create_index"
	}
	res, err := s.cfg.Service.ApplyAdvisor(r.Context(), principalFrom(r), req)
	if err != nil {
		s.writeError(w, err)
		return
	}
	out := map[string]any{"ok": true, "action": req.Action}
	if len(res) > 0 {
		if raw, derr := docJSON(res); derr == nil {
			out["result"] = raw
		}
	}
	s.writeJSON(w, http.StatusOK, out)
}

func slowQueryJSON(entries []SlowQueryEntry) []map[string]any {
	out := make([]map[string]any, len(entries))
	for i, en := range entries {
		out[i] = map[string]any{
			"shape_hash":    en.ShapeHash,
			"namespace":     en.Namespace,
			"duration_ms":   en.DurationMS,
			"rows_examined": en.RowsExamined,
			"rows_returned": en.RowsReturned,
			"plan_summary":  en.PlanSummary,
		}
	}
	return out
}

func (s *AdminServer) handleProfile(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionView) {
		return
	}
	limit, err := parseAdminLimit(r, 50, 1000)
	if err != nil {
		s.writeError(w, err)
		return
	}
	offset, err := decodeAdminCursor(r.URL.Query().Get("cursor"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	filter := r.URL.Query().Get("filter")
	if filter == "" {
		filter = r.URL.Query().Get("namespace")
	}
	var entries []SlowQueryEntry
	if s.cfg.Service != nil {
		entries, err = s.cfg.Service.Profile(r.Context(), principalFrom(r), ProfileRequest{Filter: filter, Limit: 0})
		if err != nil {
			if s.cfg.SlowLog == nil {
				s.writeError(w, err)
				return
			}
			entries = nil
		}
	}
	if entries == nil && s.cfg.SlowLog != nil {
		entries = s.cfg.SlowLog.Recent(0)
		if filter != "" {
			filtered := entries[:0]
			for _, en := range entries {
				if en.Namespace == filter || en.PlanSummary == filter {
					filtered = append(filtered, en)
				}
			}
			entries = filtered
		}
	}
	start, end, next, err := paginateBound(offset, limit, len(entries))
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"entries": slowQueryJSON(entries[start:end]), "nextCursor": nullableCursor(next)})
}

func auditEntryJSON(e security.AuditEntry) map[string]any {
	return map[string]any{
		"seq":       e.Seq,
		"ts":        e.TSMs,
		"principal": e.Principal,
		"source_ip": e.SourceIP,
		"action":    e.Action,
		"resource":  e.Resource,
		"outcome":   e.Outcome,
		"details":   e.Details,
		"prev_hash": fmt.Sprintf("%x", e.PrevHash[:]),
		"hash":      fmt.Sprintf("%x", e.Hash[:]),
	}
}

func parseAuditFilter(r *http.Request) (security.AuditFilter, error) {
	q := r.URL.Query()
	f := security.AuditFilter{
		Principal: q.Get("principal"),
		SourceIP:  q.Get("source_ip"),
		Action:    q.Get("action"),
		Resource:  q.Get("resource"),
		Outcome:   q.Get("outcome"),
	}
	parseUint := func(name string) (uint64, error) {
		raw := q.Get(name)
		if raw == "" {
			return 0, nil
		}
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return 0, core.Newf(core.KindValidation, "invalid %s", name)
		}
		return n, nil
	}
	var err error
	if f.FromSeq, err = parseUint("from_seq"); err != nil {
		return f, err
	}
	if f.ToSeq, err = parseUint("to_seq"); err != nil {
		return f, err
	}
	if q.Get("from_seq") != "" || q.Get("to_seq") != "" {
		f.HasRange = true
	}
	parseI64 := func(name string) (int64, error) {
		raw := q.Get(name)
		if raw == "" {
			return 0, nil
		}
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return 0, core.Newf(core.KindValidation, "invalid %s", name)
		}
		return n, nil
	}
	if f.FromTS, err = parseI64("from_ts"); err != nil {
		return f, err
	}
	if f.ToTS, err = parseI64("to_ts"); err != nil {
		return f, err
	}
	return f, nil
}

func (s *AdminServer) handleAudit(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionView) {
		return
	}
	filter, err := parseAuditFilter(r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	limit, err := parseAdminLimit(r, 100, 1000)
	if err != nil {
		s.writeError(w, err)
		return
	}
	offset, err := decodeAdminCursor(r.URL.Query().Get("cursor"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	var entries []security.AuditEntry
	if s.cfg.Service != nil {
		entries, err = s.cfg.Service.AuditSearch(r.Context(), principalFrom(r), filter)
		if err != nil && s.cfg.Audit == nil {
			s.writeError(w, err)
			return
		}
	}
	if entries == nil && s.cfg.Audit != nil {
		entries, err = s.cfg.Audit.Search(filter)
		if err != nil {
			s.writeError(w, err)
			return
		}
	}
	start, end, next, err := paginateBound(offset, limit, len(entries))
	if err != nil {
		s.writeError(w, err)
		return
	}
	items := make([]map[string]any, 0, end-start)
	for _, e := range entries[start:end] {
		items = append(items, auditEntryJSON(e))
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"entries": items, "nextCursor": nullableCursor(next)})
}

func (s *AdminServer) handleAuditVerify(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionAdmin) {
		return
	}
	valid, err := s.cfg.Service.AuditVerify(r.Context(), principalFrom(r))
	if err != nil && s.cfg.Audit != nil {
		valid, err = s.cfg.Audit.Verify()
	}
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"valid": valid})
}

// --- users, devices, sync scopes ---

func userInfoJSON(u UserInfo) map[string]any {
	return map[string]any{
		"id":         u.ID,
		"username":   u.Username,
		"source":     u.Source,
		"roles":      append([]string(nil), u.Roles...),
		"authzEpoch": u.AuthzEpoch,
		"devices":    append([]string(nil), u.Devices...),
	}
}

func (s *AdminServer) handleListUsers(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionAdmin) {
		return
	}
	limit, err := parseAdminLimit(r, 100, 1000)
	if err != nil {
		s.writeError(w, err)
		return
	}
	offset, err := decodeAdminCursor(r.URL.Query().Get("cursor"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	users, err := s.cfg.Service.ListUsers(r.Context(), principalFrom(r))
	if err != nil {
		s.writeError(w, err)
		return
	}
	start, end, next, err := paginateBound(offset, limit, len(users))
	if err != nil {
		s.writeError(w, err)
		return
	}
	items := make([]map[string]any, 0, end-start)
	for _, u := range users[start:end] {
		items = append(items, userInfoJSON(u))
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"users": items, "nextCursor": nullableCursor(next)})
}

func (s *AdminServer) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionAdmin) {
		return
	}
	body, err := s.readBody(w, r)
	if err != nil {
		s.writeError(w, err)
		return
	}
	req := CreateUserRequest{
		Username: adminString(body, "username"),
		Source:   adminString(body, "source"),
		Password: adminString(body, "password"),
	}
	if v, ok := adminDocGet(body, "roles"); ok && v.Kind == core.KindArray {
		for _, item := range v.Array {
			if item.Kind == core.KindString {
				req.Roles = append(req.Roles, item.Str)
			}
		}
	}
	if v, ok := adminDocGet(body, "customData"); ok {
		raw, jerr := codec.ToExtendedJSON(core.Document{{Key: "v", Value: v}})
		if jerr == nil {
			if cd, ok := adminDocGet(core.Document{{Key: "v", Value: v}}, "v"); ok {
				_ = cd
			}
			var wrap map[string]json.RawMessage
			if json.Unmarshal([]byte(raw), &wrap) == nil {
				req.CustomData = wrap["v"]
			}
		}
	}
	if req.Username == "" || req.Password == "" {
		s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "username and password are required")
		return
	}
	u, err := s.cfg.Service.CreateUser(r.Context(), principalFrom(r), req)
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusCreated, map[string]any{"ok": true, "user": userInfoJSON(u)})
}

func deviceInfoJSON(d DeviceInfo) map[string]any {
	return map[string]any{
		"id":       d.ID,
		"username": d.Username,
		"source":   d.Source,
		"type":     d.Type,
		"revoked":  d.Revoked,
	}
}

func (s *AdminServer) handleListDevices(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionAdmin) {
		return
	}
	limit, err := parseAdminLimit(r, 100, 1000)
	if err != nil {
		s.writeError(w, err)
		return
	}
	offset, err := decodeAdminCursor(r.URL.Query().Get("cursor"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	devices, err := s.cfg.Service.ListDevices(r.Context(), principalFrom(r))
	if err != nil {
		s.writeError(w, err)
		return
	}
	start, end, next, err := paginateBound(offset, limit, len(devices))
	if err != nil {
		s.writeError(w, err)
		return
	}
	items := make([]map[string]any, 0, end-start)
	for _, d := range devices[start:end] {
		items = append(items, deviceInfoJSON(d))
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"devices": items, "nextCursor": nullableCursor(next)})
}

func (s *AdminServer) handleRevokeDevice(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionAdmin) {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		s.writeErrorStatus(w, http.StatusBadRequest, "bad_request", "device id is required")
		return
	}
	res, err := s.cfg.Service.RevokeDevice(r.Context(), principalFrom(r), id)
	if err != nil {
		s.writeError(w, err)
		return
	}
	out := map[string]any{"ok": true, "deviceId": id, "revoked": true}
	if len(res) > 0 {
		if raw, derr := docJSON(res); derr == nil {
			out["result"] = raw
		}
	}
	s.writeJSON(w, http.StatusOK, out)
}

func (s *AdminServer) handleSyncScopes(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, "*", security.ActionView) {
		return
	}
	res, err := s.cfg.Service.SyncScopes(r.Context(), principalFrom(r))
	if err != nil {
		s.writeError(w, err)
		return
	}
	raw, err := docJSON(res)
	if err != nil {
		s.writeError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"scopes": raw})
}

func (s *AdminServer) handlePprof(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if principalFrom(r).Name == "" {
			s.writeErrorStatus(w, http.StatusUnauthorized, "unauthorized", "authentication required")
			return
		}
		if !s.authorize(w, r, "*", security.ActionAdmin) {
			return
		}
		next(w, r)
	}
}

// HandleRequest routes one admin API request and returns the response body.
// It is kept for callers that only need the JSON body without an auth context;
// unauthenticated use is denied unless a default server is configured via
// DefaultAdminServer.
func HandleRequest(method, path string, body []byte) ([]byte, error) {
	srv := DefaultAdminServer()
	if srv == nil {
		return nil, core.Newf(core.KindUnsupported, "admin HTTP API: construct observe.NewAdminServer to serve requests")
	}
	var reader io.Reader
	if body != nil {
		reader = strings.NewReader(string(body))
	}
	req, err := http.NewRequest(method, path, reader)
	if err != nil {
		return nil, err
	}
	req.RemoteAddr = "127.0.0.1:0"
	rec := &adminResponseRecorder{header: make(http.Header)}
	srv.Handler().ServeHTTP(rec, req)
	if rec.status >= 400 {
		return []byte(rec.body.String()), core.Newf(core.KindValidation, "admin API returned status %d", rec.status)
	}
	return []byte(rec.body.String()), nil
}

type adminResponseRecorder struct {
	header http.Header
	status int
	body   strings.Builder
}

func (r *adminResponseRecorder) Header() http.Header { return r.header }
func (r *adminResponseRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
}
func (r *adminResponseRecorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.body.Write(p)
}

var (
	defaultAdminMu     sync.RWMutex
	defaultAdminServer *AdminServer
)

// SetDefaultAdminServer installs the process-level admin server used by the
// legacy HandleRequest helper.
func SetDefaultAdminServer(s *AdminServer) {
	defaultAdminMu.Lock()
	defaultAdminServer = s
	defaultAdminMu.Unlock()
}

// DefaultAdminServer returns the process-level admin server, if any.
func DefaultAdminServer() *AdminServer {
	defaultAdminMu.RLock()
	defer defaultAdminMu.RUnlock()
	return defaultAdminServer
}

// Compile-time check that EngineAdminService satisfies AdminService.
var _ AdminService = (*EngineAdminService)(nil)
