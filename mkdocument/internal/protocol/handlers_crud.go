package protocol

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Request types produced by the strict command parser (M5-07). Handlers validate
// BSON types, required fields and unknown options before forwarding the command
// to the Engine seam. All request structs include the parsed ReadConcern and
// WriteConcern envelope values when present.

type ReadConcern struct {
	Level            string
	AfterClusterTime *uint64
	Provenance       string
}

type WriteConcern struct {
	W         *int
	WTag      string
	WMajority bool
	J         *bool
	FSync     *bool
	WTimeout  *int64
}

type ReadPreference struct {
	Mode string
	Tags []core.Document
}

type CommandEnvelope struct {
	DB               string
	SessionID        SessionID
	HasSession       bool
	TxnNumber        uint64
	HasTxnNumber     bool
	Autocommit       *bool
	StartTransaction *bool
	ReadConcern      *ReadConcern
	WriteConcern     *WriteConcern
	MaxTimeMS        *int64
	Comment          core.Value
	HasComment       bool
	ReadPreference   *ReadPreference
	APIVersion       string
	APIStrict        bool
	APIDeprecation   bool
}

type FindRequest struct {
	Collection   string
	Filter       core.Document
	Projection   *core.Document
	Sort         *core.Document
	Skip         int64
	Limit        int64
	BatchSize    *int64
	SingleBatch  bool
	Hint         core.Value
	HasHint      bool
	Collation    *core.Document
	AllowDiskUse *bool
	Tailable     bool
	AwaitData    bool
	Let          *core.Document
	ReadConcern  *ReadConcern
}

type InsertRequest struct {
	Collection               string
	Documents                []core.Document
	Ordered                  bool
	BypassDocumentValidation bool
	WriteConcern             *WriteConcern
}

type UpdateStatement struct {
	Q            core.Document
	U            core.Value // document replacement/update operators or aggregation pipeline array
	Multi        bool
	Upsert       bool
	ArrayFilters *[]core.Document
	Hint         core.Value
	HasHint      bool
	Collation    *core.Document
	Let          *core.Document
}

type UpdateRequest struct {
	Collection               string
	Updates                  []UpdateStatement
	Ordered                  bool
	BypassDocumentValidation bool
	Let                      *core.Document
	WriteConcern             *WriteConcern
}

type DeleteStatement struct {
	Q         core.Document
	Limit     int32
	Collation *core.Document
	Hint      core.Value
	HasHint   bool
}

type DeleteRequest struct {
	Collection   string
	Deletes      []DeleteStatement
	Ordered      bool
	WriteConcern *WriteConcern
}

type FindAndModifyRequest struct {
	Collection               string
	Query                    core.Document
	Sort                     *core.Document
	Remove                   bool
	Update                   core.Value
	HasUpdate                bool
	New                      bool
	Fields                   *core.Document
	Upsert                   bool
	BypassDocumentValidation bool
	ArrayFilters             *[]core.Document
	Hint                     core.Value
	HasHint                  bool
	Collation                *core.Document
	Let                      *core.Document
	WriteConcern             *WriteConcern
}

type GetMoreRequest struct {
	CursorID   int64
	Collection string
	BatchSize  *int32
	MaxTimeMS  *int64
	Comment    *string
}

type KillCursorsRequest struct {
	Collection string
	Cursors    []int64
}

type CountRequest struct {
	Collection  string
	Query       core.Document
	Skip        int64
	Limit       int64
	Hint        core.Value
	HasHint     bool
	Collation   *core.Document
	ReadConcern *ReadConcern
}

type DistinctRequest struct {
	Collection  string
	Key         string
	Query       core.Document
	Collation   *core.Document
	ReadConcern *ReadConcern
}

type AggregateRequest struct {
	Collection       string
	Pipeline         []core.Document
	Cursor           core.Document
	HasCursor        bool
	AllowDiskUse     *bool
	Collation        *core.Document
	Hint             core.Value
	HasHint          bool
	Let              *core.Document
	BypassValidation bool
	ReadConcern      *ReadConcern
	WriteConcern     *WriteConcern
}

type IndexSpecDoc struct {
	Name          string
	Key           core.Document
	Unique        bool
	Sparse        bool
	Hidden        bool
	ExpireAfter   *int64
	PartialFilter *core.Document
	Collation     *core.Document
	Raw           core.Document
}

type CreateIndexesRequest struct {
	Collection      string
	Indexes         []IndexSpecDoc
	CommitQuorum    core.Value
	HasCommitQuorum bool
	WriteConcern    *WriteConcern
}

type DropIndexesRequest struct {
	Collection   string
	Index        core.Value // string, document or array of strings/documents
	WriteConcern *WriteConcern
}

type ListIndexesRequest struct {
	Collection  string
	Cursor      core.Document
	HasCursor   bool
	NameOnly    bool
	ReadConcern *ReadConcern
}

type ListCollectionsRequest struct {
	Filter      core.Document
	NameOnly    bool
	Authorized  bool
	Cursor      core.Document
	HasCursor   bool
	ReadConcern *ReadConcern
}

type ListDatabasesRequest struct {
	Filter      core.Document
	NameOnly    bool
	Authorized  bool
	ReadConcern *ReadConcern
}

type DropRequest struct {
	Collection   string
	WriteConcern *WriteConcern
}

type CreateRequest struct {
	Collection       string
	Capped           bool
	Size             int64
	Max              int64
	Validator        *core.Document
	ValidationLevel  string
	ValidationAction string
	ViewOn           string
	Pipeline         []core.Document
	Collation        *core.Document
	WriteConcern     *WriteConcern
}

type CollModRequest struct {
	Collection   string
	Options      core.Document // validated option fields (excluding collMod)
	WriteConcern *WriteConcern
}

type RenameCollectionRequest struct {
	From         string
	To           string
	FromDB       string
	FromColl     string
	ToDB         string
	ToColl       string
	DropTarget   bool
	WriteConcern *WriteConcern
}

type BulkWriteOp struct {
	Kind         string // insertOne, updateOne, updateMany, replaceOne, deleteOne, deleteMany
	Document     *core.Document
	Filter       *core.Document
	Update       *core.Value
	Upsert       bool
	Collation    *core.Document
	Hint         core.Value
	HasHint      bool
	ArrayFilters *[]core.Document
	Let          *core.Document
}

type BulkWriteRequest struct {
	Namespaces               []string
	Ops                      []BulkWriteOp
	Ordered                  bool
	BypassDocumentValidation bool
	VerboseResults           bool
	WriteConcern             *WriteConcern
}

type TransactionRequest struct {
	Operation    string // commitTransaction, abortTransaction, startTransaction
	WriteConcern *WriteConcern
	ReadConcern  *ReadConcern
}

// --- argument reader / scalar helpers ---

func mongoErrorf(code int, format string, args ...any) error {
	return NewCodeError(code, fmt.Sprintf(format, args...))
}

func typeErr(field string, want string, v core.Value) error {
	return mongoErrorf(CodeTypeMismatch, "BSON field '%s' is the wrong type '%s', expected type '%s'", field, v.TypeName(), want)
}

func badValuef(format string, args ...any) error {
	return mongoErrorf(CodeBadValue, format, args...)
}

func parseErr(format string, args ...any) error {
	return mongoErrorf(CodeFailedToParse, format, args...)
}

func wantString(field string, v core.Value) (string, error) {
	if v.Kind != core.KindString {
		return "", typeErr(field, "string", v)
	}
	return v.Str, nil
}

func wantNonEmptyString(field string, v core.Value) (string, error) {
	s, err := wantString(field, v)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(s) == "" {
		return "", badValuef("BSON field '%s' must be a non-empty string", field)
	}
	return s, nil
}

func wantBool(field string, v core.Value) (bool, error) {
	if v.Kind != core.KindBool {
		return false, typeErr(field, "bool", v)
	}
	return v.Bool, nil
}

func wantDoc(field string, v core.Value) (core.Document, error) {
	if v.Kind != core.KindDocument {
		return nil, typeErr(field, "object", v)
	}
	return v.Doc, nil
}

func wantArray(field string, v core.Value) ([]core.Value, error) {
	if v.Kind != core.KindArray {
		return nil, typeErr(field, "array", v)
	}
	return v.Array, nil
}

func wantInt64(field string, v core.Value) (int64, error) {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), nil
	case core.KindInt64:
		return v.Int64, nil
	case core.KindDouble:
		if math.IsNaN(v.Double) || math.IsInf(v.Double, 0) || math.Trunc(v.Double) != v.Double || v.Double < math.MinInt64 || v.Double > math.MaxInt64 {
			return 0, badValuef("BSON field '%s' must be an integer", field)
		}
		return int64(v.Double), nil
	default:
		return 0, typeErr(field, "long", v)
	}
}

func wantNonNegativeInt64(field string, v core.Value) (int64, error) {
	n, err := wantInt64(field, v)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, badValuef("BSON field '%s' must be non-negative, got %d", field, n)
	}
	return n, nil
}

func wantNumber(field string, v core.Value) (float64, error) {
	switch v.Kind {
	case core.KindInt32:
		return float64(v.Int32), nil
	case core.KindInt64:
		return float64(v.Int64), nil
	case core.KindDouble:
		if math.IsNaN(v.Double) || math.IsInf(v.Double, 0) {
			return 0, badValuef("BSON field '%s' must be finite", field)
		}
		return v.Double, nil
	case core.KindDecimal128:
		r, ok := core.NumericRat(v)
		if !ok {
			return 0, badValuef("BSON field '%s' is not a finite number", field)
		}
		f, _ := r.Float64()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, badValuef("BSON field '%s' must be finite", field)
		}
		return f, nil
	default:
		return 0, typeErr(field, "number", v)
	}
}

func wantZeroInt(field string, v core.Value) error {
	n, err := wantInt64(field, v)
	if err != nil {
		return err
	}
	if n != 0 {
		return badValuef("BSON field '%s' must be 0 or 1", field)
	}
	return nil
}

func wantOne(field string, v core.Value) error {
	switch v.Kind {
	case core.KindInt32:
		if v.Int32 != 1 {
			return badValuef("BSON field '%s' must be 1", field)
		}
		return nil
	case core.KindInt64:
		if v.Int64 != 1 {
			return badValuef("BSON field '%s' must be 1", field)
		}
		return nil
	case core.KindDouble:
		if v.Double != 1 {
			return badValuef("BSON field '%s' must be 1", field)
		}
		return nil
	case core.KindBool:
		if !v.Bool {
			return badValuef("BSON field '%s' must be 1 or true", field)
		}
		return nil
	default:
		return typeErr(field, "number", v)
	}
}

func validateCollectionArg(field, coll string) error {
	if coll == "" || strings.ContainsRune(coll, '\x00') {
		return badValuef("BSON field '%s' must be a non-empty collection name", field)
	}
	if len(coll) > 255 {
		return badValuef("BSON field '%s' collection name is too long", field)
	}
	return nil
}

func validateFieldPath(field, path string) error {
	if path == "" || strings.ContainsRune(path, '\x00') {
		return badValuef("BSON field '%s' must be a non-empty field path", field)
	}
	if strings.HasPrefix(path, "$") {
		return badValuef("BSON field '%s' must not start with '$'", field)
	}
	return nil
}

// argReader enforces required/duplicate/unknown command fields.
type argReader struct {
	cmd    string
	values map[string]core.Value
	used   map[string]bool
}

func newArgReader(cmd string, doc core.Document) (*argReader, error) {
	r := &argReader{cmd: cmd, values: make(map[string]core.Value), used: make(map[string]bool)}
	seen := make(map[string]bool)
	for _, f := range doc {
		if isEnvelopeKey(f.Key) {
			continue
		}
		if seen[f.Key] {
			return nil, badValuef("duplicate field '%s' in command '%s'", f.Key, cmd)
		}
		seen[f.Key] = true
		r.values[f.Key] = f.Value
	}
	return r, nil
}

func (r *argReader) get(name string) (core.Value, bool) {
	v, ok := r.values[name]
	if ok {
		r.used[name] = true
	}
	return v, ok
}

func (r *argReader) require(name string) (core.Value, error) {
	v, ok := r.get(name)
	if !ok {
		return core.Value{}, parseErr("BSON field '%s.%s' is missing but a required field", r.cmd, name)
	}
	return v, nil
}

func (r *argReader) finish() error {
	for k := range r.values {
		if !r.used[k] {
			return badValuef("BSON field '%s.%s' is an unknown field", r.cmd, k)
		}
	}
	return nil
}

func parseDocList(field string, v core.Value, max int) ([]core.Document, error) {
	arr, err := wantArray(field, v)
	if err != nil {
		return nil, err
	}
	if len(arr) > max {
		return nil, badValuef("BSON field '%s' array has %d elements, exceeding maximum %d", field, len(arr), max)
	}
	out := make([]core.Document, len(arr))
	for i, e := range arr {
		d, err := wantDoc(fmt.Sprintf("%s[%d]", field, i), e)
		if err != nil {
			return nil, err
		}
		out[i] = d
	}
	return out, nil
}

func parseCursorDoc(field string, v core.Value) (core.Document, error) {
	d, err := wantDoc(field, v)
	if err != nil {
		return nil, err
	}
	for _, f := range d {
		switch f.Key {
		case "batchSize":
			if _, err := wantNonNegativeInt64(field+".batchSize", f.Value); err != nil {
				return nil, err
			}
		default:
			return nil, badValuef("BSON field '%s.%s' is an unknown field", field, f.Key)
		}
	}
	return d, nil
}

func isTextScoreMeta(d core.Document) bool {
	for _, f := range d {
		if f.Key == "$meta" && f.Value.Kind == core.KindString && f.Value.Str == "textScore" {
			return true
		}
	}
	return false
}

func parseFindRequest(r *argReader, env *CommandEnvelope) (*FindRequest, error) {
	v, err := r.require("find")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("find", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("find", coll); err != nil {
		return nil, err
	}
	req := &FindRequest{Collection: coll, ReadConcern: env.ReadConcern}
	if v, ok := r.get("filter"); ok {
		d, err := wantDoc("filter", v)
		if err != nil {
			return nil, err
		}
		req.Filter = d
	}
	if v, ok := r.get("projection"); ok {
		d, err := wantDoc("projection", v)
		if err != nil {
			return nil, err
		}
		req.Projection = &d
	}
	if v, ok := r.get("sort"); ok {
		d, err := wantDoc("sort", v)
		if err != nil {
			return nil, err
		}
		if len(d) == 0 {
			return nil, badValuef("BSON field 'find.sort' must not be empty")
		}
		for idx, f := range d {
			if f.Value.Kind == core.KindInt32 {
				if f.Value.Int32 != 1 && f.Value.Int32 != -1 {
					return nil, badValuef("BSON field 'find.sort.%s' must be 1 or -1", f.Key)
				}
			} else if f.Value.Kind == core.KindInt64 {
				if f.Value.Int64 != 1 && f.Value.Int64 != -1 {
					return nil, badValuef("BSON field 'find.sort.%s' must be 1 or -1", f.Key)
				}
			} else if f.Value.Kind == core.KindDouble {
				if f.Value.Double != 1 && f.Value.Double != -1 {
					return nil, badValuef("BSON field 'find.sort.%s' must be 1 or -1", f.Key)
				}
			} else if f.Value.Kind == core.KindDocument && isTextScoreMeta(f.Value.Doc) {
				// $meta textScore sorts descending by BM25 relevance.
				d[idx].Value = core.Value{Kind: core.KindInt32, Int32: -1}
			} else {
				return nil, typeErr("find.sort."+f.Key, "number", f.Value)
			}
		}
		req.Sort = &d
	}
	if v, ok := r.get("skip"); ok {
		n, err := wantNonNegativeInt64("find.skip", v)
		if err != nil {
			return nil, err
		}
		req.Skip = n
	}
	if v, ok := r.get("limit"); ok {
		n, err := wantInt64("find.limit", v)
		if err != nil {
			return nil, err
		}
		if n == math.MinInt64 {
			return nil, badValuef("BSON field 'find.limit' is out of range")
		}
		if n < 0 {
			req.SingleBatch = true
			n = -n
		}
		req.Limit = n
	}
	if v, ok := r.get("batchSize"); ok {
		n, err := wantNonNegativeInt64("find.batchSize", v)
		if err != nil {
			return nil, err
		}
		req.BatchSize = &n
	}
	if v, ok := r.get("singleBatch"); ok {
		b, err := wantBool("find.singleBatch", v)
		if err != nil {
			return nil, err
		}
		req.SingleBatch = req.SingleBatch || b
	}
	if v, ok := r.get("allowDiskUse"); ok {
		b, err := wantBool("find.allowDiskUse", v)
		if err != nil {
			return nil, err
		}
		req.AllowDiskUse = &b
	}
	if v, ok := r.get("hint"); ok {
		if v.Kind != core.KindString && v.Kind != core.KindDocument {
			return nil, typeErr("find.hint", "string or object", v)
		}
		req.Hint, req.HasHint = v, true
	}
	if v, ok := r.get("collation"); ok {
		d, err := wantDoc("find.collation", v)
		if err != nil {
			return nil, err
		}
		req.Collation = &d
	}
	if v, ok := r.get("let"); ok {
		d, err := wantDoc("find.let", v)
		if err != nil {
			return nil, err
		}
		req.Let = &d
	}
	if v, ok := r.get("tailable"); ok {
		b, err := wantBool("find.tailable", v)
		if err != nil {
			return nil, err
		}
		req.Tailable = b
	}
	if v, ok := r.get("awaitData"); ok {
		b, err := wantBool("find.awaitData", v)
		if err != nil {
			return nil, err
		}
		req.AwaitData = b
	}
	for _, opt := range []string{"noCursorTimeout", "showRecordId", "allowPartialResults", "returnKey"} {
		if v, ok := r.get(opt); ok {
			if _, err := wantBool("find."+opt, v); err != nil {
				return nil, err
			}
		}
	}
	for _, opt := range []string{"min", "max"} {
		if v, ok := r.get(opt); ok {
			if _, err := wantDoc("find."+opt, v); err != nil {
				return nil, err
			}
		}
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseInsertRequest(r *argReader, env *CommandEnvelope) (*InsertRequest, error) {
	v, err := r.require("insert")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("insert", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("insert", coll); err != nil {
		return nil, err
	}
	docsVal, err := r.require("documents")
	if err != nil {
		return nil, err
	}
	docs, err := parseDocList("documents", docsVal, core.MaxWriteBatchSize)
	if err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return nil, badValuef("BSON field 'insert.documents' must be a non-empty array")
	}
	req := &InsertRequest{Collection: coll, Documents: docs, Ordered: true, WriteConcern: env.WriteConcern}
	if v, ok := r.get("ordered"); ok {
		b, err := wantBool("insert.ordered", v)
		if err != nil {
			return nil, err
		}
		req.Ordered = b
	}
	if v, ok := r.get("bypassDocumentValidation"); ok {
		b, err := wantBool("insert.bypassDocumentValidation", v)
		if err != nil {
			return nil, err
		}
		req.BypassDocumentValidation = b
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseUpdateStatements(field string, v core.Value) ([]UpdateStatement, error) {
	arr, err := wantArray(field, v)
	if err != nil {
		return nil, err
	}
	if len(arr) == 0 {
		return nil, badValuef("BSON field '%s' must be a non-empty array", field)
	}
	if len(arr) > core.MaxWriteBatchSize {
		return nil, badValuef("BSON field '%s' exceeds maximum batch size %d", field, core.MaxWriteBatchSize)
	}
	out := make([]UpdateStatement, len(arr))
	for i, e := range arr {
		prefix := fmt.Sprintf("%s[%d]", field, i)
		d, err := wantDoc(prefix, e)
		if err != nil {
			return nil, err
		}
		var stmt UpdateStatement
		seen := map[string]bool{}
		for _, f := range d {
			if seen[f.Key] {
				return nil, badValuef("duplicate field '%s.%s'", prefix, f.Key)
			}
			seen[f.Key] = true
			switch f.Key {
			case "q":
				q, err := wantDoc(prefix+".q", f.Value)
				if err != nil {
					return nil, err
				}
				stmt.Q = q
			case "u":
				if f.Value.Kind != core.KindDocument && f.Value.Kind != core.KindArray {
					return nil, typeErr(prefix+".u", "object or array", f.Value)
				}
				if f.Value.Kind == core.KindArray {
					for j, p := range f.Value.Array {
						if p.Kind != core.KindDocument {
							return nil, typeErr(fmt.Sprintf("%s.u[%d]", prefix, j), "object", p)
						}
					}
				}
				stmt.U = f.Value
			case "multi":
				b, err := wantBool(prefix+".multi", f.Value)
				if err != nil {
					return nil, err
				}
				stmt.Multi = b
			case "upsert":
				b, err := wantBool(prefix+".upsert", f.Value)
				if err != nil {
					return nil, err
				}
				stmt.Upsert = b
			case "arrayFilters":
				arr, err := parseDocList(prefix+".arrayFilters", f.Value, core.MaxWriteBatchSize)
				if err != nil {
					return nil, err
				}
				stmt.ArrayFilters = &arr
			case "hint":
				if f.Value.Kind != core.KindString && f.Value.Kind != core.KindDocument {
					return nil, typeErr(prefix+".hint", "string or object", f.Value)
				}
				stmt.Hint, stmt.HasHint = f.Value, true
			case "collation":
				cd, err := wantDoc(prefix+".collation", f.Value)
				if err != nil {
					return nil, err
				}
				stmt.Collation = &cd
			case "let":
				ld, err := wantDoc(prefix+".let", f.Value)
				if err != nil {
					return nil, err
				}
				stmt.Let = &ld
			default:
				return nil, badValuef("BSON field '%s.%s' is an unknown field", prefix, f.Key)
			}
		}
		if !seen["q"] {
			return nil, parseErr("BSON field '%s.q' is missing but a required field", prefix)
		}
		if !seen["u"] {
			return nil, parseErr("BSON field '%s.u' is missing but a required field", prefix)
		}
		out[i] = stmt
	}
	return out, nil
}

func parseUpdateRequest(r *argReader, env *CommandEnvelope) (*UpdateRequest, error) {
	v, err := r.require("update")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("update", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("update", coll); err != nil {
		return nil, err
	}
	uv, err := r.require("updates")
	if err != nil {
		return nil, err
	}
	stmts, err := parseUpdateStatements("updates", uv)
	if err != nil {
		return nil, err
	}
	req := &UpdateRequest{Collection: coll, Updates: stmts, Ordered: true, WriteConcern: env.WriteConcern}
	if v, ok := r.get("ordered"); ok {
		b, err := wantBool("update.ordered", v)
		if err != nil {
			return nil, err
		}
		req.Ordered = b
	}
	if v, ok := r.get("bypassDocumentValidation"); ok {
		b, err := wantBool("update.bypassDocumentValidation", v)
		if err != nil {
			return nil, err
		}
		req.BypassDocumentValidation = b
	}
	if v, ok := r.get("let"); ok {
		d, err := wantDoc("update.let", v)
		if err != nil {
			return nil, err
		}
		req.Let = &d
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseDeleteRequest(r *argReader, env *CommandEnvelope) (*DeleteRequest, error) {
	v, err := r.require("delete")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("delete", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("delete", coll); err != nil {
		return nil, err
	}
	dv, err := r.require("deletes")
	if err != nil {
		return nil, err
	}
	arr, err := wantArray("deletes", dv)
	if err != nil {
		return nil, err
	}
	if len(arr) == 0 || len(arr) > core.MaxWriteBatchSize {
		return nil, badValuef("BSON field 'delete.deletes' must have between 1 and %d documents", core.MaxWriteBatchSize)
	}
	req := &DeleteRequest{Collection: coll, Ordered: true, WriteConcern: env.WriteConcern}
	for i, e := range arr {
		prefix := fmt.Sprintf("deletes[%d]", i)
		d, err := wantDoc(prefix, e)
		if err != nil {
			return nil, err
		}
		var stmt DeleteStatement
		seen := map[string]bool{}
		for _, f := range d {
			if seen[f.Key] {
				return nil, badValuef("duplicate field '%s.%s'", prefix, f.Key)
			}
			seen[f.Key] = true
			switch f.Key {
			case "q":
				q, err := wantDoc(prefix+".q", f.Value)
				if err != nil {
					return nil, err
				}
				stmt.Q = q
			case "limit":
				n, err := wantInt64(prefix+".limit", f.Value)
				if err != nil {
					return nil, err
				}
				if n != 0 && n != 1 {
					return nil, badValuef("BSON field '%s.limit' must be 0 or 1", prefix)
				}
				stmt.Limit = int32(n)
			case "collation":
				cd, err := wantDoc(prefix+".collation", f.Value)
				if err != nil {
					return nil, err
				}
				stmt.Collation = &cd
			case "hint":
				if f.Value.Kind != core.KindString && f.Value.Kind != core.KindDocument {
					return nil, typeErr(prefix+".hint", "string or object", f.Value)
				}
				stmt.Hint, stmt.HasHint = f.Value, true
			default:
				return nil, badValuef("BSON field '%s.%s' is an unknown field", prefix, f.Key)
			}
		}
		if !seen["q"] {
			return nil, parseErr("BSON field '%s.q' is missing but a required field", prefix)
		}
		if !seen["limit"] {
			return nil, parseErr("BSON field '%s.limit' is missing but a required field", prefix)
		}
		req.Deletes = append(req.Deletes, stmt)
	}
	if v, ok := r.get("ordered"); ok {
		b, err := wantBool("delete.ordered", v)
		if err != nil {
			return nil, err
		}
		req.Ordered = b
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseFindAndModifyRequest(r *argReader, cmd string, env *CommandEnvelope) (*FindAndModifyRequest, error) {
	v, err := r.require(cmd)
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString(cmd, v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg(cmd, coll); err != nil {
		return nil, err
	}
	req := &FindAndModifyRequest{Collection: coll, WriteConcern: env.WriteConcern}
	if v, ok := r.get("query"); ok {
		d, err := wantDoc("query", v)
		if err != nil {
			return nil, err
		}
		req.Query = d
	}
	if v, ok := r.get("sort"); ok {
		d, err := wantDoc("sort", v)
		if err != nil {
			return nil, err
		}
		req.Sort = &d
	}
	if v, ok := r.get("remove"); ok {
		b, err := wantBool("remove", v)
		if err != nil {
			return nil, err
		}
		req.Remove = b
	}
	if v, ok := r.get("update"); ok {
		if v.Kind != core.KindDocument && v.Kind != core.KindArray {
			return nil, typeErr("update", "object or array", v)
		}
		if v.Kind == core.KindArray {
			for j, p := range v.Array {
				if p.Kind != core.KindDocument {
					return nil, typeErr(fmt.Sprintf("update[%d]", j), "object", p)
				}
			}
		}
		req.Update, req.HasUpdate = v, true
	}
	if v, ok := r.get("new"); ok {
		b, err := wantBool("new", v)
		if err != nil {
			return nil, err
		}
		req.New = b
	}
	if v, ok := r.get("fields"); ok {
		d, err := wantDoc("fields", v)
		if err != nil {
			return nil, err
		}
		req.Fields = &d
	}
	if v, ok := r.get("upsert"); ok {
		b, err := wantBool("upsert", v)
		if err != nil {
			return nil, err
		}
		req.Upsert = b
	}
	if v, ok := r.get("bypassDocumentValidation"); ok {
		b, err := wantBool("bypassDocumentValidation", v)
		if err != nil {
			return nil, err
		}
		req.BypassDocumentValidation = b
	}
	if v, ok := r.get("arrayFilters"); ok {
		arr, err := parseDocList("arrayFilters", v, core.MaxWriteBatchSize)
		if err != nil {
			return nil, err
		}
		req.ArrayFilters = &arr
	}
	if v, ok := r.get("hint"); ok {
		if v.Kind != core.KindString && v.Kind != core.KindDocument {
			return nil, typeErr("hint", "string or object", v)
		}
		req.Hint, req.HasHint = v, true
	}
	if v, ok := r.get("collation"); ok {
		d, err := wantDoc("collation", v)
		if err != nil {
			return nil, err
		}
		req.Collation = &d
	}
	if v, ok := r.get("let"); ok {
		d, err := wantDoc("let", v)
		if err != nil {
			return nil, err
		}
		req.Let = &d
	}
	if req.Remove && req.HasUpdate {
		return nil, badValuef("Cannot specify both 'remove' and 'update' in findAndModify")
	}
	if !req.Remove && !req.HasUpdate {
		return nil, badValuef("findAndModify requires either 'remove' or 'update'")
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseGetMoreRequest(r *argReader, env *CommandEnvelope) (*GetMoreRequest, error) {
	v, err := r.require("getMore")
	if err != nil {
		return nil, err
	}
	id, err := wantInt64("getMore", v)
	if err != nil {
		return nil, err
	}
	if id == 0 {
		return nil, badValuef("BSON field 'getMore' must be a non-zero cursor id")
	}
	cv, err := r.require("collection")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("collection", cv)
	if err != nil {
		return nil, err
	}
	req := &GetMoreRequest{CursorID: id, Collection: coll, MaxTimeMS: env.MaxTimeMS}
	if v, ok := r.get("batchSize"); ok {
		n, err := wantNonNegativeInt64("batchSize", v)
		if err != nil {
			return nil, err
		}
		if n > math.MaxInt32 {
			return nil, badValuef("BSON field 'batchSize' is out of range")
		}
		b := int32(n)
		req.BatchSize = &b
	}
	if env.HasComment && env.Comment.Kind == core.KindString {
		s := env.Comment.Str
		req.Comment = &s
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseKillCursorsRequest(r *argReader, env *CommandEnvelope) (*KillCursorsRequest, error) {
	v, err := r.require("killCursors")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("killCursors", v)
	if err != nil {
		return nil, err
	}
	av, err := r.require("cursors")
	if err != nil {
		return nil, err
	}
	arr, err := wantArray("cursors", av)
	if err != nil {
		return nil, err
	}
	if len(arr) > 10000 {
		return nil, badValuef("BSON field 'cursors' exceeds maximum 10000 cursor ids")
	}
	req := &KillCursorsRequest{Collection: coll}
	for i, e := range arr {
		id, err := wantInt64(fmt.Sprintf("cursors[%d]", i), e)
		if err != nil {
			return nil, err
		}
		req.Cursors = append(req.Cursors, id)
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseCountRequest(r *argReader, env *CommandEnvelope) (*CountRequest, error) {
	v, err := r.require("count")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("count", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("count", coll); err != nil {
		return nil, err
	}
	req := &CountRequest{Collection: coll, ReadConcern: env.ReadConcern}
	if v, ok := r.get("query"); ok {
		d, err := wantDoc("query", v)
		if err != nil {
			return nil, err
		}
		req.Query = d
	}
	if v, ok := r.get("skip"); ok {
		n, err := wantNonNegativeInt64("skip", v)
		if err != nil {
			return nil, err
		}
		req.Skip = n
	}
	if v, ok := r.get("limit"); ok {
		n, err := wantInt64("limit", v)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, badValuef("BSON field 'count.limit' must be non-negative")
		}
		req.Limit = n
	}
	if v, ok := r.get("hint"); ok {
		if v.Kind != core.KindString && v.Kind != core.KindDocument {
			return nil, typeErr("hint", "string or object", v)
		}
		req.Hint, req.HasHint = v, true
	}
	if v, ok := r.get("collation"); ok {
		d, err := wantDoc("collation", v)
		if err != nil {
			return nil, err
		}
		req.Collation = &d
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseDistinctRequest(r *argReader, env *CommandEnvelope) (*DistinctRequest, error) {
	v, err := r.require("distinct")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("distinct", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("distinct", coll); err != nil {
		return nil, err
	}
	kv, err := r.require("key")
	if err != nil {
		return nil, err
	}
	key, err := wantNonEmptyString("key", kv)
	if err != nil {
		return nil, err
	}
	if err := validateFieldPath("key", key); err != nil {
		return nil, err
	}
	req := &DistinctRequest{Collection: coll, Key: key, ReadConcern: env.ReadConcern}
	if v, ok := r.get("query"); ok {
		d, err := wantDoc("query", v)
		if err != nil {
			return nil, err
		}
		req.Query = d
	}
	if v, ok := r.get("collation"); ok {
		d, err := wantDoc("collation", v)
		if err != nil {
			return nil, err
		}
		req.Collation = &d
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseAggregateRequest(r *argReader, env *CommandEnvelope) (*AggregateRequest, error) {
	v, err := r.require("aggregate")
	if err != nil {
		return nil, err
	}
	req := &AggregateRequest{ReadConcern: env.ReadConcern, WriteConcern: env.WriteConcern}
	switch v.Kind {
	case core.KindString:
		if err := validateCollectionArg("aggregate", v.Str); err != nil {
			return nil, err
		}
		req.Collection = v.Str
	case core.KindInt32:
		if v.Int32 != 1 {
			return nil, badValuef("BSON field 'aggregate' must be a collection name or 1")
		}
	case core.KindInt64:
		if v.Int64 != 1 {
			return nil, badValuef("BSON field 'aggregate' must be a collection name or 1")
		}
	case core.KindDouble:
		if v.Double != 1 {
			return nil, badValuef("BSON field 'aggregate' must be a collection name or 1")
		}
	default:
		return nil, typeErr("aggregate", "string", v)
	}
	pv, err := r.require("pipeline")
	if err != nil {
		return nil, err
	}
	pipe, err := parseDocList("pipeline", pv, 1000)
	if err != nil {
		return nil, err
	}
	for i, stage := range pipe {
		if len(stage) != 1 {
			return nil, badValuef("pipeline stage %d must contain exactly one field", i)
		}
		if !strings.HasPrefix(stage[0].Key, "$") {
			return nil, badValuef("pipeline stage %d field %q must start with '$'", i, stage[0].Key)
		}
	}
	req.Pipeline = pipe
	if v, ok := r.get("cursor"); ok {
		d, err := parseCursorDoc("cursor", v)
		if err != nil {
			return nil, err
		}
		req.Cursor, req.HasCursor = d, true
	}
	if v, ok := r.get("allowDiskUse"); ok {
		b, err := wantBool("allowDiskUse", v)
		if err != nil {
			return nil, err
		}
		req.AllowDiskUse = &b
	}
	if v, ok := r.get("collation"); ok {
		d, err := wantDoc("collation", v)
		if err != nil {
			return nil, err
		}
		req.Collation = &d
	}
	if v, ok := r.get("hint"); ok {
		if v.Kind != core.KindString && v.Kind != core.KindDocument {
			return nil, typeErr("hint", "string or object", v)
		}
		req.Hint, req.HasHint = v, true
	}
	if v, ok := r.get("let"); ok {
		d, err := wantDoc("let", v)
		if err != nil {
			return nil, err
		}
		req.Let = &d
	}
	if v, ok := r.get("bypassDocumentValidation"); ok {
		b, err := wantBool("bypassDocumentValidation", v)
		if err != nil {
			return nil, err
		}
		req.BypassValidation = b
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseCreateIndexesRequest(r *argReader, env *CommandEnvelope) (*CreateIndexesRequest, error) {
	v, err := r.require("createIndexes")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("createIndexes", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("createIndexes", coll); err != nil {
		return nil, err
	}
	iv, err := r.require("indexes")
	if err != nil {
		return nil, err
	}
	arr, err := wantArray("indexes", iv)
	if err != nil {
		return nil, err
	}
	if len(arr) == 0 {
		return nil, badValuef("BSON field 'createIndexes.indexes' must be a non-empty array")
	}
	if len(arr) > 1000 {
		return nil, badValuef("too many index specifications")
	}
	req := &CreateIndexesRequest{Collection: coll, WriteConcern: env.WriteConcern}
	allowed := map[string]bool{
		"key": true, "name": true, "unique": true, "sparse": true, "expireAfterSeconds": true,
		"partialFilterExpression": true, "hidden": true, "collation": true, "weights": true,
		"default_language": true, "language_override": true, "textIndexVersion": true,
		"2dsphereIndexVersion": true, "bits": true, "min": true, "max": true, "bucketSize": true,
		"wildcardProjection": true, "storageEngine": true, "background": true, "version": true,
	}
	for i, e := range arr {
		prefix := fmt.Sprintf("indexes[%d]", i)
		d, err := wantDoc(prefix, e)
		if err != nil {
			return nil, err
		}
		var spec IndexSpecDoc
		spec.Raw = d
		seen := map[string]bool{}
		for _, f := range d {
			if seen[f.Key] {
				return nil, badValuef("duplicate field '%s.%s'", prefix, f.Key)
			}
			seen[f.Key] = true
			if !allowed[f.Key] {
				return nil, badValuef("BSON field '%s.%s' is an unknown field", prefix, f.Key)
			}
			switch f.Key {
			case "key":
				kd, err := wantDoc(prefix+".key", f.Value)
				if err != nil {
					return nil, err
				}
				if len(kd) == 0 {
					return nil, badValuef("BSON field '%s.key' must not be empty", prefix)
				}
				for _, kf := range kd {
					if kf.Value.Kind == core.KindInt32 && (kf.Value.Int32 == 1 || kf.Value.Int32 == -1) {
						continue
					}
					if kf.Value.Kind == core.KindInt64 && (kf.Value.Int64 == 1 || kf.Value.Int64 == -1) {
						continue
					}
					if kf.Value.Kind == core.KindDouble && (kf.Value.Double == 1 || kf.Value.Double == -1) {
						continue
					}
					if kf.Value.Kind == core.KindString {
						switch kf.Value.Str {
						case "text", "2dsphere", "2d", "hashed":
							continue
						}
					}
					return nil, badValuef("BSON field '%s.key.%s' has an invalid index key value", prefix, kf.Key)
				}
				spec.Key = kd
			case "name":
				name, err := wantNonEmptyString(prefix+".name", f.Value)
				if err != nil {
					return nil, err
				}
				spec.Name = name
			case "unique":
				b, err := wantBool(prefix+".unique", f.Value)
				if err != nil {
					return nil, err
				}
				spec.Unique = b
			case "sparse":
				b, err := wantBool(prefix+".sparse", f.Value)
				if err != nil {
					return nil, err
				}
				spec.Sparse = b
			case "hidden":
				b, err := wantBool(prefix+".hidden", f.Value)
				if err != nil {
					return nil, err
				}
				spec.Hidden = b
			case "expireAfterSeconds":
				n, err := wantNonNegativeInt64(prefix+".expireAfterSeconds", f.Value)
				if err != nil {
					return nil, err
				}
				spec.ExpireAfter = &n
			case "partialFilterExpression":
				pd, err := wantDoc(prefix+".partialFilterExpression", f.Value)
				if err != nil {
					return nil, err
				}
				spec.PartialFilter = &pd
			case "collation":
				cd, err := wantDoc(prefix+".collation", f.Value)
				if err != nil {
					return nil, err
				}
				spec.Collation = &cd
			case "weights":
				if _, err := wantDoc(prefix+".weights", f.Value); err != nil {
					return nil, err
				}
			case "wildcardProjection":
				if _, err := wantDoc(prefix+".wildcardProjection", f.Value); err != nil {
					return nil, err
				}
			case "storageEngine":
				if _, err := wantDoc(prefix+".storageEngine", f.Value); err != nil {
					return nil, err
				}
			case "default_language", "language_override":
				if _, err := wantString(prefix+"."+f.Key, f.Value); err != nil {
					return nil, err
				}
			case "background":
				if _, err := wantBool(prefix+".background", f.Value); err != nil {
					return nil, err
				}
			case "bits":
				if n, err := wantInt64(prefix+".bits", f.Value); err != nil || n <= 0 {
					if err != nil {
						return nil, err
					}
					return nil, badValuef("BSON field '%s.bits' must be positive", prefix)
				}
			case "min", "max":
				if _, err := wantNumber(prefix+"."+f.Key, f.Value); err != nil {
					return nil, err
				}
			case "bucketSize":
				if _, err := wantNumber(prefix+".bucketSize", f.Value); err != nil {
					return nil, err
				}
			case "textIndexVersion", "2dsphereIndexVersion", "version":
				if _, err := wantInt64(prefix+"."+f.Key, f.Value); err != nil {
					return nil, err
				}
			}
		}
		if !seen["key"] {
			return nil, parseErr("BSON field '%s.key' is missing but a required field", prefix)
		}
		if !seen["name"] {
			return nil, parseErr("BSON field '%s.name' is missing but a required field", prefix)
		}
		req.Indexes = append(req.Indexes, spec)
	}
	if v, ok := r.get("commitQuorum"); ok {
		if v.Kind != core.KindString && v.Kind != core.KindInt32 && v.Kind != core.KindInt64 && v.Kind != core.KindDouble {
			return nil, typeErr("commitQuorum", "string or number", v)
		}
		req.CommitQuorum, req.HasCommitQuorum = v, true
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseDropIndexesRequest(r *argReader, env *CommandEnvelope) (*DropIndexesRequest, error) {
	v, err := r.require("dropIndexes")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("dropIndexes", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("dropIndexes", coll); err != nil {
		return nil, err
	}
	iv, err := r.require("index")
	if err != nil {
		return nil, err
	}
	switch iv.Kind {
	case core.KindString, core.KindDocument:
	case core.KindArray:
		if len(iv.Array) == 0 {
			return nil, badValuef("BSON field 'dropIndexes.index' array must not be empty")
		}
		for i, e := range iv.Array {
			if e.Kind != core.KindString && e.Kind != core.KindDocument {
				return nil, typeErr(fmt.Sprintf("index[%d]", i), "string or object", e)
			}
		}
	default:
		return nil, typeErr("index", "string or object", iv)
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &DropIndexesRequest{Collection: coll, Index: iv, WriteConcern: env.WriteConcern}, nil
}

func parseListIndexesRequest(r *argReader, env *CommandEnvelope) (*ListIndexesRequest, error) {
	v, err := r.require("listIndexes")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("listIndexes", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("listIndexes", coll); err != nil {
		return nil, err
	}
	req := &ListIndexesRequest{Collection: coll, ReadConcern: env.ReadConcern}
	if v, ok := r.get("cursor"); ok {
		d, err := parseCursorDoc("cursor", v)
		if err != nil {
			return nil, err
		}
		req.Cursor, req.HasCursor = d, true
	}
	if v, ok := r.get("nameOnly"); ok {
		b, err := wantBool("nameOnly", v)
		if err != nil {
			return nil, err
		}
		req.NameOnly = b
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseListCollectionsRequest(r *argReader, env *CommandEnvelope) (*ListCollectionsRequest, error) {
	v, err := r.require("listCollections")
	if err != nil {
		return nil, err
	}
	if err := wantOne("listCollections", v); err != nil {
		return nil, err
	}
	req := &ListCollectionsRequest{ReadConcern: env.ReadConcern}
	if v, ok := r.get("filter"); ok {
		d, err := wantDoc("filter", v)
		if err != nil {
			return nil, err
		}
		req.Filter = d
	}
	if v, ok := r.get("nameOnly"); ok {
		b, err := wantBool("nameOnly", v)
		if err != nil {
			return nil, err
		}
		req.NameOnly = b
	}
	if v, ok := r.get("authorizedCollections"); ok {
		b, err := wantBool("authorizedCollections", v)
		if err != nil {
			return nil, err
		}
		req.Authorized = b
	}
	if v, ok := r.get("cursor"); ok {
		d, err := parseCursorDoc("cursor", v)
		if err != nil {
			return nil, err
		}
		req.Cursor, req.HasCursor = d, true
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseListDatabasesRequest(r *argReader, env *CommandEnvelope) (*ListDatabasesRequest, error) {
	v, err := r.require("listDatabases")
	if err != nil {
		return nil, err
	}
	if err := wantOne("listDatabases", v); err != nil {
		return nil, err
	}
	req := &ListDatabasesRequest{ReadConcern: env.ReadConcern}
	if v, ok := r.get("filter"); ok {
		d, err := wantDoc("filter", v)
		if err != nil {
			return nil, err
		}
		req.Filter = d
	}
	if v, ok := r.get("nameOnly"); ok {
		b, err := wantBool("nameOnly", v)
		if err != nil {
			return nil, err
		}
		req.NameOnly = b
	}
	if v, ok := r.get("authorizedDatabases"); ok {
		b, err := wantBool("authorizedDatabases", v)
		if err != nil {
			return nil, err
		}
		req.Authorized = b
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseCollStatsRequest(r *argReader, cmd string) (string, error) {
	v, err := r.require(cmd)
	if err != nil {
		return "", err
	}
	name, err := wantNonEmptyString(cmd, v)
	if err != nil {
		return "", err
	}
	if cmd == "collStats" {
		if err := validateCollectionArg(cmd, name); err != nil {
			return "", err
		}
	}
	if sv, ok := r.get("scale"); ok {
		if _, err := wantInt64(cmd+".scale", sv); err != nil {
			return "", err
		}
	}
	for _, k := range []string{"storageStats", "indexDetails", "queryExecStats", "freeStorage"} {
		if _, ok := r.get(k); ok {
			r.used[k] = true
		}
	}
	if err := r.finish(); err != nil {
		return "", err
	}
	return name, nil
}

func parseDropRequest(r *argReader, env *CommandEnvelope) (*DropRequest, error) {
	v, err := r.require("drop")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("drop", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("drop", coll); err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &DropRequest{Collection: coll, WriteConcern: env.WriteConcern}, nil
}

func parseCreateRequest(r *argReader, env *CommandEnvelope) (*CreateRequest, error) {
	v, err := r.require("create")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("create", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("create", coll); err != nil {
		return nil, err
	}
	req := &CreateRequest{Collection: coll, WriteConcern: env.WriteConcern}
	if v, ok := r.get("capped"); ok {
		b, err := wantBool("capped", v)
		if err != nil {
			return nil, err
		}
		req.Capped = b
	}
	if v, ok := r.get("size"); ok {
		n, err := wantNonNegativeInt64("size", v)
		if err != nil {
			return nil, err
		}
		req.Size = n
	}
	if v, ok := r.get("max"); ok {
		n, err := wantNonNegativeInt64("max", v)
		if err != nil {
			return nil, err
		}
		req.Max = n
	}
	if req.Capped && req.Size <= 0 {
		return nil, badValuef("BSON field 'create.size' is required and must be positive for capped collections")
	}
	if v, ok := r.get("validator"); ok {
		d, err := wantDoc("validator", v)
		if err != nil {
			return nil, err
		}
		req.Validator = &d
	}
	if v, ok := r.get("validationLevel"); ok {
		s, err := wantString("validationLevel", v)
		if err != nil {
			return nil, err
		}
		switch s {
		case "off", "strict", "moderate":
		default:
			return nil, badValuef("BSON field 'create.validationLevel' has invalid value %q", s)
		}
		req.ValidationLevel = s
	}
	if v, ok := r.get("validationAction"); ok {
		s, err := wantString("validationAction", v)
		if err != nil {
			return nil, err
		}
		switch s {
		case "error", "warn":
		default:
			return nil, badValuef("BSON field 'create.validationAction' has invalid value %q", s)
		}
		req.ValidationAction = s
	}
	if v, ok := r.get("viewOn"); ok {
		s, err := wantNonEmptyString("viewOn", v)
		if err != nil {
			return nil, err
		}
		req.ViewOn = s
	}
	if v, ok := r.get("pipeline"); ok {
		pipe, err := parseDocList("pipeline", v, 1000)
		if err != nil {
			return nil, err
		}
		req.Pipeline = pipe
	}
	if v, ok := r.get("collation"); ok {
		d, err := wantDoc("collation", v)
		if err != nil {
			return nil, err
		}
		req.Collation = &d
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseCollModRequest(r *argReader, env *CommandEnvelope) (*CollModRequest, error) {
	v, err := r.require("collMod")
	if err != nil {
		return nil, err
	}
	coll, err := wantNonEmptyString("collMod", v)
	if err != nil {
		return nil, err
	}
	if err := validateCollectionArg("collMod", coll); err != nil {
		return nil, err
	}
	allowed := map[string]bool{
		"validator": true, "validationLevel": true, "validationAction": true, "index": true,
		"cappedSize": true, "expireAfterSeconds": true, "changeStreamPreAndPostImages": true,
		"timeseries": true, "viewOn": true, "pipeline": true, "ttl": true,
	}
	var opts core.Document
	for _, k := range []string{"validator", "validationLevel", "validationAction", "index", "cappedSize", "expireAfterSeconds", "changeStreamPreAndPostImages", "timeseries", "viewOn", "pipeline", "ttl"} {
		if val, ok := r.get(k); ok {
			opts = append(opts, core.Field{Key: k, Value: val})
		}
	}
	for k := range r.values {
		if !allowed[k] && !r.used[k] {
			return nil, badValuef("BSON field 'collMod.%s' is an unknown field", k)
		}
	}
	if len(opts) == 0 {
		return nil, badValuef("collMod requires at least one collection option")
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &CollModRequest{Collection: coll, Options: opts, WriteConcern: env.WriteConcern}, nil
}

func parseRenameCollectionRequest(r *argReader, env *CommandEnvelope) (*RenameCollectionRequest, error) {
	v, err := r.require("renameCollection")
	if err != nil {
		return nil, err
	}
	from, err := wantNonEmptyString("renameCollection", v)
	if err != nil {
		return nil, err
	}
	tv, err := r.require("to")
	if err != nil {
		return nil, err
	}
	to, err := wantNonEmptyString("to", tv)
	if err != nil {
		return nil, err
	}
	split := func(ns string) (string, string, error) {
		i := strings.IndexByte(ns, '.')
		if i <= 0 || i == len(ns)-1 {
			return "", "", badValuef("renameCollection namespace %q must be '<db>.<collection>'", ns)
		}
		db, coll := ns[:i], ns[i+1:]
		if err := core.ValidateDatabaseName(db); err != nil {
			return "", "", badValuef("invalid database name %q: %v", db, err)
		}
		if coll == "" || strings.ContainsRune(coll, '\x00') {
			return "", "", badValuef("invalid collection name %q", coll)
		}
		return db, coll, nil
	}
	fdb, fcoll, err := split(from)
	if err != nil {
		return nil, err
	}
	tdb, tcoll, err := split(to)
	if err != nil {
		return nil, err
	}
	req := &RenameCollectionRequest{From: from, To: to, FromDB: fdb, FromColl: fcoll, ToDB: tdb, ToColl: tcoll, WriteConcern: env.WriteConcern}
	if v, ok := r.get("dropTarget"); ok {
		b, err := wantBool("dropTarget", v)
		if err != nil {
			return nil, err
		}
		req.DropTarget = b
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseBulkWriteRequest(r *argReader, env *CommandEnvelope) (*BulkWriteRequest, error) {
	v, err := r.require("bulkWrite")
	if err != nil {
		return nil, err
	}
	if err := wantOne("bulkWrite", v); err != nil {
		return nil, err
	}
	nsv, err := r.require("nsInfo")
	if err != nil {
		return nil, err
	}
	nsDocs, err := parseDocList("nsInfo", nsv, 1000)
	if err != nil {
		return nil, err
	}
	if len(nsDocs) == 0 {
		return nil, badValuef("BSON field 'bulkWrite.nsInfo' must not be empty")
	}
	req := &BulkWriteRequest{Ordered: true, WriteConcern: env.WriteConcern}
	for i, d := range nsDocs {
		prefix := fmt.Sprintf("nsInfo[%d]", i)
		if len(d) != 1 || d[0].Key != "ns" {
			return nil, badValuef("BSON field '%s' must contain only 'ns'", prefix)
		}
		ns, err := wantNonEmptyString(prefix+".ns", d[0].Value)
		if err != nil {
			return nil, err
		}
		if !strings.Contains(ns, ".") {
			return nil, badValuef("BSON field '%s.ns' must be '<db>.<collection>'", prefix)
		}
		req.Namespaces = append(req.Namespaces, ns)
	}
	ov, err := r.require("ops")
	if err != nil {
		return nil, err
	}
	opsDocs, err := parseDocList("ops", ov, core.MaxWriteBatchSize)
	if err != nil {
		return nil, err
	}
	if len(opsDocs) == 0 {
		return nil, badValuef("BSON field 'bulkWrite.ops' must not be empty")
	}
	for i, d := range opsDocs {
		prefix := fmt.Sprintf("ops[%d]", i)
		if len(d) != 1 {
			return nil, badValuef("BSON field '%s' must contain exactly one operation", prefix)
		}
		op := BulkWriteOp{}
		var body core.Document
		switch d[0].Key {
		case "insertOne":
			op.Kind = "insertOne"
			bd, err := wantDoc(prefix+".insertOne", d[0].Value)
			if err != nil {
				return nil, err
			}
			body = bd
			docVal, ok := codec.Get(body, "document")
			if !ok {
				return nil, parseErr("BSON field '%s.insertOne.document' is missing", prefix)
			}
			doc, err := wantDoc(prefix+".insertOne.document", docVal)
			if err != nil {
				return nil, err
			}
			op.Document = &doc
		case "updateOne", "updateMany", "replaceOne":
			op.Kind = d[0].Key
			bd, err := wantDoc(prefix+"."+op.Kind, d[0].Value)
			if err != nil {
				return nil, err
			}
			body = bd
			fv, ok := codec.Get(body, "filter")
			if !ok {
				return nil, parseErr("BSON field '%s.%s.filter' is missing", prefix, op.Kind)
			}
			filter, err := wantDoc(prefix+"."+op.Kind+".filter", fv)
			if err != nil {
				return nil, err
			}
			op.Filter = &filter
			uv, ok := codec.Get(body, "update")
			if ok {
				if uv.Kind != core.KindDocument && uv.Kind != core.KindArray {
					return nil, typeErr(prefix+"."+op.Kind+".update", "object or array", uv)
				}
				u := uv
				op.Update = &u
			} else if op.Kind == "replaceOne" {
				rv, ok := codec.Get(body, "replacement")
				if !ok {
					return nil, parseErr("BSON field '%s.replaceOne.replacement' is missing", prefix)
				}
				if rv.Kind != core.KindDocument {
					return nil, typeErr(prefix+".replaceOne.replacement", "object", rv)
				}
				u := core.Value{Kind: core.KindDocument, Doc: rv.Doc}
				op.Update = &u
			} else {
				return nil, parseErr("BSON field '%s.%s.update' is missing", prefix, op.Kind)
			}
			if bv, ok := codec.Get(body, "upsert"); ok {
				b, err := wantBool(prefix+".upsert", bv)
				if err != nil {
					return nil, err
				}
				op.Upsert = b
			}
			if cv, ok := codec.Get(body, "collation"); ok {
				cd, err := wantDoc(prefix+".collation", cv)
				if err != nil {
					return nil, err
				}
				op.Collation = &cd
			}
			if hv, ok := codec.Get(body, "hint"); ok {
				if hv.Kind != core.KindString && hv.Kind != core.KindDocument {
					return nil, typeErr(prefix+".hint", "string or object", hv)
				}
				op.Hint, op.HasHint = hv, true
			}
			if av, ok := codec.Get(body, "arrayFilters"); ok {
				arr, err := parseDocList(prefix+".arrayFilters", av, core.MaxWriteBatchSize)
				if err != nil {
					return nil, err
				}
				op.ArrayFilters = &arr
			}
			if lv, ok := codec.Get(body, "let"); ok {
				ld, err := wantDoc(prefix+".let", lv)
				if err != nil {
					return nil, err
				}
				op.Let = &ld
			}
		case "deleteOne", "deleteMany":
			op.Kind = d[0].Key
			bd, err := wantDoc(prefix+"."+op.Kind, d[0].Value)
			if err != nil {
				return nil, err
			}
			body = bd
			fv, ok := codec.Get(body, "filter")
			if !ok {
				return nil, parseErr("BSON field '%s.%s.filter' is missing", prefix, op.Kind)
			}
			filter, err := wantDoc(prefix+"."+op.Kind+".filter", fv)
			if err != nil {
				return nil, err
			}
			op.Filter = &filter
			if cv, ok := codec.Get(body, "collation"); ok {
				cd, err := wantDoc(prefix+".collation", cv)
				if err != nil {
					return nil, err
				}
				op.Collation = &cd
			}
			if hv, ok := codec.Get(body, "hint"); ok {
				if hv.Kind != core.KindString && hv.Kind != core.KindDocument {
					return nil, typeErr(prefix+".hint", "string or object", hv)
				}
				op.Hint, op.HasHint = hv, true
			}
		default:
			return nil, badValuef("BSON field '%s' has unknown bulk write operation %q", prefix, d[0].Key)
		}
		// Reject unknown fields in each operation body.
		allowedBody := map[string]bool{"document": true, "filter": true, "update": true, "replacement": true, "upsert": true, "collation": true, "hint": true, "arrayFilters": true, "let": true, "sort": true, "multi": true}
		for _, f := range body {
			if !allowedBody[f.Key] {
				return nil, badValuef("BSON field '%s.%s.%s' is an unknown field", prefix, op.Kind, f.Key)
			}
		}
		req.Ops = append(req.Ops, op)
	}
	if v, ok := r.get("ordered"); ok {
		b, err := wantBool("ordered", v)
		if err != nil {
			return nil, err
		}
		req.Ordered = b
	}
	if v, ok := r.get("bypassDocumentValidation"); ok {
		b, err := wantBool("bypassDocumentValidation", v)
		if err != nil {
			return nil, err
		}
		req.BypassDocumentValidation = b
	}
	if v, ok := r.get("verboseResults"); ok {
		b, err := wantBool("verboseResults", v)
		if err != nil {
			return nil, err
		}
		req.VerboseResults = b
	}
	if v, ok := r.get("errorsOnly"); ok {
		if _, err := wantBool("errorsOnly", v); err != nil {
			return nil, err
		}
	}
	if v, ok := r.get("let"); ok {
		if _, err := wantDoc("let", v); err != nil {
			return nil, err
		}
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseIntString(v core.Value) (string, error) {
	switch v.Kind {
	case core.KindInt32:
		return strconv.Itoa(int(v.Int32)), nil
	case core.KindInt64:
		return strconv.FormatInt(v.Int64, 10), nil
	default:
		return "", typeErr("value", "integral", v)
	}
}
