package query

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// MQL -> LogicalPlan frontend (primary query language).
//
// Parses Mongo-style find commands and aggregation pipelines, validates all
// arguments and expression operators against the documented compatibility
// surface, and lowers them into the protocol-agnostic LogicalPlan IR. This file
// only translates; it never touches storage.
//
// Additional logical plan kinds produced here (the base kinds live in ir.go).
const (
	PlanLimit PlanKind = 22 + iota
	PlanSkip
	PlanAddFields
	PlanUnset
	PlanFacet
	PlanOut
	PlanMerge
	PlanReplaceRoot
	PlanReplaceWith
	PlanSortByCount
	PlanSample
	PlanBucket
	PlanBucketAuto
	PlanCount
)

// ParseFind parses a find command JSON into a logical plan.
func ParseFind(commandJSON string) (LogicalPlan, error) {
	doc, err := decodeCommandObject(commandJSON, "find")
	if err != nil {
		return LogicalPlan{}, err
	}
	seen := map[string]bool{}
	var (
		coll       string
		haveColl   bool
		filterDoc  core.Document
		haveFilter bool
		projDoc    core.Document
		haveProj   bool
		sortDoc    core.Document
		haveSort   bool
		skip       uint64
		limit      int64
		hasLimit   bool
		batchSize  *int64
		single     bool
		maxTimeMS  *int64
		allowDisk  *bool
		hintDoc    *core.Value
		collation  *core.Value
		comment    *core.Value
	)
	for _, f := range doc {
		if seen[f.Key] {
			return LogicalPlan{}, core.Newf(core.KindValidation, "duplicate find option %q", f.Key)
		}
		seen[f.Key] = true
		switch f.Key {
		case "find":
			if f.Value.Kind != core.KindString || strings.TrimSpace(f.Value.Str) == "" {
				return LogicalPlan{}, core.Newf(core.KindValidation, "find must be a non-empty collection name string")
			}
			coll = f.Value.Str
			if err := validateCollectionTarget(coll); err != nil {
				return LogicalPlan{}, err
			}
			haveColl = true
		case "filter":
			d, err := expectDocument(f.Value, "find filter")
			if err != nil {
				return LogicalPlan{}, err
			}
			if _, err := validateFilterDoc(d, 1, nil); err != nil {
				return LogicalPlan{}, err
			}
			filterDoc, haveFilter = d, true
		case "projection":
			d, err := expectDocument(f.Value, "find projection")
			if err != nil {
				return LogicalPlan{}, err
			}
			if err := validateFindProjection(d); err != nil {
				return LogicalPlan{}, err
			}
			projDoc, haveProj = d, true
		case "sort":
			d, err := expectDocument(f.Value, "find sort")
			if err != nil {
				return LogicalPlan{}, err
			}
			if err := validateSortDoc(d, false); err != nil {
				return LogicalPlan{}, err
			}
			sortDoc, haveSort = d, true
		case "skip":
			n, err := expectNonNegativeInt(f.Value, "find skip")
			if err != nil {
				return LogicalPlan{}, err
			}
			skip = uint64(n)
		case "limit":
			n, err := expectInt(f.Value, "find limit")
			if err != nil {
				return LogicalPlan{}, err
			}
			if n < 0 {
				if n == math.MinInt64 {
					return LogicalPlan{}, core.Newf(core.KindValidation, "find limit is out of range")
				}
				n = -n
				single = true
			}
			limit, hasLimit = n, true
		case "batchSize":
			n, err := expectNonNegativeInt(f.Value, "find batchSize")
			if err != nil {
				return LogicalPlan{}, err
			}
			batchSize = &n
		case "singleBatch":
			b, err := expectBool(f.Value, "find singleBatch")
			if err != nil {
				return LogicalPlan{}, err
			}
			single = single || b
		case "maxTimeMS":
			n, err := expectNonNegativeInt(f.Value, "find maxTimeMS")
			if err != nil {
				return LogicalPlan{}, err
			}
			maxTimeMS = &n
		case "allowDiskUse":
			b, err := expectBool(f.Value, "find allowDiskUse")
			if err != nil {
				return LogicalPlan{}, err
			}
			allowDisk = &b
		case "hint":
			if err := validateHint(f.Value); err != nil {
				return LogicalPlan{}, err
			}
			v := f.Value
			hintDoc = &v
		case "collation":
			d, err := expectDocument(f.Value, "find collation")
			if err != nil {
				return LogicalPlan{}, err
			}
			if err := validateCollation(d); err != nil {
				return LogicalPlan{}, err
			}
			v := f.Value
			collation = &v
		case "comment":
			validateCommentValue(f.Value)
			v := f.Value
			comment = &v
		case "$db":
			if f.Value.Kind != core.KindString {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$db must be a string")
			}
			if err := core.ValidateDatabaseName(f.Value.Str); err != nil {
				return LogicalPlan{}, err
			}
		case "lsid", "readConcern", "writeConcern", "$readPreference", "apiVersion", "apiStrict", "apiDeprecationErrors":
			// Session/transaction/protocol envelope options are validated by the
			// protocol layer; the query frontend does not interpret them.
		default:
			return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported find option %q", f.Key)
		}
	}
	if !haveColl {
		return LogicalPlan{}, core.Newf(core.KindValidation, "find command requires 'find' collection")
	}

	plan := LogicalPlan{Kind: PlanScan, Collection: coll}
	if haveFilter && len(filterDoc) > 0 {
		plan = wrapPlan(plan, LogicalPlan{Kind: PlanFilter, Predicate: canonicalValueJSON(core.Value{Kind: core.KindDocument, Doc: filterDoc})})
	}
	if haveProj && len(projDoc) > 0 {
		plan = wrapPlan(plan, LogicalPlan{Kind: PlanProject, Spec: canonicalValueJSON(core.Value{Kind: core.KindDocument, Doc: projDoc})})
	}
	if haveSort && len(sortDoc) > 0 {
		plan = wrapPlan(plan, LogicalPlan{Kind: PlanSort, Keys: canonicalValueJSON(core.Value{Kind: core.KindDocument, Doc: sortDoc})})
	}
	if skip > 0 {
		plan = wrapPlan(plan, LogicalPlan{Kind: PlanSkip, Offset: skip})
	}
	if hasLimit && limit > 0 {
		plan = wrapPlan(plan, LogicalPlan{Kind: PlanLimit, Limit: uint64(limit)})
	}

	opts := core.Document{}
	add := func(k string, v core.Value) { opts = append(opts, core.Field{Key: k, Value: v}) }
	if batchSize != nil {
		add("batchSize", core.Value{Kind: core.KindInt64, Int64: *batchSize})
	}
	if single {
		add("singleBatch", core.Value{Kind: core.KindBool, Bool: true})
	}
	if maxTimeMS != nil {
		add("maxTimeMS", core.Value{Kind: core.KindInt64, Int64: *maxTimeMS})
	}
	if allowDisk != nil {
		add("allowDiskUse", core.Value{Kind: core.KindBool, Bool: *allowDisk})
	}
	if hintDoc != nil {
		add("hint", *hintDoc)
	}
	if collation != nil {
		add("collation", *collation)
	}
	if comment != nil {
		add("comment", *comment)
	}
	plan.CmdName = "find"
	if len(opts) > 0 {
		plan.Args = canonicalValueJSON(core.Value{Kind: core.KindDocument, Doc: opts})
	}
	plan.Collection = coll
	return plan, nil
}

// ParseAggregate parses an aggregate command (pipeline stages) into a logical plan.
func ParseAggregate(commandJSON string) (LogicalPlan, error) {
	trimmed := strings.TrimSpace(commandJSON)
	if strings.HasPrefix(trimmed, "[") {
		// Convenience for callers passing a bare pipeline array.
		wrapped := `{"pipeline":` + trimmed + `}`
		doc, err := decodeCommandObject(wrapped, "aggregate")
		if err != nil {
			return LogicalPlan{}, err
		}
		return parseAggregateDoc(doc, false)
	}
	doc, err := decodeCommandObject(commandJSON, "aggregate")
	if err != nil {
		return LogicalPlan{}, err
	}
	return parseAggregateDoc(doc, true)
}

func parseAggregateDoc(doc core.Document, requireColl bool) (LogicalPlan, error) {
	seen := map[string]bool{}
	var (
		coll      string
		haveColl  bool
		stages    []core.Document
		havePipe  bool
		cursorDoc *core.Document
		allowDisk *bool
		maxTimeMS *int64
		bypass    *bool
		collation *core.Value
		hintDoc   *core.Value
		comment   *core.Value
		letDoc    core.Document
		haveLet   bool
	)
	letVars := map[string]bool{}
	for _, f := range doc {
		if seen[f.Key] {
			return LogicalPlan{}, core.Newf(core.KindValidation, "duplicate aggregate option %q", f.Key)
		}
		seen[f.Key] = true
		switch f.Key {
		case "aggregate":
			if f.Value.Kind != core.KindString || strings.TrimSpace(f.Value.Str) == "" {
				return LogicalPlan{}, core.Newf(core.KindValidation, "aggregate must be a non-empty collection name string")
			}
			coll = f.Value.Str
			if err := validateCollectionTarget(coll); err != nil {
				return LogicalPlan{}, err
			}
			haveColl = true
		case "pipeline":
			arr, err := expectArray(f.Value, "aggregate pipeline")
			if err != nil {
				return LogicalPlan{}, err
			}
			if err := core.ValidateAggregationPipeline(len(arr)); err != nil {
				return LogicalPlan{}, err
			}
			for i, ev := range arr {
				sd, err := expectDocument(ev, fmt.Sprintf("aggregate pipeline stage %d", i))
				if err != nil {
					return LogicalPlan{}, err
				}
				stages = append(stages, sd)
			}
			havePipe = true
		case "cursor":
			d, err := expectDocument(f.Value, "aggregate cursor")
			if err != nil {
				return LogicalPlan{}, err
			}
			if err := validateCursorDoc(d); err != nil {
				return LogicalPlan{}, err
			}
			v := d
			cursorDoc = &v
		case "allowDiskUse":
			b, err := expectBool(f.Value, "aggregate allowDiskUse")
			if err != nil {
				return LogicalPlan{}, err
			}
			allowDisk = &b
		case "maxTimeMS":
			n, err := expectNonNegativeInt(f.Value, "aggregate maxTimeMS")
			if err != nil {
				return LogicalPlan{}, err
			}
			maxTimeMS = &n
		case "bypassDocumentValidation":
			b, err := expectBool(f.Value, "aggregate bypassDocumentValidation")
			if err != nil {
				return LogicalPlan{}, err
			}
			bypass = &b
		case "collation":
			d, err := expectDocument(f.Value, "aggregate collation")
			if err != nil {
				return LogicalPlan{}, err
			}
			if err := validateCollation(d); err != nil {
				return LogicalPlan{}, err
			}
			v := f.Value
			collation = &v
		case "hint":
			if err := validateHint(f.Value); err != nil {
				return LogicalPlan{}, err
			}
			v := f.Value
			hintDoc = &v
		case "comment":
			validateCommentValue(f.Value)
			v := f.Value
			comment = &v
		case "let":
			d, err := expectDocument(f.Value, "aggregate let")
			if err != nil {
				return LogicalPlan{}, err
			}
			for _, lf := range d {
				if err := validateSimpleName(lf.Key, "let variable"); err != nil {
					return LogicalPlan{}, err
				}
				if err := validateExpr(lf.Value, nil, 1); err != nil {
					return LogicalPlan{}, err
				}
				letVars[lf.Key] = true
			}
			letDoc, haveLet = d, true
		case "readConcern", "writeConcern", "$db", "lsid", "$readPreference", "apiVersion", "apiStrict", "apiDeprecationErrors":
			// Protocol/session envelope fields.
		default:
			return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported aggregate option %q", f.Key)
		}
	}
	if requireColl && !haveColl {
		return LogicalPlan{}, core.Newf(core.KindValidation, "aggregate command requires 'aggregate' collection")
	}
	if !havePipe {
		return LogicalPlan{}, core.Newf(core.KindValidation, "aggregate command requires 'pipeline' array")
	}
	base := LogicalPlan{Kind: PlanScan, Collection: coll}
	plan, err := lowerStages(stages, base, letVars)
	if err != nil {
		return LogicalPlan{}, err
	}
	opts := core.Document{}
	add := func(k string, v core.Value) { opts = append(opts, core.Field{Key: k, Value: v}) }
	if cursorDoc != nil {
		add("cursor", core.Value{Kind: core.KindDocument, Doc: *cursorDoc})
	}
	if allowDisk != nil {
		add("allowDiskUse", core.Value{Kind: core.KindBool, Bool: *allowDisk})
	}
	if maxTimeMS != nil {
		add("maxTimeMS", core.Value{Kind: core.KindInt64, Int64: *maxTimeMS})
	}
	if bypass != nil {
		add("bypassDocumentValidation", core.Value{Kind: core.KindBool, Bool: *bypass})
	}
	if collation != nil {
		add("collation", *collation)
	}
	if hintDoc != nil {
		add("hint", *hintDoc)
	}
	if comment != nil {
		add("comment", *comment)
	}
	if haveLet {
		add("let", core.Value{Kind: core.KindDocument, Doc: letDoc})
	}
	plan.CmdName = "aggregate"
	if len(opts) > 0 {
		plan.Args = canonicalValueJSON(core.Value{Kind: core.KindDocument, Doc: opts})
	}
	if plan.Collection == "" {
		plan.Collection = coll
	}
	return plan, nil
}

func wrapPlan(prev LogicalPlan, next LogicalPlan) LogicalPlan {
	p := prev
	next.Input = &p
	if next.Collection == "" {
		next.Collection = prev.Collection
	}
	return next
}

func lowerStages(stages []core.Document, base LogicalPlan, vars map[string]bool) (LogicalPlan, error) {
	plan := base
	for i, sd := range stages {
		if len(sd) != 1 {
			return LogicalPlan{}, core.Newf(core.KindValidation, "aggregation stage %d must contain exactly one stage key", i)
		}
		name, arg := sd[0].Key, sd[0].Value
		if !strings.HasPrefix(name, "$") {
			return LogicalPlan{}, core.Newf(core.KindValidation, "aggregation stage key %q must start with '$'", name)
		}
		next, err := lowerStage(plan, name, arg, i == len(stages)-1, i == 0, vars)
		if err != nil {
			return LogicalPlan{}, err
		}
		plan = next
	}
	return plan, nil
}

func lowerStage(prev LogicalPlan, name string, arg core.Value, last, first bool, vars map[string]bool) (LogicalPlan, error) {
	switch name {
	case "$match":
		d, err := expectDocument(arg, "$match")
		if err != nil {
			return LogicalPlan{}, err
		}
		pred, err := validateFilterDoc(d, 1, vars)
		if err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanFilter, Predicate: pred}), nil

	case "$project":
		d, err := expectDocument(arg, "$project")
		if err != nil {
			return LogicalPlan{}, err
		}
		if err := validateAggProject(d, vars); err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanProject, Spec: canonicalDocJSON(d)}), nil

	case "$addFields", "$set":
		d, err := expectDocument(arg, name)
		if err != nil {
			return LogicalPlan{}, err
		}
		if len(d) == 0 {
			return LogicalPlan{}, core.Newf(core.KindValidation, "%s requires at least one field", name)
		}
		for _, f := range d {
			if strings.HasPrefix(f.Key, "$") {
				return LogicalPlan{}, core.Newf(core.KindValidation, "%s field name %q must not start with '$'", name, f.Key)
			}
			if err := validateFieldPath(f.Key, name); err != nil {
				return LogicalPlan{}, err
			}
			if err := validateExpr(f.Value, vars, 1); err != nil {
				return LogicalPlan{}, err
			}
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanAddFields, Spec: canonicalDocJSON(d)}), nil

	case "$unset":
		switch arg.Kind {
		case core.KindString:
			if err := validateFieldPath(arg.Str, "$unset"); err != nil {
				return LogicalPlan{}, err
			}
		case core.KindArray:
			if len(arg.Array) == 0 {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$unset requires at least one field path")
			}
			for _, e := range arg.Array {
				if e.Kind != core.KindString {
					return LogicalPlan{}, core.Newf(core.KindValidation, "$unset paths must be strings")
				}
				if err := validateFieldPath(e.Str, "$unset"); err != nil {
					return LogicalPlan{}, err
				}
			}
		default:
			return LogicalPlan{}, core.Newf(core.KindValidation, "$unset requires a field name string or an array of field names")
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanUnset, Spec: canonicalValueJSON(arg)}), nil

	case "$group":
		d, err := expectDocument(arg, "$group")
		if err != nil {
			return LogicalPlan{}, err
		}
		idVal, ok := codec.Get(d, "_id")
		if !ok {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$group requires an _id expression")
		}
		if err := validateExpr(idVal, vars, 1); err != nil {
			return LogicalPlan{}, err
		}
		aggs := make([]string, 0, len(d)-1)
		for _, f := range d {
			if f.Key == "_id" {
				continue
			}
			if err := validateSimpleName(f.Key, "$group output field"); err != nil {
				return LogicalPlan{}, err
			}
			op, opVal, err := validateAccumulatorExpression(f.Value, vars)
			if err != nil {
				return LogicalPlan{}, err
			}
			aggs = append(aggs, f.Key+":"+op+":"+canonicalValueJSON(opVal))
		}
		return wrapPlan(prev, LogicalPlan{
			Kind:  PlanAggregate,
			Group: canonicalValueJSON(idVal),
			Aggs:  aggs,
			Spec:  canonicalDocJSON(d),
		}), nil

	case "$sort":
		d, err := expectDocument(arg, "$sort")
		if err != nil {
			return LogicalPlan{}, err
		}
		if err := validateSortDoc(d, true); err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanSort, Keys: canonicalDocJSON(d)}), nil

	case "$limit":
		n, err := expectPositiveInt(arg, "$limit")
		if err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanLimit, Limit: uint64(n)}), nil

	case "$skip":
		n, err := expectNonNegativeInt(arg, "$skip")
		if err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanSkip, Offset: uint64(n)}), nil

	case "$unwind":
		path, include, preserve, err := validateUnwind(arg)
		if err != nil {
			return LogicalPlan{}, err
		}
		spec := core.Document{}
		if include != "" {
			spec = append(spec, core.Field{Key: "includeArrayIndex", Value: core.Value{Kind: core.KindString, Str: include}})
		}
		if preserve {
			spec = append(spec, core.Field{Key: "preserveNullAndEmptyArrays", Value: core.Value{Kind: core.KindBool, Bool: true}})
		}
		node := LogicalPlan{Kind: PlanUnwind, Path: path, PreserveNull: preserve}
		if len(spec) > 0 {
			node.Spec = canonicalDocJSON(spec)
		}
		return wrapPlan(prev, node), nil

	case "$lookup":
		return lowerLookup(prev, arg, vars)

	case "$graphLookup":
		return lowerGraphLookup(prev, arg, vars)

	case "$count":
		if arg.Kind != core.KindString || arg.Str == "" {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$count requires a non-empty string field name")
		}
		if strings.HasPrefix(arg.Str, "$") || strings.Contains(arg.Str, ".") || strings.ContainsRune(arg.Str, '\x00') {
			return LogicalPlan{}, core.Newf(core.KindValidation, "invalid $count field name %q", arg.Str)
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanCount, Field: arg.Str}), nil

	case "$facet":
		return lowerFacet(prev, arg, vars)

	case "$unionWith":
		return lowerUnionWith(prev, arg, vars)

	case "$out":
		if !last {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$out must be the final stage in a pipeline")
		}
		target, err := validateOutTarget(arg)
		if err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanOut, RightCollection: target, Spec: canonicalValueJSON(arg)}), nil

	case "$merge":
		if !last {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$merge must be the final stage in a pipeline")
		}
		target, err := validateMerge(arg)
		if err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanMerge, RightCollection: target, Spec: canonicalValueJSON(arg)}), nil

	case "$replaceRoot":
		d, err := expectDocument(arg, "$replaceRoot")
		if err != nil {
			return LogicalPlan{}, err
		}
		for _, f := range d {
			if f.Key != "newRoot" {
				return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported $replaceRoot option %q", f.Key)
			}
		}
		nr, ok := codec.Get(d, "newRoot")
		if !ok {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$replaceRoot requires newRoot")
		}
		if err := validateExpr(nr, vars, 1); err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanReplaceRoot, Spec: canonicalValueJSON(nr)}), nil

	case "$replaceWith":
		if err := validateExpr(arg, vars, 1); err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanReplaceWith, Spec: canonicalValueJSON(arg)}), nil

	case "$sortByCount":
		if err := validateExpr(arg, vars, 1); err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanSortByCount, Spec: canonicalValueJSON(arg)}), nil

	case "$sample":
		d, err := expectDocument(arg, "$sample")
		if err != nil {
			return LogicalPlan{}, err
		}
		for _, f := range d {
			if f.Key != "size" {
				return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported $sample option %q", f.Key)
			}
		}
		sv, ok := codec.Get(d, "size")
		if !ok {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$sample requires size")
		}
		n, err := expectPositiveInt(sv, "$sample size")
		if err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanSample, Limit: uint64(n), Spec: canonicalDocJSON(d)}), nil

	case "$bucket":
		return lowerBucket(prev, arg, vars)

	case "$bucketAuto":
		return lowerBucketAuto(prev, arg, vars)

	case "$vectorSearch":
		return lowerVectorSearch(prev, arg, vars)

	case "$search":
		if err := validateSearchSpec(arg); err != nil {
			return LogicalPlan{}, err
		}
		return wrapPlan(prev, LogicalPlan{Kind: PlanTextSearch, Spec: canonicalValueJSON(arg)}), nil

	case "$searchMeta":
		return LogicalPlan{}, core.Newf(core.KindUnsupported, "aggregation stage %q is not supported", name)

	case "$changeStream":
		if !first {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$changeStream must be the first stage in a pipeline")
		}
		if err := validateChangeStream(arg); err != nil {
			return LogicalPlan{}, err
		}
		node := LogicalPlan{Kind: PlanChangeStream, Spec: canonicalValueJSON(arg), CmdName: "changeStream"}
		if arg.Kind == core.KindDocument {
			if fv, ok := codec.Get(arg.Doc, "resumeAfter"); ok {
				node.ResumeToken = []byte(canonicalValueJSON(fv))
			} else if fv, ok := codec.Get(arg.Doc, "startAfter"); ok {
				node.ResumeToken = []byte(canonicalValueJSON(fv))
			}
		}
		return wrapPlan(prev, node), nil

	case "$where":
		return LogicalPlan{}, core.Newf(core.KindUnsupported, "$where is not supported")
	case "$function", "$accumulator":
		return LogicalPlan{}, core.Newf(core.KindUnsupported, "%s is not supported", name)
	default:
		return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported aggregation stage %q", name)
	}
}

func lowerLookup(prev LogicalPlan, arg core.Value, vars map[string]bool) (LogicalPlan, error) {
	d, err := expectDocument(arg, "$lookup")
	if err != nil {
		return LogicalPlan{}, err
	}
	var from, local, foreign, as string
	var havePipeline bool
	var pipeline []core.Document
	lookupVars := copyVars(vars)
	allowed := map[string]bool{"from": true, "localField": true, "foreignField": true, "as": true, "let": true, "pipeline": true}
	for _, f := range d {
		if !allowed[f.Key] {
			return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported $lookup option %q", f.Key)
		}
		switch f.Key {
		case "from":
			if f.Value.Kind != core.KindString || f.Value.Str == "" {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$lookup from must be a non-empty collection name")
			}
			if err := validateCollectionTarget(f.Value.Str); err != nil {
				return LogicalPlan{}, err
			}
			from = f.Value.Str
		case "localField":
			if f.Value.Kind != core.KindString || f.Value.Str == "" {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$lookup localField must be a non-empty string")
			}
			if err := validateFieldPath(f.Value.Str, "$lookup localField"); err != nil {
				return LogicalPlan{}, err
			}
			local = f.Value.Str
		case "foreignField":
			if f.Value.Kind != core.KindString || f.Value.Str == "" {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$lookup foreignField must be a non-empty string")
			}
			if err := validateFieldPath(f.Value.Str, "$lookup foreignField"); err != nil {
				return LogicalPlan{}, err
			}
			foreign = f.Value.Str
		case "as":
			if f.Value.Kind != core.KindString || f.Value.Str == "" {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$lookup as must be a non-empty string")
			}
			if err := validateFieldPath(f.Value.Str, "$lookup as"); err != nil {
				return LogicalPlan{}, err
			}
			as = f.Value.Str
		case "let":
			ld, err := expectDocument(f.Value, "$lookup let")
			if err != nil {
				return LogicalPlan{}, err
			}
			for _, lf := range ld {
				if err := validateSimpleName(lf.Key, "$lookup let variable"); err != nil {
					return LogicalPlan{}, err
				}
				if err := validateExpr(lf.Value, vars, 1); err != nil {
					return LogicalPlan{}, err
				}
				lookupVars[lf.Key] = true
			}
		case "pipeline":
			arr, err := expectArray(f.Value, "$lookup pipeline")
			if err != nil {
				return LogicalPlan{}, err
			}
			if err := core.ValidateAggregationPipeline(len(arr)); err != nil {
				return LogicalPlan{}, err
			}
			for i, ev := range arr {
				sd, err := expectDocument(ev, fmt.Sprintf("$lookup pipeline stage %d", i))
				if err != nil {
					return LogicalPlan{}, err
				}
				pipeline = append(pipeline, sd)
			}
			havePipeline = true
		}
	}
	if from == "" {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$lookup requires from")
	}
	if as == "" {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$lookup requires as")
	}
	if !havePipeline && (local == "" || foreign == "") {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$lookup requires localField and foreignField or pipeline")
	}
	if havePipeline && (local != "" || foreign != "") && (local == "" || foreign == "") {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$lookup localField and foreignField must be specified together")
	}
	node := LogicalPlan{
		Kind:            PlanLookup,
		RightCollection: from,
		LocalField:      local,
		ForeignField:    foreign,
		AsField:         as,
		Spec:            canonicalDocJSON(d),
	}
	if havePipeline {
		sub, err := lowerStages(pipeline, LogicalPlan{Kind: PlanScan, Collection: from}, lookupVars)
		if err != nil {
			return LogicalPlan{}, err
		}
		node.Inputs = []LogicalPlan{sub}
	}
	return wrapPlan(prev, node), nil
}

func lowerGraphLookup(prev LogicalPlan, arg core.Value, vars map[string]bool) (LogicalPlan, error) {
	d, err := expectDocument(arg, "$graphLookup")
	if err != nil {
		return LogicalPlan{}, err
	}
	var startWith core.Value
	hasStart := false
	if sv, ok := codec.Get(d, "startWith"); ok {
		if err := validateExpr(sv, vars, 1); err != nil {
			return LogicalPlan{}, err
		}
		startWith, hasStart = sv, true
	}
	spec, err := parseGraphLookupValueWithVars(arg, vars)
	if err != nil {
		return LogicalPlan{}, err
	}
	node := LogicalPlan{
		Kind:            PlanTraverse,
		RightCollection: spec.From,
		LocalField:      spec.ConnectFromField,
		ForeignField:    spec.ConnectToField,
		AsField:         spec.AsField,
		Depth:           spec.MaxDepth,
		Predicate:       spec.RestrictSearchWithMatch,
		Spec:            canonicalDocJSON(d),
		Join: &JoinSpec{
			RightCollection: spec.From,
			LocalField:      spec.ConnectFromField,
			ForeignField:    spec.ConnectToField,
			AsField:         spec.AsField,
		},
	}
	if hasStart {
		node.Start = canonicalValueJSON(startWith)
	}
	return wrapPlan(prev, node), nil
}

func lowerFacet(prev LogicalPlan, arg core.Value, vars map[string]bool) (LogicalPlan, error) {
	d, err := expectDocument(arg, "$facet")
	if err != nil {
		return LogicalPlan{}, err
	}
	if err := core.ValidateFacetSubPipelines(len(d)); err != nil {
		return LogicalPlan{}, err
	}
	subs := make([]LogicalPlan, 0, len(d))
	for _, f := range d {
		if err := validateSimpleName(f.Key, "$facet output field"); err != nil {
			return LogicalPlan{}, err
		}
		arr, err := expectArray(f.Value, fmt.Sprintf("$facet %q pipeline", f.Key))
		if err != nil {
			return LogicalPlan{}, err
		}
		if len(arr) == 0 {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$facet sub-pipeline %q must not be empty", f.Key)
		}
		if err := core.ValidateAggregationPipeline(len(arr)); err != nil {
			return LogicalPlan{}, err
		}
		stages := make([]core.Document, 0, len(arr))
		for i, ev := range arr {
			sd, err := expectDocument(ev, fmt.Sprintf("$facet %q stage %d", f.Key, i))
			if err != nil {
				return LogicalPlan{}, err
			}
			stages = append(stages, sd)
		}
		sub, err := lowerStages(stages, prev, vars)
		if err != nil {
			return LogicalPlan{}, err
		}
		sub.Field = f.Key
		subs = append(subs, sub)
	}
	return wrapPlan(prev, LogicalPlan{Kind: PlanFacet, Inputs: subs, Spec: canonicalDocJSON(d)}), nil
}

func lowerUnionWith(prev LogicalPlan, arg core.Value, vars map[string]bool) (LogicalPlan, error) {
	var coll string
	var arr []core.Value
	var spec core.Document
	switch arg.Kind {
	case core.KindString:
		if arg.Str == "" {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$unionWith collection must not be empty")
		}
		if err := validateCollectionTarget(arg.Str); err != nil {
			return LogicalPlan{}, err
		}
		coll = arg.Str
		spec = append(spec, core.Field{Key: "coll", Value: arg})
	case core.KindDocument:
		allowed := map[string]bool{"coll": true, "pipeline": true, "db": true}
		for _, f := range arg.Doc {
			if !allowed[f.Key] {
				return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported $unionWith option %q", f.Key)
			}
		}
		cv, ok := codec.Get(arg.Doc, "coll")
		if !ok || cv.Kind != core.KindString || cv.Str == "" {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$unionWith requires a non-empty coll string")
		}
		if err := validateCollectionTarget(cv.Str); err != nil {
			return LogicalPlan{}, err
		}
		coll = cv.Str
		if dv, ok := codec.Get(arg.Doc, "db"); ok {
			if dv.Kind != core.KindString {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$unionWith db must be a string")
			}
			if err := core.ValidateDatabaseName(dv.Str); err != nil {
				return LogicalPlan{}, err
			}
		}
		if pv, ok := codec.Get(arg.Doc, "pipeline"); ok {
			var err error
			arr, err = expectArray(pv, "$unionWith pipeline")
			if err != nil {
				return LogicalPlan{}, err
			}
			if err := core.ValidateAggregationPipeline(len(arr)); err != nil {
				return LogicalPlan{}, err
			}
		}
		spec = arg.Doc
	default:
		return LogicalPlan{}, core.Newf(core.KindValidation, "$unionWith requires a collection name or options document")
	}
	node := LogicalPlan{Kind: PlanUnion, RightCollection: coll, Spec: canonicalDocJSON(spec)}
	if arr != nil {
		stages := make([]core.Document, 0, len(arr))
		for i, ev := range arr {
			sd, err := expectDocument(ev, fmt.Sprintf("$unionWith stage %d", i))
			if err != nil {
				return LogicalPlan{}, err
			}
			stages = append(stages, sd)
		}
		sub, err := lowerStages(stages, LogicalPlan{Kind: PlanScan, Collection: coll}, vars)
		if err != nil {
			return LogicalPlan{}, err
		}
		node.Inputs = []LogicalPlan{sub}
	}
	return wrapPlan(prev, node), nil
}

func validateOutTarget(arg core.Value) (string, error) {
	switch arg.Kind {
	case core.KindString:
		if arg.Str == "" {
			return "", core.Newf(core.KindValidation, "$out collection must not be empty")
		}
		if err := validateCollectionTarget(arg.Str); err != nil {
			return "", err
		}
		return arg.Str, nil
	case core.KindDocument:
		for _, f := range arg.Doc {
			if f.Key != "db" && f.Key != "coll" {
				return "", core.Newf(core.KindValidation, "unsupported $out option %q", f.Key)
			}
		}
		cv, ok := codec.Get(arg.Doc, "coll")
		if !ok || cv.Kind != core.KindString || cv.Str == "" {
			return "", core.Newf(core.KindValidation, "$out requires a non-empty coll string or collection name")
		}
		if err := validateCollectionTarget(cv.Str); err != nil {
			return "", err
		}
		if dv, ok := codec.Get(arg.Doc, "db"); ok {
			if dv.Kind != core.KindString {
				return "", core.Newf(core.KindValidation, "$out db must be a string")
			}
			if err := core.ValidateDatabaseName(dv.Str); err != nil {
				return "", err
			}
		}
		return cv.Str, nil
	default:
		return "", core.Newf(core.KindValidation, "$out requires a collection name or {db, coll} document")
	}
}

func validateMerge(arg core.Value) (string, error) {
	var coll string
	mergeVars := map[string]bool{}
	checkInto := func(v core.Value) error {
		switch v.Kind {
		case core.KindString:
			if v.Str == "" {
				return core.Newf(core.KindValidation, "$merge into collection must not be empty")
			}
			if err := validateCollectionTarget(v.Str); err != nil {
				return err
			}
			coll = v.Str
			return nil
		case core.KindDocument:
			for _, f := range v.Doc {
				if f.Key != "db" && f.Key != "coll" {
					return core.Newf(core.KindValidation, "unsupported $merge into option %q", f.Key)
				}
			}
			cv, ok := codec.Get(v.Doc, "coll")
			if !ok || cv.Kind != core.KindString || cv.Str == "" {
				return core.Newf(core.KindValidation, "$merge into requires a non-empty coll string")
			}
			if err := validateCollectionTarget(cv.Str); err != nil {
				return err
			}
			if dv, ok := codec.Get(v.Doc, "db"); ok {
				if dv.Kind != core.KindString {
					return core.Newf(core.KindValidation, "$merge into db must be a string")
				}
				if err := core.ValidateDatabaseName(dv.Str); err != nil {
					return err
				}
			}
			coll = cv.Str
			return nil
		default:
			return core.Newf(core.KindValidation, "$merge into must be a collection name string or document")
		}
	}
	switch arg.Kind {
	case core.KindString:
		if err := checkInto(arg); err != nil {
			return "", err
		}
	case core.KindDocument:
		allowed := map[string]bool{"into": true, "on": true, "let": true, "whenMatched": true, "whenNotMatched": true}
		for _, f := range arg.Doc {
			if !allowed[f.Key] {
				return "", core.Newf(core.KindValidation, "unsupported $merge option %q", f.Key)
			}
		}
		// Resolve let variables first so whenMatched pipelines can use them
		// regardless of field order in the command document.
		if lv, ok := codec.Get(arg.Doc, "let"); ok {
			ld, err := expectDocument(lv, "$merge let")
			if err != nil {
				return "", err
			}
			for _, lf := range ld {
				if err := validateSimpleName(lf.Key, "$merge let variable"); err != nil {
					return "", err
				}
				if err := validateExpr(lf.Value, mergeVars, 1); err != nil {
					return "", err
				}
				mergeVars[lf.Key] = true
			}
		}
		iv, ok := codec.Get(arg.Doc, "into")
		if !ok {
			return "", core.Newf(core.KindValidation, "$merge requires into")
		}
		if err := checkInto(iv); err != nil {
			return "", err
		}
		if ov, ok := codec.Get(arg.Doc, "on"); ok {
			switch ov.Kind {
			case core.KindString:
				if err := validateSimpleName(ov.Str, "$merge on"); err != nil {
					return "", err
				}
			case core.KindArray:
				if len(ov.Array) == 0 {
					return "", core.Newf(core.KindValidation, "$merge on array must not be empty")
				}
				for _, e := range ov.Array {
					if e.Kind != core.KindString {
						return "", core.Newf(core.KindValidation, "$merge on fields must be strings")
					}
					if err := validateSimpleName(e.Str, "$merge on"); err != nil {
						return "", err
					}
				}
			default:
				return "", core.Newf(core.KindValidation, "$merge on must be a field name or array of field names")
			}
		}
		if wm, ok := codec.Get(arg.Doc, "whenMatched"); ok {
			switch wm.Kind {
			case core.KindString:
				if wm.Str != "replace" && wm.Str != "keepExisting" && wm.Str != "merge" && wm.Str != "fail" {
					return "", core.Newf(core.KindValidation, "invalid $merge whenMatched mode %q", wm.Str)
				}
			case core.KindArray:
				if err := core.ValidateAggregationPipeline(len(wm.Array)); err != nil {
					return "", err
				}
				stages := make([]core.Document, 0, len(wm.Array))
				for i, ev := range wm.Array {
					sd, err := expectDocument(ev, fmt.Sprintf("$merge whenMatched stage %d", i))
					if err != nil {
						return "", err
					}
					stages = append(stages, sd)
				}
				if _, err := lowerStages(stages, LogicalPlan{Kind: PlanScan, Collection: coll}, mergeVars); err != nil {
					return "", err
				}
			default:
				return "", core.Newf(core.KindValidation, "$merge whenMatched must be a mode string or pipeline array")
			}
		}
		if wn, ok := codec.Get(arg.Doc, "whenNotMatched"); ok {
			if wn.Kind != core.KindString || (wn.Str != "insert" && wn.Str != "discard" && wn.Str != "fail") {
				return "", core.Newf(core.KindValidation, "$merge whenNotMatched must be insert, discard, or fail")
			}
		}
	default:
		return "", core.Newf(core.KindValidation, "$merge requires a collection name or options document")
	}
	if coll == "" {
		return "", core.Newf(core.KindValidation, "$merge requires into")
	}
	return coll, nil
}

func lowerBucket(prev LogicalPlan, arg core.Value, vars map[string]bool) (LogicalPlan, error) {
	d, err := expectDocument(arg, "$bucket")
	if err != nil {
		return LogicalPlan{}, err
	}
	allowed := map[string]bool{"groupBy": true, "boundaries": true, "default": true, "output": true}
	for _, f := range d {
		if !allowed[f.Key] {
			return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported $bucket option %q", f.Key)
		}
	}
	gb, ok := codec.Get(d, "groupBy")
	if !ok {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$bucket requires groupBy")
	}
	if err := validateExpr(gb, vars, 1); err != nil {
		return LogicalPlan{}, err
	}
	bv, ok := codec.Get(d, "boundaries")
	if !ok || bv.Kind != core.KindArray || len(bv.Array) < 2 {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$bucket requires at least two boundaries")
	}
	for i := 1; i < len(bv.Array); i++ {
		if core.CompareBSON(bv.Array[i-1], bv.Array[i]) >= 0 {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$bucket boundaries must be strictly increasing")
		}
	}
	if dv, ok := codec.Get(d, "default"); ok {
		if err := validateExpr(dv, vars, 1); err != nil {
			return LogicalPlan{}, err
		}
	}
	if ov, ok := codec.Get(d, "output"); ok {
		od, err := expectDocument(ov, "$bucket output")
		if err != nil {
			return LogicalPlan{}, err
		}
		if len(od) == 0 {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$bucket output must not be empty")
		}
		for _, f := range od {
			if err := validateSimpleName(f.Key, "$bucket output field"); err != nil {
				return LogicalPlan{}, err
			}
			if _, _, err := validateAccumulatorExpression(f.Value, vars); err != nil {
				return LogicalPlan{}, err
			}
		}
	}
	return wrapPlan(prev, LogicalPlan{
		Kind:  PlanBucket,
		Group: canonicalValueJSON(gb),
		Spec:  canonicalDocJSON(d),
	}), nil
}

func lowerBucketAuto(prev LogicalPlan, arg core.Value, vars map[string]bool) (LogicalPlan, error) {
	d, err := expectDocument(arg, "$bucketAuto")
	if err != nil {
		return LogicalPlan{}, err
	}
	allowed := map[string]bool{"groupBy": true, "buckets": true, "output": true, "granularity": true}
	for _, f := range d {
		if !allowed[f.Key] {
			return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported $bucketAuto option %q", f.Key)
		}
	}
	gb, ok := codec.Get(d, "groupBy")
	if !ok {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$bucketAuto requires groupBy")
	}
	if err := validateExpr(gb, vars, 1); err != nil {
		return LogicalPlan{}, err
	}
	bv, ok := codec.Get(d, "buckets")
	if !ok {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$bucketAuto requires buckets")
	}
	buckets, err := expectPositiveInt(bv, "$bucketAuto buckets")
	if err != nil {
		return LogicalPlan{}, err
	}
	if gv, ok := codec.Get(d, "granularity"); ok {
		if gv.Kind != core.KindString {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$bucketAuto granularity must be a string")
		}
		allowedGranularity := map[string]bool{
			"R5": true, "R10": true, "R20": true, "R40": true, "R80": true,
			"1-2-5": true, "1-2-5-10": true, "1-2-5-10-20": true, "1-2-5-10-20-50": true,
			"E6": true, "E12": true, "E24": true, "E48": true, "E96": true, "E192": true,
		}
		if !allowedGranularity[gv.Str] {
			return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported $bucketAuto granularity %q", gv.Str)
		}
	}
	if ov, ok := codec.Get(d, "output"); ok {
		od, err := expectDocument(ov, "$bucketAuto output")
		if err != nil {
			return LogicalPlan{}, err
		}
		if len(od) == 0 {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$bucketAuto output must not be empty")
		}
		for _, f := range od {
			if err := validateSimpleName(f.Key, "$bucketAuto output field"); err != nil {
				return LogicalPlan{}, err
			}
			if _, _, err := validateAccumulatorExpression(f.Value, vars); err != nil {
				return LogicalPlan{}, err
			}
		}
	}
	return wrapPlan(prev, LogicalPlan{
		Kind:  PlanBucketAuto,
		Group: canonicalValueJSON(gb),
		Limit: uint64(buckets),
		Spec:  canonicalDocJSON(d),
	}), nil
}

func lowerVectorSearch(prev LogicalPlan, arg core.Value, vars map[string]bool) (LogicalPlan, error) {
	d, err := expectDocument(arg, "$vectorSearch")
	if err != nil {
		return LogicalPlan{}, err
	}
	allowed := map[string]bool{"index": true, "path": true, "queryVector": true, "filter": true, "limit": true, "numCandidates": true, "exact": true}
	for _, f := range d {
		if !allowed[f.Key] {
			return LogicalPlan{}, core.Newf(core.KindValidation, "unsupported $vectorSearch option %q", f.Key)
		}
	}
	iv, ok := codec.Get(d, "index")
	if !ok || iv.Kind != core.KindString || iv.Str == "" {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$vectorSearch requires a non-empty index string")
	}
	pv, ok := codec.Get(d, "path")
	if !ok || pv.Kind != core.KindString || pv.Str == "" {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$vectorSearch requires a non-empty path string")
	}
	if err := validateFieldPath(pv.Str, "$vectorSearch path"); err != nil {
		return LogicalPlan{}, err
	}
	qv, ok := codec.Get(d, "queryVector")
	if !ok || qv.Kind != core.KindArray || len(qv.Array) == 0 {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$vectorSearch requires a non-empty numeric queryVector")
	}
	for _, e := range qv.Array {
		if !core.IsNumberKind(e.Kind) {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$vectorSearch queryVector elements must be numeric")
		}
	}
	lv, ok := codec.Get(d, "limit")
	if !ok {
		return LogicalPlan{}, core.Newf(core.KindValidation, "$vectorSearch requires limit")
	}
	limit, err := expectPositiveInt(lv, "$vectorSearch limit")
	if err != nil {
		return LogicalPlan{}, err
	}
	numCandidates := limit
	if ncv, ok := codec.Get(d, "numCandidates"); ok {
		n, err := expectPositiveInt(ncv, "$vectorSearch numCandidates")
		if err != nil {
			return LogicalPlan{}, err
		}
		if n < limit {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$vectorSearch numCandidates (%d) must be >= limit (%d)", n, limit)
		}
		numCandidates = n
	}
	if fv, ok := codec.Get(d, "filter"); ok {
		fd, err := expectDocument(fv, "$vectorSearch filter")
		if err != nil {
			return LogicalPlan{}, err
		}
		if _, err := validateFilterDoc(fd, 1, vars); err != nil {
			return LogicalPlan{}, err
		}
	}
	if ev, ok := codec.Get(d, "exact"); ok {
		if ev.Kind != core.KindBool {
			return LogicalPlan{}, core.Newf(core.KindValidation, "$vectorSearch exact must be a boolean")
		}
	}
	// Store k and numCandidates in Spec/Args; K carries limit for execution.
	_ = numCandidates
	return wrapPlan(prev, LogicalPlan{
		Kind:  PlanVectorSearch,
		Index: iv.Str,
		Path:  pv.Str,
		K:     int(limit),
		Query: canonicalValueJSON(qv),
		Spec:  canonicalDocJSON(d),
	}), nil
}

func validateSearchSpec(arg core.Value) error {
	d, err := expectDocument(arg, "$search")
	if err != nil {
		return err
	}
	if len(d) == 0 {
		return core.Newf(core.KindValidation, "$search requires a search operator")
	}
	queryOps := 0
	allowed := map[string]bool{
		"text": true, "compound": true, "phrase": true, "prefix": true, "fuzzy": true,
		"wildcard": true, "regex": true, "exists": true, "near": true, "range": true,
		"equals": true, "moreLikeThis": true, "autocomplete": true, "span": true,
		"queryString": true, "geoWithin": true, "geoShape": true, "in": true,
		"index": true, "returnStoredSource": true, "scoreDetails": true,
		"sort": true, "highlight": true, "count": true, "searchAfter": true, "searchBefore": true,
		"score": true,
	}
	for _, f := range d {
		if !allowed[f.Key] {
			return core.Newf(core.KindValidation, "unsupported $search operator %q", f.Key)
		}
		if f.Key == "text" || f.Key == "compound" || f.Key == "phrase" || f.Key == "prefix" ||
			f.Key == "fuzzy" || f.Key == "wildcard" || f.Key == "regex" || f.Key == "near" ||
			f.Key == "equals" || f.Key == "range" || f.Key == "queryString" || f.Key == "autocomplete" {
			queryOps++
		}
		if f.Key == "text" {
			td, err := expectDocument(f.Value, "$search text")
			if err != nil {
				return err
			}
			q, ok := codec.Get(td, "query")
			if !ok || q.Kind != core.KindString {
				return core.Newf(core.KindValidation, "$search text requires a string query")
			}
			p, ok := codec.Get(td, "path")
			if !ok || (p.Kind != core.KindString && p.Kind != core.KindArray) {
				return core.Newf(core.KindValidation, "$search text requires path string or array")
			}
		}
	}
	if queryOps == 0 {
		return core.Newf(core.KindValidation, "$search requires at least one search query operator")
	}
	return nil
}

func validateChangeStream(arg core.Value) error {
	d, err := expectDocument(arg, "$changeStream")
	if err != nil {
		return err
	}
	allowed := map[string]bool{
		"fullDocument": true, "fullDocumentBeforeChange": true, "resumeAfter": true,
		"startAfter": true, "startAtOperationTime": true, "allChangesForCluster": true,
		"showExpandedEvents": true, "maxAwaitTimeMS": true,
	}
	for _, f := range d {
		if !allowed[f.Key] {
			return core.Newf(core.KindValidation, "unsupported $changeStream option %q", f.Key)
		}
		switch f.Key {
		case "fullDocument":
			if f.Value.Kind != core.KindString || !(f.Value.Str == "default" || f.Value.Str == "updateLookup" || f.Value.Str == "whenAvailable" || f.Value.Str == "required") {
				return core.Newf(core.KindValidation, "invalid $changeStream fullDocument %q", f.Value.Str)
			}
		case "fullDocumentBeforeChange":
			if f.Value.Kind != core.KindString || !(f.Value.Str == "off" || f.Value.Str == "whenAvailable" || f.Value.Str == "required") {
				return core.Newf(core.KindValidation, "invalid $changeStream fullDocumentBeforeChange %q", f.Value.Str)
			}
		case "resumeAfter", "startAfter":
			if _, err := expectDocument(f.Value, "$changeStream "+f.Key); err != nil {
				return err
			}
		case "startAtOperationTime":
			if f.Value.Kind != core.KindTimestamp && f.Value.Kind != core.KindDateTime {
				return core.Newf(core.KindValidation, "$changeStream startAtOperationTime must be a timestamp or date")
			}
		case "allChangesForCluster", "showExpandedEvents":
			if f.Value.Kind != core.KindBool {
				return core.Newf(core.KindValidation, "$changeStream %s must be a boolean", f.Key)
			}
		case "maxAwaitTimeMS":
			if _, err := expectNonNegativeInt(f.Value, "$changeStream maxAwaitTimeMS"); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateCursorDoc(d core.Document) error {
	for _, f := range d {
		switch f.Key {
		case "batchSize":
			if _, err := expectNonNegativeInt(f.Value, "cursor batchSize"); err != nil {
				return err
			}
		default:
			return core.Newf(core.KindValidation, "unsupported cursor option %q", f.Key)
		}
	}
	return nil
}

// ---- argument helpers ----

func decodeCommandObject(raw, cmd string) (core.Document, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, core.Newf(core.KindValidation, "%s command JSON is empty", cmd)
	}
	doc, err := codec.FromJSON(raw)
	if err != nil {
		return nil, err
	}
	if len(doc) == 0 {
		return nil, core.Newf(core.KindValidation, "%s command document is empty", cmd)
	}
	return doc, nil
}

func expectDocument(v core.Value, what string) (core.Document, error) {
	if v.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "%s must be a document", what)
	}
	return v.Doc, nil
}

func expectArray(v core.Value, what string) ([]core.Value, error) {
	if v.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "%s must be an array", what)
	}
	return v.Array, nil
}

func expectBool(v core.Value, what string) (bool, error) {
	if v.Kind != core.KindBool {
		return false, core.Newf(core.KindValidation, "%s must be a boolean", what)
	}
	return v.Bool, nil
}

func expectInt(v core.Value, what string) (int64, error) {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), nil
	case core.KindInt64:
		return v.Int64, nil
	default:
		return 0, core.Newf(core.KindValidation, "%s must be an integer", what)
	}
}

func expectNonNegativeInt(v core.Value, what string) (int64, error) {
	n, err := expectInt(v, what)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, core.Newf(core.KindValidation, "%s must be non-negative, got %d", what, n)
	}
	return n, nil
}

func expectPositiveInt(v core.Value, what string) (int64, error) {
	n, err := expectInt(v, what)
	if err != nil {
		return 0, err
	}
	if n <= 0 {
		return 0, core.Newf(core.KindValidation, "%s must be positive, got %d", what, n)
	}
	return n, nil
}

func expectNumber(v core.Value, what string) error {
	switch v.Kind {
	case core.KindInt32, core.KindInt64, core.KindDouble, core.KindDecimal128:
		return nil
	default:
		return core.Newf(core.KindValidation, "%s must be a number", what)
	}
}

func validateCollectionTarget(name string) error {
	if name == "" {
		return core.Newf(core.KindValidation, "collection name must not be empty")
	}
	if len(name) > core.MaxCollectionNameBytes {
		return core.Newf(core.KindValidation, "collection name too long (%d > %d bytes)", len(name), core.MaxCollectionNameBytes)
	}
	if strings.ContainsRune(name, '\x00') {
		return core.Newf(core.KindValidation, "collection name must not contain NUL")
	}
	return nil
}

func validateSimpleName(name, what string) error {
	if name == "" {
		return core.Newf(core.KindValidation, "%s must not be empty", what)
	}
	if strings.HasPrefix(name, "$") {
		return core.Newf(core.KindValidation, "%s %q must not start with '$'", what, name)
	}
	if strings.ContainsRune(name, '\x00') {
		return core.Newf(core.KindValidation, "%s must not contain NUL", what)
	}
	if strings.ContainsRune(name, '.') {
		return core.Newf(core.KindValidation, "%s %q must not contain '.'", what, name)
	}
	if err := core.ValidateFieldName(name); err != nil {
		return err
	}
	return nil
}

func validateFieldPath(path, what string) error {
	if path == "" {
		return core.Newf(core.KindValidation, "%s path must not be empty", what)
	}
	p, err := codec.ParsePath(path)
	if err != nil {
		return core.Wrap(core.KindValidation, err, "invalid %s path %q", what, path)
	}
	if p.Wildcard || len(p.Segments) == 0 {
		return core.Newf(core.KindValidation, "%s path %q must not be a wildcard", what, path)
	}
	for _, seg := range p.Segments {
		if strings.HasPrefix(seg.Raw, "$") {
			return core.Newf(core.KindValidation, "%s path %q contains a reserved '$' segment", what, path)
		}
	}
	return nil
}

func validateSortDoc(d core.Document, requireNonEmpty bool) error {
	if requireNonEmpty && len(d) == 0 {
		return core.Newf(core.KindValidation, "$sort requires at least one sort key")
	}
	for _, f := range d {
		if err := validateFieldPath(f.Key, "sort"); err != nil {
			return err
		}
		if f.Value.Kind == core.KindDocument {
			if mv, ok := codec.Get(f.Value.Doc, "$meta"); ok && len(f.Value.Doc) == 1 {
				if mv.Kind != core.KindString {
					return core.Newf(core.KindValidation, "sort $meta must be a string")
				}
				continue
			}
		}
		n, err := expectInt(f.Value, "sort direction")
		if err != nil {
			return err
		}
		if n != 1 && n != -1 {
			return core.Newf(core.KindValidation, "sort direction for %q must be 1 or -1, got %d", f.Key, n)
		}
	}
	return nil
}

func validateHint(v core.Value) error {
	switch v.Kind {
	case core.KindString:
		if v.Str == "" {
			return core.Newf(core.KindValidation, "hint index name must not be empty")
		}
		return nil
	case core.KindDocument:
		if len(v.Doc) == 0 {
			return core.Newf(core.KindValidation, "hint document must not be empty")
		}
		return validateSortDoc(v.Doc, true)
	default:
		return core.Newf(core.KindValidation, "hint must be an index name string or an index key document")
	}
}

func validateCollation(d core.Document) error {
	if len(d) == 0 {
		return core.Newf(core.KindValidation, "collation document must not be empty")
	}
	seenLocale := false
	for _, f := range d {
		switch f.Key {
		case "locale":
			if f.Value.Kind != core.KindString || f.Value.Str == "" {
				return core.Newf(core.KindValidation, "collation locale must be a non-empty string")
			}
			seenLocale = true
		case "strength":
			n, err := expectInt(f.Value, "collation strength")
			if err != nil || n < 1 || n > 5 {
				return core.Newf(core.KindValidation, "collation strength must be an integer 1..5")
			}
		case "caseLevel", "numericOrdering", "normalization", "backwards":
			if f.Value.Kind != core.KindBool {
				return core.Newf(core.KindValidation, "collation %s must be a boolean", f.Key)
			}
		case "caseFirst":
			if f.Value.Kind != core.KindString || !(f.Value.Str == "upper" || f.Value.Str == "lower" || f.Value.Str == "off") {
				return core.Newf(core.KindValidation, "collation caseFirst must be upper, lower, or off")
			}
		case "alternate":
			if f.Value.Kind != core.KindString || !(f.Value.Str == "non-ignorable" || f.Value.Str == "shifted") {
				return core.Newf(core.KindValidation, "collation alternate must be non-ignorable or shifted")
			}
		case "maxVariable":
			if f.Value.Kind != core.KindString || !(f.Value.Str == "punct" || f.Value.Str == "space") {
				return core.Newf(core.KindValidation, "collation maxVariable must be punct or space")
			}
		default:
			return core.Newf(core.KindValidation, "unsupported collation option %q", f.Key)
		}
	}
	if !seenLocale {
		return core.Newf(core.KindValidation, "collation requires locale")
	}
	return nil
}

func validateCommentValue(v core.Value) {
	// Mongo accepts any scalar/document as a comment; only structural limits
	// from the JSON decoder apply.
	_ = v
}

// ---- projection validation ----

func validateFindProjection(d core.Document) error {
	if err := core.ValidateProjectionFields(len(d)); err != nil {
		return err
	}
	hasInclude := false
	hasExclude := false
	for _, f := range d {
		if err := validateFieldPath(f.Key, "projection"); err != nil {
			return err
		}
		isID := f.Key == "_id"
		switch f.Value.Kind {
		case core.KindBool, core.KindInt32, core.KindInt64:
			b, err := projectionBool(f.Value)
			if err != nil {
				return err
			}
			if !isID {
				if b {
					hasInclude = true
				} else {
					hasExclude = true
				}
			}
		case core.KindDocument:
			if len(f.Value.Doc) != 1 {
				return core.Newf(core.KindValidation, "projection for %q must contain a single $slice or $elemMatch operator", f.Key)
			}
			op := f.Value.Doc[0]
			switch op.Key {
			case "$slice":
				if err := validateSliceProjection(op.Value); err != nil {
					return err
				}
			case "$elemMatch":
				ed, err := expectDocument(op.Value, "projection $elemMatch")
				if err != nil {
					return err
				}
				if _, err := validateFilterDoc(ed, 1, nil); err != nil {
					return err
				}
			default:
				return core.Newf(core.KindValidation, "unsupported projection operator %q", op.Key)
			}
		default:
			return core.Newf(core.KindValidation, "projection for %q must be 0, 1, boolean, $slice, or $elemMatch", f.Key)
		}
	}
	if hasInclude && hasExclude {
		return core.Newf(core.KindValidation, "cannot mix inclusion and exclusion in a find projection (except _id)")
	}
	return nil
}

func projectionBool(v core.Value) (bool, error) {
	switch v.Kind {
	case core.KindBool:
		return v.Bool, nil
	case core.KindInt32:
		if v.Int32 == 0 {
			return false, nil
		}
		if v.Int32 == 1 {
			return true, nil
		}
		return false, core.Newf(core.KindValidation, "projection flag must be 0, 1, or boolean")
	case core.KindInt64:
		if v.Int64 == 0 {
			return false, nil
		}
		if v.Int64 == 1 {
			return true, nil
		}
		return false, core.Newf(core.KindValidation, "projection flag must be 0, 1, or boolean")
	default:
		return false, core.Newf(core.KindValidation, "invalid projection flag")
	}
}

func validateSliceProjection(v core.Value) error {
	if v.Kind == core.KindArray {
		if len(v.Array) != 2 {
			return core.Newf(core.KindValidation, "$slice array must contain exactly two integers")
		}
		for _, e := range v.Array {
			if _, err := expectInt(e, "$slice"); err != nil {
				return err
			}
		}
		return nil
	}
	if _, err := expectInt(v, "$slice"); err != nil {
		return err
	}
	return nil
}

func validateAggProject(d core.Document, vars map[string]bool) error {
	if err := core.ValidateProjectionFields(len(d)); err != nil {
		return err
	}
	hasInclude := false
	hasExclude := false
	for _, f := range d {
		if strings.HasPrefix(f.Key, "$") {
			return core.Newf(core.KindValidation, "$project field name %q must not start with '$'", f.Key)
		}
		if err := validateFieldPath(f.Key, "$project"); err != nil {
			return err
		}
		isID := f.Key == "_id"
		if isAggProjectionFlag(f.Value) {
			b, err := projectionBool(f.Value)
			if err != nil {
				return err
			}
			if !isID {
				if b {
					hasInclude = true
				} else {
					hasExclude = true
				}
			}
			continue
		}
		// Computed field expression (counts as inclusion).
		if err := validateExpr(f.Value, vars, 1); err != nil {
			return err
		}
		if !isID {
			hasInclude = true
		}
	}
	if hasInclude && hasExclude {
		return core.Newf(core.KindValidation, "cannot mix inclusion and exclusion in $project (except _id)")
	}
	return nil
}

func isAggProjectionFlag(v core.Value) bool {
	switch v.Kind {
	case core.KindBool:
		return true
	case core.KindInt32:
		return v.Int32 == 0 || v.Int32 == 1
	case core.KindInt64:
		return v.Int64 == 0 || v.Int64 == 1
	default:
		return false
	}
}

// ---- filter validation ----

var typeAliases = map[string]bool{
	"double": true, "string": true, "object": true, "array": true, "binData": true,
	"undefined": true, "objectId": true, "bool": true, "date": true, "null": true,
	"regex": true, "dbPointer": true, "javascript": true, "symbol": true,
	"javascriptWithScope": true, "int": true, "timestamp": true, "long": true,
	"decimal": true, "minKey": true, "maxKey": true, "number": true,
}

func validateFilterDoc(d core.Document, depth int, vars map[string]bool) (string, error) {
	if err := core.ValidateFilterDepth(depth); err != nil {
		return "", err
	}
	for _, f := range d {
		if strings.HasPrefix(f.Key, "$") {
			switch f.Key {
			case "$and", "$or", "$nor":
				arr, err := expectArray(f.Value, f.Key)
				if err != nil {
					return "", err
				}
				if len(arr) == 0 {
					return "", core.Newf(core.KindValidation, "%s must contain at least one filter document", f.Key)
				}
				for _, ev := range arr {
					sub, err := expectDocument(ev, f.Key+" element")
					if err != nil {
						return "", err
					}
					if _, err := validateFilterDoc(sub, depth+1, vars); err != nil {
						return "", err
					}
				}
			case "$expr":
				if err := validateExpr(f.Value, vars, 1); err != nil {
					return "", err
				}
			case "$text":
				td, err := expectDocument(f.Value, "$text")
				if err != nil {
					return "", err
				}
				if err := validateTextFilter(td); err != nil {
					return "", err
				}
			case "$comment":
				validateCommentValue(f.Value)
			case "$where":
				return "", core.Newf(core.KindUnsupported, "$where is not supported")
			case "$jsonSchema":
				return "", core.Newf(core.KindUnsupported, "$jsonSchema query operator is not supported here")
			default:
				return "", core.Newf(core.KindValidation, "unknown top-level query operator %q", f.Key)
			}
			continue
		}
		if err := validateFieldPath(f.Key, "filter"); err != nil {
			return "", err
		}
		if err := validateFilterFieldValue(f.Value, depth, vars); err != nil {
			return "", err
		}
	}
	return canonicalDocJSON(d), nil
}

func validateTextFilter(d core.Document) error {
	allowed := map[string]bool{"$search": true, "$language": true, "$caseSensitive": true, "$diacriticSensitive": true}
	for _, f := range d {
		if !allowed[f.Key] {
			return core.Newf(core.KindValidation, "unsupported $text option %q", f.Key)
		}
		switch f.Key {
		case "$search":
			if f.Value.Kind != core.KindString {
				return core.Newf(core.KindValidation, "$text $search must be a string")
			}
		case "$language":
			if f.Value.Kind != core.KindString {
				return core.Newf(core.KindValidation, "$text $language must be a string")
			}
		case "$caseSensitive", "$diacriticSensitive":
			if f.Value.Kind != core.KindBool {
				return core.Newf(core.KindValidation, "$text %s must be a boolean", f.Key)
			}
		}
	}
	if _, ok := codec.Get(d, "$search"); !ok {
		return core.Newf(core.KindValidation, "$text requires $search")
	}
	return nil
}

func validateFilterFieldValue(v core.Value, depth int, vars map[string]bool) error {
	switch v.Kind {
	case core.KindDocument:
		if len(v.Doc) > 0 {
			hasOp := false
			hasField := false
			for _, f := range v.Doc {
				if strings.HasPrefix(f.Key, "$") {
					hasOp = true
				} else {
					hasField = true
				}
			}
			if hasOp && hasField {
				return core.Newf(core.KindValidation, "cannot mix query operators and field names in one document")
			}
			if hasOp {
				return validateFilterOperatorDoc(v.Doc, depth, vars)
			}
		}
		return validateLiteralValue(v, 1)
	case core.KindArray:
		if len(v.Array) > core.MaxArrayElements {
			return core.Newf(core.KindValidation, "array elements %d exceeds limit %d", len(v.Array), core.MaxArrayElements)
		}
		for _, e := range v.Array {
			if err := validateLiteralValue(e, 2); err != nil {
				return err
			}
		}
		return nil
	default:
		return validateLiteralValue(v, 1)
	}
}

func validateFilterOperatorDoc(d core.Document, depth int, vars map[string]bool) error {
	hasRegex := false
	for _, f := range d {
		if f.Key == "$regex" {
			hasRegex = true
		}
	}
	for _, f := range d {
		if err := validateFilterOperator(f.Key, f.Value, depth, hasRegex, vars); err != nil {
			return err
		}
	}
	return nil
}

func validateFilterOperator(op string, arg core.Value, depth int, hasRegex bool, vars map[string]bool) error {
	switch op {
	case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte":
		return validateLiteralValue(arg, 1)
	case "$in", "$nin":
		arr, err := expectArray(arg, "query "+op)
		if err != nil {
			return err
		}
		if len(arr) > core.MaxArrayElements {
			return core.Newf(core.KindValidation, "%s array exceeds limit", op)
		}
		for _, e := range arr {
			if err := validateLiteralValue(e, 1); err != nil {
				return err
			}
		}
		return nil
	case "$exists":
		_, err := expectBool(arg, "query $exists")
		return err
	case "$type":
		return validateTypeQuery(arg)
	case "$regex":
		if arg.Kind != core.KindString && arg.Kind != core.KindRegex {
			return core.Newf(core.KindValidation, "$regex requires a string or regex value")
		}
		pat := arg.Str
		if arg.Kind == core.KindRegex {
			pat = arg.Regex
			if err := validateRegexOptions(arg.RegexOptions); err != nil {
				return err
			}
		}
		return validateRegexPattern(pat)
	case "$options":
		if !hasRegex {
			return core.Newf(core.KindValidation, "$options requires $regex")
		}
		if arg.Kind != core.KindString {
			return core.Newf(core.KindValidation, "$options must be a string")
		}
		return validateRegexOptions(arg.Str)
	case "$mod":
		arr, err := expectArray(arg, "query $mod")
		if err != nil {
			return err
		}
		if len(arr) != 2 {
			return core.Newf(core.KindValidation, "$mod requires [divisor, remainder]")
		}
		for i, e := range arr {
			if err := expectNumber(e, "$mod"); err != nil {
				return err
			}
			_ = i
		}
		if isZeroNumber(arr[0]) {
			return core.Newf(core.KindValidation, "$mod divisor must not be zero")
		}
		return nil
	case "$all":
		arr, err := expectArray(arg, "query $all")
		if err != nil {
			return err
		}
		for _, e := range arr {
			if e.Kind == core.KindDocument && len(e.Doc) == 1 && e.Doc[0].Key == "$elemMatch" {
				ed, err := expectDocument(e.Doc[0].Value, "$all $elemMatch")
				if err != nil {
					return err
				}
				if err := validateElemMatchDoc(ed, depth, vars); err != nil {
					return err
				}
				continue
			}
			if err := validateLiteralValue(e, 1); err != nil {
				return err
			}
		}
		return nil
	case "$elemMatch":
		ed, err := expectDocument(arg, "query $elemMatch")
		if err != nil {
			return err
		}
		return validateElemMatchDoc(ed, depth, vars)
	case "$size":
		_, err := expectNonNegativeInt(arg, "query $size")
		return err
	case "$not":
		if arg.Kind == core.KindRegex {
			return validateRegexPattern(arg.Regex)
		}
		d, err := expectDocument(arg, "query $not")
		if err != nil {
			return err
		}
		if len(d) == 0 {
			return core.Newf(core.KindValidation, "$not requires an operator document")
		}
		for _, f := range d {
			if !strings.HasPrefix(f.Key, "$") {
				return core.Newf(core.KindValidation, "$not requires query operators")
			}
		}
		return validateFilterOperatorDoc(d, depth+1, vars)
	case "$bitsAllSet", "$bitsAnySet", "$bitsAllClear", "$bitsAnyClear":
		if arg.Kind == core.KindArray {
			for _, e := range arg.Array {
				n, err := expectNonNegativeInt(e, "query "+op)
				if err != nil || n < 0 {
					return core.Newf(core.KindValidation, "%s bitmask elements must be non-negative integers", op)
				}
			}
			return nil
		}
		n, err := expectNonNegativeInt(arg, "query "+op)
		if err != nil || n < 0 {
			return core.Newf(core.KindValidation, "%s requires a non-negative bitmask", op)
		}
		return nil
	case "$near", "$nearSphere":
		if arg.Kind == core.KindArray {
			for _, e := range arg.Array {
				if err := expectNumber(e, op); err != nil {
					return err
				}
			}
			return nil
		}
		d, err := expectDocument(arg, "query "+op)
		if err != nil {
			return err
		}
		return validateGeoOptionDoc(d, map[string]bool{"$geometry": true, "$maxDistance": true, "$minDistance": true, "$center": true, "$centerSphere": true})
	case "$geoWithin", "$geoIntersects":
		d, err := expectDocument(arg, "query "+op)
		if err != nil {
			return err
		}
		return validateGeoOptionDoc(d, map[string]bool{"$geometry": true, "$box": true, "$polygon": true, "$center": true, "$centerSphere": true})
	case "$where":
		return core.Newf(core.KindUnsupported, "$where is not supported")
	case "$comment":
		validateCommentValue(arg)
		return nil
	default:
		return core.Newf(core.KindValidation, "unknown query operator %q", op)
	}
}

func validateElemMatchDoc(d core.Document, depth int, vars map[string]bool) error {
	if len(d) == 0 {
		return core.Newf(core.KindValidation, "$elemMatch requires a non-empty document")
	}
	allOps := true
	hasTopLevelLogical := false
	for _, f := range d {
		if !strings.HasPrefix(f.Key, "$") {
			allOps = false
			break
		}
		switch f.Key {
		case "$and", "$or", "$nor", "$expr", "$text", "$where", "$comment":
			hasTopLevelLogical = true
		}
	}
	if allOps && !hasTopLevelLogical {
		return validateFilterOperatorDoc(d, depth+1, vars)
	}
	_, err := validateFilterDoc(d, depth+1, vars)
	return err
}

func validateGeoOptionDoc(d core.Document, allowed map[string]bool) error {
	if len(d) == 0 {
		return core.Newf(core.KindValidation, "geospatial query requires a geometry document")
	}
	for _, f := range d {
		if !allowed[f.Key] {
			return core.Newf(core.KindValidation, "unsupported geospatial option %q", f.Key)
		}
		if err := validateLiteralValue(f.Value, 2); err != nil {
			return err
		}
	}
	return nil
}

func validateTypeQuery(arg core.Value) error {
	check := func(v core.Value) error {
		switch v.Kind {
		case core.KindString:
			if !typeAliases[v.Str] {
				return core.Newf(core.KindValidation, "unknown $type alias %q", v.Str)
			}
			return nil
		case core.KindInt32, core.KindInt64:
			n, _ := expectInt(v, "$type")
			if n < 1 || n > 127 {
				return core.Newf(core.KindValidation, "invalid $type numeric code %d", n)
			}
			return nil
		default:
			return core.Newf(core.KindValidation, "$type must be a string alias or numeric code")
		}
	}
	if arg.Kind == core.KindArray {
		if len(arg.Array) == 0 {
			return core.Newf(core.KindValidation, "$type array must not be empty")
		}
		for _, e := range arg.Array {
			if err := check(e); err != nil {
				return err
			}
		}
		return nil
	}
	return check(arg)
}

func isZeroNumber(v core.Value) bool {
	switch v.Kind {
	case core.KindInt32:
		return v.Int32 == 0
	case core.KindInt64:
		return v.Int64 == 0
	case core.KindDouble:
		return v.Double == 0
	case core.KindDecimal128:
		return core.CompareBSON(v, core.Value{Kind: core.KindInt32, Int32: 0}) == 0
	default:
		return false
	}
}

func validateRegexOptions(options string) error {
	for _, r := range options {
		if !strings.ContainsRune("imsx", r) {
			return core.Newf(core.KindValidation, "unsupported $regex option %q", string(r))
		}
	}
	return nil
}

func validateRegexPattern(pat string) error {
	// Reject the explicit non-RE2 constructs documented in COMPATIBILITY §5.
	for _, bad := range []string{"(?=", "(?!", "(?<=", "(?<!", "(?>", "\\1", "\\2", "\\3", "\\4", "\\5", "\\6", "\\7", "\\8", "\\9"} {
		if strings.Contains(pat, bad) {
			return core.Newf(core.KindValidation, "$regex pattern uses unsupported PCRE construct %q (RE2 only)", bad)
		}
	}
	if _, err := regexp.Compile(pat); err != nil {
		return core.Wrap(core.KindValidation, err, "invalid $regex pattern")
	}
	return nil
}

func validateLiteralValue(v core.Value, depth int) error {
	if depth > core.MaxBSONNestingDepth {
		return core.Newf(core.KindValidation, "query value nesting depth exceeds %d", core.MaxBSONNestingDepth)
	}
	switch v.Kind {
	case core.KindArray:
		if len(v.Array) > core.MaxArrayElements {
			return core.Newf(core.KindValidation, "array elements %d exceeds limit %d", len(v.Array), core.MaxArrayElements)
		}
		for _, e := range v.Array {
			if err := validateLiteralValue(e, depth+1); err != nil {
				return err
			}
		}
	case core.KindDocument:
		for _, f := range v.Doc {
			if err := core.ValidateFieldName(f.Key); err != nil {
				return err
			}
			if err := validateLiteralValue(f.Value, depth+1); err != nil {
				return err
			}
		}
	case core.KindRegex:
		if err := validateRegexOptions(v.RegexOptions); err != nil {
			return err
		}
		if err := validateRegexPattern(v.Regex); err != nil {
			return err
		}
	}
	return nil
}

// ---- aggregation expression validation ----

type opArity struct {
	min, max int // max == -1 means variadic
}

var exprOperators = map[string]opArity{
	"$abs": {1, 1}, "$ceil": {1, 1}, "$exp": {1, 1}, "$floor": {1, 1}, "$ln": {1, 1},
	"$log": {2, 2}, "$log10": {1, 1}, "$mod": {2, 2}, "$pow": {2, 2}, "$round": {1, 2},
	"$sqrt": {1, 1}, "$trunc": {1, 2}, "$rand": {0, 0},
	"$add": {1, -1}, "$multiply": {1, -1}, "$subtract": {2, 2}, "$divide": {2, 2},
	"$sum": {1, -1}, "$avg": {1, 1}, "$min": {1, 1}, "$max": {1, 1},
	"$stdDevPop": {1, 1}, "$stdDevSamp": {1, 1}, "$first": {1, 1}, "$last": {1, 1},
	"$push": {1, 1}, "$addToSet": {1, 1}, "$count": {0, 0},
	"$and": {1, -1}, "$or": {1, -1}, "$not": {1, 1},
	"$cmp": {2, 2}, "$eq": {2, 2}, "$ne": {2, 2}, "$gt": {2, 2}, "$gte": {2, 2}, "$lt": {2, 2}, "$lte": {2, 2},
	"$concat": {1, -1}, "$indexOfBytes": {2, 3}, "$indexOfCP": {2, 3},
	"$ltrim": {1, 2}, "$rtrim": {1, 2}, "$trim": {1, 2},
	"$regexFind": {2, 2}, "$regexFindAll": {2, 3}, "$regexMatch": {2, 2},
	"$replaceAll": {3, 3}, "$replaceOne": {3, 3}, "$split": {2, 2},
	"$strLenBytes": {1, 1}, "$strLenCP": {1, 1}, "$strcasecmp": {2, 2},
	"$substr": {3, 3}, "$substrBytes": {3, 3}, "$substrCP": {3, 3},
	"$toLower": {1, 1}, "$toUpper": {1, 1},
	"$arrayElemAt": {2, 2}, "$arrayToObject": {1, 1}, "$concatArrays": {1, -1},
	"$in": {2, 2}, "$indexOfArray": {2, 4}, "$isArray": {1, 1},
	"$objectToArray": {1, 1}, "$range": {2, 3}, "$reverseArray": {1, 1},
	"$size": {1, 1}, "$slice": {2, 3}, "$zip": {1, -1},
	"$dateAdd": {2, 2}, "$dateDiff": {2, 2}, "$dateFromParts": {1, -1},
	"$dateFromString": {1, 1}, "$dateSubtract": {2, 2}, "$dateToParts": {1, 1},
	"$dateToString": {1, 2}, "$dateTrunc": {1, 2},
	"$dayOfMonth": {1, 1}, "$dayOfWeek": {1, 1}, "$dayOfYear": {1, 1},
	"$hour": {1, 1}, "$isoDayOfWeek": {1, 1}, "$isoWeek": {1, 1}, "$isoWeekYear": {1, 1},
	"$millisecond": {1, 1}, "$minute": {1, 1}, "$month": {1, 1}, "$second": {1, 1},
	"$toDate": {1, 1}, "$week": {1, 1}, "$year": {1, 1},
	"$setDifference": {2, 2}, "$setEquals": {1, -1}, "$setIntersection": {1, -1},
	"$setIsSubset": {2, 2}, "$setUnion": {1, -1},
	"$anyElementTrue": {1, 1}, "$allElementsTrue": {1, 1},
	"$convert": {1, 4}, "$isNumber": {1, 1}, "$toBool": {1, 1}, "$toDecimal": {1, 1},
	"$toDouble": {1, 1}, "$toInt": {1, 1}, "$toLong": {1, 1}, "$toObjectId": {1, 1},
	"$toString": {1, 1}, "$type": {1, 1},
	"$bitAnd": {1, -1}, "$bitOr": {1, -1}, "$bitXor": {1, -1}, "$bitNot": {1, 1},
	"$mergeObjects": {1, -1}, "$getField": {1, 2}, "$setField": {2, 3}, "$unsetField": {2, 2},
	"$meta":       {1, 1},
	"$percentile": {1, 1}, "$median": {1, 1}, "$top": {1, 1}, "$bottom": {1, 1},
	"$topN": {1, 1}, "$bottomN": {1, 1}, "$firstN": {1, 1}, "$lastN": {1, 1},
	"$maxN": {1, 1}, "$minN": {1, 1},
	"$sin": {1, 1}, "$cos": {1, 1}, "$tan": {1, 1},
	"$asin": {1, 1}, "$acos": {1, 1}, "$atan": {1, 1}, "$atan2": {2, 2},
	"$sinh": {1, 1}, "$cosh": {1, 1}, "$tanh": {1, 1},
	"$asinh": {1, 1}, "$acosh": {1, 1}, "$atanh": {1, 1},
	"$degreesToRadians": {1, 1}, "$radiansToDegrees": {1, 1},
}

var builtinVars = map[string]bool{
	"ROOT": true, "CURRENT": true, "REMOVE": true, "NOW": true, "CLUSTER_TIME": true,
	"SEARCH_META": true, "DESCEND": true, "PRUNE": true, "KEEP": true,
}

func validateExprOperand(v core.Value, vars map[string]bool, depth int) error {
	return validateExpr(v, vars, depth)
}

func validateExpr(v core.Value, vars map[string]bool, depth int) error {
	if depth > core.MaxBSONNestingDepth {
		return core.Newf(core.KindValidation, "expression nesting depth exceeds %d", core.MaxBSONNestingDepth)
	}
	switch v.Kind {
	case core.KindString:
		return validateExprString(v.Str, vars)
	case core.KindArray:
		if len(v.Array) > core.MaxArrayElements {
			return core.Newf(core.KindValidation, "array elements %d exceeds limit %d", len(v.Array), core.MaxArrayElements)
		}
		for _, e := range v.Array {
			if err := validateExpr(e, vars, depth+1); err != nil {
				return err
			}
		}
		return nil
	case core.KindDocument:
		if len(v.Doc) == 1 && strings.HasPrefix(v.Doc[0].Key, "$") {
			return validateExprOperator(v.Doc[0].Key, v.Doc[0].Value, vars, depth+1)
		}
		for _, f := range v.Doc {
			if strings.HasPrefix(f.Key, "$") {
				return core.Newf(core.KindValidation, "expression object cannot mix operator key %q with other fields", f.Key)
			}
			if err := core.ValidateFieldName(f.Key); err != nil {
				return err
			}
			if err := validateExpr(f.Value, vars, depth+1); err != nil {
				return err
			}
		}
		return nil
	default:
		return nil
	}
}

func validateExprString(s string, vars map[string]bool) error {
	if strings.HasPrefix(s, "$$") {
		rest := s[2:]
		if rest == "" {
			return core.Newf(core.KindValidation, "empty aggregation variable reference")
		}
		varName := rest
		path := ""
		if i := strings.IndexByte(rest, '.'); i >= 0 {
			varName, path = rest[:i], rest[i+1:]
		}
		if !validIdentifier(varName) {
			return core.Newf(core.KindValidation, "invalid aggregation variable %q", "$$"+rest)
		}
		if !builtinVars[varName] && !vars[varName] {
			return core.Newf(core.KindValidation, "unrecognized aggregation variable %q", "$$"+varName)
		}
		if path != "" {
			if err := validateFieldPath(path, "variable path"); err != nil {
				return err
			}
		}
		return nil
	}
	if strings.HasPrefix(s, "$") {
		field := s[1:]
		if field == "" {
			return core.Newf(core.KindValidation, "invalid empty field path \"$\"")
		}
		return validateFieldPath(field, "expression field")
	}
	return nil
}

func validIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 0 && !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_') {
			return false
		}
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

func validateExprOperator(op string, arg core.Value, vars map[string]bool, depth int) error {
	switch op {
	case "$where":
		return core.Newf(core.KindUnsupported, "$where is not supported")
	case "$function", "$accumulator":
		return core.Newf(core.KindUnsupported, "%s is not supported (no JS execution)", op)
	case "$literal":
		return validateLiteralValue(arg, 1)
	case "$cond":
		return validateCondExpr(arg, vars, depth)
	case "$ifNull":
		arr, err := expectArray(arg, "$ifNull")
		if err != nil {
			return err
		}
		if len(arr) < 2 {
			return core.Newf(core.KindValidation, "$ifNull requires at least two arguments")
		}
		for _, e := range arr {
			if err := validateExpr(e, vars, depth); err != nil {
				return err
			}
		}
		return nil
	case "$switch":
		return validateSwitchExpr(arg, vars, depth)
	case "$let":
		return validateLetExpr(arg, vars, depth)
	case "$map":
		return validateScopedArrayExpr("$map", arg, "in", vars, depth)
	case "$filter":
		return validateScopedArrayExpr("$filter", arg, "cond", vars, depth)
	case "$reduce":
		return validateReduceExpr(arg, vars, depth)
	}
	spec, ok := exprOperators[op]
	if !ok {
		return core.Newf(core.KindValidation, "unknown aggregation expression operator %q", op)
	}
	if arg.Kind == core.KindArray {
		n := len(arg.Array)
		if n < spec.min || (spec.max >= 0 && n > spec.max) {
			return arityError(op, spec, n)
		}
		for _, e := range arg.Array {
			if err := validateExpr(e, vars, depth); err != nil {
				return err
			}
		}
		return nil
	}
	// Some aggregation operators take a single named-options document rather
	// than positional array arguments (e.g. $dateAdd, $regexMatch, $setField).
	if docFormOperators[op] && arg.Kind == core.KindDocument && (len(arg.Doc) == 0 || !strings.HasPrefix(arg.Doc[0].Key, "$")) {
		return validateExpr(arg, vars, depth)
	}
	if spec.max == 0 {
		if arg.Kind == core.KindDocument && len(arg.Doc) == 0 {
			return nil
		}
		return arityError(op, spec, 1)
	}
	if spec.min > 1 {
		return arityError(op, spec, 1)
	}
	return validateExpr(arg, vars, depth)
}

var docFormOperators = map[string]bool{
	"$dateAdd": true, "$dateDiff": true, "$dateFromParts": true, "$dateFromString": true,
	"$dateSubtract": true, "$dateToParts": true, "$dateToString": true, "$dateTrunc": true,
	"$regexFind": true, "$regexFindAll": true, "$regexMatch": true,
	"$getField": true, "$setField": true, "$unsetField": true, "$convert": true,
	"$median": true, "$percentile": true, "$top": true, "$bottom": true,
	"$topN": true, "$bottomN": true, "$firstN": true, "$lastN": true, "$maxN": true, "$minN": true,
}

func arityError(op string, spec opArity, got int) error {
	if spec.max < 0 {
		return core.Newf(core.KindValidation, "expression %s expects at least %d argument(s), got %d", op, spec.min, got)
	}
	if spec.min == spec.max {
		return core.Newf(core.KindValidation, "expression %s expects %d argument(s), got %d", op, spec.min, got)
	}
	return core.Newf(core.KindValidation, "expression %s expects %d..%d arguments, got %d", op, spec.min, spec.max, got)
}

func validateCondExpr(arg core.Value, vars map[string]bool, depth int) error {
	if arg.Kind == core.KindArray {
		if len(arg.Array) != 3 {
			return core.Newf(core.KindValidation, "$cond array form requires exactly 3 arguments")
		}
		for _, e := range arg.Array {
			if err := validateExpr(e, vars, depth); err != nil {
				return err
			}
		}
		return nil
	}
	d, err := expectDocument(arg, "$cond")
	if err != nil {
		return err
	}
	for _, f := range d {
		if f.Key != "if" && f.Key != "then" && f.Key != "else" {
			return core.Newf(core.KindValidation, "unsupported $cond option %q", f.Key)
		}
	}
	for _, k := range []string{"if", "then", "else"} {
		v, ok := codec.Get(d, k)
		if !ok {
			return core.Newf(core.KindValidation, "$cond requires %s", k)
		}
		if err := validateExpr(v, vars, depth); err != nil {
			return err
		}
	}
	return nil
}

func validateSwitchExpr(arg core.Value, vars map[string]bool, depth int) error {
	d, err := expectDocument(arg, "$switch")
	if err != nil {
		return err
	}
	var branches []core.Value
	haveBranches := false
	for _, f := range d {
		switch f.Key {
		case "branches":
			arr, err := expectArray(f.Value, "$switch branches")
			if err != nil {
				return err
			}
			if len(arr) == 0 {
				return core.Newf(core.KindValidation, "$switch requires at least one branch")
			}
			branches = arr
			haveBranches = true
		case "default":
			if err := validateExpr(f.Value, vars, depth); err != nil {
				return err
			}
		default:
			return core.Newf(core.KindValidation, "unsupported $switch option %q", f.Key)
		}
	}
	if !haveBranches {
		return core.Newf(core.KindValidation, "$switch requires branches")
	}
	for _, bv := range branches {
		bd, err := expectDocument(bv, "$switch branch")
		if err != nil {
			return err
		}
		if len(bd) != 2 {
			return core.Newf(core.KindValidation, "$switch branch requires exactly case and then")
		}
		cv, okc := codec.Get(bd, "case")
		tv, okt := codec.Get(bd, "then")
		if !okc || !okt {
			return core.Newf(core.KindValidation, "$switch branch requires case and then")
		}
		if err := validateExpr(cv, vars, depth); err != nil {
			return err
		}
		if err := validateExpr(tv, vars, depth); err != nil {
			return err
		}
	}
	return nil
}

func validateLetExpr(arg core.Value, vars map[string]bool, depth int) error {
	d, err := expectDocument(arg, "$let")
	if err != nil {
		return err
	}
	var varsDoc core.Document
	var inVal core.Value
	haveVars, haveIn := false, false
	for _, f := range d {
		switch f.Key {
		case "vars":
			vd, err := expectDocument(f.Value, "$let vars")
			if err != nil {
				return err
			}
			if len(vd) == 0 {
				return core.Newf(core.KindValidation, "$let vars must not be empty")
			}
			varsDoc, haveVars = vd, true
		case "in":
			inVal, haveIn = f.Value, true
		default:
			return core.Newf(core.KindValidation, "unsupported $let option %q", f.Key)
		}
	}
	if !haveVars || !haveIn {
		return core.Newf(core.KindValidation, "$let requires vars and in")
	}
	scoped := copyVars(vars)
	for _, f := range varsDoc {
		if err := validateSimpleName(f.Key, "$let variable"); err != nil {
			return err
		}
		if err := validateExpr(f.Value, vars, depth); err != nil {
			return err
		}
		scoped[f.Key] = true
	}
	return validateExpr(inVal, scoped, depth)
}

func validateScopedArrayExpr(op string, arg core.Value, bodyKey string, vars map[string]bool, depth int) error {
	d, err := expectDocument(arg, op)
	if err != nil {
		return err
	}
	var input core.Value
	var body core.Value
	haveInput, haveBody := false, false
	as := "this"
	allowed := map[string]bool{"input": true, "as": true, bodyKey: true}
	if op == "$filter" {
		allowed["limit"] = true
	}
	for _, f := range d {
		if !allowed[f.Key] {
			return core.Newf(core.KindValidation, "unsupported %s option %q", op, f.Key)
		}
		switch f.Key {
		case "input":
			input, haveInput = f.Value, true
		case "as":
			if f.Value.Kind != core.KindString || !validIdentifier(f.Value.Str) {
				return core.Newf(core.KindValidation, "%s as must be a valid variable identifier", op)
			}
			as = f.Value.Str
		case bodyKey:
			body, haveBody = f.Value, true
		case "limit":
			if _, err := expectPositiveInt(f.Value, op+" limit"); err != nil {
				return err
			}
		}
	}
	if !haveInput || !haveBody {
		return core.Newf(core.KindValidation, "%s requires input and %s", op, bodyKey)
	}
	if err := validateExpr(input, vars, depth); err != nil {
		return err
	}
	scoped := copyVars(vars)
	scoped[as] = true
	return validateExpr(body, scoped, depth)
}

func validateReduceExpr(arg core.Value, vars map[string]bool, depth int) error {
	d, err := expectDocument(arg, "$reduce")
	if err != nil {
		return err
	}
	var input, initial, inVal core.Value
	haveInput, haveInitial, haveIn := false, false, false
	for _, f := range d {
		switch f.Key {
		case "input":
			input, haveInput = f.Value, true
		case "initialValue":
			initial, haveInitial = f.Value, true
		case "in":
			inVal, haveIn = f.Value, true
		default:
			return core.Newf(core.KindValidation, "unsupported $reduce option %q", f.Key)
		}
	}
	if !haveInput || !haveInitial || !haveIn {
		return core.Newf(core.KindValidation, "$reduce requires input, initialValue, and in")
	}
	if err := validateExpr(input, vars, depth); err != nil {
		return err
	}
	if err := validateExpr(initial, vars, depth); err != nil {
		return err
	}
	scoped := copyVars(vars)
	scoped["this"] = true
	scoped["value"] = true
	return validateExpr(inVal, scoped, depth)
}

func copyVars(vars map[string]bool) map[string]bool {
	out := make(map[string]bool, len(vars)+2)
	for k, v := range vars {
		out[k] = v
	}
	return out
}

func validateAccumulatorExpression(v core.Value, vars map[string]bool) (string, core.Value, error) {
	d, err := expectDocument(v, "accumulator expression")
	if err != nil {
		return "", core.Value{}, err
	}
	if len(d) != 1 || !strings.HasPrefix(d[0].Key, "$") {
		return "", core.Value{}, core.Newf(core.KindValidation, "accumulator must be a single-field document with a $accumulator operator")
	}
	op, arg := d[0].Key, d[0].Value
	switch op {
	case "$sum", "$avg", "$min", "$max", "$first", "$last", "$push", "$addToSet", "$stdDevPop", "$stdDevSamp":
		if err := validateExpr(arg, vars, 1); err != nil {
			return "", core.Value{}, err
		}
	case "$count":
		if arg.Kind != core.KindDocument || len(arg.Doc) != 0 {
			return "", core.Value{}, core.Newf(core.KindValidation, "$count accumulator requires {}")
		}
	case "$median":
		md, err := expectDocument(arg, "$median")
		if err != nil {
			return "", core.Value{}, err
		}
		for _, f := range md {
			switch f.Key {
			case "input":
				if err := validateExpr(f.Value, vars, 1); err != nil {
					return "", core.Value{}, err
				}
			case "method":
				if f.Value.Kind != core.KindString || f.Value.Str != "approximate" {
					return "", core.Value{}, core.Newf(core.KindValidation, "$median method must be approximate")
				}
			default:
				return "", core.Value{}, core.Newf(core.KindValidation, "unsupported $median option %q", f.Key)
			}
		}
		if _, ok := codec.Get(md, "input"); !ok {
			return "", core.Value{}, core.Newf(core.KindValidation, "$median requires input")
		}
	case "$percentile":
		pd, err := expectDocument(arg, "$percentile")
		if err != nil {
			return "", core.Value{}, err
		}
		for _, f := range pd {
			switch f.Key {
			case "input":
				if err := validateExpr(f.Value, vars, 1); err != nil {
					return "", core.Value{}, err
				}
			case "p":
				arr, err := expectArray(f.Value, "$percentile p")
				if err != nil {
					return "", core.Value{}, err
				}
				if len(arr) == 0 {
					return "", core.Value{}, core.Newf(core.KindValidation, "$percentile p must not be empty")
				}
				for _, e := range arr {
					if err := expectNumber(e, "$percentile p"); err != nil {
						return "", core.Value{}, err
					}
				}
			case "method":
				if f.Value.Kind != core.KindString || f.Value.Str != "approximate" {
					return "", core.Value{}, core.Newf(core.KindValidation, "$percentile method must be approximate")
				}
			default:
				return "", core.Value{}, core.Newf(core.KindValidation, "unsupported $percentile option %q", f.Key)
			}
		}
		if _, ok := codec.Get(pd, "input"); !ok {
			return "", core.Value{}, core.Newf(core.KindValidation, "$percentile requires input")
		}
		if _, ok := codec.Get(pd, "p"); !ok {
			return "", core.Value{}, core.Newf(core.KindValidation, "$percentile requires p")
		}
	case "$top", "$bottom", "$topN", "$bottomN", "$firstN", "$lastN", "$maxN", "$minN":
		if err := validateExpr(arg, vars, 1); err != nil {
			return "", core.Value{}, err
		}
	case "$function", "$accumulator":
		return "", core.Value{}, core.Newf(core.KindUnsupported, "%s is not supported (no JS execution)", op)
	case "$where":
		return "", core.Value{}, core.Newf(core.KindUnsupported, "$where is not supported")
	default:
		return "", core.Value{}, core.Newf(core.KindValidation, "unknown accumulator operator %q", op)
	}
	return op, arg, nil
}

func validateUnwind(arg core.Value) (path, includeArrayIndex string, preserve bool, err error) {
	switch arg.Kind {
	case core.KindString:
		if !strings.HasPrefix(arg.Str, "$") || len(arg.Str) == 1 {
			return "", "", false, core.Newf(core.KindValidation, "$unwind path must be a field path starting with '$'")
		}
		p := arg.Str[1:]
		if err := validateFieldPath(p, "$unwind"); err != nil {
			return "", "", false, err
		}
		return p, "", false, nil
	case core.KindDocument:
		for _, f := range arg.Doc {
			if f.Key != "path" && f.Key != "includeArrayIndex" && f.Key != "preserveNullAndEmptyArrays" {
				return "", "", false, core.Newf(core.KindValidation, "unsupported $unwind option %q", f.Key)
			}
		}
		pv, ok := codec.Get(arg.Doc, "path")
		if !ok || pv.Kind != core.KindString || !strings.HasPrefix(pv.Str, "$") || len(pv.Str) == 1 {
			return "", "", false, core.Newf(core.KindValidation, "$unwind requires a string path starting with '$'")
		}
		p := pv.Str[1:]
		if err := validateFieldPath(p, "$unwind"); err != nil {
			return "", "", false, err
		}
		if iv, ok := codec.Get(arg.Doc, "includeArrayIndex"); ok {
			if iv.Kind != core.KindString || iv.Str == "" {
				return "", "", false, core.Newf(core.KindValidation, "$unwind includeArrayIndex must be a non-empty string")
			}
			if err := validateSimpleName(iv.Str, "$unwind includeArrayIndex"); err != nil {
				return "", "", false, err
			}
			includeArrayIndex = iv.Str
		}
		if pnv, ok := codec.Get(arg.Doc, "preserveNullAndEmptyArrays"); ok {
			if pnv.Kind != core.KindBool {
				return "", "", false, core.Newf(core.KindValidation, "$unwind preserveNullAndEmptyArrays must be a boolean")
			}
			preserve = pnv.Bool
		}
		return p, includeArrayIndex, preserve, nil
	default:
		return "", "", false, core.Newf(core.KindValidation, "$unwind requires a field path string or options document")
	}
}

// ---- canonical serialization and explain rendering ----

func canonicalDocJSON(d core.Document) string {
	return canonicalValueJSON(core.Value{Kind: core.KindDocument, Doc: d})
}

func canonicalValueJSON(v core.Value) string {
	var b strings.Builder
	writeCanonicalJSON(&b, v)
	return b.String()
}

func writeJSONString(b *strings.Builder, s string) {
	raw, _ := json.Marshal(s)
	b.Write(raw)
}

func writeCanonicalJSON(b *strings.Builder, v core.Value) {
	switch v.Kind {
	case core.KindNull:
		b.WriteString("null")
	case core.KindBool:
		if v.Bool {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
	case core.KindInt32:
		b.WriteString(strconv.FormatInt(int64(v.Int32), 10))
	case core.KindInt64:
		b.WriteString(strconv.FormatInt(v.Int64, 10))
	case core.KindDouble:
		if math.IsNaN(v.Double) || math.IsInf(v.Double, 0) {
			b.WriteString(`{"$numberDouble":`)
			switch {
			case math.IsNaN(v.Double):
				writeJSONString(b, "NaN")
			case math.IsInf(v.Double, 1):
				writeJSONString(b, "Infinity")
			default:
				writeJSONString(b, "-Infinity")
			}
			b.WriteByte('}')
		} else {
			b.WriteString(strconv.FormatFloat(v.Double, 'g', -1, 64))
		}
	case core.KindDecimal128:
		b.WriteString(`{"$numberDecimal":`)
		writeJSONString(b, v.Decimal.String())
		b.WriteByte('}')
	case core.KindString:
		writeJSONString(b, v.Str)
	case core.KindObjectIDValue:
		b.WriteString(`{"$oid":`)
		writeJSONString(b, v.OID.Hex())
		b.WriteByte('}')
	case core.KindDateTime:
		b.WriteString(`{"$date":{"$numberLong":"`)
		b.WriteString(strconv.FormatInt(v.TimeMs, 10))
		b.WriteString(`"}}`)
	case core.KindBinary:
		b.WriteString(`{"$binary":{"base64":`)
		writeJSONString(b, base64.StdEncoding.EncodeToString(v.Bytes))
		b.WriteString(`,"subType":`)
		writeJSONString(b, fmt.Sprintf("%02x", v.Subtype))
		b.WriteString(`}}`)
	case core.KindArray:
		b.WriteByte('[')
		for i, e := range v.Array {
			if i > 0 {
				b.WriteByte(',')
			}
			writeCanonicalJSON(b, e)
		}
		b.WriteByte(']')
	case core.KindDocument:
		b.WriteByte('{')
		for i, f := range v.Doc {
			if i > 0 {
				b.WriteByte(',')
			}
			writeJSONString(b, f.Key)
			b.WriteByte(':')
			writeCanonicalJSON(b, f.Value)
		}
		b.WriteByte('}')
	case core.KindRegex:
		b.WriteString(`{"$regularExpression":{"pattern":`)
		writeJSONString(b, v.Regex)
		b.WriteString(`,"options":`)
		writeJSONString(b, v.RegexOptions)
		b.WriteString(`}}`)
	case core.KindTimestamp:
		b.WriteString(`{"$timestamp":{"t":`)
		b.WriteString(strconv.FormatUint(uint64(v.Timestamp>>32), 10))
		b.WriteString(`,"i":`)
		b.WriteString(strconv.FormatUint(uint64(uint32(v.Timestamp)), 10))
		b.WriteString(`}}`)
	case core.KindMinKey:
		b.WriteString(`{"$minKey":1}`)
	case core.KindMaxKey:
		b.WriteString(`{"$maxKey":1}`)
	default:
		b.WriteString("null")
	}
}

func planKindName(k PlanKind) string {
	switch k {
	case PlanScan:
		return "Scan"
	case PlanIndexScan:
		return "IndexScan"
	case PlanIndexIntersect:
		return "IndexIntersect"
	case PlanIndexUnion:
		return "IndexUnion"
	case PlanFilter:
		return "Filter"
	case PlanProject:
		return "Project"
	case PlanSort:
		return "Sort"
	case PlanTopK:
		return "TopK"
	case PlanAggregate:
		return "Aggregate"
	case PlanDistinct:
		return "Distinct"
	case PlanDistinctScan:
		return "DistinctScan"
	case PlanUnwind:
		return "Unwind"
	case PlanLookup:
		return "Lookup"
	case PlanWindow:
		return "Window"
	case PlanUnion:
		return "Union"
	case PlanVectorSearch:
		return "VectorSearch"
	case PlanTextSearch:
		return "TextSearch"
	case PlanGeoSearch:
		return "GeoSearch"
	case PlanTraverse:
		return "Traverse"
	case PlanChangeStream:
		return "ChangeStream"
	case PlanMaterialize:
		return "Materialize"
	case PlanCommand:
		return "Command"
	case PlanLimit:
		return "Limit"
	case PlanSkip:
		return "Skip"
	case PlanAddFields:
		return "AddFields"
	case PlanUnset:
		return "Unset"
	case PlanFacet:
		return "Facet"
	case PlanOut:
		return "Out"
	case PlanMerge:
		return "Merge"
	case PlanReplaceRoot:
		return "ReplaceRoot"
	case PlanReplaceWith:
		return "ReplaceWith"
	case PlanSortByCount:
		return "SortByCount"
	case PlanSample:
		return "Sample"
	case PlanBucket:
		return "Bucket"
	case PlanBucketAuto:
		return "BucketAuto"
	case PlanCount:
		return "Count"
	default:
		return fmt.Sprintf("Plan(%d)", k)
	}
}

// RenderLogicalPlan renders a lowered logical plan tree as deterministic text
// for explain snapshots and tests.
func RenderLogicalPlan(plan *LogicalPlan) string {
	var b strings.Builder
	var walk func(p *LogicalPlan, indent int)
	walk = func(p *LogicalPlan, indent int) {
		if p == nil {
			return
		}
		walk(p.Input, indent)
		b.WriteString(strings.Repeat("  ", indent))
		b.WriteString(planKindName(p.Kind))
		kv := func(k, v string) {
			if v != "" {
				fmt.Fprintf(&b, " %s=%s", k, v)
			}
		}
		kv("collection", p.Collection)
		kv("cmd", p.CmdName)
		if p.Limit != 0 {
			fmt.Fprintf(&b, " limit=%d", p.Limit)
		}
		if p.Offset != 0 {
			fmt.Fprintf(&b, " offset=%d", p.Offset)
		}
		kv("index", p.Index)
		if len(p.Indexes) > 0 {
			fmt.Fprintf(&b, " indexes=%s", strings.Join(p.Indexes, ","))
		}
		kv("bounds", p.Bounds)
		kv("predicate", p.Predicate)
		kv("spec", p.Spec)
		kv("keys", p.Keys)
		kv("group", p.Group)
		if len(p.Aggs) > 0 {
			fmt.Fprintf(&b, " aggs=[%s]", strings.Join(p.Aggs, ","))
		}
		kv("field", p.Field)
		kv("path", p.Path)
		if p.PreserveNull {
			b.WriteString(" preserveNull=true")
		}
		kv("rightCollection", p.RightCollection)
		kv("localField", p.LocalField)
		kv("foreignField", p.ForeignField)
		kv("as", p.AsField)
		if p.K != 0 {
			fmt.Fprintf(&b, " k=%d", p.K)
		}
		kv("query", p.Query)
		kv("args", p.Args)
		b.WriteByte('\n')
		for i := range p.Inputs {
			walk(&p.Inputs[i], indent+1)
		}
	}
	walk(plan, 0)
	return b.String()
}
