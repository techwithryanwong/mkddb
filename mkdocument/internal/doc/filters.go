package doc

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Filter is a parsed MQL filter.
//
// Supported operators (M2/M4):
//   - comparison: $eq $ne $gt $gte $lt $lte $in $nin
//   - logical: $and $or $nor $not (field-level $not; logical negation at top
//     level is expressed with $nor)
//   - element: $exists $type
//   - evaluation: $regex (options i/m/s/x; RE2 only, PCRE constructs rejected),
//     $mod, $expr (aggregation expression subset)
//   - array: $all $elemMatch $size
//   - bitwise: reserved for a later milestone (KindUnsupported today)
//   - evaluation: $text (fallback Unicode token/phrase/negation match) and
//     field-level geo operators $near/$nearSphere/$geoWithin/$geoIntersects
//     (exact GeoJSON/legacy-coordinate geometry fallback; planner metadata via
//     Filter.Metadata/RequiresTextIndex/RequiresGeoIndex); $where is never
//     supported.
//
// Semantics implemented (Mongo-compatible):
//   - an array field matches a scalar predicate if any element (recursively
//     through nested arrays) matches
//   - $ne/$nin on arrays check that no element matches
//   - missing fields match {$eq: null}, {$in: [..., null]} and {$exists: false};
//     missing does not match $type or range comparisons
//   - dotted paths fan out through arrays; numeric segments index arrays and
//     remain literal keys inside documents
//   - BSON comparison order and numeric cross-type equality via core.CompareBSON
//
// Filters are compiled once into a closure/condition tree; Match runs the
// compiled tree. Fields and Explain expose planner metadata.
type Filter struct {
	Raw string
	// FilterDoc is the decoded MQL filter document, retained for index-aware
	// access-path selection in point lookups and updates.
	FilterDoc *core.Document

	state *filterState
}

type filterState struct {
	node    filterNode
	fields  []string
	explain string
	empty   bool
	meta    searchFilterMeta
}

type filterNode interface {
	match(doc core.Document) (bool, error)
	collectFields(dst map[string]struct{})
	explainInto(b *strings.Builder, indent int)
}

// BSONFilter is the optional raw-BSON fast-path interface. *Filter implements
// it by decoding the raw BSON document and running the compiled predicate tree.
type BSONFilter interface {
	MatchesBSON(raw []byte) (bool, error)
}

var _ BSONFilter = (*Filter)(nil)

// ParseFilter parses an MQL filter string. An empty string is treated as the
// empty filter `{}` (matches everything).
func ParseFilter(mql string) (*Filter, error) {
	if len(mql) > core.MaxDocumentBytes {
		return nil, mqValidation("filter size %d exceeds limit %d", len(mql), core.MaxDocumentBytes)
	}
	st, err := mqParseFilterState(mql)
	if err != nil {
		return nil, err
	}
	f := &Filter{Raw: mql, state: st}
	if d, derr := codec.FromJSON(mql); derr == nil && d != nil {
		f.FilterDoc = &d
	}
	return f, nil
}

// CompileFilter is an alias for ParseFilter for callers (indexes/planner) that
// prefer the compile terminology.
func CompileFilter(mql string) (*Filter, error) { return ParseFilter(mql) }

// CompileFilterDocument parses a decoded filter document directly.
func CompileFilterDocument(doc core.Document) (*Filter, error) {
	node, err := mqParseFilterDocument(doc, 1)
	if err != nil {
		return nil, err
	}
	st := mqBuildFilterState(node)
	clone := doc.Clone()
	return &Filter{state: st, FilterDoc: &clone}, nil
}

// CompileFilterValue parses a filter value, which must be a document.
func CompileFilterValue(v core.Value) (*Filter, error) {
	if v.Kind != core.KindDocument {
		return nil, mqValidation("filter must be a document, got %s", v.TypeName())
	}
	return CompileFilterDocument(v.Doc)
}

func (f *Filter) ensureState() (*filterState, error) {
	if f == nil {
		return nil, core.Newf(core.KindInternal, "nil filter")
	}
	if f.state != nil {
		return f.state, nil
	}
	p, err := ParseFilter(f.Raw)
	if err != nil {
		return nil, err
	}
	return p.state, nil
}

// Match evaluates the filter against a decoded document.
func (f *Filter) Match(doc core.Document) (bool, error) {
	st, err := f.ensureState()
	if err != nil {
		return false, err
	}
	if st.node == nil {
		return true, nil
	}
	return st.node.match(doc)
}

// MatchesBSON reads a single top-level field directly when possible. Malformed BSON returns
// its decode error (KindCorrupt/KindValidation).
func (f *Filter) MatchesBSON(raw []byte) (bool, error) {
	state, err := f.ensureState()
	if err != nil {
		return false, err
	}
	if field, ok := state.node.(*filterField); ok && len(field.path.Segments) == 1 {
		value, present, err := codec.DecodeBSONField(raw, field.path.Segments[0].Raw)
		if err != nil {
			return false, err
		}
		if !present {
			return field.matchValues(nil)
		}
		return field.matchValues([]core.Value{value})
	}
	doc, err := codec.DecodeBSON(raw)
	if err != nil {
		return false, err
	}
	return f.Match(doc)
}

// IsEmpty reports whether the filter is empty (matches every document).
func (f *Filter) IsEmpty() bool {
	st, err := f.ensureState()
	if err != nil {
		return false
	}
	return st.empty
}

// Fields returns the sorted unique field paths referenced by the filter
// (including fields inside $expr). It is a planner helper for index selection.
func (f *Filter) Fields() []string {
	st, err := f.ensureState()
	if err != nil {
		return nil
	}
	out := make([]string, len(st.fields))
	copy(out, st.fields)
	return out
}

// Explain returns a human-readable tree representation of the compiled filter.
func (f *Filter) Explain() string {
	st, err := f.ensureState()
	if err != nil {
		return ""
	}
	return st.explain
}

// mqBuildFilterState finalizes a parsed filter node with fields/explain.
func mqBuildFilterState(node filterNode) *filterState {
	st := &filterState{node: node}
	if node == nil {
		st.empty = true
		st.explain = "match all"
		return st
	}
	fieldSet := make(map[string]struct{})
	node.collectFields(fieldSet)
	if collector, ok := node.(interface{ collectSearchMeta(*searchFilterMeta) }); ok {
		collector.collectSearchMeta(&st.meta)
	}
	st.fields = make([]string, 0, len(fieldSet))
	for k := range fieldSet {
		st.fields = append(st.fields, k)
	}
	sort.Strings(st.fields)
	var b strings.Builder
	node.explainInto(&b, 0)
	st.explain = strings.TrimRight(b.String(), "\n")
	return st
}

// --- compiled predicate tree nodes ---

// filterAllNode is an explicit match-everything node (used for an empty branch
// inside logical operators such as {$or: [{}]}).
type filterAllNode struct{}

func (filterAllNode) match(core.Document) (bool, error) { return true, nil }
func (filterAllNode) collectFields(map[string]struct{}) {}
func (filterAllNode) explainInto(b *strings.Builder, indent int) {
	mqWriteIndent(b, indent)
	b.WriteString("MATCH_ALL\n")
}

type filterAnd []filterNode

func (n filterAnd) match(doc core.Document) (bool, error) {
	for _, c := range n {
		ok, err := c.match(doc)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}
func (n filterAnd) collectFields(dst map[string]struct{}) {
	for _, c := range n {
		c.collectFields(dst)
	}
}
func (n filterAnd) collectSearchMeta(meta *searchFilterMeta) {
	for _, c := range n {
		if collector, ok := c.(interface{ collectSearchMeta(*searchFilterMeta) }); ok {
			collector.collectSearchMeta(meta)
		}
	}
}
func (n filterAnd) explainInto(b *strings.Builder, indent int) {
	mqWriteIndent(b, indent)
	b.WriteString("AND\n")
	for _, c := range n {
		c.explainInto(b, indent+1)
	}
}

type filterOr []filterNode

func (n filterOr) match(doc core.Document) (bool, error) {
	for _, c := range n {
		ok, err := c.match(doc)
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
	}
	return false, nil
}
func (n filterOr) collectFields(dst map[string]struct{}) {
	for _, c := range n {
		c.collectFields(dst)
	}
}
func (n filterOr) collectSearchMeta(meta *searchFilterMeta) {
	for _, c := range n {
		if collector, ok := c.(interface{ collectSearchMeta(*searchFilterMeta) }); ok {
			collector.collectSearchMeta(meta)
		}
	}
}
func (n filterOr) explainInto(b *strings.Builder, indent int) {
	mqWriteIndent(b, indent)
	b.WriteString("OR\n")
	for _, c := range n {
		c.explainInto(b, indent+1)
	}
}

type filterNor []filterNode

func (n filterNor) match(doc core.Document) (bool, error) {
	for _, c := range n {
		ok, err := c.match(doc)
		if err != nil {
			return false, err
		}
		if ok {
			return false, nil
		}
	}
	return true, nil
}
func (n filterNor) collectFields(dst map[string]struct{}) {
	for _, c := range n {
		c.collectFields(dst)
	}
}
func (n filterNor) collectSearchMeta(meta *searchFilterMeta) {
	for _, c := range n {
		if collector, ok := c.(interface{ collectSearchMeta(*searchFilterMeta) }); ok {
			collector.collectSearchMeta(meta)
		}
	}
}
func (n filterNor) explainInto(b *strings.Builder, indent int) {
	mqWriteIndent(b, indent)
	b.WriteString("NOR\n")
	for _, c := range n {
		c.explainInto(b, indent+1)
	}
}

type filterField struct {
	path    codec.Path
	pathStr string
	preds   []fieldPredicate
}

func (n *filterField) match(doc core.Document) (bool, error) {
	return n.matchValues(mqPathValues(doc, n.path))
}

func (n *filterField) matchValues(vals []core.Value) (bool, error) {
	for _, p := range n.preds {
		ok, err := p.fn(vals)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}
func (n *filterField) collectFields(dst map[string]struct{}) {
	dst[n.pathStr] = struct{}{}
}
func (n *filterField) collectSearchMeta(meta *searchFilterMeta) {
	for _, p := range n.preds {
		if p.geo != nil {
			info := *p.geo
			info.Field = n.pathStr
			meta.geo = append(meta.geo, info)
		}
	}
}
func (n *filterField) explainInto(b *strings.Builder, indent int) {
	mqWriteIndent(b, indent)
	b.WriteString(n.pathStr)
	b.WriteString(": ")
	parts := make([]string, len(n.preds))
	for i, p := range n.preds {
		parts[i] = p.explain
	}
	b.WriteString(strings.Join(parts, " & "))
	b.WriteByte('\n')
}

type filterExprNode struct {
	e *mqExpr
}

func (n *filterExprNode) match(doc core.Document) (bool, error) {
	v, err := n.e.eval(doc)
	if err != nil {
		return false, err
	}
	return mqTruthy(v), nil
}
func (n *filterExprNode) collectFields(dst map[string]struct{}) {
	for _, f := range n.e.fields {
		dst[f] = struct{}{}
	}
}
func (n *filterExprNode) explainInto(b *strings.Builder, indent int) {
	mqWriteIndent(b, indent)
	b.WriteString("$expr: ")
	b.WriteString(n.e.explain)
	b.WriteByte('\n')
}

func mqWriteIndent(b *strings.Builder, n int) {
	for i := 0; i < n; i++ {
		b.WriteString("  ")
	}
}

// fieldPredicate is one compiled condition applied to all values resolved for
// a field path. vals is empty when the path is missing.
type fieldPredicate struct {
	name    string
	fn      func(vals []core.Value) (bool, error)
	explain string
	geo     *GeoPredicateInfo
}

// --- value / path matching primitives ---

func mqPathValues(doc core.Document, p codec.Path) []core.Value {
	if p.Wildcard || len(p.Segments) == 0 {
		return nil
	}
	return codec.GetPathAll(doc, p)
}

// mqTarget is an equality target: either a literal value (numeric comparison
// via CompareBSON) or a compiled regular expression matching string values.
type mqTarget struct {
	lit core.Value
	re  *mqRegex
}

func mqNewTarget(v core.Value) (mqTarget, error) {
	if v.Kind == core.KindRegex {
		rx, err := mqCompileRegex(v.Regex, v.RegexOptions)
		if err != nil {
			return mqTarget{}, err
		}
		return mqTarget{re: rx}, nil
	}
	return mqTarget{lit: v}, nil
}

func (t mqTarget) isNull() bool {
	return t.re == nil && t.lit.Kind == core.KindNull
}

func (t mqTarget) matchSingle(v core.Value) bool {
	if t.re != nil {
		return v.Kind == core.KindString && t.re.re.MatchString(v.Str)
	}
	return core.CompareBSON(v, t.lit) == 0
}

// matchValue applies Mongo array element semantics recursively: a candidate
// array matches if any element (at any nesting depth) matches.
func (t mqTarget) matchValue(v core.Value) bool {
	if t.matchSingle(v) {
		return true
	}
	if v.Kind == core.KindArray {
		for _, e := range v.Array {
			if t.matchValue(e) {
				return true
			}
		}
	}
	return false
}

func (t mqTarget) explain() string {
	if t.re != nil {
		return fmt.Sprintf("$regex %q options %q", t.re.pattern, t.re.options)
	}
	return mqValueString(t.lit)
}

func mqValueString(v core.Value) string {
	switch v.Kind {
	case core.KindString:
		return fmt.Sprintf("%q", v.Str)
	case core.KindDocument:
		var parts []string
		for _, f := range v.Doc {
			parts = append(parts, fmt.Sprintf("%q:%s", f.Key, mqValueString(f.Value)))
		}
		return "{" + strings.Join(parts, ",") + "}"
	case core.KindArray:
		parts := make([]string, len(v.Array))
		for i, e := range v.Array {
			parts[i] = mqValueString(e)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case core.KindNull:
		return "null"
	case core.KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	case core.KindInt32:
		return fmt.Sprintf("%d", v.Int32)
	case core.KindInt64:
		return fmt.Sprintf("%d", v.Int64)
	case core.KindDouble:
		return fmt.Sprintf("%g", v.Double)
	case core.KindDecimal128:
		return v.Decimal.String()
	case core.KindObjectIDValue:
		return v.OID.Hex()
	case core.KindRegex:
		return fmt.Sprintf("/%s/%s", v.Regex, v.RegexOptions)
	default:
		return v.TypeName()
	}
}

// mqEqVals implements equality including the missing == null rule.
func mqEqVals(vals []core.Value, t mqTarget) bool {
	if len(vals) == 0 {
		return t.isNull()
	}
	for _, v := range vals {
		if t.matchValue(v) {
			return true
		}
	}
	return false
}

// mqMatchOrdered applies a comparison operator with BSON type bracketing and
// recursive array element matching.
func mqMatchOrdered(v, target core.Value, ok func(int) bool) bool {
	if mqSameTypeBracket(v, target) {
		if ok(core.CompareBSON(v, target)) {
			return true
		}
	}
	if v.Kind == core.KindArray {
		for _, e := range v.Array {
			if mqMatchOrdered(e, target, ok) {
				return true
			}
		}
	}
	return false
}

func mqSameTypeBracket(a, b core.Value) bool {
	if a.IsNumber() && b.IsNumber() {
		return true
	}
	return a.Kind == b.Kind
}

func mqCompareOK(op string, c int) bool {
	switch op {
	case "$gt":
		return c > 0
	case "$gte":
		return c >= 0
	case "$lt":
		return c < 0
	case "$lte":
		return c <= 0
	default:
		return false
	}
}

func mqCompPredicate(op string, target core.Value) fieldPredicate {
	return fieldPredicate{
		name: op,
		fn: func(vals []core.Value) (bool, error) {
			if len(vals) == 0 {
				return false, nil
			}
			for _, v := range vals {
				if mqMatchOrdered(v, target, func(c int) bool { return mqCompareOK(op, c) }) {
					return true, nil
				}
			}
			return false, nil
		},
		explain: fmt.Sprintf("%s %s", op, mqValueString(target)),
	}
}

func mqEqPredicate(t mqTarget) fieldPredicate {
	return fieldPredicate{
		name: "$eq",
		fn: func(vals []core.Value) (bool, error) {
			return mqEqVals(vals, t), nil
		},
		explain: "$eq " + t.explain(),
	}
}

func mqNePredicate(t mqTarget) fieldPredicate {
	return fieldPredicate{
		name: "$ne",
		fn: func(vals []core.Value) (bool, error) {
			return !mqEqVals(vals, t), nil
		},
		explain: "$ne " + t.explain(),
	}
}

func mqInVals(vals []core.Value, targets []mqTarget) bool {
	if len(vals) == 0 {
		for _, t := range targets {
			if t.isNull() {
				return true
			}
		}
		return false
	}
	for _, v := range vals {
		for _, t := range targets {
			if t.matchValue(v) {
				return true
			}
		}
	}
	return false
}

func mqInPredicate(targets []mqTarget) fieldPredicate {
	parts := make([]string, len(targets))
	for i, t := range targets {
		parts[i] = t.explain()
	}
	return fieldPredicate{
		name: "$in",
		fn: func(vals []core.Value) (bool, error) {
			return mqInVals(vals, targets), nil
		},
		explain: "$in [" + strings.Join(parts, ", ") + "]",
	}
}

func mqNinPredicate(targets []mqTarget) fieldPredicate {
	parts := make([]string, len(targets))
	for i, t := range targets {
		parts[i] = t.explain()
	}
	return fieldPredicate{
		name: "$nin",
		fn: func(vals []core.Value) (bool, error) {
			return !mqInVals(vals, targets), nil
		},
		explain: "$nin [" + strings.Join(parts, ", ") + "]",
	}
}

func mqExistsPredicate(want bool) fieldPredicate {
	return fieldPredicate{
		name: "$exists",
		fn: func(vals []core.Value) (bool, error) {
			return (len(vals) > 0) == want, nil
		},
		explain: fmt.Sprintf("$exists %v", want),
	}
}

// mqBSONTypeSet is the compiled form of a $type / bsonType specification.
type mqBSONTypeSet struct {
	kinds  uint32
	number bool
}

func (s mqBSONTypeSet) matchDirect(v core.Value) bool {
	if s.number && v.IsNumber() {
		return true
	}
	return s.kinds&(uint32(1)<<uint(v.Kind)) != 0
}

// matchValue applies $type query semantics: an array matches if it or any of
// its elements (recursively) matches the type set.
func (s mqBSONTypeSet) matchValue(v core.Value) bool {
	if s.matchDirect(v) {
		return true
	}
	if v.Kind == core.KindArray {
		for _, e := range v.Array {
			if s.matchValue(e) {
				return true
			}
		}
	}
	return false
}

func (s mqBSONTypeSet) explain() string {
	var parts []string
	if s.number {
		parts = append(parts, "number")
	}
	for k := core.ValueKind(0); k <= core.KindTimestamp; k++ {
		if s.kinds&(uint32(1)<<uint(k)) != 0 {
			parts = append(parts, mqTypeNameForKind(k))
		}
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func mqTypeNameForKind(k core.ValueKind) string {
	switch k {
	case core.KindNull:
		return "null"
	case core.KindBool:
		return "bool"
	case core.KindInt32:
		return "int"
	case core.KindInt64:
		return "long"
	case core.KindDouble:
		return "double"
	case core.KindDecimal128:
		return "decimal"
	case core.KindString:
		return "string"
	case core.KindObjectIDValue:
		return "objectId"
	case core.KindDateTime:
		return "date"
	case core.KindBinary:
		return "binData"
	case core.KindArray:
		return "array"
	case core.KindDocument:
		return "object"
	case core.KindRegex:
		return "regex"
	case core.KindMinKey:
		return "minKey"
	case core.KindMaxKey:
		return "maxKey"
	case core.KindTimestamp:
		return "timestamp"
	default:
		return fmt.Sprintf("kind%d", k)
	}
}

// compileBSONTypeSet compiles a $type specification: a type name, numeric BSON
// type code, or a non-empty array of those.
func compileBSONTypeSet(v core.Value) (mqBSONTypeSet, error) {
	var set mqBSONTypeSet
	switch v.Kind {
	case core.KindArray:
		if len(v.Array) == 0 {
			return set, mqValidation("$type array must not be empty")
		}
		for _, e := range v.Array {
			if e.Kind == core.KindArray {
				return set, mqValidation("$type array elements must be strings or numbers")
			}
			if err := mqAddTypeSpec(&set, e); err != nil {
				return set, err
			}
		}
	case core.KindString:
		if err := mqAddTypeSpec(&set, v); err != nil {
			return set, err
		}
	default:
		if err := mqAddTypeSpec(&set, v); err != nil {
			return set, err
		}
	}
	if set.kinds == 0 && !set.number {
		// Recognized deprecated aliases that can never occur in mkdocument values
		// produce an empty matcher, which is valid.
	}
	return set, nil
}

func (s *mqBSONTypeSet) addKind(k core.ValueKind) {
	s.kinds |= uint32(1) << uint(k)
}

func mqAddTypeSpec(set *mqBSONTypeSet, v core.Value) error {
	switch v.Kind {
	case core.KindString:
		name := v.Str
		switch name {
		case "number":
			set.number = true
		case "double":
			set.addKind(core.KindDouble)
		case "string":
			set.addKind(core.KindString)
		case "object":
			set.addKind(core.KindDocument)
		case "array":
			set.addKind(core.KindArray)
		case "binData":
			set.addKind(core.KindBinary)
		case "objectId":
			set.addKind(core.KindObjectIDValue)
		case "bool":
			set.addKind(core.KindBool)
		case "date":
			set.addKind(core.KindDateTime)
		case "null":
			set.addKind(core.KindNull)
		case "regex":
			set.addKind(core.KindRegex)
		case "int":
			set.addKind(core.KindInt32)
		case "timestamp":
			set.addKind(core.KindTimestamp)
		case "long":
			set.addKind(core.KindInt64)
		case "decimal":
			set.addKind(core.KindDecimal128)
		case "minKey":
			set.addKind(core.KindMinKey)
		case "maxKey":
			set.addKind(core.KindMaxKey)
		case "undefined", "dbPointer", "javascript", "symbol", "javascriptWithScope":
			// Recognized BSON aliases for deprecated types that mkdocument never
			// produces; they match no value.
		default:
			return mqValidation("unknown BSON type name %q", name)
		}
		return nil
	default:
		n, ok := mqExactInt64(v)
		if !ok {
			return mqValidation("BSON type must be a string, integer code, or array of those")
		}
		switch n {
		case -1:
			set.addKind(core.KindMinKey)
		case 1:
			set.addKind(core.KindDouble)
		case 2:
			set.addKind(core.KindString)
		case 3:
			set.addKind(core.KindDocument)
		case 4:
			set.addKind(core.KindArray)
		case 5:
			set.addKind(core.KindBinary)
		case 6, 12, 13, 14, 15:
			// deprecated BSON types: recognized, no mkdocument value kind
		case 7:
			set.addKind(core.KindObjectIDValue)
		case 8:
			set.addKind(core.KindBool)
		case 9:
			set.addKind(core.KindDateTime)
		case 10:
			set.addKind(core.KindNull)
		case 11:
			set.addKind(core.KindRegex)
		case 16:
			set.addKind(core.KindInt32)
		case 17:
			set.addKind(core.KindTimestamp)
		case 18:
			set.addKind(core.KindInt64)
		case 19:
			set.addKind(core.KindDecimal128)
		case 127:
			set.addKind(core.KindMaxKey)
		default:
			return mqValidation("invalid BSON type code %d", n)
		}
		return nil
	}
}

func mqTypePredicate(set mqBSONTypeSet) fieldPredicate {
	return fieldPredicate{
		name: "$type",
		fn: func(vals []core.Value) (bool, error) {
			for _, v := range vals {
				if set.matchValue(v) {
					return true, nil
				}
			}
			return false, nil
		},
		explain: "$type " + set.explain(),
	}
}

func mqRegexPredicate(rx *mqRegex) fieldPredicate {
	return fieldPredicate{
		name: "$regex",
		fn: func(vals []core.Value) (bool, error) {
			for _, v := range vals {
				if mqMatchRegexValue(v, rx) {
					return true, nil
				}
			}
			return false, nil
		},
		explain: fmt.Sprintf("$regex %q", rx.pattern) + mqRegexOptionsExplain(rx),
	}
}

func mqRegexOptionsExplain(rx *mqRegex) string {
	if rx.options == "" {
		return ""
	}
	return fmt.Sprintf(" options %q", rx.options)
}

func mqMatchRegexValue(v core.Value, rx *mqRegex) bool {
	if v.Kind == core.KindString && rx.re.MatchString(v.Str) {
		return true
	}
	if v.Kind == core.KindArray {
		for _, e := range v.Array {
			if mqMatchRegexValue(e, rx) {
				return true
			}
		}
	}
	return false
}

func mqSizePredicate(n int) fieldPredicate {
	return fieldPredicate{
		name: "$size",
		fn: func(vals []core.Value) (bool, error) {
			for _, v := range vals {
				if v.Kind == core.KindArray && len(v.Array) == n {
					return true, nil
				}
			}
			return false, nil
		},
		explain: fmt.Sprintf("$size %d", n),
	}
}

func mqModPredicate(divisor, remainder int64) fieldPredicate {
	return fieldPredicate{
		name: "$mod",
		fn: func(vals []core.Value) (bool, error) {
			for _, v := range vals {
				if mqMatchValueRecursive(v, func(c core.Value) bool {
					n, ok := mqExactInt64(c)
					if !ok {
						return false
					}
					if divisor == -1 {
						return remainder == 0
					}
					return n%divisor == remainder
				}) {
					return true, nil
				}
			}
			return false, nil
		},
		explain: fmt.Sprintf("$mod [%d, %d]", divisor, remainder),
	}
}

func mqMatchValueRecursive(v core.Value, pred func(core.Value) bool) bool {
	if pred(v) {
		return true
	}
	if v.Kind == core.KindArray {
		for _, e := range v.Array {
			if mqMatchValueRecursive(e, pred) {
				return true
			}
		}
	}
	return false
}

// mqElemMatchFunc tests one array element.
type mqElemMatchFunc func(elem core.Value) (bool, error)

func mqElemMatchPredicate(sub mqElemMatchFunc, explain string) fieldPredicate {
	return fieldPredicate{
		name: "$elemMatch",
		fn: func(vals []core.Value) (bool, error) {
			for _, v := range vals {
				if v.Kind != core.KindArray {
					continue
				}
				for _, e := range v.Array {
					ok, err := sub(e)
					if err != nil {
						return false, err
					}
					if ok {
						return true, nil
					}
				}
			}
			return false, nil
		},
		explain: "$elemMatch {" + explain + "}",
	}
}

// mqElemMatchArray finds the first matching element of candidate, used by
// $elemMatch projection.
func mqElemMatchArray(v core.Value, sub mqElemMatchFunc) (core.Value, bool, error) {
	if v.Kind != core.KindArray {
		return core.Value{}, false, nil
	}
	for _, e := range v.Array {
		ok, err := sub(e)
		if err != nil {
			return core.Value{}, false, err
		}
		if ok {
			return e, true, nil
		}
	}
	return core.Value{}, false, nil
}

func mqAllPredicate(items []mqAllItem) fieldPredicate {
	parts := make([]string, len(items))
	for i, it := range items {
		if it.target != nil {
			parts[i] = it.target.explain()
		} else {
			parts[i] = "$elemMatch(" + it.elemExplain + ")"
		}
	}
	return fieldPredicate{
		name: "$all",
		fn: func(vals []core.Value) (bool, error) {
			if len(items) == 0 {
				return false, nil
			}
			for _, v := range vals {
				allOK := true
				for _, it := range items {
					if it.target != nil {
						if !it.target.matchValue(v) {
							allOK = false
							break
						}
						continue
					}
					found := false
					if v.Kind == core.KindArray {
						for _, e := range v.Array {
							m, merr := it.elemMatch(e)
							if merr != nil {
								return false, merr
							}
							if m {
								found = true
								break
							}
						}
					}
					if !found {
						allOK = false
						break
					}
				}
				if allOK {
					return true, nil
				}
			}
			return false, nil
		},
		explain: "$all [" + strings.Join(parts, ", ") + "]",
	}
}

type mqAllItem struct {
	target      *mqTarget
	elemMatch   mqElemMatchFunc
	elemExplain string
}

func mqNotPredicate(inner fieldPredicate) fieldPredicate {
	return fieldPredicate{
		name: "$not",
		fn: func(vals []core.Value) (bool, error) {
			ok, err := inner.fn(vals)
			if err != nil {
				return false, err
			}
			return !ok, nil
		},
		explain: "$not(" + inner.explain + ")",
	}
}

// --- regex compilation / PCRE rejection ---

type mqRegex struct {
	pattern string
	options string
	re      *regexp.Regexp
}

// mqCompileRegex compiles a query regex using RE2 with options i/m/s/x.
// Lookaround, backreferences, atomic groups and other PCRE-only constructs are
// rejected with a clear validation error.
func mqCompileRegex(pattern, options string) (*mqRegex, error) {
	var flagMask string
	seen := map[byte]bool{}
	extended := false
	for i := 0; i < len(options); i++ {
		c := options[i]
		if seen[c] {
			continue
		}
		seen[c] = true
		switch c {
		case 'i':
			flagMask += "i"
		case 'm':
			flagMask += "m"
		case 's':
			flagMask += "s"
		case 'x':
			extended = true
		default:
			return nil, mqValidation("unsupported $regex option %q (supported: i, m, s, x)", string(c))
		}
	}
	pat := pattern
	if extended {
		pat = mqExtendedPattern(pat)
	}
	if err := mqRejectPCRE(pat); err != nil {
		return nil, err
	}
	compiled := pat
	if flagMask != "" {
		compiled = "(?" + flagMask + ")" + pat
	}
	re, err := regexp.Compile(compiled)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "invalid $regex %q: %v", pattern, err)
	}
	return &mqRegex{pattern: pattern, options: options, re: re}, nil
}

// mqExtendedPattern strips unescaped whitespace and # comments outside
// character classes, implementing the x option on top of RE2.
func mqExtendedPattern(p string) string {
	var b strings.Builder
	inClass := false
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c == '\\' {
			b.WriteByte(c)
			if i+1 < len(p) {
				i++
				b.WriteByte(p[i])
			}
			continue
		}
		if inClass {
			b.WriteByte(c)
			if c == ']' {
				inClass = false
			}
			continue
		}
		switch c {
		case '[':
			inClass = true
			b.WriteByte(c)
		case '#':
			for i < len(p) && p[i] != '\n' {
				i++
			}
		case ' ', '\t', '\n', '\r', '\f', '\v':
			// whitespace ignored in extended mode
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// mqRejectPCRE scans pattern outside character classes and rejects constructs
// that RE2/Go's regexp does not support.
func mqRejectPCRE(p string) error {
	inClass := false
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c == '\\' {
			if i+1 >= len(p) {
				break
			}
			n := p[i+1]
			if !inClass {
				switch {
				case n >= '1' && n <= '9':
					return mqValidation("$regex backreferences (\\%c) are not supported (RE2 only)", n)
				case n == 'k':
					return mqValidation("$regex named backreferences (\\k) are not supported (RE2 only)")
				case n == 'g':
					return mqValidation("$regex backreferences (\\g) are not supported (RE2 only)")
				case n == 'K':
					return mqValidation("$regex \\K reset is not supported (RE2 only)")
				case n == 'R':
					return mqValidation("$regex recursion is not supported (RE2 only)")
				}
			}
			i++
			continue
		}
		if inClass {
			if c == ']' {
				inClass = false
			}
			continue
		}
		if c == '[' {
			inClass = true
			continue
		}
		if c == ']' {
			continue
		}
		if c == '(' {
			if i+1 < len(p) && p[i+1] == '*' {
				return mqValidation("$regex backtracking control verbs ((*...)) are not supported (RE2 only)")
			}
			if i+1 < len(p) && p[i+1] == '?' && i+2 < len(p) {
				rest := p[i+2:]
				switch {
				case strings.HasPrefix(rest, "="):
					return mqValidation("$regex lookahead (?=...) is not supported (RE2 only)")
				case strings.HasPrefix(rest, "!"):
					return mqValidation("$regex negative lookahead (?!...) is not supported (RE2 only)")
				case strings.HasPrefix(rest, "<="):
					return mqValidation("$regex lookbehind (?<=...) is not supported (RE2 only)")
				case strings.HasPrefix(rest, "<!"):
					return mqValidation("$regex negative lookbehind (?<!...) is not supported (RE2 only)")
				case strings.HasPrefix(rest, ">"):
					return mqValidation("$regex atomic groups (?>...) are not supported (RE2 only)")
				case strings.HasPrefix(rest, "#"):
					return mqValidation("$regex comment groups (?#...) are not supported (RE2 only)")
				case strings.HasPrefix(rest, "R") || strings.HasPrefix(rest, "0") || strings.HasPrefix(rest, "&") || strings.HasPrefix(rest, "1"):
					return mqValidation("$regex PCRE recursion/backreference constructs are not supported (RE2 only)")
				case strings.HasPrefix(rest, "P="):
					return mqValidation("$regex named backreferences (?P=...) are not supported (RE2 only)")
				case strings.HasPrefix(rest, "("):
					return mqValidation("$regex conditionals (?(...)...) are not supported (RE2 only)")
				}
			}
		}
		switch c {
		case '*', '+', '?', '}':
			if i+1 < len(p) && p[i+1] == '+' {
				return mqValidation("$regex possessive quantifiers are not supported (RE2 only)")
			}
		}
	}
	return nil
}

// --- numeric helpers ---

func mqExactInt64(v core.Value) (int64, bool) {
	r, ok := core.NumericRat(v)
	if !ok || !r.IsInt() {
		return 0, false
	}
	num := r.Num()
	if !num.IsInt64() {
		return 0, false
	}
	return num.Int64(), true
}

func mqExactInt32(v core.Value) (int32, bool) {
	n, ok := mqExactInt64(v)
	if !ok || n < math.MinInt32 || n > math.MaxInt32 {
		return 0, false
	}
	return int32(n), true
}

func mqFloat64(v core.Value) (float64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return float64(v.Int32), true
	case core.KindInt64:
		return float64(v.Int64), true
	case core.KindDouble:
		return v.Double, true
	case core.KindDecimal128:
		if v.Decimal.IsNaN() {
			return math.NaN(), true
		}
		if v.Decimal.IsInf() {
			if v.Decimal.IsNegative() {
				return math.Inf(-1), true
			}
			return math.Inf(1), true
		}
		r, ok := core.NumericRat(v)
		if !ok {
			return 0, false
		}
		f, _ := r.Float64()
		return f, true
	default:
		return 0, false
	}
}

// --- aggregation expression subset used by $expr ---

type mqExpr struct {
	eval    func(core.Document) (core.Value, error)
	explain string
	fields  []string
}

func mqExprLiteral(v core.Value) *mqExpr {
	lit := v.Clone()
	return &mqExpr{
		eval:    func(core.Document) (core.Value, error) { return lit.Clone(), nil },
		explain: "$literal " + mqValueString(v),
	}
}

func mqExprFieldPath(p codec.Path) *mqExpr {
	pathStr := p.Dotted()
	return &mqExpr{
		eval: func(doc core.Document) (core.Value, error) {
			vals := mqPathValues(doc, p)
			switch len(vals) {
			case 0:
				return core.Value{Kind: core.KindNull}, nil
			case 1:
				return vals[0], nil
			default:
				return core.Value{Kind: core.KindArray, Array: append([]core.Value(nil), vals...)}, nil
			}
		},
		explain: "$" + pathStr,
		fields:  []string{pathStr},
	}
}

func mqExprRoot() *mqExpr {
	return &mqExpr{
		eval: func(doc core.Document) (core.Value, error) {
			return core.Value{Kind: core.KindDocument, Doc: doc.Clone()}, nil
		},
		explain: "$$ROOT",
	}
}

func mqExprChildren(args []*mqExpr) []string {
	var out []string
	for _, a := range args {
		out = append(out, a.fields...)
	}
	return out
}

func mqExprCall(name string, args []*mqExpr, eval func(core.Document) (core.Value, error)) *mqExpr {
	parts := make([]string, len(args))
	for i, a := range args {
		parts[i] = a.explain
	}
	return &mqExpr{
		eval:    eval,
		explain: fmt.Sprintf("%s(%s)", name, strings.Join(parts, ", ")),
		fields:  mqExprChildren(args),
	}
}

func mqTruthy(v core.Value) bool {
	switch v.Kind {
	case core.KindNull:
		return false
	case core.KindBool:
		return v.Bool
	case core.KindInt32:
		return v.Int32 != 0
	case core.KindInt64:
		return v.Int64 != 0
	case core.KindDouble:
		return v.Double != 0
	case core.KindDecimal128:
		return !v.Decimal.IsZero()
	default:
		return true
	}
}

func mqExprCompare(name string, args []*mqExpr) *mqExpr {
	return mqExprCall(name, args, func(doc core.Document) (core.Value, error) {
		lv, err := args[0].eval(doc)
		if err != nil {
			return core.Value{}, err
		}
		rv, err := args[1].eval(doc)
		if err != nil {
			return core.Value{}, err
		}
		c := core.CompareBSON(lv, rv)
		if name == "$cmp" {
			return core.Value{Kind: core.KindInt32, Int32: int32(c)}, nil
		}
		var ok bool
		switch name {
		case "$eq":
			ok = c == 0
		case "$ne":
			ok = c != 0
		case "$gt":
			ok = c > 0
		case "$gte":
			ok = c >= 0
		case "$lt":
			ok = c < 0
		case "$lte":
			ok = c <= 0
		}
		return core.Value{Kind: core.KindBool, Bool: ok}, nil
	})
}

func mqExprLogic(name string, args []*mqExpr) *mqExpr {
	return mqExprCall(name, args, func(doc core.Document) (core.Value, error) {
		if name == "$not" {
			v, err := args[0].eval(doc)
			if err != nil {
				return core.Value{}, err
			}
			return core.Value{Kind: core.KindBool, Bool: !mqTruthy(v)}, nil
		}
		if name == "$and" {
			for _, a := range args {
				v, err := a.eval(doc)
				if err != nil {
					return core.Value{}, err
				}
				if !mqTruthy(v) {
					return core.Value{Kind: core.KindBool, Bool: false}, nil
				}
			}
			return core.Value{Kind: core.KindBool, Bool: true}, nil
		}
		// $or
		for _, a := range args {
			v, err := a.eval(doc)
			if err != nil {
				return core.Value{}, err
			}
			if mqTruthy(v) {
				return core.Value{Kind: core.KindBool, Bool: true}, nil
			}
		}
		return core.Value{Kind: core.KindBool, Bool: false}, nil
	})
}

func mqEvalNumericArgs(args []*mqExpr, doc core.Document, op string) (vals []core.Value, isNull bool, err error) {
	vals = make([]core.Value, len(args))
	hasNull := false
	for i, a := range args {
		v, err := a.eval(doc)
		if err != nil {
			return nil, false, err
		}
		if v.Kind == core.KindNull {
			hasNull = true
		}
		if !hasNull && !v.IsNumber() {
			return nil, false, mqValidation("%s requires numeric operands, got %s", op, v.TypeName())
		}
		vals[i] = v
	}
	if hasNull {
		return nil, true, nil
	}
	return vals, false, nil
}

func mqIsZeroNumber(v core.Value) bool {
	if r, ok := core.NumericRat(v); ok {
		return r.Sign() == 0
	}
	if v.Kind == core.KindDouble && v.Double == 0 {
		return true
	}
	return false
}

func mqExprArith(name string, args []*mqExpr) *mqExpr {
	return mqExprCall(name, args, func(doc core.Document) (core.Value, error) {
		vals, isNull, err := mqEvalNumericArgs(args, doc, name)
		if err != nil {
			return core.Value{}, err
		}
		if isNull {
			return core.Value{Kind: core.KindNull}, nil
		}
		switch name {
		case "$add":
			acc := vals[0]
			for _, v := range vals[1:] {
				acc, err = core.NumericAdd(acc, v)
				if err != nil {
					return core.Value{}, err
				}
			}
			return acc, nil
		case "$subtract":
			return core.NumericSub(vals[0], vals[1])
		case "$multiply":
			acc := vals[0]
			for _, v := range vals[1:] {
				acc, err = core.NumericMul(acc, v)
				if err != nil {
					return core.Value{}, err
				}
			}
			return acc, nil
		case "$divide":
			if mqIsZeroNumber(vals[1]) {
				return core.Value{}, mqValidation("$divide divisor must not be zero")
			}
			return core.NumericDiv(vals[0], vals[1])
		case "$mod":
			if mqIsZeroNumber(vals[1]) {
				return core.Value{}, mqValidation("$mod divisor must not be zero")
			}
			if vals[0].Kind == core.KindDecimal128 || vals[1].Kind == core.KindDecimal128 {
				return core.Value{}, mqValidation("$mod is not supported on decimal128 operands")
			}
			if vals[0].Kind == core.KindDouble || vals[1].Kind == core.KindDouble {
				l, _ := mqFloat64(vals[0])
				r, _ := mqFloat64(vals[1])
				return core.Value{Kind: core.KindDouble, Double: math.Mod(l, r)}, nil
			}
			l, _ := mqExactInt64(vals[0])
			r, _ := mqExactInt64(vals[1])
			if r == -1 {
				return core.Value{Kind: core.KindInt32, Int32: 0}, nil
			}
			return core.Value{Kind: core.KindInt64, Int64: l % r}, nil
		case "$pow":
			l, _ := mqFloat64(vals[0])
			r, _ := mqFloat64(vals[1])
			return core.Value{Kind: core.KindDouble, Double: math.Pow(l, r)}, nil
		case "$abs":
			v := vals[0]
			switch v.Kind {
			case core.KindInt32:
				if v.Int32 == math.MinInt32 {
					return core.Value{Kind: core.KindInt64, Int64: -int64(v.Int32)}, nil
				}
				if v.Int32 < 0 {
					return core.Value{Kind: core.KindInt32, Int32: -v.Int32}, nil
				}
				return v, nil
			case core.KindInt64:
				if v.Int64 == math.MinInt64 {
					return core.Value{Kind: core.KindDouble, Double: math.Abs(float64(v.Int64))}, nil
				}
				if v.Int64 < 0 {
					return core.Value{Kind: core.KindInt64, Int64: -v.Int64}, nil
				}
				return v, nil
			case core.KindDouble:
				return core.Value{Kind: core.KindDouble, Double: math.Abs(v.Double)}, nil
			case core.KindDecimal128:
				if v.Decimal.IsNegative() && !v.Decimal.IsNaN() {
					return core.Value{Kind: core.KindDecimal128, Decimal: core.NegateDecimal128(v.Decimal)}, nil
				}
				return v, nil
			}
			return core.Value{}, mqValidation("$abs requires numeric operand")
		case "$ceil", "$floor":
			v := vals[0]
			switch v.Kind {
			case core.KindInt32, core.KindInt64:
				return v, nil
			case core.KindDouble:
				if name == "$ceil" {
					return core.Value{Kind: core.KindDouble, Double: math.Ceil(v.Double)}, nil
				}
				return core.Value{Kind: core.KindDouble, Double: math.Floor(v.Double)}, nil
			default:
				return core.Value{}, mqValidation("%s supports int, long and double operands", name)
			}
		case "$sqrt":
			f, ok := mqFloat64(vals[0])
			if !ok || f < 0 {
				return core.Value{}, mqValidation("$sqrt requires a non-negative numeric operand")
			}
			return core.Value{Kind: core.KindDouble, Double: math.Sqrt(f)}, nil
		case "$round":
			v := vals[0]
			place := int64(0)
			if len(vals) == 2 {
				p, ok := mqExactInt64(vals[1])
				if !ok {
					return core.Value{}, mqValidation("$round place must be an integer")
				}
				place = p
			}
			if place == 0 {
				switch v.Kind {
				case core.KindInt32, core.KindInt64:
					return v, nil
				}
			}
			f, ok := mqFloat64(v)
			if !ok {
				return core.Value{}, mqValidation("$round requires a numeric operand")
			}
			if place >= 0 {
				factor := math.Pow10(int(place))
				return core.Value{Kind: core.KindDouble, Double: math.RoundToEven(f*factor) / factor}, nil
			}
			factor := math.Pow10(int(-place))
			return core.Value{Kind: core.KindDouble, Double: math.RoundToEven(f/factor) * factor}, nil
		}
		return core.Value{}, mqValidation("unsupported arithmetic operator %s", name)
	})
}

func mqExprCond(args []*mqExpr) *mqExpr {
	condArg, thenArg, elseArg := args[0], args[1], args[2]
	return &mqExpr{
		eval: func(doc core.Document) (core.Value, error) {
			cv, err := condArg.eval(doc)
			if err != nil {
				return core.Value{}, err
			}
			if mqTruthy(cv) {
				return thenArg.eval(doc)
			}
			return elseArg.eval(doc)
		},
		explain: fmt.Sprintf("$cond(%s, %s, %s)", condArg.explain, thenArg.explain, elseArg.explain),
		fields:  mqExprChildren(args),
	}
}

func mqExprIfNull(args []*mqExpr) *mqExpr {
	parts := make([]string, len(args))
	for i, a := range args {
		parts[i] = a.explain
	}
	return &mqExpr{
		eval: func(doc core.Document) (core.Value, error) {
			for i, a := range args {
				v, err := a.eval(doc)
				if err != nil {
					return core.Value{}, err
				}
				if v.Kind != core.KindNull || i == len(args)-1 {
					return v, nil
				}
			}
			return core.Value{Kind: core.KindNull}, nil
		},
		explain: fmt.Sprintf("$ifNull(%s)", strings.Join(parts, ", ")),
		fields:  mqExprChildren(args),
	}
}

func mqExprArray(elems []*mqExpr) *mqExpr {
	parts := make([]string, len(elems))
	for i, e := range elems {
		parts[i] = e.explain
	}
	return &mqExpr{
		eval: func(doc core.Document) (core.Value, error) {
			out := make([]core.Value, len(elems))
			for i, e := range elems {
				v, err := e.eval(doc)
				if err != nil {
					return core.Value{}, err
				}
				out[i] = v
			}
			return core.Value{Kind: core.KindArray, Array: out}, nil
		},
		explain: "[" + strings.Join(parts, ", ") + "]",
		fields:  mqExprChildren(elems),
	}
}

func mqExprObject(keys []string, vals []*mqExpr) *mqExpr {
	parts := make([]string, len(keys))
	for i := range keys {
		parts[i] = fmt.Sprintf("%q: %s", keys[i], vals[i].explain)
	}
	return &mqExpr{
		eval: func(doc core.Document) (core.Value, error) {
			out := make(core.Document, len(keys))
			for i, k := range keys {
				v, err := vals[i].eval(doc)
				if err != nil {
					return core.Value{}, err
				}
				out[i] = core.Field{Key: k, Value: v}
			}
			return core.Value{Kind: core.KindDocument, Doc: out}, nil
		},
		explain: "{" + strings.Join(parts, ", ") + "}",
		fields:  mqExprChildren(vals),
	}
}

func mqBadValue(format string, args ...any) error {
	return &core.Error{
		Kind:    core.KindValidation,
		Msg:     fmt.Sprintf(format, args...),
		Details: map[string]string{"reason": "bad_value"},
	}
}

// mqValidation is the general validation error helper for the filter parser.
func mqValidation(format string, args ...any) error {
	return &core.Error{
		Kind:    core.KindValidation,
		Msg:     fmt.Sprintf(format, args...),
		Details: map[string]string{"reason": "bad_value"},
	}
}
