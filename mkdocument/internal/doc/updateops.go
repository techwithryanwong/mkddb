package doc

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// UpdateOptions carries execution context for Apply.
type UpdateOptions struct {
	Now    core.Clock
	Upsert bool
}

// UpdateSpec is a parsed update document or pipeline.
type UpdateSpec struct {
	Raw string

	// operator maps: dotted path -> value
	Set         map[string]core.Value
	Unset       map[string]bool
	Inc         map[string]core.Value
	Mul         map[string]core.Value
	Min         map[string]core.Value
	Max         map[string]core.Value
	Rename      map[string]string
	SetOnInsert map[string]core.Value
	// CurrentDate: path -> type ("date" or "timestamp")
	CurrentDate map[string]string
	// Bit: path -> {and/or/xor: value}
	Bit map[string]map[string]core.Value
	// Push
	Push map[string]pushOp
	// Pop: path -> -1 or 1
	Pop map[string]int
	// Pull: path -> matcher value
	Pull map[string]core.Value
	// PullAll
	PullAll map[string][]core.Value
	// AddToSet
	AddToSet map[string]addToSetOp

	// Replacement document (when no operators present).
	Replace *core.Document

	// Pipeline update (deferred). If true, Apply returns unsupported.
	Pipeline bool
}

type pushOp struct {
	Values   []core.Value
	Position *int
	Slice    *int
	Sort     *int // 1 or -1 (simple)
}

type addToSetOp struct {
	Values []core.Value
}

// IsEmpty reports whether the update does nothing.
func (u *UpdateSpec) IsEmpty() bool {
	if u == nil {
		return true
	}
	if u.Replace != nil {
		return false
	}
	if u.Pipeline {
		return false
	}
	return len(u.Set)+len(u.Unset)+len(u.Inc)+len(u.Mul)+len(u.Min)+len(u.Max)+
		len(u.Rename)+len(u.SetOnInsert)+len(u.CurrentDate)+len(u.Bit)+len(u.Push)+
		len(u.Pop)+len(u.Pull)+len(u.PullAll)+len(u.AddToSet) == 0
}

// SetOnInsertFields returns the paths that should only apply on insert.
func (u *UpdateSpec) SetOnInsertFields() []string {
	if u == nil {
		return nil
	}
	out := make([]string, 0, len(u.SetOnInsert))
	for k := range u.SetOnInsert {
		out = append(out, k)
	}
	return out
}

// ParseUpdate parses an update document (JSON) into an UpdateSpec.
func ParseUpdate(raw string, now core.Clock) (*UpdateSpec, error) {
	doc, err := codec.FromJSON(raw)
	if err != nil {
		return nil, err
	}
	spec := &UpdateSpec{Raw: raw}
	// determine if any top-level $ operator
	hasOp := false
	for _, f := range doc {
		if strings.HasPrefix(f.Key, "$") {
			hasOp = true
		}
	}
	if !hasOp {
		// replacement document
		d := doc
		spec.Replace = &d
		return spec, nil
	}
	// pipeline update: array at top-level? Mongo pipeline is array. If raw parses to array? FromJSON requires object. Handle: if first char '['
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "[") {
		spec.Pipeline = true
		return spec, nil
	}

	for _, f := range doc {
		key := f.Key
		switch key {
		case "$set":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Set = map[string]core.Value{}
			for _, ff := range m {
				spec.Set[ff.Key] = ff.Value
			}
		case "$unset":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Unset = map[string]bool{}
			for _, ff := range m {
				spec.Unset[ff.Key] = true
			}
		case "$inc":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Inc = map[string]core.Value{}
			for _, ff := range m {
				spec.Inc[ff.Key] = ff.Value
			}
		case "$mul":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Mul = map[string]core.Value{}
			for _, ff := range m {
				spec.Mul[ff.Key] = ff.Value
			}
		case "$min":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Min = map[string]core.Value{}
			for _, ff := range m {
				spec.Min[ff.Key] = ff.Value
			}
		case "$max":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Max = map[string]core.Value{}
			for _, ff := range m {
				spec.Max[ff.Key] = ff.Value
			}
		case "$rename":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Rename = map[string]string{}
			for _, ff := range m {
				s, ok := ff.Value.Str, ff.Value.Kind == core.KindString
				if !ok {
					// try
				}
				if ff.Value.Kind != core.KindString {
					return nil, core.Newf(core.KindValidation, "$rename values must be strings")
				}
				spec.Rename[ff.Key] = s
			}
		case "$setOnInsert":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.SetOnInsert = map[string]core.Value{}
			for _, ff := range m {
				spec.SetOnInsert[ff.Key] = ff.Value
			}
		case "$currentDate":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.CurrentDate = map[string]string{}
			for _, ff := range m {
				typ := "date"
				if ff.Value.Kind == core.KindDocument {
					// {$type: "timestamp"/"date"}
					if v, ok := codecGet(ff.Value.Doc, "$type"); ok && v.Kind == core.KindString {
						typ = v.Str
					}
				} else if ff.Value.Kind == core.KindBool && ff.Value.Bool {
					typ = "date"
				}
				spec.CurrentDate[ff.Key] = typ
			}
		case "$bit":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Bit = map[string]map[string]core.Value{}
			for _, ff := range m {
				inner, err := asObject(ff.Value)
				if err != nil {
					return nil, err
				}
				bm := map[string]core.Value{}
				for _, iif := range inner {
					bm[iif.Key] = iif.Value
				}
				spec.Bit[ff.Key] = bm
			}
		case "$push":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Push = map[string]pushOp{}
			for _, ff := range m {
				op, err := parsePush(ff.Value)
				if err != nil {
					return nil, err
				}
				spec.Push[ff.Key] = op
			}
		case "$pop":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Pop = map[string]int{}
			for _, ff := range m {
				// value -1 or 1 (number)
				n := 1
				switch ff.Value.Kind {
				case core.KindInt32:
					n = int(ff.Value.Int32)
				case core.KindInt64:
					n = int(ff.Value.Int64)
				case core.KindDouble:
					n = int(ff.Value.Double)
				}
				spec.Pop[ff.Key] = n
			}
		case "$pull":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.Pull = map[string]core.Value{}
			for _, ff := range m {
				spec.Pull[ff.Key] = ff.Value
			}
		case "$pullAll":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.PullAll = map[string][]core.Value{}
			for _, ff := range m {
				if ff.Value.Kind != core.KindArray {
					return nil, core.Newf(core.KindValidation, "$pullAll value must be array")
				}
				spec.PullAll[ff.Key] = append([]core.Value(nil), ff.Value.Array...)
			}
		case "$addToSet":
			m, err := asObject(f.Value)
			if err != nil {
				return nil, err
			}
			spec.AddToSet = map[string]addToSetOp{}
			for _, ff := range m {
				op, err := parseAddToSet(ff.Value)
				if err != nil {
					return nil, err
				}
				spec.AddToSet[ff.Key] = op
			}
		default:
			return nil, core.Newf(core.KindValidation, "unknown update operator %s", key)
		}
	}
	// path conflicts: check same path across operators
	if err := checkPathConflicts(spec); err != nil {
		return nil, err
	}
	return spec, nil
}

func asObject(v core.Value) (core.Document, error) {
	if v.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "expected document, got %s", v.TypeName())
	}
	return v.Doc, nil
}

func codecGet(doc core.Document, key string) (core.Value, bool) {
	return codec.Get(doc, key)
}

func parsePush(v core.Value) (pushOp, error) {
	op := pushOp{}
	if v.Kind == core.KindDocument {
		// modifiers
		hasEach := false
		for _, f := range v.Doc {
			switch f.Key {
			case "$each":
				if f.Value.Kind != core.KindArray {
					return op, core.Newf(core.KindValidation, "$each requires array")
				}
				op.Values = append(op.Values, f.Value.Array...)
				hasEach = true
			case "$position":
				n := toInt(f.Value)
				op.Position = &n
			case "$slice":
				n := toInt(f.Value)
				op.Slice = &n
			case "$sort":
				n := toInt(f.Value)
				op.Sort = &n
			default:
				return op, core.Newf(core.KindValidation, "unknown $push modifier %s", f.Key)
			}
		}
		if !hasEach {
			// single value wrapped? Mongo: {$push:{field: value}} not modifiers. If document without $each, treat as single value
			// But here v is the operator value for a path; if it's a document without $each, append v itself
			op.Values = []core.Value{v}
		}
	} else {
		op.Values = []core.Value{v}
	}
	return op, nil
}

func parseAddToSet(v core.Value) (addToSetOp, error) {
	op := addToSetOp{}
	if v.Kind == core.KindDocument {
		hasEach := false
		for _, f := range v.Doc {
			if f.Key == "$each" {
				if f.Value.Kind != core.KindArray {
					return op, core.Newf(core.KindValidation, "$each requires array")
				}
				op.Values = append(op.Values, f.Value.Array...)
				hasEach = true
			} else {
				return op, core.Newf(core.KindValidation, "unknown $addToSet modifier %s", f.Key)
			}
		}
		if !hasEach {
			op.Values = []core.Value{v}
		}
	} else {
		op.Values = []core.Value{v}
	}
	return op, nil
}

func toInt(v core.Value) int {
	switch v.Kind {
	case core.KindInt32:
		return int(v.Int32)
	case core.KindInt64:
		return int(v.Int64)
	case core.KindDouble:
		return int(v.Double)
	}
	return 0
}

func checkPathConflicts(spec *UpdateSpec) error {
	// collect all paths
	paths := map[string][]string{}
	add := func(op string, p string) { paths[p] = append(paths[p], op) }
	for p := range spec.Set {
		add("$set", p)
	}
	for p := range spec.Unset {
		add("$unset", p)
	}
	for p := range spec.Inc {
		add("$inc", p)
	}
	for p := range spec.Mul {
		add("$mul", p)
	}
	for p := range spec.Min {
		add("$min", p)
	}
	for p := range spec.Max {
		add("$max", p)
	}
	for p, np := range spec.Rename {
		add("$rename", p)
		add("$rename", np)
	}
	for p := range spec.SetOnInsert {
		add("$setOnInsert", p)
	}
	for p := range spec.CurrentDate {
		add("$currentDate", p)
	}
	for p := range spec.Bit {
		add("$bit", p)
	}
	for p := range spec.Push {
		add("$push", p)
	}
	for p := range spec.Pop {
		add("$pop", p)
	}
	for p := range spec.Pull {
		add("$pull", p)
	}
	for p := range spec.PullAll {
		add("$pullAll", p)
	}
	for p := range spec.AddToSet {
		add("$addToSet", p)
	}
	for p, ops := range paths {
		if len(ops) > 1 {
			// conflict if same path modified by different operators
			seen := map[string]bool{}
			for _, o := range ops {
				seen[o] = true
			}
			if len(seen) > 1 {
				return core.Newf(core.KindValidation, "conflicting update operators on path %s", p)
			}
		}
	}
	// also check parent/child conflicts? Mongo: cannot update a and a.b. Basic check.
	for p := range paths {
		for q := range paths {
			if p != q && strings.HasPrefix(q, p+".") {
				return core.Newf(core.KindValidation, "conflicting update operators on path %s and %s", p, q)
			}
		}
	}
	return nil
}

// Apply applies the update to doc.
func (u *UpdateSpec) Apply(doc *core.Document, opts UpdateOptions) (bool, []codec.Path, error) {
	if u == nil {
		return false, nil, nil
	}
	if u.Pipeline {
		return false, nil, core.Newf(core.KindUnsupported, "pipeline updates not yet supported")
	}
	dirty := []codec.Path{}
	markDirty := func(p string) {
		pp, err := codec.ParsePath(p)
		if err == nil {
			dirty = append(dirty, pp)
		}
	}
	modified := false

	if u.Replace != nil {
		// replacement: keep _id
		var idVal core.Value
		var hasID bool
		if v, ok := codec.Get(*doc, "_id"); ok {
			idVal = v
			hasID = true
		}
		newDoc := *u.Replace
		if hasID {
			// ensure _id preserved if not in replacement
			if _, ok := codec.Get(newDoc, "_id"); !ok {
				codec.Set(&newDoc, "_id", idVal)
			}
		}
		*doc = newDoc
		// Replacement rewrites the whole document; signal unknown key delta
		// scope with a nil dirty list.
		return true, nil, nil
	}

	// $rename first? Mongo applies rename... order: renames, then others? We'll do rename first.
	for oldPath, newPath := range u.Rename {
		if v, ok := codec.GetPath(*doc, mustPath(oldPath)); ok {
			codec.UnsetPath(doc, mustPath(oldPath))
			if err := codec.SetPath(doc, mustPath(newPath), v); err != nil {
				return modified, dirty, err
			}
			modified = true
			markDirty(oldPath)
			markDirty(newPath)
		}
	}

	// $unset
	for p := range u.Unset {
		if codec.UnsetPath(doc, mustPath(p)) {
			modified = true
		}
		markDirty(p)
	}

	// $set
	for p, v := range u.Set {
		if err := codec.SetPath(doc, mustPath(p), v); err != nil {
			return modified, dirty, err
		}
		modified = true
		markDirty(p)
	}

	// $inc
	for p, v := range u.Inc {
		cur, ok := codec.GetPath(*doc, mustPath(p))
		if !ok {
			cur = core.Value{Kind: core.KindInt32, Int32: 0}
		}
		nv, err := numericInc(cur, v)
		if err != nil {
			return modified, dirty, err
		}
		if err := codec.SetPath(doc, mustPath(p), nv); err != nil {
			return modified, dirty, err
		}
		modified = true
		markDirty(p)
	}

	// $mul
	for p, v := range u.Mul {
		cur, ok := codec.GetPath(*doc, mustPath(p))
		if !ok {
			cur = core.Value{Kind: core.KindInt32, Int32: 0} //? Mongo: if field absent, sets 0? Actually $mul on missing field does nothing? Mongo: if field doesn't exist, $mul does nothing.
		}
		if !ok {
			continue
		}
		nv, err := numericMul(cur, v)
		if err != nil {
			return modified, dirty, err
		}
		if err := codec.SetPath(doc, mustPath(p), nv); err != nil {
			return modified, dirty, err
		}
		modified = true
		markDirty(p)
	}

	// $min
	for p, v := range u.Min {
		cur, ok := codec.GetPath(*doc, mustPath(p))
		if !ok || core.CompareBSON(v, cur) < 0 {
			if err := codec.SetPath(doc, mustPath(p), v); err != nil {
				return modified, dirty, err
			}
			modified = true
			markDirty(p)
		}
	}

	// $max
	for p, v := range u.Max {
		cur, ok := codec.GetPath(*doc, mustPath(p))
		if !ok || core.CompareBSON(v, cur) > 0 {
			if err := codec.SetPath(doc, mustPath(p), v); err != nil {
				return modified, dirty, err
			}
			modified = true
			markDirty(p)
		}
	}

	// $currentDate
	nowMs := int64(0)
	if opts.Now != nil {
		nowMs = opts.Now.NowMs()
	}
	for p, typ := range u.CurrentDate {
		var val core.Value
		if typ == "timestamp" {
			val = core.Value{Kind: core.KindTimestamp, Timestamp: uint64(nowMs)}
		} else {
			val = core.Value{Kind: core.KindDateTime, TimeMs: nowMs}
		}
		if err := codec.SetPath(doc, mustPath(p), val); err != nil {
			return modified, dirty, err
		}
		modified = true
		markDirty(p)
	}

	// $bit
	for p, bm := range u.Bit {
		cur, ok := codec.GetPath(*doc, mustPath(p))
		if !ok {
			cur = core.Value{Kind: core.KindInt32, Int32: 0}
		}
		nv, err := applyBit(cur, bm)
		if err != nil {
			return modified, dirty, err
		}
		if err := codec.SetPath(doc, mustPath(p), nv); err != nil {
			return modified, dirty, err
		}
		modified = true
		markDirty(p)
	}

	// $push
	for p, op := range u.Push {
		cur, _ := codec.GetPath(*doc, mustPath(p))
		arr := []core.Value{}
		if cur.Kind == core.KindArray {
			arr = append([]core.Value(nil), cur.Array...)
		} else if cur.Kind == core.KindNull {
			// absent -> create array
		} else if cur.Kind != 0 {
			// field exists but not array -> error? Mongo errors. We'll error.
			return modified, dirty, core.Newf(core.KindValidation, "$push target must be array")
		}
		for _, v := range op.Values {
			arr = append(arr, v)
		}
		// position insert
		if op.Position != nil {
			// re-insert values at position (simplified: move appended to position)
			// We'll handle by rebuilding: take values, insert at pos
			pos := *op.Position
			if pos < 0 {
				pos = len(arr) + pos
				if pos < 0 {
					pos = 0
				}
			}
			// remove the pushed values from end then insert
			n := len(op.Values)
			total := len(arr)
			// values are last n
			vals := arr[total-n:]
			rest := arr[:total-n]
			if pos > len(rest) {
				pos = len(rest)
			}
			newArr := append([]core.Value{}, rest[:pos]...)
			newArr = append(newArr, vals...)
			newArr = append(newArr, rest[pos:]...)
			arr = newArr
		}
		// sort
		if op.Sort != nil {
			dir := *op.Sort
			// simple sort ascending/descending by element if scalar; if document sort key not supported
			sortValues(arr, dir)
		}
		// slice
		if op.Slice != nil {
			n := *op.Slice
			if n >= 0 {
				if n < len(arr) {
					arr = arr[:n]
				}
			} else {
				if -n < len(arr) {
					arr = arr[len(arr)+n:]
				}
			}
		}
		if err := codec.SetPath(doc, mustPath(p), core.Value{Kind: core.KindArray, Array: arr}); err != nil {
			return modified, dirty, err
		}
		modified = true
		markDirty(p)
	}

	// $pop
	for p, dir := range u.Pop {
		cur, ok := codec.GetPath(*doc, mustPath(p))
		if !ok || cur.Kind != core.KindArray || len(cur.Array) == 0 {
			continue
		}
		arr := append([]core.Value(nil), cur.Array...)
		if dir >= 0 {
			arr = arr[:len(arr)-1]
		} else {
			arr = arr[1:]
		}
		if err := codec.SetPath(doc, mustPath(p), core.Value{Kind: core.KindArray, Array: arr}); err != nil {
			return modified, dirty, err
		}
		modified = true
		markDirty(p)
	}

	// $pull
	for p, matcher := range u.Pull {
		cur, ok := codec.GetPath(*doc, mustPath(p))
		if !ok || cur.Kind != core.KindArray {
			continue
		}
		arr := []core.Value{}
		for _, e := range cur.Array {
			if !pullMatch(e, matcher) {
				arr = append(arr, e)
			}
		}
		if err := codec.SetPath(doc, mustPath(p), core.Value{Kind: core.KindArray, Array: arr}); err != nil {
			return modified, dirty, err
		}
		modified = true
		markDirty(p)
	}

	// $pullAll
	for p, vals := range u.PullAll {
		cur, ok := codec.GetPath(*doc, mustPath(p))
		if !ok || cur.Kind != core.KindArray {
			continue
		}
		arr := []core.Value{}
		for _, e := range cur.Array {
			remove := false
			for _, v := range vals {
				if core.CompareBSON(e, v) == 0 {
					remove = true
					break
				}
			}
			if !remove {
				arr = append(arr, e)
			}
		}
		if err := codec.SetPath(doc, mustPath(p), core.Value{Kind: core.KindArray, Array: arr}); err != nil {
			return modified, dirty, err
		}
		modified = true
		markDirty(p)
	}

	// $addToSet
	for p, op := range u.AddToSet {
		cur, _ := codec.GetPath(*doc, mustPath(p))
		arr := []core.Value{}
		if cur.Kind == core.KindArray {
			arr = append([]core.Value(nil), cur.Array...)
		}
		for _, v := range op.Values {
			exists := false
			for _, e := range arr {
				if core.CompareBSON(e, v) == 0 {
					exists = true
					break
				}
			}
			if !exists {
				arr = append(arr, v)
			}
		}
		if err := codec.SetPath(doc, mustPath(p), core.Value{Kind: core.KindArray, Array: arr}); err != nil {
			return modified, dirty, err
		}
		modified = true
		markDirty(p)
	}

	// $setOnInsert handled by caller (upsert) but we can apply if opts.Upsert?
	// Detect: apply setOnInsert only if document is new. We don't know here; expose via SetOnInsertFields.
	// For non-upsert update, Mongo ignores $setOnInsert. We'll skip applying here.
	_ = opts

	// dedup dirty
	dirty = dedupPaths(dirty)
	return modified, dirty, nil
}

func mustPath(p string) codec.Path {
	pp, err := codec.ParsePath(p)
	if err != nil {
		// fallback: wrap as single segment
		return codec.Path{Segments: []codec.Segment{{Raw: p, IsIndex: false}}}
	}
	return pp
}

func numericInc(cur, inc core.Value) (core.Value, error) {
	// promote
	switch cur.Kind {
	case core.KindInt32:
		switch inc.Kind {
		case core.KindInt32:
			res := int64(cur.Int32) + int64(inc.Int32)
			if res > math.MaxInt32 || res < math.MinInt32 {
				return core.Value{Kind: core.KindInt64, Int64: res}, nil
			}
			return core.Value{Kind: core.KindInt32, Int32: int32(res)}, nil
		case core.KindInt64:
			return core.Value{Kind: core.KindInt64, Int64: int64(cur.Int32) + inc.Int64}, nil
		case core.KindDouble:
			return core.Value{Kind: core.KindDouble, Double: float64(cur.Int32) + inc.Double}, nil
		}
	case core.KindInt64:
		switch inc.Kind {
		case core.KindInt32:
			return core.Value{Kind: core.KindInt64, Int64: cur.Int64 + int64(inc.Int32)}, nil
		case core.KindInt64:
			return core.Value{Kind: core.KindInt64, Int64: cur.Int64 + inc.Int64}, nil
		case core.KindDouble:
			return core.Value{Kind: core.KindDouble, Double: float64(cur.Int64) + inc.Double}, nil
		}
	case core.KindDouble:
		iv := 0.0
		switch inc.Kind {
		case core.KindInt32:
			iv = float64(inc.Int32)
		case core.KindInt64:
			iv = float64(inc.Int64)
		case core.KindDouble:
			iv = inc.Double
		}
		return core.Value{Kind: core.KindDouble, Double: cur.Double + iv}, nil
	}
	// if cur absent treated as 0 int32; but handled caller. If null, treat 0
	if cur.Kind == core.KindNull || cur.Kind == 0 {
		// return inc as-is? Mongo: $inc on missing field sets to inc value
		return inc, nil
	}
	return core.Value{}, core.Newf(core.KindValidation, "cannot $inc non-numeric field")
}

func numericMul(cur, mul core.Value) (core.Value, error) {
	// similar, if field absent Mongo does nothing (handled caller skip), but if 0?
	if cur.Kind == core.KindNull || cur.Kind == 0 {
		return core.Value{Kind: core.KindInt32, Int32: 0}, nil
	}
	switch cur.Kind {
	case core.KindInt32:
		switch mul.Kind {
		case core.KindInt32:
			return core.Value{Kind: core.KindInt32, Int32: cur.Int32 * mul.Int32}, nil
		case core.KindInt64:
			return core.Value{Kind: core.KindInt64, Int64: int64(cur.Int32) * mul.Int64}, nil
		case core.KindDouble:
			return core.Value{Kind: core.KindDouble, Double: float64(cur.Int32) * mul.Double}, nil
		}
	case core.KindInt64:
		switch mul.Kind {
		case core.KindInt32:
			return core.Value{Kind: core.KindInt64, Int64: cur.Int64 * int64(mul.Int32)}, nil
		case core.KindInt64:
			return core.Value{Kind: core.KindInt64, Int64: cur.Int64 * mul.Int64}, nil
		case core.KindDouble:
			return core.Value{Kind: core.KindDouble, Double: float64(cur.Int64) * mul.Double}, nil
		}
	case core.KindDouble:
		mv := 0.0
		switch mul.Kind {
		case core.KindInt32:
			mv = float64(mul.Int32)
		case core.KindInt64:
			mv = float64(mul.Int64)
		case core.KindDouble:
			mv = mul.Double
		}
		return core.Value{Kind: core.KindDouble, Double: cur.Double * mv}, nil
	}
	return core.Value{}, core.Newf(core.KindValidation, "cannot $mul non-numeric field")
}

func applyBit(cur core.Value, bm map[string]core.Value) (core.Value, error) {
	toInt64 := func(v core.Value) (int64, core.ValueKind) {
		switch v.Kind {
		case core.KindInt32:
			return int64(v.Int32), core.KindInt32
		case core.KindInt64:
			return v.Int64, core.KindInt64
		}
		return 0, 0
	}
	curI, kind := toInt64(cur)
	if kind == 0 {
		// if missing, treat as 0 int32
		curI = 0
		kind = core.KindInt32
	}
	res := curI
	for op, v := range bm {
		iv, _ := toInt64(v)
		switch op {
		case "and":
			res &= iv
		case "or":
			res |= iv
		case "xor":
			res ^= iv
		default:
			return core.Value{}, core.Newf(core.KindValidation, "unknown $bit operator %s", op)
		}
	}
	if kind == core.KindInt32 {
		return core.Value{Kind: core.KindInt32, Int32: int32(res)}, nil
	}
	return core.Value{Kind: core.KindInt64, Int64: res}, nil
}

func pullMatch(elem core.Value, matcher core.Value) bool {
	if matcher.Kind != core.KindDocument {
		// equality
		return core.CompareBSON(elem, matcher) == 0
	}
	// if matcher is document, check subset equality / simple operators
	// support equality on fields
	for _, f := range matcher.Doc {
		if f.Key == "$eq" {
			// {"$eq": val} style not typical for $pull? handle
			if core.CompareBSON(elem, f.Value) != 0 {
				return false
			}
			continue
		}
		// field condition: elem must be doc with field == value
		if elem.Kind == core.KindDocument {
			v, ok := codec.Get(elem.Doc, f.Key)
			if !ok || core.CompareBSON(v, f.Value) != 0 {
				return false
			}
		} else {
			return false
		}
	}
	return true
}

func sortValues(arr []core.Value, dir int) {
	// simple insertion sort
	for i := 1; i < len(arr); i++ {
		j := i
		for j > 0 {
			cmp := core.CompareBSON(arr[j-1], arr[j])
			if dir < 0 {
				cmp = -cmp
			}
			if cmp <= 0 {
				break
			}
			arr[j-1], arr[j] = arr[j], arr[j-1]
			j--
		}
	}
}

func dedupPaths(in []codec.Path) []codec.Path {
	seen := map[string]bool{}
	out := []codec.Path{}
	for _, p := range in {
		s := p.Dotted()
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, p)
	}
	return out
}

func nowTimestamp() uint64 {
	return uint64(0) // placeholder; real clock not wired
}

var _ = fmt.Sprintf
var _ = math.MaxInt32
var _ = strconv.Atoi
var _ = json.Unmarshal
