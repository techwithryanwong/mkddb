package doc

import (
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// MQL filter parser / compiler (task M2-04).
//
// Parsing order matches the source document: top-level logical operators are
// combined with implicit AND, field names starting with '$' are validated as
// top-level operators, and each field's value is compiled into one or more
// field predicates. All validation happens here so Match never re-parses.

func mqParseFilterState(mql string) (*filterState, error) {
	if strings.TrimSpace(mql) == "" {
		return mqBuildFilterState(nil), nil
	}
	doc, err := codec.FromJSON(mql)
	if err != nil {
		// codec.FromJSON already produces KindValidation errors for malformed JSON,
		// oversized input, invalid UTF-8 and depth violations.
		return nil, err
	}
	node, err := mqParseFilterDocument(doc, 1)
	if err != nil {
		return nil, err
	}
	return mqBuildFilterState(node), nil
}

func mqParseFilterPath(s string) (codec.Path, error) {
	if s == "" {
		return codec.Path{}, mqValidation("empty field path")
	}
	p, err := codec.ParsePath(s)
	if err != nil {
		if ce, ok := core.AsError(err); ok && ce.Kind == core.KindValidation {
			return codec.Path{}, ce
		}
		return codec.Path{}, core.Wrap(core.KindValidation, err, "invalid field path %q", s)
	}
	if p.Wildcard {
		return codec.Path{}, mqValidation("wildcard path %q is not valid in a query filter", s)
	}
	if len(p.Segments) == 0 {
		return codec.Path{}, mqValidation("empty field path %q", s)
	}
	for _, seg := range p.Segments {
		if strings.HasPrefix(seg.Raw, "$") {
			return codec.Path{}, mqValidation("positional or dollar-prefixed path segment %q is not supported in filters", seg.Raw)
		}
	}
	return p, nil
}

func mqParseFilterDocument(doc core.Document, depth int) (filterNode, error) {
	if depth > core.MaxFilterDepth {
		return nil, mqValidation("filter nesting depth exceeds limit %d", core.MaxFilterDepth)
	}
	if len(doc) == 0 {
		return nil, nil
	}
	nodes := make([]filterNode, 0, len(doc))
	for _, f := range doc {
		if strings.HasPrefix(f.Key, "$") {
			node, err := mqParseTopLevelOperator(f.Key, f.Value, depth)
			if err != nil {
				return nil, err
			}
			if node != nil {
				nodes = append(nodes, node)
			}
			continue
		}
		node, err := mqParseFieldFilter(f.Key, f.Value, depth)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, node)
	}
	switch len(nodes) {
	case 0:
		return nil, nil
	case 1:
		return nodes[0], nil
	default:
		return filterAnd(nodes), nil
	}
}

func mqParseTopLevelOperator(op string, value core.Value, depth int) (filterNode, error) {
	switch op {
	case "$and", "$or", "$nor":
		if value.Kind != core.KindArray {
			return nil, mqValidation("%s requires a non-empty array of filter documents", op)
		}
		if len(value.Array) == 0 {
			return nil, mqValidation("%s must be a non-empty array", op)
		}
		children := make([]filterNode, 0, len(value.Array))
		for i, item := range value.Array {
			if item.Kind != core.KindDocument {
				return nil, mqValidation("%s array element %d must be a filter document, got %s", op, i, item.TypeName())
			}
			child, err := mqParseFilterDocument(item.Doc, depth+1)
			if err != nil {
				return nil, err
			}
			if child == nil {
				child = filterAllNode{}
			}
			children = append(children, child)
		}
		switch op {
		case "$and":
			return filterAnd(children), nil
		case "$or":
			return filterOr(children), nil
		default:
			return filterNor(children), nil
		}
	case "$expr":
		e, err := mqParseExprValue(value, depth+1)
		if err != nil {
			return nil, err
		}
		return &filterExprNode{e: e}, nil
	case "$where":
		return nil, core.Newf(core.KindUnsupported, "$where is not supported")
	case "$text":
		return mqParseTextFilter(value)
	case "$near", "$nearSphere", "$geoWithin", "$geoIntersects":
		return nil, mqValidation("%s is a field-level operator and is not valid at the top level of a filter", op)
	case "$bitsAllSet", "$bitsAnySet", "$bitsAllClear", "$bitsAnyClear":
		return nil, core.Newf(core.KindUnsupported, "bitwise query operator %s is not supported yet", op)
	case "$comment":
		return nil, mqValidation("top-level $comment is not supported")
	case "$not":
		return nil, mqValidation("$not is a field-level operator; use $nor at the top level")
	default:
		if mqIsFieldOperatorName(op) {
			return nil, mqValidation("operator %s is not valid at the top level of a filter", op)
		}
		return nil, mqValidation("unknown top-level query operator %q", op)
	}
}

func mqParseFieldFilter(pathStr string, value core.Value, depth int) (filterNode, error) {
	path, err := mqParseFilterPath(pathStr)
	if err != nil {
		return nil, err
	}
	var preds []fieldPredicate
	switch value.Kind {
	case core.KindRegex:
		rx, rerr := mqCompileRegex(value.Regex, value.RegexOptions)
		if rerr != nil {
			return nil, rerr
		}
		preds = []fieldPredicate{mqRegexPredicate(rx)}
	case core.KindDocument:
		hasOp, hasPlain := false, false
		for _, f := range value.Doc {
			if strings.HasPrefix(f.Key, "$") {
				hasOp = true
			} else {
				hasPlain = true
			}
		}
		if hasOp && hasPlain {
			return nil, mqValidation("field %q mixes query operators and document fields", pathStr)
		}
		if hasOp {
			preds, err = mqParseOperatorDoc(pathStr, value.Doc, depth)
			if err != nil {
				return nil, err
			}
		} else {
			t, terr := mqNewTarget(value)
			if terr != nil {
				return nil, terr
			}
			preds = []fieldPredicate{mqEqPredicate(t)}
		}
	default:
		t, terr := mqNewTarget(value)
		if terr != nil {
			return nil, terr
		}
		preds = []fieldPredicate{mqEqPredicate(t)}
	}
	if len(preds) == 0 {
		return nil, mqValidation("field %q has an empty operator expression", pathStr)
	}
	return &filterField{path: path, pathStr: pathStr, preds: preds}, nil
}

func mqIsFieldOperatorName(op string) bool {
	switch op {
	case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin",
		"$exists", "$type", "$regex", "$options", "$elemMatch", "$size",
		"$all", "$mod", "$not", "$bitsAllSet", "$bitsAnySet", "$bitsAllClear",
		"$bitsAnyClear", "$near", "$nearSphere", "$geoWithin", "$geoIntersects",
		"$maxDistance", "$minDistance", "$geometry":
		return true
	default:
		return false
	}
}

func mqParseOperatorDoc(pathStr string, doc core.Document, depth int) ([]fieldPredicate, error) {
	if depth > core.MaxFilterDepth {
		return nil, mqValidation("filter nesting depth exceeds limit %d", core.MaxFilterDepth)
	}
	if len(doc) == 0 {
		return nil, mqValidation("field %q has an empty operator document", pathStr)
	}
	// Locate $regex/$options before the main pass so $options can be applied to
	// the regex regardless of field order.
	hasRegex, hasOptions := false, false
	options := ""
	for _, f := range doc {
		switch f.Key {
		case "$regex":
			hasRegex = true
		case "$options":
			hasOptions = true
			if f.Value.Kind != core.KindString {
				return nil, mqValidation("$options must be a string, got %s", f.Value.TypeName())
			}
			options = f.Value.Str
		}
	}
	if hasOptions && !hasRegex {
		return nil, mqValidation("$options requires $regex in the same operator document for field %q", pathStr)
	}

	// Parse sibling $minDistance/$maxDistance (legacy $near form) before the
	// main loop so they can be validated only in the presence of $near/$nearSphere.
	hasNear := false
	var sibMin, sibMax float64
	hasSibMin, hasSibMax := false, false
	for _, f := range doc {
		switch f.Key {
		case "$near", "$nearSphere":
			hasNear = true
		case "$minDistance", "$maxDistance":
			val, err := geoNumber(f.Value, f.Key)
			if err != nil {
				return nil, err
			}
			if val < 0 {
				return nil, mqValidation("%s must be non-negative", f.Key)
			}
			if f.Key == "$minDistance" {
				if hasSibMin {
					return nil, mqValidation("duplicate query operator %s on field %q", f.Key, pathStr)
				}
				sibMin, hasSibMin = val, true
			} else {
				if hasSibMax {
					return nil, mqValidation("duplicate query operator %s on field %q", f.Key, pathStr)
				}
				sibMax, hasSibMax = val, true
			}
		}
	}
	if (hasSibMin || hasSibMax) && !hasNear {
		return nil, mqValidation("$minDistance/$maxDistance require $near or $nearSphere on field %q", pathStr)
	}
	if hasSibMin && hasSibMax && sibMin > sibMax {
		return nil, mqValidation("$minDistance %v exceeds $maxDistance %v", sibMin, sibMax)
	}

	seen := make(map[string]bool, len(doc))
	preds := make([]fieldPredicate, 0, len(doc))
	for _, f := range doc {
		op := f.Key
		if !strings.HasPrefix(op, "$") {
			return nil, mqValidation("field %q mixes query operators and document fields", pathStr)
		}
		if seen[op] {
			return nil, mqValidation("duplicate query operator %s on field %q", op, pathStr)
		}
		seen[op] = true
		switch op {
		case "$options":
			// Handled with $regex above.
			continue
		case "$minDistance", "$maxDistance":
			// Consumed alongside $near/$nearSphere.
			continue
		case "$near", "$nearSphere":
			pred, _, err := parseGeoNear(op, f.Value, pathStr, sibMin, sibMax, hasSibMin, hasSibMax)
			if err != nil {
				return nil, err
			}
			preds = append(preds, pred)
		case "$geoWithin":
			pred, _, err := parseGeoWithin(f.Value, pathStr)
			if err != nil {
				return nil, err
			}
			preds = append(preds, pred)
		case "$geoIntersects":
			pred, _, err := parseGeoIntersects(f.Value, pathStr)
			if err != nil {
				return nil, err
			}
			preds = append(preds, pred)
		case "$regex":
			if f.Value.Kind != core.KindString {
				return nil, mqValidation("$regex must be a string, got %s", f.Value.TypeName())
			}
			rx, rerr := mqCompileRegex(f.Value.Str, options)
			if rerr != nil {
				return nil, rerr
			}
			preds = append(preds, mqRegexPredicate(rx))
		case "$eq":
			t, err := mqNewTarget(f.Value)
			if err != nil {
				return nil, err
			}
			preds = append(preds, mqEqPredicate(t))
		case "$ne":
			t, err := mqNewTarget(f.Value)
			if err != nil {
				return nil, err
			}
			preds = append(preds, mqNePredicate(t))
		case "$gt", "$gte", "$lt", "$lte":
			preds = append(preds, mqCompPredicate(op, f.Value))
		case "$in", "$nin":
			targets, err := mqParseTargetList(f.Value, op)
			if err != nil {
				return nil, err
			}
			if op == "$in" {
				preds = append(preds, mqInPredicate(targets))
			} else {
				preds = append(preds, mqNinPredicate(targets))
			}
		case "$exists":
			if f.Value.Kind != core.KindBool {
				return nil, mqValidation("$exists requires a boolean, got %s", f.Value.TypeName())
			}
			preds = append(preds, mqExistsPredicate(f.Value.Bool))
		case "$type":
			set, err := compileBSONTypeSet(f.Value)
			if err != nil {
				return nil, err
			}
			preds = append(preds, mqTypePredicate(set))
		case "$elemMatch":
			if f.Value.Kind != core.KindDocument {
				return nil, mqValidation("$elemMatch requires a query document, got %s", f.Value.TypeName())
			}
			sub, explain, err := mqCompileElemMatch(f.Value.Doc, depth+1)
			if err != nil {
				return nil, err
			}
			preds = append(preds, mqElemMatchPredicate(sub, explain))
		case "$size":
			n, ok := mqExactInt64(f.Value)
			if !ok || n < 0 {
				return nil, mqValidation("$size requires a non-negative integer")
			}
			if n > core.MaxArrayElements {
				return nil, mqValidation("$size %d exceeds maximum array length %d", n, core.MaxArrayElements)
			}
			preds = append(preds, mqSizePredicate(int(n)))
		case "$all":
			if f.Value.Kind != core.KindArray {
				return nil, mqValidation("$all requires an array")
			}
			items := make([]mqAllItem, 0, len(f.Value.Array))
			for _, item := range f.Value.Array {
				if item.Kind == core.KindDocument && len(item.Doc) == 1 && item.Doc[0].Key == "$elemMatch" {
					if item.Doc[0].Value.Kind != core.KindDocument {
						return nil, mqValidation("$all $elemMatch requires a query document")
					}
					sub, explain, err := mqCompileElemMatch(item.Doc[0].Value.Doc, depth+1)
					if err != nil {
						return nil, err
					}
					items = append(items, mqAllItem{elemMatch: sub, elemExplain: explain})
					continue
				}
				t, err := mqNewTarget(item)
				if err != nil {
					return nil, err
				}
				tc := t
				items = append(items, mqAllItem{target: &tc})
			}
			preds = append(preds, mqAllPredicate(items))
		case "$mod":
			if f.Value.Kind != core.KindArray || len(f.Value.Array) != 2 {
				return nil, mqValidation("$mod requires an array of [divisor, remainder]")
			}
			div, ok1 := mqExactInt64(f.Value.Array[0])
			rem, ok2 := mqExactInt64(f.Value.Array[1])
			if !ok1 || !ok2 {
				return nil, mqValidation("$mod divisor and remainder must be integers")
			}
			if div == 0 {
				return nil, mqValidation("$mod divisor must not be zero")
			}
			preds = append(preds, mqModPredicate(div, rem))
		case "$not":
			pred, err := mqParseNot(pathStr, f.Value, depth)
			if err != nil {
				return nil, err
			}
			preds = append(preds, pred)
		case "$bitsAllSet", "$bitsAnySet", "$bitsAllClear", "$bitsAnyClear":
			return nil, core.Newf(core.KindUnsupported, "bitwise query operator %s is not supported yet", op)
		case "$text":
			return nil, mqValidation("$text is only valid at the top level of a filter")
		case "$where":
			return nil, core.Newf(core.KindUnsupported, "query operator %s is not supported in this context", op)
		default:
			return nil, mqValidation("unknown query operator %q on field %q", op, pathStr)
		}
	}
	if len(preds) == 0 {
		return nil, mqValidation("field %q has no query operators", pathStr)
	}
	return preds, nil
}

func mqParseTargetList(value core.Value, op string) ([]mqTarget, error) {
	if value.Kind != core.KindArray {
		return nil, mqValidation("%s requires an array, got %s", op, value.TypeName())
	}
	targets := make([]mqTarget, 0, len(value.Array))
	for _, item := range value.Array {
		t, err := mqNewTarget(item)
		if err != nil {
			return nil, err
		}
		targets = append(targets, t)
	}
	return targets, nil
}

func mqParseNot(pathStr string, value core.Value, depth int) (fieldPredicate, error) {
	switch value.Kind {
	case core.KindRegex:
		rx, err := mqCompileRegex(value.Regex, value.RegexOptions)
		if err != nil {
			return fieldPredicate{}, err
		}
		inner := mqRegexPredicate(rx)
		return mqNotPredicate(inner), nil
	case core.KindDocument:
		if len(value.Doc) == 0 {
			return fieldPredicate{}, mqValidation("$not requires a regular expression or an operator expression")
		}
		for _, f := range value.Doc {
			if !strings.HasPrefix(f.Key, "$") {
				return fieldPredicate{}, mqValidation("$not requires an operator expression, got field %q", f.Key)
			}
		}
		preds, err := mqParseOperatorDoc(pathStr, value.Doc, depth+1)
		if err != nil {
			return fieldPredicate{}, err
		}
		if len(preds) == 0 {
			return fieldPredicate{}, mqValidation("$not requires a regular expression or an operator expression")
		}
		inner := preds[0]
		if len(preds) > 1 {
			parts := make([]string, len(preds))
			for i, p := range preds {
				parts[i] = p.explain
			}
			ps := append([]fieldPredicate(nil), preds...)
			inner = fieldPredicate{
				name: "$and",
				fn: func(vals []core.Value) (bool, error) {
					for _, p := range ps {
						ok, perr := p.fn(vals)
						if perr != nil {
							return false, perr
						}
						if !ok {
							return false, nil
						}
					}
					return true, nil
				},
				explain: strings.Join(parts, " & "),
			}
		}
		return mqNotPredicate(inner), nil
	default:
		return fieldPredicate{}, mqValidation("$not requires a regular expression or an operator expression, got %s", value.TypeName())
	}
}

// mqCompileElemMatch compiles the operand of $elemMatch. The operand is either a
// field-operator document applied to each scalar/embedded element, or a query
// document applied to embedded-document elements.
func mqCompileElemMatch(doc core.Document, depth int) (mqElemMatchFunc, string, error) {
	if depth > core.MaxFilterDepth {
		return nil, "", mqValidation("filter nesting depth exceeds limit %d", core.MaxFilterDepth)
	}
	if len(doc) == 0 {
		return nil, "", mqValidation("$elemMatch requires a non-empty condition")
	}
	hasPlain, hasLogical, hasFieldOp := false, false, false
	for _, f := range doc {
		if strings.HasPrefix(f.Key, "$") {
			switch f.Key {
			case "$and", "$or", "$nor", "$expr":
				hasLogical = true
			case "$comment":
				hasLogical = true
			default:
				hasFieldOp = true
			}
		} else {
			hasPlain = true
		}
	}
	if hasPlain && hasFieldOp && !hasLogical {
		return nil, "", mqValidation("$elemMatch cannot mix query operators and fields")
	}
	if hasLogical || (hasPlain && !hasFieldOp) {
		node, err := mqParseFilterDocument(doc, depth)
		if err != nil {
			return nil, "", err
		}
		if node == nil {
			return nil, "", mqValidation("$elemMatch requires a non-empty condition")
		}
		explain := "document filter"
		sub := func(elem core.Value) (bool, error) {
			if elem.Kind != core.KindDocument {
				return false, nil
			}
			return node.match(elem.Doc)
		}
		return sub, explain, nil
	}
	// Field-operator document: applies to each element as if the element were
	// the value of a field (missing does not apply here).
	preds, err := mqParseOperatorDoc("", doc, depth)
	if err != nil {
		return nil, "", err
	}
	if len(preds) == 0 {
		return nil, "", mqValidation("$elemMatch requires a condition")
	}
	ps := append([]fieldPredicate(nil), preds...)
	parts := make([]string, len(ps))
	for i, p := range ps {
		parts[i] = p.explain
	}
	sub := func(elem core.Value) (bool, error) {
		vals := []core.Value{elem}
		for _, p := range ps {
			ok, perr := p.fn(vals)
			if perr != nil {
				return false, perr
			}
			if !ok {
				return false, nil
			}
		}
		return true, nil
	}
	return sub, strings.Join(parts, " & "), nil
}

// --- aggregation expression subset parser ($expr) ---

func mqParseExprValue(v core.Value, depth int) (*mqExpr, error) {
	if depth > core.MaxFilterDepth {
		return nil, mqValidation("expression nesting depth exceeds limit %d", core.MaxFilterDepth)
	}
	switch v.Kind {
	case core.KindString:
		s := v.Str
		if strings.HasPrefix(s, "$$") {
			name := s[2:]
			if name == "" {
				return nil, mqValidation("empty variable reference %q", s)
			}
			switch name {
			case "ROOT", "CURRENT":
				return mqExprRoot(), nil
			default:
				return nil, mqValidation("unsupported expression variable %q", s)
			}
		}
		if strings.HasPrefix(s, "$") {
			pathStr := s[1:]
			if pathStr == "" {
				return nil, mqValidation("empty field path in expression")
			}
			p, err := mqParseFilterPath(pathStr)
			if err != nil {
				return nil, err
			}
			return mqExprFieldPath(p), nil
		}
		return mqExprLiteral(v), nil
	case core.KindDocument:
		if len(v.Doc) == 1 && strings.HasPrefix(v.Doc[0].Key, "$") {
			return mqParseExprOperator(v.Doc[0].Key, v.Doc[0].Value, depth)
		}
		for _, f := range v.Doc {
			if strings.HasPrefix(f.Key, "$") {
				return nil, mqValidation("unsupported expression operator %q in object expression", f.Key)
			}
		}
		keys := make([]string, len(v.Doc))
		vals := make([]*mqExpr, len(v.Doc))
		for i, f := range v.Doc {
			e, err := mqParseExprValue(f.Value, depth+1)
			if err != nil {
				return nil, err
			}
			keys[i] = f.Key
			vals[i] = e
		}
		return mqExprObject(keys, vals), nil
	case core.KindArray:
		elems := make([]*mqExpr, len(v.Array))
		for i, e := range v.Array {
			ce, err := mqParseExprValue(e, depth+1)
			if err != nil {
				return nil, err
			}
			elems[i] = ce
		}
		return mqExprArray(elems), nil
	default:
		return mqExprLiteral(v), nil
	}
}

func mqParseExprOperator(name string, arg core.Value, depth int) (*mqExpr, error) {
	switch name {
	case "$literal":
		return mqExprLiteral(arg), nil
	case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$cmp":
		args, err := mqParseExprArgs(arg, depth, 2, 2, name)
		if err != nil {
			return nil, err
		}
		return mqExprCompare(name, args), nil
	case "$and", "$or":
		args, err := mqParseExprArgs(arg, depth, 1, -1, name)
		if err != nil {
			return nil, err
		}
		return mqExprLogic(name, args), nil
	case "$not":
		args, err := mqParseExprArgs(arg, depth, 1, 1, name)
		if err != nil {
			return nil, err
		}
		return mqExprLogic("$not", args), nil
	case "$add":
		args, err := mqParseExprArgs(arg, depth, 1, -1, name)
		if err != nil {
			return nil, err
		}
		return mqExprArith("$add", args), nil
	case "$multiply":
		args, err := mqParseExprArgs(arg, depth, 2, -1, name)
		if err != nil {
			return nil, err
		}
		return mqExprArith("$multiply", args), nil
	case "$subtract", "$divide", "$mod", "$pow":
		args, err := mqParseExprArgs(arg, depth, 2, 2, name)
		if err != nil {
			return nil, err
		}
		return mqExprArith(name, args), nil
	case "$abs", "$ceil", "$floor", "$sqrt":
		// Unary arithmetic operators accept the Mongo single-expression form
		// ({$abs: -5}); an array of exactly one expression is also accepted.
		var argExpr *mqExpr
		var err error
		if arg.Kind == core.KindArray {
			if len(arg.Array) != 1 {
				return nil, mqValidation("%s requires exactly 1 argument, got %d", name, len(arg.Array))
			}
			argExpr, err = mqParseExprValue(arg.Array[0], depth+1)
		} else {
			argExpr, err = mqParseExprValue(arg, depth+1)
		}
		if err != nil {
			return nil, err
		}
		return mqExprArith(name, []*mqExpr{argExpr}), nil
	case "$round":
		args, err := mqParseExprArgs(arg, depth, 1, 2, name)
		if err != nil {
			return nil, err
		}
		return mqExprArith("$round", args), nil
	case "$cond":
		var condDoc core.Document
		switch arg.Kind {
		case core.KindArray:
			if len(arg.Array) != 3 {
				return nil, mqValidation("$cond requires exactly 3 arguments, got %d", len(arg.Array))
			}
			args := make([]*mqExpr, 3)
			for i := range arg.Array {
				e, err := mqParseExprValue(arg.Array[i], depth+1)
				if err != nil {
					return nil, err
				}
				args[i] = e
			}
			return mqExprCond(args), nil
		case core.KindDocument:
			condDoc = arg.Doc
		default:
			return nil, mqValidation("$cond requires an array [if, then, else] or an object {if, then, else}")
		}
		fields := make(map[string]core.Value, 3)
		for _, f := range condDoc {
			if f.Key != "if" && f.Key != "then" && f.Key != "else" {
				return nil, mqValidation("$cond object has unknown field %q", f.Key)
			}
			if _, dup := fields[f.Key]; dup {
				return nil, mqValidation("$cond object has duplicate field %q", f.Key)
			}
			fields[f.Key] = f.Value
		}
		for _, k := range []string{"if", "then", "else"} {
			if _, ok := fields[k]; !ok {
				return nil, mqValidation("$cond object is missing %q", k)
			}
		}
		args := make([]*mqExpr, 3)
		for i, k := range []string{"if", "then", "else"} {
			e, err := mqParseExprValue(fields[k], depth+1)
			if err != nil {
				return nil, err
			}
			args[i] = e
		}
		return mqExprCond(args), nil
	case "$ifNull":
		args, err := mqParseExprArgs(arg, depth, 2, -1, name)
		if err != nil {
			return nil, err
		}
		return mqExprIfNull(args), nil
	default:
		if strings.HasPrefix(name, "$") {
			return nil, mqValidation("unsupported aggregation expression operator %s", name)
		}
		return nil, mqValidation("invalid expression operator %q", name)
	}
}

func mqParseExprArgs(v core.Value, depth, minArgs, maxArgs int, op string) ([]*mqExpr, error) {
	if v.Kind != core.KindArray {
		return nil, mqValidation("%s requires an array of arguments, got %s", op, v.TypeName())
	}
	if minArgs > 0 && len(v.Array) < minArgs {
		return nil, mqValidation("%s requires at least %d argument(s), got %d", op, minArgs, len(v.Array))
	}
	if maxArgs >= 0 && len(v.Array) > maxArgs {
		return nil, mqValidation("%s accepts at most %d argument(s), got %d", op, maxArgs, len(v.Array))
	}
	args := make([]*mqExpr, len(v.Array))
	for i, item := range v.Array {
		e, err := mqParseExprValue(item, depth+1)
		if err != nil {
			return nil, err
		}
		args[i] = e
	}
	return args, nil
}

// CompileExpression exposes the same scalar expression semantics to projection
// and predicate operators.
func CompileExpression(value core.Value) (func(core.Document) (core.Value, error), error) {
	expression, err := mqParseExprValue(value, 0)
	if err != nil {
		return nil, err
	}
	return expression.eval, nil
}
