package query

import (
	"strings"
)

func (p *parser) startsQueryExpr() bool { return p.queryTokenAt(p.pos) }

func (p *parser) queryTokenAt(idx int) bool {
	for idx < len(p.toks) {
		t := p.toks[idx]
		if t.Kind == tokSymbol && t.Text == "(" {
			idx++
			continue
		}
		if t.Kind == tokIdent && !t.Quoted {
			if strings.EqualFold(t.Text, "WITH") {
				// A WITH clause starts a query; need not inspect further.
				return true
			}
			return strings.EqualFold(t.Text, "SELECT") || strings.EqualFold(t.Text, "VALUES") || strings.EqualFold(t.Text, "TABLE")
		}
		return false
	}
	return false
}

func (p *parser) parseQueryExpr() (*Select, error) {
	var with *WithClause
	if p.isKW("WITH") {
		w, err := p.parseWithClause()
		if err != nil {
			return nil, err
		}
		with = w
	}
	sel, err := p.parseQueryTerm()
	if err != nil {
		return nil, err
	}
	if with != nil {
		if sel.With != nil {
			merged := &WithClause{Recursive: with.Recursive || sel.With.Recursive}
			merged.CTEs = append(append([]CTE(nil), with.CTEs...), sel.With.CTEs...)
			sel.With = merged
		} else {
			sel.With = with
		}
		if sel.Unsupported == "" {
			sel.Unsupported = "WITH clause outside v0 executor"
		}
	}
	for p.isAnyKW("UNION", "INTERSECT", "EXCEPT") {
		op := upper(p.advance().Text)
		all := false
		if p.acceptKW("ALL") {
			all = true
		} else {
			p.acceptKW("DISTINCT")
		}
		next, err := p.parseQueryTerm()
		if err != nil {
			return nil, err
		}
		sel.Unions = append(sel.Unions, UnionPart{Op: op, All: all, Select: next})
		sel.Unsupported = "set operation outside v0 executor"
	}
	if err := p.parseQueryTail(sel); err != nil {
		return nil, err
	}
	finalizeSelect(sel)
	return sel, nil
}

func (p *parser) parseQueryTerm() (*Select, error) {
	if p.acceptSym("(") {
		inner, err := p.parseQueryExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return inner, nil
	}
	switch {
	case p.isKW("SELECT"):
		return p.parseSelectCore()
	case p.isKW("VALUES"):
		return p.parseValuesQuery()
	case p.isKW("TABLE"):
		p.advance()
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		return &Select{From: &TableName{Name: name}, Items: []SelectItem{{Star: true}}}, nil
	default:
		return nil, p.errf("expected SELECT or query expression")
	}
}

func (p *parser) parseWithClause() (*WithClause, error) {
	p.advance() // WITH
	w := &WithClause{}
	if p.acceptKW("RECURSIVE") {
		w.Recursive = true
	}
	for {
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		var cols []string
		if p.acceptSym("(") {
			for {
				c, err := p.expectIdent()
				if err != nil {
					return nil, err
				}
				cols = append(cols, c)
				if p.acceptSym(",") {
					continue
				}
				break
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
		}
		if err := p.expectKW("AS"); err != nil {
			return nil, err
		}
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		q, err := p.parseQueryExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		w.CTEs = append(w.CTEs, CTE{Name: name, Columns: cols, Query: q})
		if p.acceptSym(",") {
			continue
		}
		break
	}
	return w, nil
}

func (p *parser) parseValuesQuery() (*Select, error) {
	p.advance() // VALUES
	sel := &Select{NoFrom: true, Unsupported: "values statement"}
	if !p.isSym("(") && !p.isKW("ROW") {
		return nil, p.errf("expected ROW or '(' in VALUES query")
	}
	for {
		if p.isKW("ROW") && p.peek(1).Kind == tokSymbol && p.peek(1).Text == "(" {
			p.advance()
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
		} else if p.acceptSym("(") {
			// bare row
		} else {
			return nil, p.errf("expected ROW(...) or (...) in VALUES query")
		}
		if !p.isSym(")") {
			var row []Expr
			for {
				e, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				row = append(row, e)
				if p.acceptSym(",") {
					continue
				}
				break
			}
			sel.Values = append(sel.Values, row)
		} else {
			sel.Values = append(sel.Values, nil)
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		if p.acceptSym(",") {
			continue
		}
		break
	}
	return sel, nil
}

func (p *parser) parseSelectCore() (*Select, error) {
	p.advance() // SELECT
	sel := &Select{}
	// Modifiers.
	for {
		t := p.cur()
		if t.Kind != tokIdent || t.Quoted {
			break
		}
		up := upper(t.Text)
		switch up {
		case "ALL", "DISTINCT", "DISTINCTROW", "HIGH_PRIORITY", "STRAIGHT_JOIN", "SQL_SMALL_RESULT", "SQL_BIG_RESULT", "SQL_BUFFER_RESULT", "SQL_NO_CACHE", "SQL_CACHE", "SQL_CALC_FOUND_ROWS":
			p.advance()
			sel.Modifiers = append(sel.Modifiers, up)
		default:
			goto doneModifiers
		}
	}
doneModifiers:
	if p.isSym(";") || p.isEOF() {
		return nil, p.errf("SELECT requires a select expression list")
	}
	// Select expressions.
	specialNext := false
	if p.isKW("NEXT") {
		specialNext = true
		p.advance()
		if p.acceptKW("VALUE") {
			if p.acceptKW("FOR") {
				parts, err := p.parseTableNameParts()
				if err != nil {
					return nil, err
				}
				sel.From = &TableName{Name: parts[len(parts)-1], Qualifiers: parts[:len(parts)-1]}
			}
		} else {
			// Vitess NEXT count VALUES accepts a single count value, not an expression.
			switch {
			case p.cur().Kind == tokNumber || p.cur().Kind == tokBindVar:
				p.advance()
			case p.isSym("?"):
				p.advance()
				p.placeholders++
			default:
				return nil, p.errf("expected value count after NEXT")
			}
			if err := p.expectKW("VALUES"); err != nil {
				return nil, err
			}
		}
		sel.Unsupported = "NEXT VALUE syntax outside v0 executor"
		sel.Items = []SelectItem{{Expr: &ColumnRef{Name: "_next_value"}}}
	}
	if !specialNext {
		for {
			item, err := p.parseSelectItem()
			if err != nil {
				return nil, err
			}
			sel.Items = append(sel.Items, item)
			if p.acceptSym(",") {
				continue
			}
			break
		}
		// '*' may only be the first select item and may not repeat.
		seenStar := false
		for i, it := range sel.Items {
			if it.Star {
				if i != 0 || seenStar {
					return nil, p.errf("'*' may only appear once and in the first select position")
				}
				seenStar = true
			}
		}
	}

	if sel.Into == nil && p.isKW("INTO") {
		p.advance()
		ic, err := p.parseIntoClause()
		if err != nil {
			return nil, err
		}
		sel.Into = ic
	}
	if sel.From == nil {
		if p.acceptKW("FROM") {
			from, err := p.parseTableRefs()
			if err != nil {
				return nil, err
			}
			sel.From = from
		} else {
			sel.NoFrom = true
		}
	}
	if p.acceptKW("WHERE") {
		w, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		sel.Where = w
	}
	if p.isKW("GROUP") {
		p.advance()
		if err := p.expectKW("BY"); err != nil {
			return nil, err
		}
		items, err := p.parseGroupByList()
		if err != nil {
			return nil, err
		}
		sel.GroupBy = items
		if p.acceptKW("WITH") {
			if err := p.expectKW("ROLLUP"); err != nil {
				return nil, err
			}
			sel.WithRollup = true
		}
	}
	if p.acceptKW("HAVING") {
		h, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		sel.Having = h
	}
	if p.isKW("WINDOW") {
		p.advance()
		if err := p.parseWindowClause(sel); err != nil {
			return nil, err
		}
	}
	if sel.Into == nil && p.isKW("INTO") {
		p.advance()
		ic, err := p.parseIntoClause()
		if err != nil {
			return nil, err
		}
		sel.Into = ic
	}
	return sel, nil
}

func (p *parser) intoClauseKeyword(kw string) bool {
	switch kw {
	case "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET",
		"FOR", "LOCK", "UNION", "INTERSECT", "EXCEPT", "PROCEDURE":
		return true
	}
	return false
}

func (p *parser) parseIntoClause() (*IntoClause, error) {
	if p.isKW("OUTFILE") || p.isKW("DUMPFILE") {
		kind := upper(p.advance().Text)
		file, err := p.parseString()
		if err != nil {
			return nil, err
		}
		ic := &IntoClause{Kind: kind, File: file}
		for !p.isEOF() && !p.isSym(";") {
			t := p.cur()
			if t.Kind == tokIdent && !t.Quoted && p.intoClauseKeyword(upper(t.Text)) {
				break
			}
			p.advance()
			switch t.Kind {
			case tokString:
				ic.Options = append(ic.Options, "'"+strings.ReplaceAll(t.Text, "'", "''")+"'")
			default:
				ic.Options = append(ic.Options, t.Text)
			}
		}
		return ic, nil
	}
	var vars []string
	for {
		t := p.cur()
		if t.Kind == tokUserVar {
			vars = append(vars, strings.TrimPrefix(t.Text, "@"))
			p.advance()
		} else if t.Kind == tokIdent && !t.Quoted && !p.intoClauseKeyword(upper(t.Text)) {
			vars = append(vars, t.Text)
			p.advance()
		} else {
			return nil, p.errf("expected variable name in SELECT INTO")
		}
		if p.acceptSym(",") {
			continue
		}
		break
	}
	return &IntoClause{Kind: "VARS", Vars: vars}, nil
}

func (p *parser) parseSelectItem() (SelectItem, error) {
	var item SelectItem
	if p.acceptSym("*") {
		item.Star = true
		return item, nil
	}
	e, err := p.parseExpr()
	if err != nil {
		return item, err
	}
	if se, ok := e.(*StarExpr); ok {
		item.Star = true
		item.Qualifiers = se.Qualifiers
		return item, nil
	}
	item.Expr = e
	// Alias.
	if p.acceptKW("AS") {
		alias, err := p.parseAliasName()
		if err != nil {
			return item, err
		}
		item.Alias = alias
		item.HasAlias = true
		return item, nil
	}
	t := p.cur()
	if t.Kind == tokString {
		item.Alias = p.advance().Text
		item.HasAlias = true
		return item, nil
	}
	if t.Kind == tokIdent && !isClauseWord(t.Text) && (t.Quoted || !isReservedKeyword(t.Text)) {
		item.Alias = p.advance().Text
		item.HasAlias = true
	}
	return item, nil
}

func (p *parser) parseAliasName() (string, error) {
	t := p.cur()
	if t.Kind == tokString {
		p.advance()
		return t.Text, nil
	}
	if t.Kind != tokIdent {
		return "", p.errf("expected alias")
	}
	if !t.Quoted && isClauseWord(t.Text) {
		return "", p.errf("expected alias")
	}
	p.advance()
	return t.Text, nil
}

func (p *parser) parseGroupByList() ([]OrderItem, error) {
	var out []OrderItem
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		it := makeOrderItem(e)
		if p.acceptKW("ASC") {
			it.Desc = false
		} else if p.acceptKW("DESC") {
			it.Desc = true
		}
		out = append(out, it)
		if p.acceptSym(",") {
			continue
		}
		break
	}
	return out, nil
}

func (p *parser) parseOrderByList() ([]OrderItem, error) {
	var out []OrderItem
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		it := makeOrderItem(e)
		if p.acceptKW("ASC") {
			it.Desc = false
		} else if p.acceptKW("DESC") {
			it.Desc = true
		}
		out = append(out, it)
		if p.acceptSym(",") {
			continue
		}
		break
	}
	return out, nil
}

func makeOrderItem(e Expr) OrderItem {
	it := OrderItem{Expr: e}
	if cr, ok := e.(*ColumnRef); ok && len(cr.Qualifiers) == 0 {
		it.Column = cr.Name
	}
	return it
}

func (p *parser) parseQueryTail(sel *Select) error {
	if p.acceptKW("ORDER") {
		if err := p.expectKW("BY"); err != nil {
			return err
		}
		items, err := p.parseOrderByList()
		if err != nil {
			return err
		}
		sel.OrderBy = items
	}
	if p.acceptKW("LIMIT") {
		first, err := p.parseExpr()
		if err != nil {
			return err
		}
		if p.acceptSym(",") {
			second, err := p.parseExpr()
			if err != nil {
				return err
			}
			sel.OffsetExpr = first
			sel.LimitExpr = second
		} else if p.acceptKW("OFFSET") {
			off, err := p.parseExpr()
			if err != nil {
				return err
			}
			sel.LimitExpr = first
			sel.OffsetExpr = off
		} else {
			sel.LimitExpr = first
		}
	}
	if sel.Into == nil && p.isKW("INTO") {
		p.advance()
		ic, err := p.parseIntoClause()
		if err != nil {
			return err
		}
		sel.Into = ic
	}
	// Locking clauses.
	if p.isKW("FOR") {
		nxt := p.peek(1)
		if nxt.Kind == tokIdent && (strings.EqualFold(nxt.Text, "UPDATE") || strings.EqualFold(nxt.Text, "SHARE")) {
			p.advance()
			kind := upper(p.advance().Text)
			if p.acceptKW("OF") {
				for {
					if _, err := p.expectIdent(); err != nil {
						return err
					}
					if !p.acceptSym(",") {
						break
					}
				}
			}
			if p.acceptKW("NOWAIT") {
				kind += " NOWAIT"
			} else if p.isKW("SKIP") {
				p.advance()
				if err := p.expectKW("LOCKED"); err != nil {
					return err
				}
				kind += " SKIP LOCKED"
			}
			sel.Lock = kind
		} else if p.isKW("LOCK") {
			// unreachable (FOR LOCK) but keep error below
		}
	}
	if p.isKW("LOCK") && p.peek(1).Kind == tokIdent && strings.EqualFold(p.peek(1).Text, "IN") {
		p.advance() // LOCK
		if err := p.expectKW("IN"); err != nil {
			return err
		}
		if err := p.expectKW("SHARE"); err != nil {
			return err
		}
		if err := p.expectKW("MODE"); err != nil {
			return err
		}
		sel.Lock = "LOCK IN SHARE MODE"
	}
	// Optional PROCEDURE ANALYSE(...)
	if p.acceptKW("PROCEDURE") {
		if _, err := p.expectAnyIdent(); err != nil {
			return err
		}
		if p.acceptSym("(") {
			if err := p.consumeBalancedParens(true); err != nil {
				return err
			}
		}
		sel.Unsupported = "PROCEDURE clause outside v0 executor"
	}
	return nil
}

func (p *parser) parseLimitExprs() (Expr, error) {
	first, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if p.acceptSym(",") {
		second, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		return &TupleExpr{Values: []Expr{first, second}}, nil
	}
	return first, nil
}

func (p *parser) parseWindowClause(sel *Select) error {
	for {
		p.acceptKW("WINDOW")
		name, err := p.expectIdent()
		if err != nil {
			return err
		}
		if err := p.expectKW("AS"); err != nil {
			return err
		}
		spec, err := p.parseWindowSpec()
		if err != nil {
			return err
		}
		sel.Window = append(sel.Window, WindowDef{Name: name, Spec: spec})
		if p.acceptSym(",") {
			continue
		}
		break
	}
	return nil
}

// ---- FROM / table references ----

func (p *parser) parseTableRefs() (TableExpr, error) {
	left, err := p.parseTableFactor()
	if err != nil {
		return nil, err
	}
	for {
		if p.acceptSym(",") {
			right, err := p.parseTableFactor()
			if err != nil {
				return nil, err
			}
			left = &JoinedTable{Left: left, Right: right, JoinType: "COMMA"}
			continue
		}
		jt, natural, ok, err := p.peekJoinType()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		p.consumeJoinType()
		right, err := p.parseTableFactor()
		if err != nil {
			return nil, err
		}
		j := &JoinedTable{Left: left, Right: right, JoinType: jt, Natural: natural}
		hasCond := false
		if p.acceptKW("ON") {
			if natural {
				return nil, p.errf("NATURAL JOIN cannot have an ON clause")
			}
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			j.On = e
			hasCond = true
		} else if p.acceptKW("USING") {
			if natural {
				return nil, p.errf("NATURAL JOIN cannot have a USING clause")
			}
			if jt == "STRAIGHT_JOIN" {
				return nil, p.errf("STRAIGHT_JOIN cannot have a USING clause")
			}
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			for {
				c, err := p.expectIdent()
				if err != nil {
					return nil, err
				}
				j.Using = append(j.Using, c)
				if p.acceptSym(",") {
					continue
				}
				break
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			hasCond = true
		}
		if (jt == "LEFT JOIN" || jt == "RIGHT JOIN") && !hasCond {
			return nil, p.errf("%s requires ON or USING", jt)
		}
		left = j
	}
	return left, nil
}

// peekJoinType checks for a join keyword sequence and returns its normalized type.
func (p *parser) peekJoinType() (string, bool, bool, error) {
	if p.isKW("JOIN") {
		return "JOIN", false, true, nil
	}
	if p.isKW("INNER") {
		if p.peek(1).Kind == tokIdent && strings.EqualFold(p.peek(1).Text, "JOIN") {
			return "INNER JOIN", false, true, nil
		}
		return "", false, false, p.errf("expected JOIN after INNER")
	}
	if p.isKW("CROSS") {
		if p.peek(1).Kind == tokIdent && strings.EqualFold(p.peek(1).Text, "JOIN") {
			return "CROSS JOIN", false, true, nil
		}
		return "", false, false, p.errf("expected JOIN after CROSS")
	}
	if p.isKW("STRAIGHT_JOIN") {
		return "STRAIGHT_JOIN", false, true, nil
	}
	if p.isKW("LEFT") || p.isKW("RIGHT") {
		base := upper(p.cur().Text)
		off := 1
		if p.peek(off).Kind == tokIdent && strings.EqualFold(p.peek(off).Text, "OUTER") {
			off++
		}
		if p.peek(off).Kind == tokIdent && strings.EqualFold(p.peek(off).Text, "JOIN") {
			return base + " JOIN", false, true, nil
		}
		return "", false, false, p.errf("expected JOIN after %s", base)
	}
	if p.isKW("NATURAL") {
		off := 1
		t := ""
		if p.peek(off).Kind == tokIdent && (strings.EqualFold(p.peek(off).Text, "LEFT") || strings.EqualFold(p.peek(off).Text, "RIGHT")) {
			t = upper(p.peek(off).Text)
			off++
			if p.peek(off).Kind == tokIdent && strings.EqualFold(p.peek(off).Text, "OUTER") {
				off++
			}
		}
		if p.peek(off).Kind == tokIdent && strings.EqualFold(p.peek(off).Text, "JOIN") {
			if t != "" {
				return "NATURAL " + t + " JOIN", true, true, nil
			}
			return "NATURAL JOIN", true, true, nil
		}
		return "", false, false, p.errf("expected JOIN after NATURAL")
	}
	return "", false, false, nil
}

func (p *parser) consumeJoinType() {
	// Reuse peekJoinType's shape to consume tokens.
	if p.acceptKW("JOIN") {
		return
	}
	if p.acceptKW("STRAIGHT_JOIN") {
		return
	}
	if p.acceptKW("INNER") || p.acceptKW("CROSS") {
		p.acceptKW("JOIN")
		return
	}
	if p.acceptKW("NATURAL") {
		if p.acceptKW("LEFT") || p.acceptKW("RIGHT") {
			p.acceptKW("OUTER")
		}
		p.acceptKW("JOIN")
		return
	}
	if p.acceptKW("LEFT") || p.acceptKW("RIGHT") {
		p.acceptKW("OUTER")
		p.acceptKW("JOIN")
	}
}

func (p *parser) parseTableFactor() (TableExpr, error) {
	if p.acceptKW("LATERAL") {
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		q, err := p.parseQueryExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		alias, hasAlias, cols, err := p.parseTableAlias()
		if err != nil {
			return nil, err
		}
		return &DerivedTable{Query: q, Alias: alias, HasAlias: hasAlias, ColumnAliases: cols, Lateral: true}, nil
	}
	if p.acceptSym("(") {
		if p.startsQueryExpr() {
			q, err := p.parseQueryExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			alias, hasAlias, cols, err := p.parseTableAlias()
			if err != nil {
				return nil, err
			}
			return &DerivedTable{Query: q, Alias: alias, HasAlias: hasAlias, ColumnAliases: cols}, nil
		}
		inner, err := p.parseTableRefs()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return inner, nil
	}
	if p.isKW("JSON_TABLE") && p.peek(1).Kind == tokSymbol && p.peek(1).Text == "(" {
		p.advance()
		p.advance()
		rawBody, err := p.consumeBalancedParensText(true)
		if err != nil {
			return nil, err
		}
		alias, hasAlias, cols, err := p.parseTableAlias()
		if err != nil {
			return nil, err
		}
		return &TableFunction{Name: "JSON_TABLE", RawBody: rawBody, Alias: alias, HasAlias: hasAlias, ColumnAliases: cols}, nil
	}
	parts, err := p.parseTableNameParts()
	if err != nil {
		return nil, err
	}
	tn := &TableName{Name: parts[len(parts)-1], Qualifiers: parts[:len(parts)-1]}
	if p.acceptKW("PARTITION") {
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		for {
			id, err := p.expectAnyIdent()
			if err != nil {
				return nil, err
			}
			tn.Partitions = append(tn.Partitions, id)
			if p.acceptSym(",") {
				continue
			}
			break
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	alias, hasAlias, cols, err := p.parseTableAlias()
	if err != nil {
		return nil, err
	}
	tn.Alias, tn.HasAlias, tn.ColumnAliases = alias, hasAlias, cols
	if err := p.parseTableHints(tn); err != nil {
		return nil, err
	}
	return tn, nil
}

func (p *parser) parseTableNameParts() ([]string, error) {
	if p.isKW("DUAL") {
		p.advance()
		return []string{"dual"}, nil
	}
	parts, err := p.parseQualifiedName(false)
	if err != nil {
		return nil, err
	}
	return parts, nil
}

func (p *parser) parseTableAlias() (string, bool, []string, error) {
	var alias string
	hasAlias := false
	var cols []string
	if p.acceptKW("AS") {
		name, err := p.parseAliasName()
		if err != nil {
			return "", false, nil, err
		}
		alias = name
		hasAlias = true
	} else {
		t := p.cur()
		if t.Kind == tokIdent && !isClauseWord(t.Text) && (t.Quoted || !isReservedKeyword(t.Text)) {
			alias = p.advance().Text
			hasAlias = true
		} else if t.Kind == tokString {
			alias = p.advance().Text
			hasAlias = true
		}
	}
	if hasAlias && p.acceptSym("(") {
		if !p.isSym(")") {
			for {
				c, err := p.parseAliasName()
				if err != nil {
					return "", false, nil, err
				}
				cols = append(cols, c)
				if p.acceptSym(",") {
					continue
				}
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return "", false, nil, err
		}
	}
	return alias, hasAlias, cols, nil
}

func (p *parser) parseTableHints(tn *TableName) error {
	for {
		if p.isAnyKW("USE", "IGNORE", "FORCE") {
			nxt := p.peek(1)
			if nxt.Kind == tokIdent && !nxt.Quoted && (strings.EqualFold(nxt.Text, "INDEX") || strings.EqualFold(nxt.Text, "KEY")) {
				p.advance()
				p.advance()
				tn.IndexHints = true
				action := upper(p.toks[p.pos-2].Text)
				scope := ""
				if p.acceptKW("FOR") {
					switch {
					case p.acceptKW("JOIN"):
						scope = "JOIN"
					case p.acceptKW("ORDER"):
						if err := p.expectKW("BY"); err != nil {
							return err
						}
						scope = "ORDER BY"
					case p.acceptKW("GROUP"):
						if err := p.expectKW("BY"); err != nil {
							return err
						}
						scope = "GROUP BY"
					default:
						return p.errf("expected JOIN, ORDER BY, or GROUP BY after FOR")
					}
				}
				if err := p.expectSym("("); err != nil {
					return err
				}
				var names []string
				if !p.isSym(")") {
					for {
						nm, err := p.expectAnyIdent()
						if err != nil {
							return err
						}
						names = append(names, nm)
						if !p.acceptSym(",") {
							break
						}
					}
				}
				if err := p.expectSym(")"); err != nil {
					return err
				}
				tn.Hints = append(tn.Hints, IndexHint{Action: action, Scope: scope, Indexes: names})
				continue
			}
			if nxt.Kind == tokIdent && !nxt.Quoted && strings.EqualFold(nxt.Text, "VINDEX") {
				curUp := upper(p.cur().Text)
				if curUp == "USE" || curUp == "IGNORE" {
					p.advance()
					p.advance()
					tn.VindexHints = true
					if err := p.expectSym("("); err != nil {
						return err
					}
					if !p.isSym(")") {
						for {
							if _, err := p.expectAnyIdent(); err != nil {
								return err
							}
							if !p.acceptSym(",") {
								break
							}
						}
					}
					if err := p.expectSym(")"); err != nil {
						return err
					}
					continue
				}
			}
		}
		break
	}
	return nil
}

// isClauseWord returns true for SQL clause/join words that cannot be bare aliases.
func isClauseWord(s string) bool {
	switch upper(s) {
	case "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "INTO", "FOR", "LOCK", "UNION", "INTERSECT", "EXCEPT", "ON", "USING", "JOIN", "INNER", "LEFT", "RIGHT", "CROSS", "NATURAL", "STRAIGHT_JOIN", "SET", "VALUES", "SELECT", "PARTITION", "OVER", "ASC", "DESC", "BY", "AND", "OR", "XOR", "WHEN", "THEN", "ELSE", "END", "AS", "OF", "SKIP", "NOWAIT", "WITH", "USE", "IGNORE", "FORCE", "VINDEX", "INDEX", "KEY":
		return true
	}
	return false
}

// ---- legacy projection for the v0 executor ----

func exprV0Supported(e Expr) bool {
	switch x := e.(type) {
	case nil:
		return true
	case *Literal, *Placeholder:
		return true
	case *ColumnRef:
		return len(x.Qualifiers) == 0
	case *BinaryExpr:
		switch x.Op {
		case "AND", "OR", "=", "!=", "<", "<=", ">", ">=", "+", "-", "*", "/", "%":
			return exprV0Supported(x.Left) && exprV0Supported(x.Right)
		}
		return false
	case *UnaryExpr:
		if x.Op == "-" || x.Op == "NOT" || x.Op == "+" {
			return exprV0Supported(x.X)
		}
		return false
	case *BetweenExpr:
		if x.Not {
			return false
		}
		return exprV0Supported(x.X) && exprV0Supported(x.Low) && exprV0Supported(x.High)
	case *InExpr:
		if x.Not || x.Query != nil {
			return false
		}
		if !exprV0Supported(x.X) {
			return false
		}
		for _, it := range x.List {
			if !exprV0Supported(it) {
				return false
			}
		}
		return true
	case *IsNullExpr:
		if x.What != "" && x.What != "NULL" {
			return false
		}
		return exprV0Supported(x.X)
	}
	return false
}

func intLiteralVal(e Expr) (int64, bool) {
	lit, ok := e.(*Literal)
	if !ok {
		return 0, false
	}
	switch v := lit.Value.(type) {
	case int64:
		if v < 0 {
			return 0, false
		}
		return v, true
	}
	return 0, false
}

func finalizeSelect(sel *Select) {
	if sel == nil {
		return
	}
	if sel.Unsupported == "values statement" {
		return
	}
	unsupported := ""
	set := func(reason string) {
		if unsupported == "" {
			unsupported = reason
		}
	}
	for _, m := range sel.Modifiers {
		if m != "ALL" {
			set("SELECT " + m + " outside v0 executor")
		}
	}
	if sel.With != nil {
		set("WITH clause outside v0 executor")
	}
	if len(sel.Unions) > 0 {
		set("set operation outside v0 executor")
	}
	if len(sel.GroupBy) > 0 || sel.Having != nil || sel.WithRollup {
		set("GROUP BY/HAVING outside v0 executor")
	}
	if len(sel.Window) > 0 {
		set("WINDOW clause outside v0 executor")
	}
	if sel.Lock != "" {
		set("locking clause outside v0 executor")
	}
	// FROM and table
	if sel.NoFrom || sel.From == nil {
		set("SELECT without FROM outside v0 executor")
	} else if tn, ok := sel.From.(*TableName); ok && len(tn.Qualifiers) == 0 && !tn.HasAlias && len(tn.ColumnAliases) == 0 && len(tn.Partitions) == 0 && !tn.VindexHints && !strings.EqualFold(tn.Name, "dual") {
		sel.Table = tn.Name
	} else {
		set("complex FROM/joins outside v0 executor")
	}
	// Select items
	if len(sel.Items) == 1 {
		it := sel.Items[0]
		if it.Star && len(it.Qualifiers) == 0 && !it.HasAlias {
			sel.Star = true
		} else if !it.HasAlias {
			if fc, ok := it.Expr.(*FuncCall); ok && strings.EqualFold(fc.Name, "COUNT") && fc.Star && !fc.Distinct && len(fc.Args) == 0 && fc.Over == nil && len(fc.Qualifiers) == 0 {
				sel.CountStar = true
			} else if cr, ok := it.Expr.(*ColumnRef); ok && len(cr.Qualifiers) == 0 {
				sel.Columns = []string{cr.Name}
			} else {
				set("select expressions/functions outside v0 executor")
			}
		} else {
			set("select expression aliases outside v0 executor")
		}
	} else {
		for _, it := range sel.Items {
			if it.Star || it.HasAlias || it.Expr == nil {
				set("complex select list outside v0 executor")
				break
			}
			cr, ok := it.Expr.(*ColumnRef)
			if !ok || len(cr.Qualifiers) > 0 {
				set("select expressions/functions outside v0 executor")
				break
			}
			sel.Columns = append(sel.Columns, cr.Name)
		}
	}
	// WHERE
	if sel.Where != nil && !exprV0Supported(sel.Where) {
		set("WHERE expression outside v0 executor")
	}
	// ORDER BY
	for _, o := range sel.OrderBy {
		if o.Column == "" {
			set("ORDER BY expression outside v0 executor")
			break
		}
	}
	// LIMIT / OFFSET
	if sel.LimitExpr != nil {
		if v, ok := intLiteralVal(sel.LimitExpr); ok {
			sel.Limit = &v
		} else {
			set("LIMIT expression outside v0 executor")
		}
	}
	if sel.OffsetExpr != nil {
		if v, ok := intLiteralVal(sel.OffsetExpr); ok {
			sel.Offset = &v
		} else {
			set("OFFSET expression outside v0 executor")
		}
	}
	if unsupported != "" && sel.Unsupported == "" {
		sel.Unsupported = unsupported
	}
}
