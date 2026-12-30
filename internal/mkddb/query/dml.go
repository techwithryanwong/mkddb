package query

import "strings"

func (p *parser) parseInsert(replace bool) (*Insert, error) {
	p.advance() // INSERT / REPLACE
	in := &Insert{Replace: replace}
	for {
		if p.acceptKW("LOW_PRIORITY") || p.acceptKW("DELAYED") || p.acceptKW("HIGH_PRIORITY") {
			continue
		}
		if p.acceptKW("IGNORE") {
			in.Ignore = true
			continue
		}
		break
	}
	p.acceptKW("INTO")
	parts, err := p.parseQualifiedName(false)
	if err != nil {
		return nil, err
	}
	in.Table = parts[len(parts)-1]
	if len(parts) > 1 {
		in.Qualified = parts[:len(parts)-1]
		in.Unsupported = "qualified INSERT table outside v0 executor"
	}
	if p.acceptKW("PARTITION") {
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		for {
			id, err := p.expectAnyIdent()
			if err != nil {
				return nil, err
			}
			in.Partition = append(in.Partition, id)
			if !p.acceptSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		in.Unsupported = "PARTITION in INSERT outside v0 executor"
	}
	// Column list (but not a parenthesized query source).
	if p.isSym("(") && !p.startsQueryExpr() {
		p.advance()
		in.HasColumnList = true
		if !p.isSym(")") {
			for {
				cparts, err := p.parseQualifiedName(false)
				if err != nil {
					return nil, err
				}
				if len(cparts) > 1 {
					in.Columns = append(in.Columns, strings.Join(cparts, "."))
					in.Unsupported = "qualified INSERT columns outside v0 executor"
				} else {
					in.Columns = append(in.Columns, cparts[0])
				}
				if !p.acceptSym(",") {
					break
				}
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		if len(in.Columns) == 0 {
			in.Unsupported = "empty INSERT column list outside v0 executor"
		}
	}
	// Source: VALUES / SET / SELECT / (query) / WITH
	switch {
	case p.isKW("VALUES") || p.isKW("VALUE"):
		p.advance()
		firstStyle := ""
		for {
			style := ""
			if p.isKW("ROW") && p.peek(1).Kind == tokSymbol && p.peek(1).Text == "(" {
				p.advance()
				if err := p.expectSym("("); err != nil {
					return nil, err
				}
				style = "ROW"
			} else if p.acceptSym("(") {
				style = "PAREN"
			} else {
				return nil, p.errf("expected '(' or ROW(...) in VALUES list")
			}
			if firstStyle == "" {
				firstStyle = style
			} else if style != firstStyle {
				return nil, p.errf("cannot mix ROW(...) and parenthesized row values")
			}
			if style == "PAREN" && p.startsQueryExpr() {
				return nil, p.errf("SELECT subquery is not allowed as a VALUES row expression")
			}
			var row []Expr
			if !p.isSym(")") {
				for {
					e, err := p.parseExpr()
					if err != nil {
						return nil, err
					}
					row = append(row, e)
					if !p.acceptSym(",") {
						break
					}
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			if len(row) == 0 {
				in.Unsupported = "empty VALUES row outside v0 executor"
			}
			in.Rows = append(in.Rows, row)
			if !p.acceptSym(",") {
				break
			}
		}
		if firstStyle == "ROW" {
			in.RowStyle = "ROW"
			if in.Unsupported == "" {
				in.Unsupported = "INSERT VALUES ROW(...) outside v0 executor"
			}
		} else {
			in.RowStyle = "PAREN"
		}
	case p.acceptKW("SET"):
		assigns, err := p.parseAssignmentList()
		if err != nil {
			return nil, err
		}
		in.SetAssignments = assigns
		if in.Unsupported == "" {
			in.Unsupported = "INSERT ... SET outside v0 executor"
		}
	case p.isKW("SELECT") || p.isKW("WITH") || (p.isSym("(") && p.startsQueryExpr()):
		q, err := p.parseQueryExpr()
		if err != nil {
			return nil, err
		}
		in.SelectQuery = q
		if in.Unsupported == "" {
			in.Unsupported = "INSERT ... SELECT outside v0 executor"
		}
	default:
		return nil, p.errf("INSERT requires VALUES, SET, or SELECT")
	}
	// Optional AS alias [(col, ...)] after VALUES/SET (MySQL 8.0.19+).
	if p.acceptKW("AS") {
		alias, err := p.parseAliasName()
		if err != nil {
			return nil, err
		}
		in.Alias = alias
		in.HasAlias = true
		if p.acceptSym("(") {
			for {
				c, err := p.parseAliasName()
				if err != nil {
					return nil, err
				}
				in.AliasColumns = append(in.AliasColumns, c)
				if !p.acceptSym(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
		}
		if in.Unsupported == "" {
			in.Unsupported = "INSERT alias outside v0 executor"
		}
	}
	if p.acceptKW("ON") {
		if err := p.expectKW("DUPLICATE"); err != nil {
			return nil, err
		}
		if err := p.expectKW("KEY"); err != nil {
			return nil, err
		}
		if err := p.expectKW("UPDATE"); err != nil {
			return nil, err
		}
		p.allowValuesFunc = true
		assigns, err := p.parseAssignmentList()
		p.allowValuesFunc = false
		if err != nil {
			return nil, err
		}
		in.OnDuplicate = assigns
		if in.Unsupported == "" {
			in.Unsupported = "ON DUPLICATE KEY UPDATE outside v0 executor"
		}
	}
	return in, nil
}

func (p *parser) parseAssignmentList() ([]Assignment, error) {
	var out []Assignment
	for {
		a, err := p.parseAssignment()
		if err != nil {
			return nil, err
		}
		out = append(out, a)
		if p.acceptSym(",") {
			continue
		}
		break
	}
	return out, nil
}

func (p *parser) parseAssignment() (Assignment, error) {
	var a Assignment
	parts, err := p.parseQualifiedName(false)
	if err != nil {
		return a, err
	}
	a.Column = parts[len(parts)-1]
	if len(parts) > 1 {
		a.Qualifiers = parts[:len(parts)-1]
	}
	if err := p.expectSym("="); err != nil {
		return a, err
	}
	e, err := p.parseExpr()
	if err != nil {
		return a, err
	}
	a.Expr = e
	return a, nil
}

func simpleTableFromExpr(e TableExpr) (*TableName, bool) {
	tn, ok := e.(*TableName)
	if !ok {
		return nil, false
	}
	if len(tn.Qualifiers) != 0 || tn.HasAlias || len(tn.ColumnAliases) != 0 || len(tn.Partitions) != 0 || tn.IndexHints || tn.VindexHints {
		return nil, false
	}
	if strings.EqualFold(tn.Name, "dual") {
		return nil, false
	}
	return tn, true
}

func (p *parser) parseUpdate() (*Update, error) {
	p.advance() // UPDATE
	for p.acceptKW("LOW_PRIORITY") || p.acceptKW("IGNORE") {
	}
	trefs, err := p.parseTableRefs()
	if err != nil {
		return nil, err
	}
	up := &Update{From: trefs}
	if tn, ok := simpleTableFromExpr(trefs); ok {
		up.Table = tn.Name
	} else {
		up.Unsupported = "UPDATE table refs/joins/aliases outside v0 executor"
	}
	if _, ok := trefs.(*TableName); !ok {
		up.HasJoins = true
	}
	if j, ok := trefs.(*JoinedTable); ok && j.JoinType == "COMMA" {
		up.MultiTable = true
	}
	if err := p.expectKW("SET"); err != nil {
		return nil, err
	}
	assigns, err := p.parseAssignmentList()
	if err != nil {
		return nil, err
	}
	for _, a := range assigns {
		if len(a.Qualifiers) > 0 && up.Unsupported == "" {
			up.Unsupported = "qualified UPDATE assignment outside v0 executor"
		}
		if a.Expr != nil && !exprV0SupportedForAssign(a.Expr) && up.Unsupported == "" {
			up.Unsupported = "UPDATE assignment expression outside v0 executor"
		}
	}
	up.Assignments = assigns
	if p.acceptKW("WHERE") {
		w, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		up.Where = w
		if !exprV0Supported(w) && up.Unsupported == "" {
			up.Unsupported = "WHERE expression outside v0 executor"
		}
	}
	if p.acceptKW("ORDER") {
		if err := p.expectKW("BY"); err != nil {
			return nil, err
		}
		ob, err := p.parseOrderByList()
		if err != nil {
			return nil, err
		}
		up.OrderBy = ob
		if up.Unsupported == "" {
			up.Unsupported = "ORDER BY in UPDATE outside v0 executor"
		}
	}
	if p.acceptKW("LIMIT") {
		lim, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		up.Limit = lim
		if up.Unsupported == "" {
			up.Unsupported = "LIMIT in UPDATE outside v0 executor"
		}
	}
	return up, nil
}

func exprV0SupportedForAssign(e Expr) bool {
	// UPDATE SET RHS in v0 executor supports existing expression nodes.
	return exprV0Supported(e)
}

func (p *parser) parseDelete() (*Delete, error) {
	p.advance() // DELETE
	for p.acceptKW("LOW_PRIORITY") || p.acceptKW("QUICK") || p.acceptKW("IGNORE") {
	}
	del := &Delete{}
	if p.isKW("FROM") {
		p.advance()
		trefs, err := p.parseTableRefs()
		if err != nil {
			return nil, err
		}
		del.FromTables = trefs
		if _, ok := trefs.(*JoinedTable); ok {
			del.MultiTable = true
			del.HasJoins = true
		}
		if p.acceptKW("USING") {
			del.Using = true
			del.UsingTarget = del.FromTables
			del.MultiTable = true
			usingRefs, err := p.parseTableRefs()
			if err != nil {
				return nil, err
			}
			del.FromTables = usingRefs
		}
	} else {
		// Multi-table DELETE target list before FROM.
		for {
			target, err := p.parseDeleteTarget()
			if err != nil {
				return nil, err
			}
			del.Targets = append(del.Targets, target)
			if !p.acceptSym(",") {
				break
			}
		}
		if err := p.expectKW("FROM"); err != nil {
			return nil, err
		}
		trefs, err := p.parseTableRefs()
		if err != nil {
			return nil, err
		}
		del.FromTables = trefs
		del.MultiTable = true
		if _, ok := trefs.(*JoinedTable); ok {
			del.HasJoins = true
		}
		if p.acceptKW("USING") {
			del.Using = true
			del.UsingTarget = del.FromTables
			usingRefs, err := p.parseTableRefs()
			if err != nil {
				return nil, err
			}
			del.FromTables = usingRefs
		}
	}
	// Legacy simple DELETE FROM t.
	if !del.MultiTable && len(del.Targets) == 0 {
		if tn, ok := simpleTableFromExpr(del.FromTables); ok {
			del.Table = tn.Name
		} else {
			del.Unsupported = "DELETE table refs/partitions/aliases outside v0 executor"
		}
	} else {
		del.Unsupported = "multi-table DELETE outside v0 executor"
	}
	if p.acceptKW("WHERE") {
		w, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		del.Where = w
		if !exprV0Supported(w) && del.Unsupported == "" {
			del.Unsupported = "WHERE expression outside v0 executor"
		}
	}
	if p.acceptKW("ORDER") {
		if err := p.expectKW("BY"); err != nil {
			return nil, err
		}
		ob, err := p.parseOrderByList()
		if err != nil {
			return nil, err
		}
		del.OrderBy = ob
		if del.Unsupported == "" {
			del.Unsupported = "ORDER BY in DELETE outside v0 executor"
		}
	}
	if p.acceptKW("LIMIT") {
		lim, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		del.Limit = lim
		if del.Unsupported == "" {
			del.Unsupported = "LIMIT in DELETE outside v0 executor"
		}
	}
	return del, nil
}

func (p *parser) parseDeleteTarget() (string, error) {
	var parts []string
	for {
		t := p.cur()
		if t.Kind != tokIdent {
			return "", p.errf("expected DELETE target")
		}
		if !t.Quoted && isReservedKeyword(t.Text) {
			return "", p.errf("reserved keyword %q cannot be DELETE target", t.Text)
		}
		p.advance()
		parts = append(parts, t.Text)
		if !p.acceptSym(".") {
			break
		}
		if p.acceptSym("*") {
			parts = append(parts, "*")
			break
		}
	}
	if len(parts) >= 2 && parts[len(parts)-1] == "*" {
		return strings.Join(parts[:len(parts)-1], ".") + ".*", nil
	}
	return strings.Join(parts, "."), nil
}
