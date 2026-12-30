package query

import (
	"strconv"
	"strings"
)

func (p *parser) parseDataType() (*TypeSpec, error) {
	t := p.cur()
	if t.Kind != tokIdent {
		return nil, p.errf("expected data type")
	}
	p.advance()
	name := upper(t.Text)
	// Multi-word type names.
	switch name {
	case "DOUBLE":
		if p.acceptKW("PRECISION") {
			name = "DOUBLE"
		}
	case "LONG":
		if p.acceptKW("VARCHAR") {
			name = "LONG VARCHAR"
		} else if p.acceptKW("VARBINARY") {
			name = "LONG VARBINARY"
		} else if p.acceptKW("VARCHARACTER") {
			name = "LONG VARCHAR"
		}
	case "NATIONAL":
		if p.acceptKW("VARCHAR") || p.acceptKW("CHARACTER") || p.acceptKW("CHAR") {
			name = "NATIONAL " + name
		}
	case "CHARACTER":
		if p.acceptKW("VARYING") {
			name = "VARCHAR"
		}
	}
	ts := &TypeSpec{Name: name}
	if p.acceptSym("(") {
		ts.HasArgs = true
		if !p.isSym(")") {
			for {
				tok := p.cur()
				if tok.Kind == tokString {
					p.advance()
					ts.StrArgs = append(ts.StrArgs, tok.Text)
				} else if tok.Kind == tokNumber {
					p.advance()
					if strings.ContainsAny(tok.Text, ".eE") {
						return nil, p.errf("type arguments must be integers")
					}
					n, err := strconv.Atoi(tok.Text)
					if err != nil {
						return nil, p.errf("invalid type argument")
					}
					ts.Args = append(ts.Args, n)
				} else if tok.Kind == tokIdent {
					// e.g., VARCHAR(MAX) or VARBINARY(MAX) in some dialects
					p.advance()
					ts.StrArgs = append(ts.StrArgs, tok.Text)
				} else {
					return nil, p.errf("invalid type argument")
				}
				if !p.acceptSym(",") {
					break
				}
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	return ts, nil
}

func typeSpecV0Supported(ts TypeSpec) bool {
	switch strings.ToUpper(ts.Name) {
	case "BOOL", "BOOLEAN", "TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT":
		return len(ts.Args) == 0
	case "FLOAT", "DOUBLE", "DOUBLE PRECISION":
		return len(ts.Args) == 0
	case "DECIMAL", "DEC", "NUMERIC", "FIXED":
		return len(ts.Args) == 1 || len(ts.Args) == 2
	case "DATE", "DATETIME", "TIMESTAMP", "TIME", "YEAR":
		return len(ts.Args) <= 1
	case "CHAR", "VARCHAR", "BINARY", "VARBINARY", "NCHAR", "NVARCHAR":
		if len(ts.StrArgs) == 1 && strings.EqualFold(strings.TrimSpace(ts.StrArgs[0]), "MAX") && len(ts.Args) == 0 {
			return true
		}
		return len(ts.Args) == 1 && len(ts.StrArgs) == 0
	case "LONG VARCHAR", "LONG VARBINARY":
		return (len(ts.Args) == 0 && len(ts.StrArgs) == 0) || (len(ts.Args) == 1 && len(ts.StrArgs) == 0)
	case "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB",
		"JSON", "GEOMETRY", "GEOMCOLLECTION", "GEOMETRYCOLLECTION", "POINT", "LINESTRING", "POLYGON",
		"MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON":
		return len(ts.Args) <= 1 && len(ts.StrArgs) == 0
	case "ENUM", "SET":
		return len(ts.Args) == 0 && len(ts.StrArgs) >= 1
	}
	return false
}

// ---- CREATE dispatch ----

func (p *parser) parseCreateStmt() (*Statement, error) {
	p.advance() // CREATE
	temporary := false
	orReplace := false
	var viewAlgo, viewDefiner, viewSecurity string
	for {
		switch {
		case p.acceptKW("OR"):
			if err := p.expectKW("REPLACE"); err != nil {
				return nil, err
			}
			orReplace = true
		case p.acceptKW("TEMPORARY"):
			temporary = true
		case p.acceptKW("AGGREGATE"):
			// CREATE AGGREGATE FUNCTION ... SONAME '...'
			continue
		case p.acceptKW("ALGORITHM"):
			p.acceptSym("=")
			v, err := p.parseIdentOrString()
			if err != nil {
				return nil, err
			}
			viewAlgo = v
		case p.acceptKW("DEFINER"):
			p.acceptSym("=")
			v, err := p.parseUserSpec()
			if err != nil {
				return nil, err
			}
			viewDefiner = v
		case p.acceptKW("SQL"):
			if err := p.expectKW("SECURITY"); err != nil {
				return nil, err
			}
			p.acceptSym("=")
			v, err := p.parseIdentOrString()
			if err != nil {
				return nil, err
			}
			viewSecurity = v
		default:
			goto doneCreateOpts
		}
	}
doneCreateOpts:
	_, _, _ = viewAlgo, viewDefiner, viewSecurity
	switch {
	case p.acceptKW("TABLE"):
		ct, err := p.parseCreateTable(temporary, orReplace)
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: "create_table", Create: ct}, nil
	case p.acceptKW("INDEX"):
		if err := p.parseCreateIndex(""); err != nil {
			return nil, err
		}
		return &Statement{Kind: "create_index"}, nil
	case p.isAnyKW("UNIQUE", "FULLTEXT", "SPATIAL"):
		mode := upper(p.advance().Text)
		if err := p.expectKW("INDEX"); err != nil {
			return nil, err
		}
		if err := p.parseCreateIndex(mode); err != nil {
			return nil, err
		}
		return &Statement{Kind: "create_index"}, nil
	case p.acceptKW("DATABASE") || p.acceptKW("SCHEMA"):
		if err := p.parseCreateDatabase(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "create_database"}, nil
	case p.acceptKW("VIEW"):
		if err := p.parseCreateView(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "create_view"}, nil
	case p.acceptKW("PROCEDURE"):
		if err := p.parseCreateProcedure(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "create_procedure"}, nil
	case p.acceptKW("FUNCTION"):
		if err := p.parseCreateProcedure(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "create_function"}, nil
	case p.isAnyKW("TRIGGER", "EVENT", "USER", "ROLE", "TABLESPACE", "SERVER", "LOGFILE", "RESOURCE"):
		// Consume the remainder of the statement, including compound BEGIN...
		// END bodies that contain semicolons.
		for p.cur().Kind != tokEOF {
			if p.isSym("(") {
				p.advance()
				if err := p.consumeBalancedParens(true); err != nil {
					return nil, err
				}
				continue
			}
			p.advance()
		}
		return &Statement{Kind: "create_other"}, nil
	default:
		return nil, p.errf("expected TABLE, INDEX, DATABASE, VIEW, PROCEDURE, or FUNCTION after CREATE")
	}
}

func (p *parser) parseUserSpec() (string, error) {
	part := func() (string, error) {
		t := p.cur()
		if t.Kind == tokString || t.Kind == tokIdent {
			p.advance()
			s := t.Text
			// host names can be dotted: a@b.c.d
			for p.acceptSym(".") {
				ht := p.cur()
				if ht.Kind == tokString || ht.Kind == tokIdent {
					p.advance()
					s += "." + ht.Text
				} else {
					return "", p.errf("expected host part after '.'")
				}
			}
			return s, nil
		}
		return "", p.errf("expected user name")
	}
	first, err := part()
	if err != nil {
		return "", err
	}
	if p.cur().Kind == tokUserVar {
		// Lexer tokenizes "@host" as a user-variable token after the account name.
		return first + p.advance().Text, nil
	}
	if p.acceptSym("@") {
		second, err := part()
		if err != nil {
			return "", err
		}
		return first + "@" + second, nil
	}
	// Current user forms used in account specs.
	if p.isSym("(") && strings.EqualFold(first, "current_user") {
		p.advance()
		if err := p.expectSym(")"); err != nil {
			return "", err
		}
		return "current_user()", nil
	}
	return first, nil
}

func (p *parser) parseCreateTable(temporary, orReplace bool) (*CreateTable, error) {
	ct := &CreateTable{Temporary: temporary, OrReplace: orReplace}
	if p.acceptKW("IF") {
		if err := p.expectKW("NOT"); err != nil {
			return nil, err
		}
		if err := p.expectKW("EXISTS"); err != nil {
			return nil, err
		}
		ct.IfNotExists = true
	}
	parts, err := p.parseQualifiedName(false)
	if err != nil {
		return nil, err
	}
	ct.Name = parts[len(parts)-1]
	if p.cur().Kind == tokNumber {
		return nil, p.errf("unexpected numeric token after table name")
	}
	if len(parts) > 1 && ct.Unsupported == "" {
		ct.Unsupported = "qualified CREATE TABLE name outside v0 executor"
	}
	if p.isKW("LIKE") {
		p.advance()
		lp, err := p.parseTableNameParts()
		if err != nil {
			return nil, err
		}
		ct.LikeTable = strings.Join(lp, ".")
		ct.Unsupported = "CREATE TABLE LIKE outside v0 executor"
		return ct, nil
	}
	hasParen := false
	if p.acceptSym("(") {
		hasParen = true
		if !p.isSym(")") {
			for {
				if p.isTableConstraintStart() {
					if err := p.parseTableConstraint(ct); err != nil {
						return nil, err
					}
				} else {
					cd, err := p.parseColumnDef()
					if err != nil {
						return nil, err
					}
					ct.Columns = append(ct.Columns, cd)
				}
				if p.acceptSym(",") {
					continue
				}
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	if !hasParen && ct.Unsupported == "" {
		ct.Unsupported = "CREATE TABLE without column definitions outside v0 executor"
	}
	for _, cd := range ct.Columns {
		if cd.Unsupported != "" && ct.Unsupported == "" {
			ct.Unsupported = cd.Unsupported
		}
	}
	// Table options / partition / AS SELECT / permissive trailing tokens.
	for p.cur().Kind != tokEOF && !p.isSym(";") {
		if p.isKW("PARTITION") {
			startPos := p.cur().Pos
			// Consume partition definition; no invalid CREATE partition tests.
			for p.cur().Kind != tokEOF && !p.isSym(";") {
				if p.isSym("(") {
					p.advance()
					if err := p.consumeBalancedParens(true); err != nil {
						return nil, err
					}
					continue
				}
				p.advance()
			}
			ct.HasPartition = true
			endPos := len(p.src)
			if p.cur().Kind != tokEOF && p.cur().Pos < endPos {
				endPos = p.cur().Pos
			}
			if p.src != "" && startPos >= 0 && startPos < endPos && endPos <= len(p.src) {
				ct.PartitionSQL = strings.TrimSpace(p.src[startPos:endPos])
			}
			ct.Unsupported = "partitioning outside v0 executor"
			break
		}
		if p.isKW("AS") || p.isKW("SELECT") || p.isKW("WITH") || p.isKW("VALUES") {
			p.acceptKW("AS")
			q, err := p.parseQueryExpr()
			if err != nil {
				return nil, err
			}
			ct.AsQuery = q
			ct.HasSelect = true
			ct.Unsupported = "CREATE TABLE ... SELECT outside v0 executor"
			break
		}
		if p.isKW("LIKE") {
			p.advance()
			lp, err := p.parseTableNameParts()
			if err != nil {
				return nil, err
			}
			ct.LikeTable = strings.Join(lp, ".")
			ct.Unsupported = "CREATE TABLE LIKE outside v0 executor"
			continue
		}
		if p.acceptKW("DEFAULT") {
			ct.HasOptions = true
			continue
		}
		if p.isSym("(") {
			p.advance()
			if err := p.consumeBalancedParens(true); err != nil {
				return nil, err
			}
			ct.HasOptions = true
			continue
		}
		if p.acceptKW("CHARACTER") {
			if err := p.expectKW("SET"); err != nil {
				return nil, err
			}
			p.acceptSym("=")
			v, err := p.parseCharsetValue()
			if err != nil {
				return nil, err
			}
			ct.Charset = v
			ct.HasOptions = true
			continue
		}
		if p.isKW("CHARSET") || p.isKW("COLLATE") {
			isCollate := p.isKW("COLLATE")
			p.advance()
			p.acceptSym("=")
			v, err := p.parseCharsetValue()
			if err != nil {
				return nil, err
			}
			if isCollate {
				ct.Collation = v
			} else {
				ct.Charset = v
			}
			ct.HasOptions = true
			continue
		}
		if (p.isKW("DATA") || p.isKW("INDEX")) && p.peek(1).Kind == tokIdent && strings.EqualFold(p.peek(1).Text, "DIRECTORY") {
			kw := strings.ToUpper(p.advance().Text)
			p.advance() // DIRECTORY
			p.acceptSym("=")
			val := ""
			if p.cur().Kind == tokString || p.cur().Kind == tokIdent || p.cur().Kind == tokNumber || p.isSym("'") || p.isSym("\"") {
				val = p.advance().Text
			}
			val = strings.Trim(val, "'\"`")
			if kw == "DATA" {
				ct.DataDirectory = val
			} else {
				ct.IndexDirectory = val
			}
			ct.HasOptions = true
			continue
		}
		if p.isKW("ENGINE") || p.isKW("ROW_FORMAT") || p.isKW("COMMENT") || p.isKW("AUTO_INCREMENT") ||
			p.isKW("KEY_BLOCK_SIZE") || p.isKW("STATS_PERSISTENT") || p.isKW("STATS_AUTO_RECALC") ||
			p.isKW("STATS_SAMPLE_PAGES") || p.isKW("AVG_ROW_LENGTH") || p.isKW("MAX_ROWS") || p.isKW("MIN_ROWS") ||
			p.isKW("PACK_KEYS") || p.isKW("CHECKSUM") || p.isKW("DELAY_KEY_WRITE") || p.isKW("ENCRYPTION") ||
			p.isKW("TABLESPACE") || p.isKW("COMPRESSION") || p.isKW("STORAGE") || p.isKW("INSERT_METHOD") ||
			p.isKW("BACKFILL_ROW") {
			kw := strings.ToUpper(p.advance().Text)
			p.acceptSym("=")
			val := ""
			if p.isSym("(") {
				p.advance()
				if err := p.consumeBalancedParens(true); err != nil {
					return nil, err
				}
			} else if p.cur().Kind == tokIdent || p.cur().Kind == tokString || p.cur().Kind == tokNumber || p.isSym("'") {
				val = p.advance().Text
			}
			switch kw {
			case "ENGINE":
				ct.Engine = val
			case "ROW_FORMAT":
				ct.RowFormat = val
			case "TABLESPACE":
				ct.Tablespace = val
			case "COMPRESSION":
				ct.Compression = val
			case "ENCRYPTION":
				ct.Encryption = val
			case "COMMENT":
				ct.Comment = val
			case "AUTO_INCREMENT":
				ct.AutoIncrement = val
			case "BACKFILL_ROW":
				ct.BackfillRow = val
			}
			ct.HasOptions = true
			continue
		}
		// Unknown trailing tokens are tolerated (Vitess drops them).
		ct.HasOptions = true
		p.advance()
	}
	return ct, nil
}

func (p *parser) isTableConstraintStart() bool {
	t := p.cur()
	if t.Kind != tokIdent || t.Quoted {
		return false
	}
	switch upper(t.Text) {
	case "PRIMARY", "UNIQUE", "KEY", "INDEX", "FULLTEXT", "SPATIAL", "FOREIGN", "CONSTRAINT", "CHECK":
		return true
	}
	return false
}

func keyPartsMeta(parts []keyPart) (cols, exprs []string, prefixes []int, allPlain bool) {
	cols = make([]string, len(parts))
	exprs = make([]string, len(parts))
	prefixes = make([]int, len(parts))
	allPlain = true
	for i, kp := range parts {
		if !kp.simple || kp.column == "" || kp.exprSQL != "" {
			cols[i] = ""
			exprs[i] = kp.exprSQL
			prefixes[i] = kp.prefix
			allPlain = false
			continue
		}
		cols[i] = kp.column
		prefixes[i] = kp.prefix
		if kp.prefix != 0 {
			allPlain = false
		}
	}
	return
}

func makeIndexDef(name string, parts []keyPart, unique, fulltext, spatial bool) IndexDef {
	cols, exprs, prefixes, _ := keyPartsMeta(parts)
	return IndexDef{Name: name, Columns: cols, Expressions: exprs, PrefixLen: prefixes, Unique: unique, Fulltext: fulltext, Spatial: spatial}
}

func (p *parser) parseTableConstraint(ct *CreateTable) error {
	var cname string
	if p.acceptKW("CONSTRAINT") {
		if p.cur().Kind == tokIdent && !p.isTableConstraintKeywordAt(p.pos) {
			p.advance()
			cname = p.toks[p.pos-1].Text
		}
	}
	switch {
	case p.acceptKW("PRIMARY"):
		if err := p.expectKW("KEY"); err != nil {
			return err
		}
		name := ""
		if p.cur().Kind == tokIdent && !p.isSym("(") && !p.isKW("USING") {
			p.advance()
			name = p.toks[p.pos-1].Text
		}
		p.acceptKW("USING")
		parts, err := p.parseKeyParts()
		if err != nil {
			return err
		}
		opts, err := p.parseIndexOptions()
		if err != nil {
			return err
		}
		cols, _, _, simple := keyPartsMeta(parts)
		if simple && len(cols) == 1 && name == "" && cname == "" && !opts && ct.PrimaryKey == "" && len(ct.PrimaryColumns) == 0 {
			ct.PrimaryKey = parts[0].column
			ct.PrimaryDecl = true
			_ = cols
		} else if simple && len(cols) > 0 {
			ct.PrimaryColumns = append(ct.PrimaryColumns, cols...)
		} else if ct.Unsupported == "" {
			ct.Unsupported = "expression PRIMARY KEY outside fixed-width executor"
		}
	case p.acceptKW("UNIQUE"):
		p.acceptKW("KEY")
		p.acceptKW("INDEX")
		idxName := ""
		named := false
		if p.cur().Kind == tokIdent && !p.isSym("(") && !p.isKW("USING") && !p.isKW("KEY_BLOCK_SIZE") && !p.isKW("COMMENT") {
			p.advance()
			idxName = p.toks[p.pos-1].Text
			named = true
		}
		p.acceptKW("USING")
		parts, err := p.parseKeyParts()
		if err != nil {
			return err
		}
		opts, err := p.parseIndexOptions()
		if err != nil {
			return err
		}
		cols, _, _, simple := keyPartsMeta(parts)
		if simple && len(cols) == 1 && !named && cname == "" && !opts {
			ct.UniqueCols = append(ct.UniqueCols, cols[0])
		} else if simple && len(cols) > 0 {
			ct.UniqueGroups = append(ct.UniqueGroups, cols)
			if idxName == "" {
				idxName = cols[0]
			}
			ct.Indexes = append(ct.Indexes, makeIndexDef(idxName, parts, true, false, false))
		} else if len(parts) > 0 {
			def := makeIndexDef(idxName, parts, true, false, false)
			if def.Name == "" {
				def.Name = "functional_index"
			}
			ct.Indexes = append(ct.Indexes, def)
		} else if ct.Unsupported == "" {
			ct.Unsupported = "expression UNIQUE constraint outside fixed-width executor"
		}
	case p.acceptKW("KEY") || p.acceptKW("INDEX"):
		idxName := ""
		if p.cur().Kind == tokIdent && !p.isSym("(") && !p.isKW("USING") {
			p.advance()
			idxName = p.toks[p.pos-1].Text
		}
		if p.acceptKW("USING") {
			if _, err := p.parseIdentOrString(); err != nil {
				return err
			}
		}
		parts, err := p.parseKeyParts()
		if err != nil {
			return err
		}
		if _, err := p.parseIndexOptions(); err != nil {
			return err
		}
		if len(parts) > 0 {
			def := makeIndexDef(idxName, parts, false, false, false)
			if def.Name == "" {
				if def.Columns[0] != "" {
					def.Name = def.Columns[0]
				} else {
					def.Name = "functional_index"
				}
			}
			ct.Indexes = append(ct.Indexes, def)
		}
	case p.acceptKW("FULLTEXT") || p.acceptKW("SPATIAL"):
		isFulltext := p.toks[p.pos-1].Text == "FULLTEXT" || strings.EqualFold(p.toks[p.pos-1].Text, "FULLTEXT")
		p.acceptKW("KEY")
		p.acceptKW("INDEX")
		idxName := ""
		if p.cur().Kind == tokIdent && !p.isSym("(") && !p.isKW("USING") {
			p.advance()
			idxName = p.toks[p.pos-1].Text
		}
		if p.acceptKW("USING") {
			if _, err := p.parseIdentOrString(); err != nil {
				return err
			}
		}
		parts, err := p.parseKeyParts()
		if err != nil {
			return err
		}
		if _, err := p.parseIndexOptions(); err != nil {
			return err
		}
		if len(parts) > 0 {
			def := makeIndexDef(idxName, parts, false, isFulltext, !isFulltext)
			if def.Name == "" {
				if def.Columns[0] != "" {
					def.Name = def.Columns[0]
				} else {
					def.Name = "functional_index"
				}
			}
			ct.Indexes = append(ct.Indexes, def)
		}
	case p.acceptKW("FOREIGN"):
		if err := p.expectKW("KEY"); err != nil {
			return err
		}
		fkName := cname
		if p.cur().Kind == tokIdent && !p.isSym("(") {
			p.advance()
			if fkName == "" {
				fkName = p.toks[p.pos-1].Text
			}
		}
		if err := p.expectSym("("); err != nil {
			return err
		}
		var cols []string
		for {
			c, err := p.expectIdent()
			if err != nil {
				return err
			}
			cols = append(cols, c)
			if !p.acceptSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return err
		}
		if err := p.expectKW("REFERENCES"); err != nil {
			return err
		}
		refParts, err := p.parseTableNameParts()
		if err != nil {
			return err
		}
		if err := p.expectSym("("); err != nil {
			return err
		}
		var refCols []string
		for {
			c, err := p.expectIdent()
			if err != nil {
				return err
			}
			refCols = append(refCols, c)
			if !p.acceptSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return err
		}
		onDelete, onUpdate, err := p.parseReferenceOptions()
		if err != nil {
			return err
		}
		ct.ForeignKeys = append(ct.ForeignKeys, ForeignKeyDef{Name: fkName, Columns: cols, RefTable: refParts[len(refParts)-1], RefColumns: refCols, OnDelete: onDelete, OnUpdate: onUpdate})
	case p.acceptKW("CHECK"):
		if err := p.expectSym("("); err != nil {
			return err
		}
		chk, err := p.parseExpr()
		if err != nil {
			return err
		}
		if err := p.expectSym(")"); err != nil {
			return err
		}
		if err := p.parseEnforced(); err != nil {
			return err
		}
		ct.Checks = append(ct.Checks, CheckDef{Name: cname, Expr: chk})
	default:
		return p.errf("expected table constraint")
	}
	return nil
}

func (p *parser) isTableConstraintKeywordAt(idx int) bool {
	if idx >= len(p.toks) {
		return false
	}
	t := p.toks[idx]
	if t.Kind != tokIdent || t.Quoted {
		return false
	}
	switch upper(t.Text) {
	case "PRIMARY", "UNIQUE", "KEY", "INDEX", "FULLTEXT", "SPATIAL", "FOREIGN", "CHECK":
		return true
	}
	return false
}

type keyPart struct {
	column  string
	simple  bool
	exprSQL string
	prefix  int
}

func (p *parser) parseKeyParts() ([]keyPart, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	var out []keyPart
	if p.acceptSym(")") {
		return out, nil
	}
	for {
		if p.isSym("(") {
			p.advance()
			startTok := p.cur()
			if _, err := p.parseExpr(); err != nil {
				return nil, err
			}
			prev := p.toks[p.pos-1]
			raw := ""
			endTok := p.cur()
			if p.src != "" && startTok.Pos <= prev.Pos+len(prev.Text) && prev.Pos+len(prev.Text) <= len(p.src) {
				endPos := endTok.Pos
				if endTok.Kind == tokEOF || endPos > len(p.src) {
					endPos = len(p.src)
				}
				if endPos < startTok.Pos {
					endPos = prev.Pos + len(prev.Text)
				}
				raw = strings.TrimSpace(p.src[startTok.Pos:endPos])
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			out = append(out, keyPart{simple: false, exprSQL: raw})
		} else {
			col, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			simple := true
			prefix := 0
			if p.acceptSym("(") {
				// prefix length col(n)
				n, err := p.expectNonNegIntToken()
				if err != nil {
					return nil, err
				}
				prefix = int(n)
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
			}
			out = append(out, keyPart{column: col, simple: simple, prefix: prefix})
		}
		p.acceptKW("ASC")
		p.acceptKW("DESC")
		if !p.acceptSym(",") {
			break
		}
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return out, nil
}

func (p *parser) expectNonNegIntToken() (int64, error) {
	t := p.cur()
	if t.Kind != tokNumber || strings.ContainsAny(t.Text, ".eE") {
		return 0, p.errf("expected integer")
	}
	n, err := strconv.ParseInt(t.Text, 10, 64)
	if err != nil || n < 0 {
		return 0, p.errf("invalid integer %q", t.Text)
	}
	p.advance()
	return n, nil
}

func (p *parser) parseIndexOptions() (bool, error) {
	any := false
	for {
		switch {
		case p.acceptKW("USING"):
			any = true
			if _, err := p.parseIdentOrString(); err != nil {
				return any, err
			}
		case p.acceptKW("KEY_BLOCK_SIZE"):
			any = true
			p.acceptSym("=")
			if _, err := p.expectNonNegIntToken(); err != nil {
				return any, err
			}
		case p.acceptKW("WITH"):
			any = true
			if err := p.expectKW("PARSER"); err != nil {
				return any, err
			}
			if _, err := p.parseIdentOrString(); err != nil {
				return any, err
			}
		case p.acceptKW("COMMENT"):
			any = true
			p.acceptSym("=")
			if _, err := p.parseString(); err != nil {
				return any, err
			}
		case p.acceptKW("ALGORITHM"):
			any = true
			p.acceptSym("=")
			if _, err := p.parseIdentOrString(); err != nil {
				return any, err
			}
		case p.acceptKW("LOCK"):
			any = true
			p.acceptSym("=")
			if _, err := p.parseIdentOrString(); err != nil {
				return any, err
			}
		case p.acceptKW("VISIBLE"), p.acceptKW("INVISIBLE"):
			any = true
		case p.acceptKW("ENGINE_ATTRIBUTE"), p.acceptKW("SECONDARY_ENGINE_ATTRIBUTE"):
			any = true
			p.acceptSym("=")
			if _, err := p.parseString(); err != nil {
				return any, err
			}
		default:
			return any, nil
		}
	}
}

func (p *parser) parseEnforced() error {
	if p.isKW("NOT") && p.peek(1).Kind == tokIdent && strings.EqualFold(p.peek(1).Text, "ENFORCED") {
		p.advance()
		p.advance()
		return nil
	}
	p.acceptKW("ENFORCED")
	return nil
}

func (p *parser) parseReferenceOptions() (onDelete, onUpdate string, err error) {
	for {
		switch {
		case p.acceptKW("MATCH"):
			if p.acceptKW("FULL") || p.acceptKW("PARTIAL") || p.acceptKW("SIMPLE") {
				continue
			}
			return "", "", p.errf("expected FULL, PARTIAL, or SIMPLE after MATCH")
		case p.acceptKW("ON"):
			isUpdate := false
			if p.acceptKW("UPDATE") {
				isUpdate = true
			} else if !p.acceptKW("DELETE") {
				return "", "", p.errf("expected DELETE or UPDATE after ON")
			}
			action := ""
			switch {
			case p.acceptKW("RESTRICT"):
				action = "RESTRICT"
			case p.acceptKW("CASCADE"):
				action = "CASCADE"
			case p.acceptKW("NO"):
				if err := p.expectKW("ACTION"); err != nil {
					return "", "", err
				}
				action = "NO ACTION"
			case p.acceptKW("SET"):
				if p.acceptKW("NULL") {
					action = "SET NULL"
				} else if p.acceptKW("DEFAULT") {
					action = "SET DEFAULT"
				} else {
					return "", "", p.errf("expected NULL or DEFAULT after SET")
				}
			default:
				return "", "", p.errf("expected referential action")
			}
			if isUpdate {
				onUpdate = action
			} else {
				onDelete = action
			}
		default:
			return onDelete, onUpdate, nil
		}
	}
}

func (p *parser) parseColumnDef() (ColumnDef, error) {
	cd := ColumnDef{Nullable: true}
	name, err := p.expectIdent()
	if err != nil {
		return cd, err
	}
	cd.Name = name
	ts, err := p.parseDataType()
	if err != nil {
		return cd, err
	}
	cd.Type = *ts
	if !typeSpecV0Supported(*ts) && cd.Unsupported == "" {
		cd.Unsupported = "column type/arguments outside v0 executor"
	}
	for {
		switch {
		case p.acceptKW("NOT"):
			if err := p.expectKW("NULL"); err != nil {
				return cd, err
			}
			cd.Nullable = false
		case p.acceptKW("NULL"):
			cd.Nullable = true
		case p.acceptKW("PRIMARY"):
			if err := p.expectKW("KEY"); err != nil {
				return cd, err
			}
			cd.Primary = true
			cd.Nullable = false
		case p.acceptKW("KEY"):
			cd.Primary = true
			cd.Nullable = false
		case p.acceptKW("UNIQUE"):
			p.acceptKW("KEY")
			cd.Unique = true
		case p.acceptKW("AUTO_INCREMENT"):
			cd.AutoIncrement = true
		case p.acceptKW("SERIAL"):
			if err := p.expectKW("DEFAULT"); err != nil {
				return cd, err
			}
			if err := p.expectKW("VALUE"); err != nil {
				return cd, err
			}
			cd.SerialDefault = true
			if cd.Unsupported == "" {
				cd.Unsupported = "SERIAL DEFAULT VALUE outside v0 executor"
			}
		case p.acceptKW("DEFAULT"):
			e, err := p.parseExpr()
			if err != nil {
				return cd, err
			}
			cd.DefaultExpr = e
			cd.HasDefault = true
			if cd.Unsupported == "" {
				cd.Unsupported = "column DEFAULT outside v0 executor"
			}
		case p.acceptKW("ON"):
			if err := p.expectKW("UPDATE"); err != nil {
				return cd, err
			}
			e, err := p.parseExpr()
			if err != nil {
				return cd, err
			}
			cd.OnUpdateExpr = e
			if cd.Unsupported == "" {
				cd.Unsupported = "ON UPDATE outside v0 executor"
			}
		case p.acceptKW("GENERATED"):
			if err := p.expectKW("ALWAYS"); err != nil {
				return cd, err
			}
			if err := p.expectKW("AS"); err != nil {
				return cd, err
			}
			if err := p.expectSym("("); err != nil {
				return cd, err
			}
			e, err := p.parseExpr()
			if err != nil {
				return cd, err
			}
			if err := p.expectSym(")"); err != nil {
				return cd, err
			}
			cd.GeneratedExpr = e
			cd.HasGenerated = true
			if p.acceptKW("VIRTUAL") {
				cd.GeneratedKind = "VIRTUAL"
			} else if p.acceptKW("STORED") {
				cd.GeneratedKind = "STORED"
			}
			if cd.Unsupported == "" {
				cd.Unsupported = "generated/generated-identity column outside v0 executor"
			}
		case p.acceptKW("AS"):
			if err := p.expectSym("("); err != nil {
				return cd, err
			}
			e, err := p.parseExpr()
			if err != nil {
				return cd, err
			}
			if err := p.expectSym(")"); err != nil {
				return cd, err
			}
			cd.GeneratedExpr = e
			cd.HasGenerated = true
			if p.acceptKW("VIRTUAL") {
				cd.GeneratedKind = "VIRTUAL"
			} else if p.acceptKW("STORED") {
				cd.GeneratedKind = "STORED"
			}
			if cd.Unsupported == "" {
				cd.Unsupported = "generated column outside v0 executor"
			}
		case p.acceptKW("REFERENCES"):
			ref, err := p.parseReferenceDef()
			if err != nil {
				return cd, err
			}
			cd.References = ref
			if cd.Unsupported == "" {
				cd.Unsupported = "column REFERENCES outside v0 executor"
			}
		case p.acceptKW("COMMENT"):
			s, err := p.parseString()
			if err != nil {
				return cd, err
			}
			cd.Comment = s
			if cd.Unsupported == "" {
				cd.Unsupported = "column COMMENT outside v0 executor"
			}
		case p.acceptKW("COLLATE"):
			v, err := p.parseIdentOrString()
			if err != nil {
				return cd, err
			}
			cd.Collate = v
		case p.acceptKW("CHARACTER"):
			if err := p.expectKW("SET"); err != nil {
				return cd, err
			}
			v, err := p.parseIdentOrString()
			if err != nil {
				return cd, err
			}
			cd.Charset = v
		case p.acceptKW("CHARSET"):
			v, err := p.parseIdentOrString()
			if err != nil {
				return cd, err
			}
			cd.Charset = v
		case p.acceptKW("COLUMN_FORMAT"):
			v, err := p.parseIdentOrString()
			if err != nil {
				return cd, err
			}
			cd.ColumnFormat = v
			if cd.Unsupported == "" {
				cd.Unsupported = "column COLUMN_FORMAT outside v0 executor"
			}
		case p.acceptKW("STORAGE"):
			v, err := p.parseIdentOrString()
			if err != nil {
				return cd, err
			}
			cd.Storage = v
			if cd.Unsupported == "" {
				cd.Unsupported = "column STORAGE outside v0 executor"
			}
		case p.acceptKW("VISIBLE"):
			cd.Visibility = "VISIBLE"
			if cd.Unsupported == "" {
				cd.Unsupported = "column visibility outside v0 executor"
			}
		case p.acceptKW("INVISIBLE"):
			cd.Visibility = "INVISIBLE"
			if cd.Unsupported == "" {
				cd.Unsupported = "column visibility outside v0 executor"
			}
		case p.acceptKW("UNSIGNED"):
			cd.Unsigned = true
			if cd.Unsupported == "" {
				cd.Unsupported = "UNSIGNED outside v0 executor"
			}
		case p.acceptKW("ZEROFILL"):
			cd.Zerofill = true
			if cd.Unsupported == "" {
				cd.Unsupported = "ZEROFILL outside v0 executor"
			}
		case p.acceptKW("SIGNED"):
			cd.Signed = true
		case p.acceptKW("BINARY"):
			cd.BinaryAttr = true
			if cd.Unsupported == "" {
				cd.Unsupported = "BINARY column attribute outside v0 executor"
			}
		case p.acceptKW("SRID"):
			n, err := p.expectNonNegIntToken()
			if err != nil {
				return cd, err
			}
			cd.SRID = &n
			if cd.Unsupported == "" {
				cd.Unsupported = "SRID outside v0 executor"
			}
		case p.acceptKW("CONSTRAINT"):
			if p.cur().Kind == tokIdent && !p.isKW("CHECK") {
				p.advance()
			}
			if err := p.expectKW("CHECK"); err != nil {
				return cd, err
			}
			if err := p.expectSym("("); err != nil {
				return cd, err
			}
			e, err := p.parseExpr()
			if err != nil {
				return cd, err
			}
			if err := p.expectSym(")"); err != nil {
				return cd, err
			}
			if err := p.parseEnforced(); err != nil {
				return cd, err
			}
			cd.CheckExprs = append(cd.CheckExprs, e)
			if cd.Unsupported == "" {
				cd.Unsupported = "column CHECK outside v0 executor"
			}
		case p.acceptKW("CHECK"):
			if err := p.expectSym("("); err != nil {
				return cd, err
			}
			e, err := p.parseExpr()
			if err != nil {
				return cd, err
			}
			if err := p.expectSym(")"); err != nil {
				return cd, err
			}
			if err := p.parseEnforced(); err != nil {
				return cd, err
			}
			cd.CheckExprs = append(cd.CheckExprs, e)
			if cd.Unsupported == "" {
				cd.Unsupported = "column CHECK outside v0 executor"
			}
		case p.acceptKW("WITHOUT"):
			if err := p.expectKW("SYSTEM"); err != nil {
				return cd, err
			}
			if err := p.expectKW("VERSIONING"); err != nil {
				return cd, err
			}
		default:
			goto doneColAttrs
		}
	}
doneColAttrs:
	return cd, nil
}

func (p *parser) parseReferenceDef() (*ReferenceDef, error) {
	table, err := p.parseTableNameParts()
	if err != nil {
		return nil, err
	}
	ref := &ReferenceDef{Table: strings.Join(table, ".")}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	for {
		c, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		ref.Columns = append(ref.Columns, c)
		if !p.acceptSym(",") {
			break
		}
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	// MATCH / ON DELETE / ON UPDATE
	for {
		if p.acceptKW("MATCH") {
			v, err := p.expectAnyIdent()
			if err != nil {
				return nil, err
			}
			ref.Match = upper(v)
			continue
		}
		if p.acceptKW("ON") {
			if p.acceptKW("DELETE") {
				act, err := p.parseRefAction()
				if err != nil {
					return nil, err
				}
				ref.OnDelete = act
				continue
			}
			if p.acceptKW("UPDATE") {
				act, err := p.parseRefAction()
				if err != nil {
					return nil, err
				}
				ref.OnUpdate = act
				continue
			}
			return nil, p.errf("expected DELETE or UPDATE after ON")
		}
		break
	}
	return ref, nil
}

func (p *parser) parseRefAction() (string, error) {
	switch {
	case p.acceptKW("RESTRICT"):
		return "RESTRICT", nil
	case p.acceptKW("CASCADE"):
		return "CASCADE", nil
	case p.acceptKW("SET"):
		if p.acceptKW("NULL") {
			return "SET NULL", nil
		}
		if p.acceptKW("DEFAULT") {
			return "SET DEFAULT", nil
		}
		return "", p.errf("expected NULL or DEFAULT after SET")
	case p.acceptKW("NO"):
		if err := p.expectKW("ACTION"); err != nil {
			return "", err
		}
		return "NO ACTION", nil
	}
	return "", p.errf("expected referential action")
}

func (p *parser) parseIndexOptionsCompat() error { return nil }

func (p *parser) parseCreateIndex(mode string) error {
	// Index name
	if _, err := p.parseIdent(); err != nil {
		return err
	}
	if p.acceptKW("USING") {
		if _, err := p.parseIdentOrString(); err != nil {
			return err
		}
	}
	if err := p.expectKW("ON"); err != nil {
		return err
	}
	if _, err := p.parseTableNameParts(); err != nil {
		return err
	}
	if _, err := p.parseKeyParts(); err != nil {
		return err
	}
	if _, err := p.parseIndexOptions(); err != nil {
		return err
	}
	_ = mode
	return nil
}

func (p *parser) parseIdent() (string, error) { return p.expectIdent() }

func (p *parser) parseCreateDatabase() error {
	if p.acceptKW("IF") {
		if err := p.expectKW("NOT"); err != nil {
			return err
		}
		if err := p.expectKW("EXISTS"); err != nil {
			return err
		}
	}
	if _, err := p.expectIdent(); err != nil {
		return err
	}
	// Options and permissive trailing tokens.
	for p.cur().Kind != tokEOF && !p.isSym(";") {
		if p.acceptKW("DEFAULT") {
			// DEFAULT [CHARACTER SET|CHARSET|COLLATE|ENCRYPTION]
			continue
		}
		if p.acceptKW("CHARACTER") {
			if err := p.expectKW("SET"); err != nil {
				return err
			}
			if _, err := p.parseCharsetValue(); err != nil {
				return err
			}
			continue
		}
		if p.acceptKW("CHARSET") || p.acceptKW("COLLATE") {
			if _, err := p.parseCharsetValue(); err != nil {
				return err
			}
			continue
		}
		if p.acceptKW("ENCRYPTION") {
			p.acceptSym("=")
			if _, err := p.parseCharsetValue(); err != nil {
				return err
			}
			continue
		}
		// Unknown trailing tokens are tolerated (Vitess drops them).
		p.advance()
	}
	return nil
}

func (p *parser) parseCharsetValue() (string, error) {
	t := p.cur()
	switch t.Kind {
	case tokIdent:
		p.advance()
		return t.Text, nil
	case tokString:
		p.advance()
		return t.Text, nil
	case tokSymbol:
		if t.Text == "*" {
			p.advance()
			return "*", nil
		}
	}
	return "", p.errf("expected charset/collation value")
}

func (p *parser) parseCreateView() error {
	parts, err := p.parseQualifiedName(false)
	if err != nil {
		return err
	}
	_ = parts
	if p.acceptSym("(") {
		if !p.isSym(")") {
			for {
				if _, err := p.parseAliasName(); err != nil {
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
	}
	if err := p.expectKW("AS"); err != nil {
		return err
	}
	if _, err := p.parseQueryExpr(); err != nil {
		return err
	}
	if p.acceptKW("WITH") {
		p.acceptKW("CASCADED")
		p.acceptKW("LOCAL")
		if err := p.expectKW("CHECK"); err != nil {
			return err
		}
		if err := p.expectKW("OPTION"); err != nil {
			return err
		}
	}
	return nil
}

func (p *parser) parseCreateProcedure() error {
	isSoname := false
	if _, err := p.parseQualifiedName(false); err != nil {
		return err
	}
	if p.acceptSym("(") {
		if !p.isSym(")") {
			for {
				if p.acceptKW("IN") || p.acceptKW("OUT") || p.acceptKW("INOUT") {
				}
				if _, err := p.expectIdent(); err != nil {
					return err
				}
				if _, err := p.parseDataType(); err != nil {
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
	}
	// Optional routine characteristics (MySQL standard syntax): RETURNS type,
	// DETERMINISTIC, LANGUAGE SQL, SQL SECURITY, COMMENT, data-access clauses.
	for {
		switch {
		case p.acceptKW("RETURNS"):
			if _, err := p.parseDataType(); err != nil {
				return err
			}
			continue
		case p.acceptKW("SONAME"):
			if _, err := p.parseString(); err != nil {
				return err
			}
			isSoname = true
			continue
		case p.acceptKW("DETERMINISTIC"), p.acceptKW("NOT"):
			// NOT DETERMINISTIC / NOT FOUND etc.
			if p.cur().Kind == tokIdent && (strings.EqualFold(p.cur().Text, "DETERMINISTIC") || strings.EqualFold(p.cur().Text, "DETERMINISTIC")) {
				p.advance()
			}
			continue
		case p.acceptKW("LANGUAGE"):
			if p.cur().Kind == tokIdent {
				p.advance()
			}
			continue
		case p.acceptKW("COMMENT"):
			if p.cur().Kind == tokString || p.cur().Kind == tokIdent {
				p.advance()
			}
			continue
		case p.acceptKW("SQL"):
			if p.acceptKW("SECURITY") || p.acceptKW("DATA") {
				if p.cur().Kind == tokIdent {
					p.advance()
				}
				continue
			}
			if p.cur().Kind == tokIdent {
				p.advance()
			}
			continue
		case p.acceptKW("READS"), p.acceptKW("MODIFIES"):
			if p.acceptKW("SQL") {
				p.acceptKW("DATA")
			}
			continue
		case p.acceptKW("CONTAINS"), p.acceptKW("NO"):
			p.acceptKW("SQL")
			continue
		}
		break
	}
	if isSoname {
		return nil
	}
	if p.isKW("BEGIN") {
		p.advance()
		depth := 1
		for depth > 0 {
			t := p.cur()
			if t.Kind == tokEOF {
				return p.errf("unterminated BEGIN ... END routine body")
			}
			if t.Kind == tokIdent && !t.Quoted && strings.EqualFold(t.Text, "BEGIN") {
				depth++
				p.advance()
				continue
			}
			if t.Kind == tokIdent && !t.Quoted && strings.EqualFold(t.Text, "END") {
				nxt := p.peek(1)
				if nxt.Kind == tokIdent && !nxt.Quoted {
					nup := upper(nxt.Text)
					if nup == "IF" || nup == "LOOP" || nup == "WHILE" || nup == "REPEAT" || nup == "CASE" {
						p.advance()
						p.advance()
						continue
					}
				}
				p.advance()
				depth--
				continue
			}
			p.advance()
		}
		return nil
	}
	// Single-statement routine body (RETURN expression allowed for functions).
	if p.acceptKW("RETURN") {
		if _, err := p.parseExpr(); err != nil {
			return err
		}
		return nil
	}
	if _, err := p.parseStatement(); err != nil {
		return err
	}
	return nil
}

// ---- DROP / RENAME / TRUNCATE ----

func (p *parser) parseDropIfExists() (bool, error) {
	if p.acceptKW("IF") {
		if err := p.expectKW("EXISTS"); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (p *parser) parseDropStmt() (*Statement, error) {
	p.advance() // DROP
	temp := false
	if p.acceptKW("TEMPORARY") {
		temp = true
	}
	if p.isKW("PREPARE") {
		p.advance()
		if _, err := p.expectAnyIdent(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "drop_prepare"}, nil
	}
	switch {
	case p.acceptKW("TABLE"):
		ifExists, err := p.parseDropIfExists()
		if err != nil {
			return nil, err
		}
		dt := &DropTable{IfExists: ifExists, Temporary: temp}
		for {
			parts, err := p.parseTableNameParts()
			if err != nil {
				return nil, err
			}
			name := strings.Join(parts, ".")
			dt.Names = append(dt.Names, name)
			if !p.acceptSym(",") {
				break
			}
		}
		if p.acceptKW("RESTRICT") {
			dt.Restrict = true
		} else if p.acceptKW("CASCADE") {
			dt.Cascade = true
		}
		if len(dt.Names) == 1 && !temp && !dt.Restrict && !dt.Cascade && !strings.Contains(dt.Names[0], ".") {
			dt.Name = dt.Names[0]
		} else {
			if len(dt.Names) > 0 {
				dt.Name = dt.Names[0]
			}
			dt.Unsupported = "DROP TABLE options/multiple tables outside v0 executor"
		}
		return &Statement{Kind: "drop_table", Drop: dt}, nil
	case p.acceptKW("INDEX"):
		if _, err := p.parseDropIfExists(); err != nil {
			return nil, err
		}
		if _, err := p.expectAnyIdent(); err != nil {
			return nil, err
		}
		if err := p.expectKW("ON"); err != nil {
			return nil, err
		}
		if _, err := p.parseTableNameParts(); err != nil {
			return nil, err
		}
		for {
			if p.acceptKW("ALGORITHM") || p.acceptKW("LOCK") {
				p.acceptSym("=")
				if _, err := p.parseIdentOrString(); err != nil {
					return nil, err
				}
				continue
			}
			break
		}
		return &Statement{Kind: "drop_index"}, nil
	case p.acceptKW("VIEW"):
		if _, err := p.parseDropIfExists(); err != nil {
			return nil, err
		}
		for {
			if _, err := p.parseQualifiedName(false); err != nil {
				return nil, err
			}
			if !p.acceptSym(",") {
				break
			}
		}
		if !p.acceptKW("RESTRICT") {
			p.acceptKW("CASCADE")
		}
		return &Statement{Kind: "drop_view"}, nil
	case p.acceptKW("DATABASE") || p.acceptKW("SCHEMA"):
		if _, err := p.parseDropIfExists(); err != nil {
			return nil, err
		}
		if _, err := p.expectIdent(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "drop_database"}, nil
	case p.acceptKW("PROCEDURE") || p.acceptKW("FUNCTION") || p.acceptKW("TRIGGER") || p.acceptKW("EVENT"):
		if _, err := p.parseDropIfExists(); err != nil {
			return nil, err
		}
		if _, err := p.parseQualifiedName(false); err != nil {
			return nil, err
		}
		return &Statement{Kind: "drop_routine"}, nil
	case p.acceptKW("USER") || p.acceptKW("ROLE") || p.acceptKW("TABLESPACE") || p.acceptKW("SERVER") || p.acceptKW("LOGFILE") || p.acceptKW("RESOURCE"):
		if _, err := p.parseDropIfExists(); err != nil {
			return nil, err
		}
		for p.cur().Kind != tokEOF && !p.isSym(";") {
			p.advance()
		}
		return &Statement{Kind: "drop_other"}, nil
	default:
		return nil, p.errf("unexpected DROP target")
	}
}

func (p *parser) parseRenameStmt() (*Statement, error) {
	p.advance() // RENAME
	if p.acceptKW("TABLE") {
		for {
			if _, err := p.parseTableNameParts(); err != nil {
				return nil, err
			}
			if err := p.expectKW("TO"); err != nil {
				return nil, err
			}
			if _, err := p.parseTableNameParts(); err != nil {
				return nil, err
			}
			if !p.acceptSym(",") {
				break
			}
		}
		return &Statement{Kind: "rename_table"}, nil
	}
	// RENAME USER etc.
	for p.cur().Kind != tokEOF && !p.isSym(";") {
		p.advance()
	}
	return &Statement{Kind: "rename_other"}, nil
}

func (p *parser) parseTruncateStmt() (*Statement, error) {
	p.advance() // TRUNCATE
	p.acceptKW("TABLE")
	if _, err := p.parseTableNameParts(); err != nil {
		return nil, err
	}
	return &Statement{Kind: "truncate"}, nil
}

func (p *parser) parseTruncateRowStmt() (*Statement, error) {
	p.advance() // TRUNCATEROW
	p.acceptKW("TABLE")
	paren := p.acceptSym("(")
	var name string
	if p.cur().Kind == tokString {
		name = p.advance().Text
	} else {
		parts, err := p.parseTableNameParts()
		if err != nil {
			return nil, err
		}
		name = strings.Join(parts, ".")
	}
	if paren {
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	return &Statement{Kind: "truncaterow", TruncateRowTable: name}, nil
}
