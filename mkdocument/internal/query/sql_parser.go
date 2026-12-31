package query

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// SQL-for-documents frontend: tokenizer, hand-rolled recursive-descent parser
// and expression AST (task M4-08; grammar in docs/SQL_FRONTEND.md).
//
// The parser is deliberately separate from plan lowering (frontendsql.go):
// parseSQLText returns the checked statement AST, and ParseSQL lowers that AST
// into the shared LogicalPlan IR. Every syntax error is a *core.Error with
// KindValidation and line/column/token Details; unsupported statements and
// grammar features return KindUnsupported naming the feature. Expressions are
// rendered canonically from the AST (never by echoing input text) so the
// string placeholder fields in LogicalPlan (Predicate/Keys/Spec/Group/Aggs)
// are deterministic until M4-01 swaps them for typed nodes.

// --- tokens ---

type sqlTokenKind uint8

const (
	sqlTokEOF sqlTokenKind = iota
	sqlTokIdent
	sqlTokNumber
	sqlTokString
	sqlTokOp
)

type sqlToken struct {
	kind   sqlTokenKind
	text   string
	quoted bool
	line   int
	col    int
}

func (t sqlToken) display() string {
	if t.kind == sqlTokEOF {
		return "<EOF>"
	}
	return t.text
}

func newSQLSyntaxError(tok sqlToken, format string, args ...any) *core.Error {
	msg := fmt.Sprintf(format, args...)
	if tok.kind == sqlTokEOF {
		msg += " (unexpected end of input)"
	} else {
		msg += fmt.Sprintf(" near %q", tok.display())
	}
	e := core.Newf(core.KindValidation, "SQL syntax error at line %d, column %d: %s", tok.line, tok.col, msg)
	e.Details = map[string]string{
		"line":   strconv.Itoa(tok.line),
		"column": strconv.Itoa(tok.col),
		"token":  tok.display(),
	}
	return e
}

func newSQLUnsupportedError(tok sqlToken, feature, format string, args ...any) *core.Error {
	msg := fmt.Sprintf(format, args...)
	e := core.Newf(core.KindUnsupported, "unsupported SQL feature %s at line %d, column %d: %s", feature, tok.line, tok.col, msg)
	e.Details = map[string]string{
		"feature": feature,
		"line":    strconv.Itoa(tok.line),
		"column":  strconv.Itoa(tok.col),
		"token":   tok.display(),
	}
	return e
}

type sqlScanner struct {
	src       string
	i         int
	line, col int
	tokens    []sqlToken
}

func (s *sqlScanner) advance() byte {
	c := s.src[s.i]
	s.i++
	if c == '\n' {
		s.line++
		s.col = 1
	} else {
		s.col++
	}
	return c
}

func (s *sqlScanner) peek(off int) byte {
	if s.i+off >= len(s.src) {
		return 0
	}
	return s.src[s.i+off]
}

func isSQLIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80
}

func isSQLIdentContinue(c byte) bool {
	return isSQLIdentStart(c) || c == '$' || (c >= '0' && c <= '9')
}

func isSQLDigit(c byte) bool { return c >= '0' && c <= '9' }

func scanSQLTokens(src string) ([]sqlToken, error) {
	s := &sqlScanner{src: src, line: 1, col: 1}
	for s.i < len(s.src) {
		c := s.src[s.i]
		switch {
		case c == ' ' || c == '\t' || c == '\r' || c == '\n':
			s.advance()
		case c == '-' && s.peek(1) == '-':
			for s.i < len(s.src) && s.src[s.i] != '\n' {
				s.advance()
			}
		case c == '/' && s.peek(1) == '*':
			startLine, startCol := s.line, s.col
			s.advance()
			s.advance()
			closed := false
			for s.i < len(s.src) {
				if s.src[s.i] == '*' && s.peek(1) == '/' {
					s.advance()
					s.advance()
					closed = true
					break
				}
				s.advance()
			}
			if !closed {
				return nil, newSQLSyntaxError(sqlToken{kind: sqlTokEOF, line: startLine, col: startCol}, "unterminated block comment")
			}
		case c == '\'':
			line, col := s.line, s.col
			s.advance()
			var b strings.Builder
			closed := false
			for s.i < len(s.src) {
				ch := s.advance()
				if ch == '\'' {
					if s.i < len(s.src) && s.src[s.i] == '\'' {
						s.advance()
						b.WriteByte('\'')
						continue
					}
					closed = true
					break
				}
				b.WriteByte(ch)
			}
			if !closed {
				return nil, newSQLSyntaxError(sqlToken{kind: sqlTokEOF, line: line, col: col}, "unterminated string literal")
			}
			s.tokens = append(s.tokens, sqlToken{kind: sqlTokString, text: b.String(), line: line, col: col})
		case c == '"' || c == '`':
			quote := c
			line, col := s.line, s.col
			s.advance()
			var b strings.Builder
			closed := false
			for s.i < len(s.src) {
				ch := s.advance()
				if ch == quote {
					if s.i < len(s.src) && s.src[s.i] == quote {
						s.advance()
						b.WriteByte(quote)
						continue
					}
					closed = true
					break
				}
				b.WriteByte(ch)
			}
			if !closed {
				return nil, newSQLSyntaxError(sqlToken{kind: sqlTokEOF, line: line, col: col}, "unterminated quoted identifier")
			}
			if b.Len() == 0 {
				return nil, newSQLSyntaxError(sqlToken{kind: sqlTokIdent, text: string(quote), line: line, col: col}, "empty quoted identifier")
			}
			s.tokens = append(s.tokens, sqlToken{kind: sqlTokIdent, text: b.String(), quoted: true, line: line, col: col})
		case isSQLDigit(c) || (c == '.' && isSQLDigit(s.peek(1))):
			line, col := s.line, s.col
			start := s.i
			if c == '.' {
				s.advance()
				for isSQLDigit(s.peek(0)) {
					s.advance()
				}
			} else {
				for isSQLDigit(s.peek(0)) {
					s.advance()
				}
				if s.peek(0) == '.' {
					s.advance()
					for isSQLDigit(s.peek(0)) {
						s.advance()
					}
				}
			}
			if (s.peek(0) == 'e' || s.peek(0) == 'E') &&
				(isSQLDigit(s.peek(1)) || ((s.peek(1) == '+' || s.peek(1) == '-') && isSQLDigit(s.peek(2)))) {
				s.advance()
				if s.peek(0) == '+' || s.peek(0) == '-' {
					s.advance()
				}
				for isSQLDigit(s.peek(0)) {
					s.advance()
				}
			}
			s.tokens = append(s.tokens, sqlToken{kind: sqlTokNumber, text: s.src[start:s.i], line: line, col: col})
		case isSQLIdentStart(c):
			line, col := s.line, s.col
			start := s.i
			s.advance()
			for isSQLIdentContinue(s.peek(0)) {
				s.advance()
			}
			s.tokens = append(s.tokens, sqlToken{kind: sqlTokIdent, text: s.src[start:s.i], line: line, col: col})
		default:
			line, col := s.line, s.col
			op := ""
			switch {
			case c == '-' && s.peek(1) == '>' && s.peek(2) == '>':
				op = "->>"
			case c == '-' && s.peek(1) == '>':
				op = "->"
			case c == ':' && s.peek(1) == ':':
				op = "::"
			case c == '<' && s.peek(1) == '>':
				op = "<>"
			case c == '!' && s.peek(1) == '=':
				op = "<>"
			case c == '<' && s.peek(1) == '=':
				op = "<="
			case c == '>' && s.peek(1) == '=':
				op = ">="
			case c == '|' && s.peek(1) == '|':
				op = "||"
			case strings.ContainsRune("+-*/%=<>(),.;", rune(c)):
				op = string(c)
			}
			if op == "" {
				return nil, newSQLSyntaxError(sqlToken{kind: sqlTokOp, text: string(c), line: line, col: col}, "unexpected character %q", string(c))
			}
			for range len(op) {
				s.advance()
			}
			s.tokens = append(s.tokens, sqlToken{kind: sqlTokOp, text: op, line: line, col: col})
		}
	}
	s.tokens = append(s.tokens, sqlToken{kind: sqlTokEOF, line: s.line, col: s.col})
	return s.tokens, nil
}

// --- AST ---

type sqlStatement interface{ isSQLStatement() }

type sqlQuery struct {
	With      *sqlWithClause
	Select    *sqlSelectCore
	Unions    []sqlUnionArm
	OrderBy   []sqlOrder
	HasLimit  bool
	Limit     uint64
	HasOffset bool
	Offset    uint64
}

func (*sqlQuery) isSQLStatement() {}

type sqlWithClause struct {
	Recursive bool
	CTEs      []sqlCTE
}

type sqlCTE struct {
	Name    string
	Columns []string
	Query   *sqlQuery
}

type sqlSelectCore struct {
	Distinct bool
	Items    []sqlSelectItem
	From     *sqlTableRef
	Joins    []sqlJoin
	Where    sqlExpr
	GroupBy  []sqlExpr
	Having   sqlExpr
}

type sqlUnionArm struct {
	All  bool
	Body *sqlSelectCore
}

type sqlSelectItem struct {
	Star          bool
	StarQualifier string
	Expr          sqlExpr
	Alias         string
	HasAlias      bool
}

type sqlOrder struct {
	Expr  sqlExpr
	Desc  bool
	Nulls string // "", "first", "last"
}

type sqlTableRefKind uint8

const (
	sqlTableCollection sqlTableRefKind = iota
	sqlTableSubquery
	sqlTableUnnest
)

type sqlTableRef struct {
	Kind     sqlTableRefKind
	Name     string
	Alias    string
	Subquery *sqlQuery
	Unnest   sqlExpr
	pos      sqlToken
}

type sqlJoin struct {
	Kind string // "inner", "left", "cross"
	Ref  *sqlTableRef
	On   sqlExpr
}

type sqlInsertStmt struct {
	Table     string
	Columns   []string
	Values    [][]sqlExpr
	Query     *sqlQuery
	Returning []sqlSelectItem
	pos       sqlToken
}

func (*sqlInsertStmt) isSQLStatement() {}

type sqlUpdateStmt struct {
	Table     string
	Alias     string
	Sets      []sqlAssignment
	Where     sqlExpr
	Returning []sqlSelectItem
	pos       sqlToken
}

func (*sqlUpdateStmt) isSQLStatement() {}

type sqlAssignment struct {
	Column []string
	Expr   sqlExpr
}

type sqlDeleteStmt struct {
	Table     string
	Alias     string
	Where     sqlExpr
	Returning []sqlSelectItem
	pos       sqlToken
}

func (*sqlDeleteStmt) isSQLStatement() {}

// --- expressions ---

type sqlExpr interface{ isSQLExpr() }

type sqlLiteral struct {
	Val core.Value
}

func (*sqlLiteral) isSQLExpr() {}

type sqlIdent struct {
	Parts []string
}

func (*sqlIdent) isSQLExpr() {}

type sqlBinary struct {
	Op   string
	L, R sqlExpr
}

func (*sqlBinary) isSQLExpr() {}

type sqlUnary struct {
	Op string
	X  sqlExpr
}

func (*sqlUnary) isSQLExpr() {}

type sqlIsNull struct {
	X   sqlExpr
	Not bool
}

func (*sqlIsNull) isSQLExpr() {}

type sqlIsBool struct {
	X   sqlExpr
	Val bool
	Not bool
}

func (*sqlIsBool) isSQLExpr() {}

type sqlIn struct {
	X    sqlExpr
	List []sqlExpr
	Not  bool
}

func (*sqlIn) isSQLExpr() {}

type sqlBetween struct {
	X, Lo, Hi sqlExpr
	Not       bool
}

func (*sqlBetween) isSQLExpr() {}

type sqlLike struct {
	X      sqlExpr
	Pat    sqlExpr
	Op     string // "LIKE" or "ILIKE"
	Not    bool
	Escape sqlExpr
}

func (*sqlLike) isSQLExpr() {}

type sqlCast struct {
	X       sqlExpr
	Type    string
	Postfix bool
}

func (*sqlCast) isSQLExpr() {}

type sqlJsonOp struct {
	X    sqlExpr
	Path sqlExpr
	Text bool // ->> vs ->
}

func (*sqlJsonOp) isSQLExpr() {}

type sqlExtract struct {
	Field string
	X     sqlExpr
}

func (*sqlExtract) isSQLExpr() {}

type sqlCall struct {
	Name        string
	Args        []sqlExpr
	Star        bool
	Distinct    bool
	Filter      sqlExpr
	Over        *sqlWindow
	WithinGroup []sqlOrder
}

func (*sqlCall) isSQLExpr() {}

type sqlWindow struct {
	PartitionBy []sqlExpr
	OrderBy     []sqlOrder
	Frame       string
}

type sqlCase struct {
	Base  sqlExpr
	Whens []sqlWhen
	Else  sqlExpr
}

func (*sqlCase) isSQLExpr() {}

type sqlWhen struct {
	Cond sqlExpr
	Then sqlExpr
}

// --- parser ---

type sqlParser struct {
	toks []sqlToken
	pos  int
}

func (p *sqlParser) cur() sqlToken { return p.toks[p.pos] }

func (p *sqlParser) peek(off int) sqlToken {
	if p.pos+off >= len(p.toks) {
		return p.toks[len(p.toks)-1]
	}
	return p.toks[p.pos+off]
}

func (p *sqlParser) advance() sqlToken {
	t := p.toks[p.pos]
	if p.pos < len(p.toks)-1 {
		p.pos++
	}
	return t
}

func (p *sqlParser) isKeyword(kw string) bool {
	t := p.cur()
	return t.kind == sqlTokIdent && !t.quoted && strings.EqualFold(t.text, kw)
}

func (p *sqlParser) peekKeyword(off int, kw string) bool {
	t := p.peek(off)
	return t.kind == sqlTokIdent && !t.quoted && strings.EqualFold(t.text, kw)
}

func (p *sqlParser) matchKeyword(kw string) bool {
	if p.isKeyword(kw) {
		p.advance()
		return true
	}
	return false
}

func (p *sqlParser) expectKeyword(kw string) error {
	if !p.matchKeyword(kw) {
		return newSQLSyntaxError(p.cur(), "expected keyword %s", strings.ToUpper(kw))
	}
	return nil
}

func (p *sqlParser) isOp(op string) bool {
	t := p.cur()
	return t.kind == sqlTokOp && t.text == op
}

func (p *sqlParser) matchOp(op string) bool {
	if p.isOp(op) {
		p.advance()
		return true
	}
	return false
}

func (p *sqlParser) expectOp(op string) error {
	if !p.matchOp(op) {
		return newSQLSyntaxError(p.cur(), "expected %q", op)
	}
	return nil
}

func (p *sqlParser) parseIdent() (string, error) {
	t := p.cur()
	if t.kind != sqlTokIdent {
		return "", newSQLSyntaxError(t, "expected identifier")
	}
	p.advance()
	return t.text, nil
}

func isSQLReservedAlias(text string) bool {
	switch strings.ToUpper(text) {
	case "SELECT", "FROM", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "LIMIT", "OFFSET",
		"UNION", "ALL", "DISTINCT", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER",
		"CROSS", "ON", "USING", "AS", "AND", "OR", "NOT", "IS", "NULL", "TRUE", "FALSE",
		"IN", "BETWEEN", "LIKE", "ILIKE", "CASE", "WHEN", "THEN", "ELSE", "END", "CAST",
		"EXTRACT", "OVER", "PARTITION", "FILTER", "WITHIN", "ROWS", "RANGE", "GROUPS",
		"RETURNING", "VALUES", "SET", "INSERT", "UPDATE", "DELETE", "INTO", "WITH",
		"RECURSIVE", "ASC", "DESC", "NULLS", "FIRST", "LAST", "AT", "TIME", "ZONE",
		"UNNEST", "EXISTS":
		return true
	}
	return false
}

func (p *sqlParser) parseOptionalAlias() (string, bool, error) {
	if p.matchKeyword("AS") {
		name, err := p.parseIdent()
		if err != nil {
			return "", false, err
		}
		return name, true, nil
	}
	t := p.cur()
	if t.kind == sqlTokIdent && (t.quoted || !isSQLReservedAlias(t.text)) {
		p.advance()
		return t.text, true, nil
	}
	return "", false, nil
}

// parseSQLText tokenizes and parses exactly one SQL statement.
func parseSQLText(src string) (sqlStatement, error) {
	toks, err := scanSQLTokens(src)
	if err != nil {
		return nil, err
	}
	p := &sqlParser{toks: toks}
	if p.cur().kind == sqlTokEOF {
		return nil, newSQLSyntaxError(p.cur(), "expected SQL statement")
	}
	var stmt sqlStatement
	switch {
	case p.isKeyword("SELECT") || p.isKeyword("WITH"):
		var q *sqlQuery
		q, err = p.parseQuery()
		stmt = q
	case p.isKeyword("INSERT"):
		stmt, err = p.parseInsert()
	case p.isKeyword("UPDATE"):
		stmt, err = p.parseUpdate()
	case p.isKeyword("DELETE"):
		stmt, err = p.parseDelete()
	default:
		tok := p.cur()
		if tok.kind == sqlTokIdent && !tok.quoted {
			word := strings.ToUpper(tok.text)
			switch word {
			case "CREATE", "DROP", "ALTER", "TRUNCATE", "GRANT", "REVOKE", "EXPLAIN",
				"SHOW", "COPY", "CALL", "DO", "BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT",
				"MERGE", "REPLACE", "PRAGMA", "ANALYZE", "VACUUM":
				feature := word
				if p.peek(1).kind == sqlTokIdent && !p.peek(1).quoted {
					next := strings.ToUpper(p.peek(1).text)
					if next == "TABLE" || next == "INDEX" || next == "VIEW" || next == "DATABASE" || next == "SCHEMA" || next == "INTO" {
						feature += " " + next
					}
				}
				return nil, newSQLUnsupportedError(tok, feature, "%s is not supported", feature)
			}
		}
		return nil, newSQLSyntaxError(tok, "expected SELECT, WITH, INSERT, UPDATE, or DELETE")
	}
	if err != nil {
		return nil, err
	}
	if p.matchOp(";") {
		if p.cur().kind != sqlTokEOF {
			return nil, newSQLSyntaxError(p.cur(), "unexpected token after statement; only one SQL statement is accepted per call")
		}
	} else if p.cur().kind != sqlTokEOF {
		return nil, newSQLSyntaxError(p.cur(), "unexpected token after statement")
	}
	return stmt, nil
}

func (p *sqlParser) parseQuery() (*sqlQuery, error) {
	q := &sqlQuery{}
	if p.matchKeyword("WITH") {
		withTok := p.toks[p.pos-1]
		if p.matchKeyword("RECURSIVE") {
			return nil, newSQLUnsupportedError(withTok, "WITH RECURSIVE", "recursive common table expressions are not supported")
		}
		w := &sqlWithClause{}
		for {
			name, err := p.parseIdent()
			if err != nil {
				return nil, err
			}
			cte := sqlCTE{Name: name}
			if p.matchOp("(") {
				for {
					col, err := p.parseIdent()
					if err != nil {
						return nil, err
					}
					cte.Columns = append(cte.Columns, col)
					if !p.matchOp(",") {
						break
					}
				}
				if err := p.expectOp(")"); err != nil {
					return nil, err
				}
			}
			if err := p.expectKeyword("AS"); err != nil {
				return nil, err
			}
			if err := p.expectOp("("); err != nil {
				return nil, err
			}
			body, err := p.parseQuery()
			if err != nil {
				return nil, err
			}
			if err := p.expectOp(")"); err != nil {
				return nil, err
			}
			cte.Query = body
			w.CTEs = append(w.CTEs, cte)
			if !p.matchOp(",") {
				break
			}
		}
		q.With = w
	}
	sel, err := p.parseSelectCore()
	if err != nil {
		return nil, err
	}
	q.Select = sel
	for p.matchKeyword("UNION") {
		all := false
		if p.matchKeyword("ALL") {
			all = true
		} else {
			p.matchKeyword("DISTINCT")
		}
		arm, err := p.parseSelectCore()
		if err != nil {
			return nil, err
		}
		q.Unions = append(q.Unions, sqlUnionArm{All: all, Body: arm})
	}
	if p.matchKeyword("ORDER") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		orders, err := p.parseOrderList()
		if err != nil {
			return nil, err
		}
		q.OrderBy = orders
	}
	for {
		if p.matchKeyword("LIMIT") {
			if q.HasLimit {
				return nil, newSQLSyntaxError(p.toks[p.pos-1], "duplicate LIMIT clause")
			}
			if p.matchKeyword("ALL") {
				q.HasLimit = false
			} else {
				n, err := p.parseUint64Literal("LIMIT")
				if err != nil {
					return nil, err
				}
				q.HasLimit = true
				q.Limit = n
			}
			continue
		}
		if p.matchKeyword("OFFSET") {
			if q.HasOffset {
				return nil, newSQLSyntaxError(p.toks[p.pos-1], "duplicate OFFSET clause")
			}
			n, err := p.parseUint64Literal("OFFSET")
			if err != nil {
				return nil, err
			}
			q.HasOffset = true
			q.Offset = n
			if p.matchKeyword("ROWS") || p.matchKeyword("ROW") {
				// optional noise word
			}
			continue
		}
		break
	}
	return q, nil
}

func (p *sqlParser) parseUint64Literal(clause string) (uint64, error) {
	t := p.cur()
	if t.kind != sqlTokNumber || strings.ContainsAny(t.text, ".eE") {
		return 0, newSQLSyntaxError(t, "%s requires a non-negative integer literal", clause)
	}
	p.advance()
	n, err := strconv.ParseUint(t.text, 10, 64)
	if err != nil {
		return 0, newSQLSyntaxError(t, "%s value %s is out of range", clause, t.text)
	}
	return n, nil
}

func (p *sqlParser) parseSelectCore() (*sqlSelectCore, error) {
	if err := p.expectKeyword("SELECT"); err != nil {
		return nil, err
	}
	sel := &sqlSelectCore{}
	if p.matchKeyword("DISTINCT") {
		sel.Distinct = true
	} else {
		p.matchKeyword("ALL")
	}
	for {
		item, err := p.parseSelectItem()
		if err != nil {
			return nil, err
		}
		sel.Items = append(sel.Items, item)
		if !p.matchOp(",") {
			break
		}
	}
	if p.matchKeyword("FROM") {
		ref, err := p.parseTableRef()
		if err != nil {
			return nil, err
		}
		sel.From = ref
		joins, err := p.parseJoins()
		if err != nil {
			return nil, err
		}
		sel.Joins = joins
	}
	if p.matchKeyword("WHERE") {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		sel.Where = e
	}
	if p.matchKeyword("GROUP") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		list, err := p.parseExprList()
		if err != nil {
			return nil, err
		}
		sel.GroupBy = list
	}
	if p.matchKeyword("HAVING") {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		sel.Having = e
	}
	return sel, nil
}

func (p *sqlParser) parseSelectItem() (sqlSelectItem, error) {
	// alias.* or *
	if p.cur().kind == sqlTokIdent && p.peek(1).kind == sqlTokOp && p.peek(1).text == "." &&
		p.peek(2).kind == sqlTokOp && p.peek(2).text == "*" {
		alias := p.advance().text
		p.advance()
		p.advance()
		return sqlSelectItem{Star: true, StarQualifier: alias}, nil
	}
	if p.matchOp("*") {
		return sqlSelectItem{Star: true}, nil
	}
	expr, err := p.parseExpr()
	if err != nil {
		return sqlSelectItem{}, err
	}
	alias, hasAlias, err := p.parseOptionalAlias()
	if err != nil {
		return sqlSelectItem{}, err
	}
	return sqlSelectItem{Expr: expr, Alias: alias, HasAlias: hasAlias}, nil
}

func (p *sqlParser) parseTableRef() (*sqlTableRef, error) {
	if p.isOp("(") {
		openTok := p.cur()
		p.advance()
		q, err := p.parseQuery()
		if err != nil {
			return nil, err
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		alias, _, err := p.parseOptionalAlias()
		if err != nil {
			return nil, err
		}
		return &sqlTableRef{Kind: sqlTableSubquery, Alias: alias, Subquery: q, pos: openTok}, nil
	}
	if p.isKeyword("unnest") && p.peek(1).kind == sqlTokOp && p.peek(1).text == "(" {
		unnestTok := p.cur()
		p.advance()
		p.advance()
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		alias, _, err := p.parseOptionalAlias()
		if err != nil {
			return nil, err
		}
		return &sqlTableRef{Kind: sqlTableUnnest, Name: "unnest", Alias: alias, Unnest: expr, pos: unnestTok}, nil
	}
	t := p.cur()
	if t.kind != sqlTokIdent {
		return nil, newSQLSyntaxError(t, "expected table name")
	}
	name, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	if p.isOp("(") {
		return nil, newSQLUnsupportedError(t, "table function "+name, "table function %s is not supported", name)
	}
	for p.matchOp(".") {
		part, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		name += "." + part
	}
	alias, _, err := p.parseOptionalAlias()
	if err != nil {
		return nil, err
	}
	return &sqlTableRef{Kind: sqlTableCollection, Name: name, Alias: alias, pos: t}, nil
}

func (p *sqlParser) parseJoins() ([]sqlJoin, error) {
	var joins []sqlJoin
	for {
		kind := ""
		switch {
		case p.matchKeyword("INNER"):
			kind = "inner"
			if err := p.expectKeyword("JOIN"); err != nil {
				return nil, err
			}
		case p.matchKeyword("LEFT"):
			kind = "left"
			p.matchKeyword("OUTER")
			if err := p.expectKeyword("JOIN"); err != nil {
				return nil, err
			}
		case p.matchKeyword("CROSS"):
			kind = "cross"
			if err := p.expectKeyword("JOIN"); err != nil {
				return nil, err
			}
		case p.isKeyword("RIGHT"):
			return nil, newSQLUnsupportedError(p.cur(), "RIGHT JOIN", "RIGHT JOIN is not supported")
		case p.isKeyword("FULL"):
			return nil, newSQLUnsupportedError(p.cur(), "FULL JOIN", "FULL JOIN is not supported")
		case p.matchKeyword("JOIN"):
			kind = "inner"
		default:
			return joins, nil
		}
		ref, err := p.parseTableRef()
		if err != nil {
			return nil, err
		}
		if p.isKeyword("USING") {
			return nil, newSQLUnsupportedError(p.cur(), "JOIN USING", "JOIN USING is not supported; use ON")
		}
		var on sqlExpr
		if p.matchKeyword("ON") {
			on, err = p.parseExpr()
			if err != nil {
				return nil, err
			}
		} else if kind != "cross" {
			return nil, newSQLSyntaxError(p.cur(), "expected ON condition for %s JOIN", kind)
		}
		joins = append(joins, sqlJoin{Kind: kind, Ref: ref, On: on})
	}
}

func (p *sqlParser) parseOrderList() ([]sqlOrder, error) {
	var out []sqlOrder
	for {
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		ord := sqlOrder{Expr: expr}
		if p.matchKeyword("DESC") {
			ord.Desc = true
		} else {
			p.matchKeyword("ASC")
		}
		if p.matchKeyword("NULLS") {
			if p.matchKeyword("FIRST") {
				ord.Nulls = "first"
			} else if p.matchKeyword("LAST") {
				ord.Nulls = "last"
			} else {
				return nil, newSQLSyntaxError(p.cur(), "expected FIRST or LAST after NULLS")
			}
		}
		out = append(out, ord)
		if !p.matchOp(",") {
			break
		}
	}
	return out, nil
}

func (p *sqlParser) parseExprList() ([]sqlExpr, error) {
	var out []sqlExpr
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		out = append(out, e)
		if !p.matchOp(",") {
			break
		}
	}
	return out, nil
}

func (p *sqlParser) parseReturning() ([]sqlSelectItem, error) {
	var out []sqlSelectItem
	for {
		item, err := p.parseSelectItem()
		if err != nil {
			return nil, err
		}
		out = append(out, item)
		if !p.matchOp(",") {
			break
		}
	}
	return out, nil
}

// --- expression grammar ---

func (p *sqlParser) parseExpr() (sqlExpr, error) { return p.parseOr() }

func (p *sqlParser) parseOr() (sqlExpr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &sqlBinary{Op: "OR", L: left, R: right}
	}
	return left, nil
}

func (p *sqlParser) parseAnd() (sqlExpr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("AND") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &sqlBinary{Op: "AND", L: left, R: right}
	}
	return left, nil
}

func (p *sqlParser) parseNot() (sqlExpr, error) {
	if p.matchKeyword("NOT") {
		x, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &sqlUnary{Op: "NOT", X: x}, nil
	}
	return p.parsePredicate()
}

func (p *sqlParser) parsePredicate() (sqlExpr, error) {
	left, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	for {
		switch {
		case p.isOp("=") || p.isOp("<>") || p.isOp("<") || p.isOp("<=") || p.isOp(">") || p.isOp(">="):
			op := p.advance().text
			right, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			left = &sqlBinary{Op: op, L: left, R: right}
		case p.isKeyword("NOT") && (p.peekKeyword(1, "IN") || p.peekKeyword(1, "BETWEEN") || p.peekKeyword(1, "LIKE") || p.peekKeyword(1, "ILIKE")):
			p.advance()
			expr, err := p.parsePredicateSuffix(left, true)
			if err != nil {
				return nil, err
			}
			left = expr
		case p.isKeyword("IS"):
			p.advance()
			not := p.matchKeyword("NOT")
			if p.matchKeyword("NULL") {
				left = &sqlIsNull{X: left, Not: not}
			} else if p.matchKeyword("TRUE") {
				left = &sqlIsBool{X: left, Val: true, Not: not}
			} else if p.matchKeyword("FALSE") {
				left = &sqlIsBool{X: left, Val: false, Not: not}
			} else {
				return nil, newSQLSyntaxError(p.cur(), "expected NULL, TRUE, or FALSE after IS")
			}
		case p.isKeyword("IN") || p.isKeyword("BETWEEN") || p.isKeyword("LIKE") || p.isKeyword("ILIKE"):
			expr, err := p.parsePredicateSuffix(left, false)
			if err != nil {
				return nil, err
			}
			left = expr
		default:
			return left, nil
		}
	}
}

func (p *sqlParser) parsePredicateSuffix(left sqlExpr, not bool) (sqlExpr, error) {
	switch {
	case p.matchKeyword("IN"):
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		if p.isKeyword("SELECT") || p.isKeyword("WITH") {
			return nil, newSQLUnsupportedError(p.cur(), "IN subquery", "subqueries in IN (...) are not supported")
		}
		list, err := p.parseExprList()
		if err != nil {
			return nil, err
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		return &sqlIn{X: left, List: list, Not: not}, nil
	case p.matchKeyword("BETWEEN"):
		lo, err := p.parseConcat()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("AND"); err != nil {
			return nil, err
		}
		hi, err := p.parseConcat()
		if err != nil {
			return nil, err
		}
		return &sqlBetween{X: left, Lo: lo, Hi: hi, Not: not}, nil
	case p.matchKeyword("LIKE"):
		pat, err := p.parseConcat()
		if err != nil {
			return nil, err
		}
		var esc sqlExpr
		if p.matchKeyword("ESCAPE") {
			esc, err = p.parseConcat()
			if err != nil {
				return nil, err
			}
		}
		return &sqlLike{X: left, Pat: pat, Op: "LIKE", Not: not, Escape: esc}, nil
	case p.matchKeyword("ILIKE"):
		pat, err := p.parseConcat()
		if err != nil {
			return nil, err
		}
		var esc sqlExpr
		if p.matchKeyword("ESCAPE") {
			esc, err = p.parseConcat()
			if err != nil {
				return nil, err
			}
		}
		return &sqlLike{X: left, Pat: pat, Op: "ILIKE", Not: not, Escape: esc}, nil
	}
	return nil, newSQLSyntaxError(p.cur(), "expected IN, BETWEEN, LIKE, or ILIKE")
}

func (p *sqlParser) parseConcat() (sqlExpr, error) {
	left, err := p.parseAdd()
	if err != nil {
		return nil, err
	}
	for p.matchOp("||") {
		right, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		left = &sqlBinary{Op: "||", L: left, R: right}
	}
	return left, nil
}

func (p *sqlParser) parseAdd() (sqlExpr, error) {
	left, err := p.parseMul()
	if err != nil {
		return nil, err
	}
	for p.isOp("+") || p.isOp("-") {
		op := p.advance().text
		right, err := p.parseMul()
		if err != nil {
			return nil, err
		}
		left = &sqlBinary{Op: op, L: left, R: right}
	}
	return left, nil
}

func (p *sqlParser) parseMul() (sqlExpr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.isOp("*") || p.isOp("/") || p.isOp("%") {
		op := p.advance().text
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &sqlBinary{Op: op, L: left, R: right}
	}
	return left, nil
}

func (p *sqlParser) parseUnary() (sqlExpr, error) {
	if p.isOp("+") || p.isOp("-") {
		op := p.advance().text
		x, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &sqlUnary{Op: op, X: x}, nil
	}
	return p.parsePostfix()
}

func (p *sqlParser) parsePostfix() (sqlExpr, error) {
	node, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for {
		switch {
		case p.matchOp("::"):
			typ, err := p.parseTypeName()
			if err != nil {
				return nil, err
			}
			node = &sqlCast{X: node, Type: typ, Postfix: true}
		case p.isOp("->") || p.isOp("->>"):
			op := p.advance().text
			path, err := p.parsePrimary()
			if err != nil {
				return nil, err
			}
			node = &sqlJsonOp{X: node, Path: path, Text: op == "->>"}
		case p.isKeyword("AT") && p.peekKeyword(1, "TIME") && p.peekKeyword(2, "ZONE"):
			atTok := p.cur()
			p.advance()
			p.advance()
			p.advance()
			right, err := p.parsePrimary()
			if err != nil {
				return nil, err
			}
			if right == nil {
				return nil, newSQLSyntaxError(atTok, "expected expression after AT TIME ZONE")
			}
			node = &sqlBinary{Op: "AT TIME ZONE", L: node, R: right}
		default:
			return node, nil
		}
	}
}

func isSQLExpressionReserved(text string) bool {
	if isSQLReservedAlias(text) {
		return true
	}
	switch strings.ToUpper(text) {
	case "BY", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "SELECT", "FROM",
		"WHERE", "JOIN", "ON", "SET", "VALUES", "INSERT", "UPDATE", "DELETE", "RETURNING":
		return true
	}
	return false
}

func (p *sqlParser) parsePrimary() (sqlExpr, error) {
	t := p.cur()
	switch t.kind {
	case sqlTokString:
		p.advance()
		return &sqlLiteral{Val: core.Value{Kind: core.KindString, Str: t.text}}, nil
	case sqlTokNumber:
		p.advance()
		return sqlNumberLiteral(t)
	case sqlTokIdent:
		if !t.quoted {
			switch strings.ToUpper(t.text) {
			case "NULL":
				p.advance()
				return &sqlLiteral{Val: core.Value{Kind: core.KindNull}}, nil
			case "TRUE":
				p.advance()
				return &sqlLiteral{Val: core.Value{Kind: core.KindBool, Bool: true}}, nil
			case "FALSE":
				p.advance()
				return &sqlLiteral{Val: core.Value{Kind: core.KindBool, Bool: false}}, nil
			case "CASE":
				p.advance()
				return p.parseCase()
			case "CAST":
				if p.peek(1).kind == sqlTokOp && p.peek(1).text == "(" {
					return p.parseCast()
				}
			case "EXTRACT":
				if p.peek(1).kind == sqlTokOp && p.peek(1).text == "(" {
					return p.parseExtract()
				}
			case "DATE", "TIMESTAMP":
				if p.peek(1).kind == sqlTokString {
					p.advance()
					strTok := p.advance()
					return &sqlCast{
						X:    &sqlLiteral{Val: core.Value{Kind: core.KindString, Str: strTok.text}},
						Type: strings.ToUpper(t.text),
					}, nil
				}
			}
			if isSQLExpressionReserved(t.text) {
				return nil, newSQLSyntaxError(t, "unexpected keyword %s in expression", strings.ToUpper(t.text))
			}
		}
		p.advance()
		parts := []string{t.text}
		for p.matchOp(".") {
			if p.matchOp("*") {
				return nil, newSQLSyntaxError(p.cur(), "wildcard is only allowed as a select item")
			}
			next := p.cur()
			if next.kind != sqlTokIdent {
				return nil, newSQLSyntaxError(next, "expected identifier after '.'")
			}
			p.advance()
			parts = append(parts, next.text)
		}
		if len(parts) == 1 && p.isOp("(") {
			return p.parseCall(parts[0])
		}
		return &sqlIdent{Parts: parts}, nil
	case sqlTokOp:
		if p.matchOp("(") {
			if p.isKeyword("SELECT") || p.isKeyword("WITH") {
				return nil, newSQLUnsupportedError(p.cur(), "scalar subquery", "scalar subqueries are not supported")
			}
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expectOp(")"); err != nil {
				return nil, err
			}
			return e, nil
		}
	}
	return nil, newSQLSyntaxError(t, "expected expression")
}

func sqlNumberLiteral(t sqlToken) (sqlExpr, error) {
	text := t.text
	if strings.ContainsAny(text, ".eE") {
		f, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return nil, newSQLSyntaxError(t, "invalid numeric literal %q", text)
		}
		return &sqlLiteral{Val: core.Value{Kind: core.KindDouble, Double: f}}, nil
	}
	if i, err := strconv.ParseInt(text, 10, 64); err == nil {
		return &sqlLiteral{Val: core.Value{Kind: core.KindInt64, Int64: i}}, nil
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return nil, newSQLSyntaxError(t, "invalid numeric literal %q", text)
	}
	return &sqlLiteral{Val: core.Value{Kind: core.KindDouble, Double: f}}, nil
}

func (p *sqlParser) parseCast() (sqlExpr, error) {
	p.advance() // CAST
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	x, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("AS"); err != nil {
		return nil, err
	}
	typ, err := p.parseTypeName()
	if err != nil {
		return nil, err
	}
	if err := p.expectOp(")"); err != nil {
		return nil, err
	}
	return &sqlCast{X: x, Type: typ}, nil
}

func (p *sqlParser) parseExtract() (sqlExpr, error) {
	p.advance() // EXTRACT
	p.advance() // (
	fieldTok := p.cur()
	if fieldTok.kind != sqlTokIdent && fieldTok.kind != sqlTokString {
		return nil, newSQLSyntaxError(fieldTok, "expected time field in EXTRACT")
	}
	p.advance()
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	x, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if err := p.expectOp(")"); err != nil {
		return nil, err
	}
	return &sqlExtract{Field: strings.ToUpper(fieldTok.text), X: x}, nil
}

func (p *sqlParser) parseCall(name string) (sqlExpr, error) {
	p.advance() // (
	call := &sqlCall{Name: name}
	if p.matchOp("*") {
		call.Star = true
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
	} else if p.matchOp(")") {
		// zero-argument call
	} else {
		if p.matchKeyword("DISTINCT") {
			call.Distinct = true
		}
		for {
			arg, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			call.Args = append(call.Args, arg)
			if !p.matchOp(",") {
				break
			}
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
	}
	if p.matchKeyword("WITHIN") {
		if err := p.expectKeyword("GROUP"); err != nil {
			return nil, err
		}
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("ORDER"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		orders, err := p.parseOrderList()
		if err != nil {
			return nil, err
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		call.WithinGroup = orders
	}
	if p.matchKeyword("FILTER") {
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("WHERE"); err != nil {
			return nil, err
		}
		cond, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		call.Filter = cond
	}
	if p.matchKeyword("OVER") {
		win, err := p.parseWindow()
		if err != nil {
			return nil, err
		}
		call.Over = win
	}
	if callFilter := p.isKeyword("FILTER"); callFilter {
		return nil, newSQLSyntaxError(p.cur(), "FILTER must appear before OVER")
	}
	return call, nil
}

func (p *sqlParser) parseWindow() (*sqlWindow, error) {
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	win := &sqlWindow{}
	if p.matchKeyword("PARTITION") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		list, err := p.parseExprList()
		if err != nil {
			return nil, err
		}
		win.PartitionBy = list
	}
	if p.matchKeyword("ORDER") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		orders, err := p.parseOrderList()
		if err != nil {
			return nil, err
		}
		win.OrderBy = orders
	}
	if p.matchOp(")") {
		return win, nil
	}
	frame, err := p.parseWindowFrame()
	if err != nil {
		return nil, err
	}
	win.Frame = frame
	return win, nil
}

func (p *sqlParser) parseWindowFrame() (string, error) {
	var toks []sqlToken
	depth := 0
	for {
		t := p.cur()
		if t.kind == sqlTokEOF {
			return "", newSQLSyntaxError(t, "unterminated window specification")
		}
		if t.kind == sqlTokOp && t.text == ")" && depth == 0 {
			p.advance()
			break
		}
		if t.kind == sqlTokOp {
			if t.text == "(" {
				depth++
			} else if t.text == ")" {
				depth--
			}
		}
		toks = append(toks, t)
		p.advance()
	}
	if len(toks) == 0 {
		return "", newSQLSyntaxError(p.cur(), "empty window frame")
	}
	if toks[0].kind != sqlTokIdent || !(strings.EqualFold(toks[0].text, "ROWS") || strings.EqualFold(toks[0].text, "RANGE") || strings.EqualFold(toks[0].text, "GROUPS")) {
		return "", newSQLSyntaxError(toks[0], "expected ROWS, RANGE, or GROUPS in window frame")
	}
	return renderSQLFrameTokens(toks), nil
}

func renderSQLFrameTokens(toks []sqlToken) string {
	var b strings.Builder
	for i, t := range toks {
		text := t.text
		if t.kind == sqlTokIdent && !t.quoted {
			text = strings.ToUpper(text)
		}
		if t.kind == sqlTokString {
			text = sqlQuoteString(text)
		}
		if i > 0 {
			prev := toks[i-1]
			noSpace := (t.kind == sqlTokOp && (t.text == ")" || t.text == ",")) ||
				(prev.kind == sqlTokOp && (prev.text == "(" || prev.text == ".")) ||
				(t.kind == sqlTokOp && t.text == ".") ||
				(t.kind == sqlTokOp && t.text == "(" && prev.kind == sqlTokIdent)
			if !noSpace {
				b.WriteByte(' ')
			}
		}
		b.WriteString(text)
	}
	return b.String()
}

func (p *sqlParser) parseCase() (sqlExpr, error) {
	c := &sqlCase{}
	if !p.isKeyword("WHEN") {
		base, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		c.Base = base
	}
	for p.matchKeyword("WHEN") {
		cond, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("THEN"); err != nil {
			return nil, err
		}
		thenExpr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		c.Whens = append(c.Whens, sqlWhen{Cond: cond, Then: thenExpr})
	}
	if len(c.Whens) == 0 {
		return nil, newSQLSyntaxError(p.cur(), "CASE requires at least one WHEN clause")
	}
	if p.matchKeyword("ELSE") {
		elseExpr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		c.Else = elseExpr
	}
	if err := p.expectKeyword("END"); err != nil {
		return nil, err
	}
	return c, nil
}

func (p *sqlParser) parseTypeName() (string, error) {
	t := p.cur()
	if t.kind != sqlTokIdent {
		return "", newSQLSyntaxError(t, "expected type name")
	}
	p.advance()
	name := strings.ToUpper(t.text)
	switch name {
	case "DOUBLE":
		if p.matchKeyword("PRECISION") {
			name = "DOUBLE PRECISION"
		}
	case "CHARACTER":
		if p.matchKeyword("VARYING") {
			name = "CHARACTER VARYING"
		}
	case "TIMESTAMP":
		if p.matchKeyword("WITH") {
			if !p.matchKeyword("TIME") || !p.matchKeyword("ZONE") {
				return "", newSQLSyntaxError(p.cur(), "expected TIME ZONE in TIMESTAMP WITH TIME ZONE")
			}
			name = "TIMESTAMP WITH TIME ZONE"
		}
	}
	params := ""
	if p.matchOp("(") {
		var parts []string
		for {
			nt := p.cur()
			if nt.kind != sqlTokNumber {
				return "", newSQLSyntaxError(nt, "expected numeric type parameter")
			}
			p.advance()
			parts = append(parts, nt.text)
			if !p.matchOp(",") {
				break
			}
		}
		if err := p.expectOp(")"); err != nil {
			return "", err
		}
		params = "(" + strings.Join(parts, ",") + ")"
	}
	base := name
	switch base {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "DOUBLE", "DOUBLE PRECISION", "FLOAT",
		"REAL", "DECIMAL", "NUMERIC", "BOOLEAN", "BOOL", "TEXT", "VARCHAR", "CHAR",
		"CHARACTER VARYING", "DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE", "TIME":
	default:
		return "", newSQLSyntaxError(t, "unsupported cast type %q", t.text)
	}
	return base + params, nil
}

// --- DML parsing ---

func (p *sqlParser) parseInsert() (*sqlInsertStmt, error) {
	start := p.advance() // INSERT
	if err := p.expectKeyword("INTO"); err != nil {
		return nil, err
	}
	table, err := p.parseTableNameOnly()
	if err != nil {
		return nil, err
	}
	stmt := &sqlInsertStmt{Table: table, pos: start}
	if p.matchOp("(") {
		for {
			col, err := p.parseIdent()
			if err != nil {
				return nil, err
			}
			stmt.Columns = append(stmt.Columns, col)
			if !p.matchOp(",") {
				break
			}
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
	}
	if p.matchKeyword("VALUES") {
		for {
			if err := p.expectOp("("); err != nil {
				return nil, err
			}
			row, err := p.parseExprList()
			if err != nil {
				return nil, err
			}
			if err := p.expectOp(")"); err != nil {
				return nil, err
			}
			stmt.Values = append(stmt.Values, row)
			if !p.matchOp(",") {
				break
			}
		}
	} else if p.isKeyword("SELECT") || p.isKeyword("WITH") {
		q, err := p.parseQuery()
		if err != nil {
			return nil, err
		}
		stmt.Query = q
	} else {
		return nil, newSQLSyntaxError(p.cur(), "expected VALUES or SELECT in INSERT")
	}
	if p.matchKeyword("RETURNING") {
		ret, err := p.parseReturning()
		if err != nil {
			return nil, err
		}
		stmt.Returning = ret
	}
	return stmt, nil
}

func (p *sqlParser) parseTableNameOnly() (string, error) {
	t := p.cur()
	if t.kind != sqlTokIdent {
		return "", newSQLSyntaxError(t, "expected collection name")
	}
	name, err := p.parseIdent()
	if err != nil {
		return "", err
	}
	for p.matchOp(".") {
		part, err := p.parseIdent()
		if err != nil {
			return "", err
		}
		name += "." + part
	}
	return name, nil
}

func (p *sqlParser) parseUpdate() (*sqlUpdateStmt, error) {
	start := p.advance() // UPDATE
	table, err := p.parseTableNameOnly()
	if err != nil {
		return nil, err
	}
	stmt := &sqlUpdateStmt{Table: table, pos: start}
	alias, hasAlias, err := p.parseOptionalAlias()
	if err != nil {
		return nil, err
	}
	if hasAlias {
		stmt.Alias = alias
	}
	if err := p.expectKeyword("SET"); err != nil {
		return nil, err
	}
	for {
		colTok := p.cur()
		if colTok.kind != sqlTokIdent {
			return nil, newSQLSyntaxError(colTok, "expected column name in SET")
		}
		parts := []string{p.advance().text}
		for p.matchOp(".") {
			part, err := p.parseIdent()
			if err != nil {
				return nil, err
			}
			parts = append(parts, part)
		}
		if err := p.expectOp("="); err != nil {
			return nil, err
		}
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Sets = append(stmt.Sets, sqlAssignment{Column: parts, Expr: expr})
		if !p.matchOp(",") {
			break
		}
	}
	if p.matchKeyword("WHERE") {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Where = e
	}
	if p.matchKeyword("RETURNING") {
		ret, err := p.parseReturning()
		if err != nil {
			return nil, err
		}
		stmt.Returning = ret
	}
	return stmt, nil
}

func (p *sqlParser) parseDelete() (*sqlDeleteStmt, error) {
	start := p.advance() // DELETE
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	table, err := p.parseTableNameOnly()
	if err != nil {
		return nil, err
	}
	stmt := &sqlDeleteStmt{Table: table, pos: start}
	alias, hasAlias, err := p.parseOptionalAlias()
	if err != nil {
		return nil, err
	}
	if hasAlias {
		stmt.Alias = alias
	}
	if p.matchKeyword("WHERE") {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Where = e
	}
	if p.matchKeyword("RETURNING") {
		ret, err := p.parseReturning()
		if err != nil {
			return nil, err
		}
		stmt.Returning = ret
	}
	return stmt, nil
}

// --- canonical rendering ---

func sqlQuoteString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func sqlFormatIdentPart(part string) string {
	if part == "" {
		return `""`
	}
	simple := true
	for i := 0; i < len(part); i++ {
		c := part[i]
		if i == 0 {
			if !(c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80) {
				simple = false
				break
			}
		} else if !(c == '_' || c == '$' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c >= 0x80) {
			simple = false
			break
		}
	}
	if simple {
		if isSQLReservedAlias(part) || isSQLExpressionReserved(part) {
			return `"` + strings.ReplaceAll(part, `"`, `""`) + `"`
		}
		return part
	}
	return `"` + strings.ReplaceAll(part, `"`, `""`) + `"`
}

func sqlIdentText(parts []string) string {
	formatted := make([]string, len(parts))
	for i, p := range parts {
		formatted[i] = sqlFormatIdentPart(p)
	}
	return strings.Join(formatted, ".")
}

func sqlExprPrecedence(e sqlExpr) int {
	switch x := e.(type) {
	case *sqlLiteral, *sqlIdent, *sqlCall, *sqlExtract, *sqlCase:
		return 10
	case *sqlCast, *sqlJsonOp:
		return 9
	case *sqlUnary:
		if strings.EqualFold(x.Op, "NOT") {
			return 3
		}
		return 8
	case *sqlBinary:
		switch x.Op {
		case "OR":
			return 1
		case "AND":
			return 2
		case "=", "<>", "<", "<=", ">", ">=":
			return 4
		case "||":
			return 5
		case "+", "-":
			return 6
		case "*", "/", "%":
			return 7
		case "AT TIME ZONE":
			return 8
		default:
			return 4
		}
	case *sqlIsNull, *sqlIsBool, *sqlIn, *sqlBetween, *sqlLike:
		return 4
	}
	return 10
}

func renderSQLExpr(e sqlExpr, parentPrec int, wrapEqual bool) string {
	if e == nil {
		return ""
	}
	prec := sqlExprPrecedence(e)
	var s string
	switch x := e.(type) {
	case *sqlLiteral:
		s = renderSQLLiteral(x)
	case *sqlIdent:
		if len(x.Parts) > 1 && x.Parts[0] == "doc" {
			s = "doc->>" + sqlQuoteString(strings.Join(x.Parts[1:], "."))
		} else {
			s = sqlIdentText(x.Parts)
		}
	case *sqlBinary:
		assoc := true
		switch x.Op {
		case "-", "/", "%", "=", "<>", "<", "<=", ">", ">=":
			assoc = false
		}
		l := renderSQLExpr(x.L, prec, false)
		r := renderSQLExpr(x.R, prec, !assoc)
		if strings.EqualFold(x.Op, "AT TIME ZONE") {
			s = l + " AT TIME ZONE " + r
		} else if x.Op == "AND" || x.Op == "OR" {
			s = l + " " + x.Op + " " + r
		} else {
			s = l + " " + x.Op + " " + r
		}
	case *sqlUnary:
		if strings.EqualFold(x.Op, "NOT") {
			s = "NOT " + renderSQLExpr(x.X, 3, true)
		} else {
			s = x.Op + renderSQLExpr(x.X, 8, true)
		}
	case *sqlIsNull:
		s = renderSQLExpr(x.X, 4, false) + " IS "
		if x.Not {
			s += "NOT "
		}
		s += "NULL"
	case *sqlIsBool:
		s = renderSQLExpr(x.X, 4, false) + " IS "
		if x.Not {
			s += "NOT "
		}
		if x.Val {
			s += "TRUE"
		} else {
			s += "FALSE"
		}
	case *sqlIn:
		args := make([]string, len(x.List))
		for i, a := range x.List {
			args[i] = renderSQLExpr(a, 0, false)
		}
		s = renderSQLExpr(x.X, 4, false)
		if x.Not {
			s += " NOT"
		}
		s += " IN (" + strings.Join(args, ", ") + ")"
	case *sqlBetween:
		s = renderSQLExpr(x.X, 4, false)
		if x.Not {
			s += " NOT"
		}
		s += " BETWEEN " + renderSQLExpr(x.Lo, 0, false) + " AND " + renderSQLExpr(x.Hi, 0, false)
	case *sqlLike:
		s = renderSQLExpr(x.X, 4, false)
		if x.Not {
			s += " NOT"
		}
		s += " " + x.Op + " " + renderSQLExpr(x.Pat, 5, false)
		if x.Escape != nil {
			s += " ESCAPE " + renderSQLExpr(x.Escape, 0, false)
		}
	case *sqlCast:
		if x.Postfix {
			s = renderSQLExpr(x.X, 9, false) + "::" + x.Type
		} else {
			s = "CAST(" + renderSQLExpr(x.X, 0, false) + " AS " + x.Type + ")"
		}
	case *sqlJsonOp:
		op := "->"
		if x.Text {
			op = "->>"
		}
		s = renderSQLExpr(x.X, 9, false) + op + renderSQLExpr(x.Path, 10, false)
	case *sqlExtract:
		s = "EXTRACT(" + x.Field + " FROM " + renderSQLExpr(x.X, 0, false) + ")"
	case *sqlCall:
		s = renderSQLCall(x)
	case *sqlCase:
		var b strings.Builder
		b.WriteString("CASE")
		if x.Base != nil {
			b.WriteByte(' ')
			b.WriteString(renderSQLExpr(x.Base, 0, false))
		}
		for _, w := range x.Whens {
			b.WriteString(" WHEN ")
			b.WriteString(renderSQLExpr(w.Cond, 0, false))
			b.WriteString(" THEN ")
			b.WriteString(renderSQLExpr(w.Then, 0, false))
		}
		if x.Else != nil {
			b.WriteString(" ELSE ")
			b.WriteString(renderSQLExpr(x.Else, 0, false))
		}
		b.WriteString(" END")
		s = b.String()
	default:
		s = fmt.Sprintf("%v", x)
	}
	if prec < parentPrec || (wrapEqual && prec == parentPrec) {
		return "(" + s + ")"
	}
	return s
}

func renderSQLLiteral(l *sqlLiteral) string {
	switch l.Val.Kind {
	case core.KindNull:
		return "NULL"
	case core.KindBool:
		if l.Val.Bool {
			return "TRUE"
		}
		return "FALSE"
	case core.KindInt64:
		return strconv.FormatInt(l.Val.Int64, 10)
	case core.KindInt32:
		return strconv.FormatInt(int64(l.Val.Int32), 10)
	case core.KindDouble:
		return strconv.FormatFloat(l.Val.Double, 'g', -1, 64)
	case core.KindString:
		return sqlQuoteString(l.Val.Str)
	default:
		return "NULL"
	}
}

func renderSQLCall(c *sqlCall) string {
	var b strings.Builder
	b.WriteString(c.Name)
	b.WriteByte('(')
	switch {
	case c.Star:
		b.WriteByte('*')
	default:
		if c.Distinct {
			b.WriteString("DISTINCT ")
		}
		for i, a := range c.Args {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(renderSQLExpr(a, 0, false))
		}
	}
	b.WriteByte(')')
	if len(c.WithinGroup) > 0 {
		b.WriteString(" WITHIN GROUP (ORDER BY ")
		b.WriteString(renderSQLOrderList(c.WithinGroup))
		b.WriteByte(')')
	}
	if c.Filter != nil {
		b.WriteString(" FILTER (WHERE ")
		b.WriteString(renderSQLExpr(c.Filter, 0, false))
		b.WriteByte(')')
	}
	if c.Over != nil {
		b.WriteString(" OVER (")
		var parts []string
		if len(c.Over.PartitionBy) > 0 {
			exprs := make([]string, len(c.Over.PartitionBy))
			for i, e := range c.Over.PartitionBy {
				exprs[i] = renderSQLExpr(e, 0, false)
			}
			parts = append(parts, "PARTITION BY "+strings.Join(exprs, ", "))
		}
		if len(c.Over.OrderBy) > 0 {
			parts = append(parts, "ORDER BY "+renderSQLOrderList(c.Over.OrderBy))
		}
		if c.Over.Frame != "" {
			parts = append(parts, c.Over.Frame)
		}
		b.WriteString(strings.Join(parts, " "))
		b.WriteByte(')')
	}
	return b.String()
}

func renderSQLOrderList(orders []sqlOrder) string {
	parts := make([]string, len(orders))
	for i, o := range orders {
		s := renderSQLExpr(o.Expr, 0, false) + " ASC"
		if o.Desc {
			s = renderSQLExpr(o.Expr, 0, false) + " DESC"
		}
		if o.Nulls == "first" {
			s += " NULLS FIRST"
		} else if o.Nulls == "last" {
			s += " NULLS LAST"
		}
		parts[i] = s
	}
	return strings.Join(parts, ", ")
}

func canonicalSQLExpr(e sqlExpr) string { return renderSQLExpr(e, 0, false) }

func renderSQLSelectItem(item sqlSelectItem) string {
	if item.Star {
		if item.StarQualifier != "" {
			return sqlFormatIdentPart(item.StarQualifier) + ".*"
		}
		return "*"
	}
	s := renderSQLExpr(item.Expr, 0, false)
	if item.HasAlias {
		s += " AS " + sqlFormatIdentPart(item.Alias)
	}
	return s
}

func renderSQLSelectItems(items []sqlSelectItem) string {
	parts := make([]string, len(items))
	for i, it := range items {
		parts[i] = renderSQLSelectItem(it)
	}
	return strings.Join(parts, ", ")
}

func renderSQLExprList(exprs []sqlExpr) string {
	parts := make([]string, len(exprs))
	for i, e := range exprs {
		parts[i] = renderSQLExpr(e, 0, false)
	}
	return strings.Join(parts, ", ")
}
