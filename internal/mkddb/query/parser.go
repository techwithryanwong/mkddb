package query

import (
	"fmt"
	"strings"
)

type parser struct {
	toks            []token
	pos             int
	src             string
	placeholders    int
	allowValuesFunc bool
	noInOp          int
	opts            ParseOptions
}

// ParseOptions selects SQL-mode-dependent parser behavior.
type ParseOptions struct {
	HighNotPrecedence bool
	PipesAsConcat     bool
	IgnoreSpace       bool
}

// Parse parses one MySQL-style SQL statement (optional trailing semicolon).
func Parse(sql string) (*Statement, error) {
	return ParseWithOptions(sql, ParseOptions{})
}

// ParseWithOptions parses one statement applying SQL-mode-dependent grammar.
func ParseWithOptions(sql string, opts ParseOptions) (*Statement, error) {
	toks, err := lexAll(sql)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks, src: sql, opts: opts}
	if p.cur().Kind == tokEOF {
		return nil, fmt.Errorf("empty SQL statement")
	}
	stmt, err := p.parseStatement()
	if err != nil {
		return nil, err
	}
	p.acceptSym(";")
	if p.cur().Kind != tokEOF {
		return nil, p.errf("unexpected token %q", p.cur().Text)
	}
	stmt.PlaceholderCount = p.placeholders
	stmt.Raw = sql
	if hints := extractOptimizerHints(sql); len(hints) > 0 {
		stmt.Hints = hints
		if stmt.Select != nil {
			stmt.Select.Hints = append([]string(nil), hints...)
		}
	}
	return stmt, nil
}

// extractOptimizerHints pulls /*+ ... */ blocks that immediately follow a
// statement keyword (or SELECT DISTINCT/ALL within a SELECT).
func extractOptimizerHints(sql string) []string {
	s := strings.TrimLeft(sql, " \t\r\n")
	first := 0
	for first < len(s) && (s[first] >= 'a' && s[first] <= 'z' || s[first] >= 'A' && s[first] <= 'Z' || s[first] == '_') {
		first++
	}
	kw := strings.ToUpper(s[:first])
	switch kw {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "REPLACE":
	default:
		return nil
	}
	rest := s[first:]
	var out []string
	for {
		trimmed := strings.TrimLeft(rest, " \t\r\n")
		if !strings.HasPrefix(trimmed, "/*+") {
			break
		}
		end := strings.Index(trimmed[3:], "*/")
		if end < 0 {
			break
		}
		out = append(out, strings.TrimSpace(trimmed[3:3+end]))
		rest = trimmed[3+end+2:]
	}
	return out
}

func (p *parser) cur() token {
	if p.pos >= len(p.toks) {
		return token{Kind: tokEOF}
	}
	return p.toks[p.pos]
}

func (p *parser) peek(n int) token {
	i := p.pos + n
	if i < 0 || i >= len(p.toks) {
		return token{Kind: tokEOF}
	}
	return p.toks[i]
}

func (p *parser) advance() token {
	t := p.cur()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *parser) isEOF() bool { return p.cur().Kind == tokEOF }

// SyntaxError carries the statement position of a parse failure so wire
// error responses can render MySQL's "near '...' at line N" snippet.
type SyntaxError struct {
	Line   int
	Offset int
	Near   string
	Msg    string
}

func (e *SyntaxError) Error() string {
	return fmt.Sprintf("line %d near %q: %s", e.Line, e.Near, e.Msg)
}

func (p *parser) errf(format string, args ...any) error {
	t := p.cur()
	near := t.Text
	if t.Kind == tokEOF {
		near = "EOF"
	}
	return &SyntaxError{Line: t.Line, Offset: t.Pos, Near: near, Msg: fmt.Sprintf(format, args...)}
}

func (p *parser) isKW(word string) bool {
	t := p.cur()
	return t.Kind == tokIdent && !t.Quoted && strings.EqualFold(t.Text, word)
}

func (p *parser) isAnyKW(words ...string) bool {
	for _, w := range words {
		if p.isKW(w) {
			return true
		}
	}
	return false
}

func (p *parser) acceptKW(word string) bool {
	if p.isKW(word) {
		p.advance()
		return true
	}
	return false
}

func (p *parser) expectKW(word string) error {
	if !p.acceptKW(word) {
		return p.errf("expected %s", word)
	}
	return nil
}

func (p *parser) isSym(s string) bool {
	t := p.cur()
	return t.Kind == tokSymbol && t.Text == s
}

func (p *parser) acceptSym(s string) bool {
	if p.isSym(s) {
		p.advance()
		return true
	}
	return false
}

func (p *parser) expectSym(s string) error {
	if !p.acceptSym(s) {
		return p.errf("expected %q", s)
	}
	return nil
}

// expectIdent accepts an identifier that is not a reserved word unless backtick-quoted.
func (p *parser) expectIdent() (string, error) {
	t := p.cur()
	if t.Kind != tokIdent {
		return "", p.errf("expected identifier")
	}
	if !t.Quoted && isReservedKeyword(t.Text) {
		return "", p.errf("reserved keyword %q cannot be used as an unquoted identifier", t.Text)
	}
	p.advance()
	return t.Text, nil
}

// expectAnyIdent accepts any identifier token, including reserved keywords.
func (p *parser) expectAnyIdent() (string, error) {
	t := p.cur()
	if t.Kind != tokIdent {
		return "", p.errf("expected identifier")
	}
	p.advance()
	return t.Text, nil
}

// parseIdentOrString accepts identifier, backtick identifier, or string literal
// (used for collation/charset/format values).
func (p *parser) parseIdentOrString() (string, error) {
	t := p.cur()
	if t.Kind == tokString {
		p.advance()
		return t.Text, nil
	}
	if t.Kind == tokIdent {
		p.advance()
		return t.Text, nil
	}
	return "", p.errf("expected identifier or string literal")
}

// parseQualifiedName parses ident(.ident)*, rejecting reserved unquoted parts unless allowReserved.
func (p *parser) parseQualifiedName(allowReserved bool) ([]string, error) {
	var parts []string
	for {
		t := p.cur()
		if t.Kind != tokIdent {
			return nil, p.errf("expected identifier")
		}
		if !allowReserved && !t.Quoted && isReservedKeyword(t.Text) {
			return nil, p.errf("reserved keyword %q cannot be used as an unquoted identifier", t.Text)
		}
		p.advance()
		parts = append(parts, t.Text)
		if !p.acceptSym(".") {
			break
		}
	}
	return parts, nil
}

func (p *parser) parseString() (string, error) {
	t := p.cur()
	if t.Kind != tokString {
		return "", p.errf("expected string literal")
	}
	p.advance()
	return t.Text, nil
}

// consumeBalancedParensText consumes balanced parens and reconstructs approximate SQL text.
func (p *parser) consumeBalancedParensText(alreadyOpen bool) (string, error) {
	depth := 0
	if alreadyOpen {
		depth = 1
	}
	var parts []string
	for {
		t := p.cur()
		if t.Kind == tokEOF {
			return "", p.errf("unterminated parenthesized expression")
		}
		p.advance()
		if t.Kind == tokSymbol {
			switch t.Text {
			case "(":
				depth++
				parts = append(parts, "(")
				continue
			case ")":
				depth--
				if depth == 0 {
					return strings.Join(parts, " "), nil
				}
				parts = append(parts, ")")
				continue
			}
			parts = append(parts, t.Text)
			continue
		}
		if t.Kind == tokString {
			esc := strings.ReplaceAll(strings.ReplaceAll(t.Text, "\\", "\\\\"), "'", "\\'")
			parts = append(parts, "'"+esc+"'")
			continue
		}
		if t.Kind == tokIdent && t.Quoted {
			parts = append(parts, "`"+strings.ReplaceAll(t.Text, "`", "``")+"`")
			continue
		}
		parts = append(parts, t.Text)
	}
}

// consumeBalancedParens consumes tokens from an already-open '(' through its matching ')'.
func (p *parser) consumeBalancedParens(alreadyOpen bool) error {
	depth := 0
	if alreadyOpen {
		depth = 1
	}
	for {
		t := p.cur()
		if t.Kind == tokEOF {
			return p.errf("unterminated parenthesized expression")
		}
		p.advance()
		if t.Kind == tokSymbol {
			switch t.Text {
			case "(":
				depth++
			case ")":
				if !alreadyOpen && depth == 0 {
					return nil
				}
				depth--
				if depth == 0 {
					return nil
				}
			}
		}
	}
}

func (p *parser) parseStatement() (*Statement, error) {
	switch {
	case p.isSym("(") && p.startsQueryExpr():
		sel, err := p.parseQueryExpr()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: "select", Select: sel}, nil
	case p.isKW("SELECT"):
		sel, err := p.parseQueryExpr()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: "select", Select: sel}, nil
	case p.isKW("WITH"):
		sel, err := p.parseQueryExpr()
		if err != nil {
			return nil, err
		}
		// WITH may introduce SELECT/VALUES query expressions; executor doesn't support CTEs.
		if sel != nil && sel.SelectsValues() {
			return &Statement{Kind: "values", Select: sel}, nil
		}
		return &Statement{Kind: "with_select", Select: sel}, nil
	case p.isKW("VALUES"):
		sel, err := p.parseQueryExpr()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: "values", Select: sel}, nil
	case p.isKW("TABLE"):
		sel, err := p.parseQueryExpr()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: "select", Select: sel}, nil
	case p.isKW("CREATE"):
		return p.parseCreateStmt()
	case p.isKW("DROP"):
		return p.parseDropStmt()
	case p.isKW("ALTER"):
		return p.parseAlterStmt()
	case p.isKW("INSERT"):
		in, err := p.parseInsert(false)
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: "insert", Insert: in}, nil
	case p.isKW("REPLACE"):
		in, err := p.parseInsert(true)
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: "replace", Insert: in}, nil
	case p.isKW("UPDATE"):
		up, err := p.parseUpdate()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: "update", Update: up}, nil
	case p.isKW("DELETE"):
		del, err := p.parseDelete()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: "delete", Delete: del}, nil
	case p.isKW("EXPLAIN"):
		return p.parseExplainStmt()
	case p.isKW("DESCRIBE") || p.isKW("DESC"):
		return p.parseDescribeStmt()
	case p.isKW("VEXPLAIN"):
		return p.parseVExplainStmt()
	case p.isKW("SHOW"):
		return p.parseShowStmt()
	case p.isKW("SET"):
		return p.parseSetStmt()
	case p.isKW("USE"):
		return p.parseUseStmt()
	case p.isKW("RENAME"):
		return p.parseRenameStmt()
	case p.isKW("TRUNCATE"):
		return p.parseTruncateStmt()
	case p.isKW("TRUNCATEROW"):
		return p.parseTruncateRowStmt()
	case p.isKW("START"), p.isKW("BEGIN"), p.isKW("COMMIT"), p.isKW("ROLLBACK"), p.isKW("SAVEPOINT"), p.isKW("RELEASE"):
		return p.parseTransactionStmt()
	case p.isKW("INSTALL"), p.isKW("UNINSTALL"):
		p.consumeRest()
		return &Statement{Kind: "replication"}, nil
	case p.isKW("FLUSH"):
		return p.parseFlushStmt()
	case p.isKW("ANALYZE"), p.isKW("CHECK"), p.isKW("OPTIMIZE"), p.isKW("REPAIR"), p.isKW("CHECKSUM"):
		return p.parseTableAdminStmt()
	case p.isKW("LOCK"), p.isKW("UNLOCK"):
		return p.parseLockStmt()
	case p.isKW("CALL"):
		return p.parseCallStmt()
	case p.isKW("DO"):
		return p.parseDoStmt()
	case p.isKW("EXECUTE"):
		return p.parseExecuteStmt()
	case p.isKW("PREPARE"):
		return p.parsePrepareStmt()
	case p.isKW("DEALLOCATE"):
		return p.parseDeallocateStmt()
	case p.isKW("KILL"):
		return p.parseKillStmt()
	case p.isKW("PURGE"):
		return p.parsePurgeStmt()
	case p.isKW("REVERT"):
		return p.parseRevertStmt()
	case p.isKW("STREAM"), p.isKW("VSTREAM"):
		return p.parseStreamStmt()
	case p.isKW("LOAD"):
		return p.parseLoadStmt()
	case p.isKW("RESET"):
		return p.parseResetStmt()
	case p.isKW("XA"):
		p.consumeRest()
		return &Statement{Kind: "xa"}, nil
	case p.isKW("STOP"), p.isKW("CHANGE"):
		p.consumeRest()
		return &Statement{Kind: "replication"}, nil
	case p.isKW("GRANT"), p.isKW("REVOKE"):
		return p.parseGrantStmt()
	default:
		return nil, p.errf("expected SQL statement")
	}
}

func (p *parser) consumeRest() {
	for p.cur().Kind != tokEOF && !p.isSym(";") {
		if p.isSym("(") {
			p.advance()
			_ = p.consumeBalancedParens(true)
			continue
		}
		p.advance()
	}
}

// SelectsValues reports whether this query expression is a VALUES statement.
func (s *Select) SelectsValues() bool {
	return s != nil && s.Unsupported == "values statement"
}

// upper returns ASCII uppercase.
func upper(s string) string { return strings.ToUpper(s) }
