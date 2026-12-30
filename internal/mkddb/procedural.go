package mkddb

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

// ---- routine SQL tokenizer / parser ----

type rTok struct {
	kind       string // id, str, num, sym
	text       string
	start, end int
}

func lexRoutineSQL(src string) []rTok {
	var out []rTok
	i := 0
	n := len(src)
	for i < n {
		c := src[i]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			i++
			continue
		}
		if c == '-' && i+1 < n && src[i+1] == '-' {
			for i < n && src[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && src[i+1] == '*' {
			i += 2
			for i+1 < n && !(src[i] == '*' && src[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			}
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			start := i
			quote := c
			i++
			for i < n {
				if src[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if src[i] == quote {
					if i+1 < n && src[i+1] == quote {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			out = append(out, rTok{kind: "str", text: src[start:i], start: start, end: i})
			continue
		}
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '@' {
			start := i
			i++
			for i < n {
				ch := src[i]
				if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '@' || ch == '$' {
					i++
				} else {
					break
				}
			}
			out = append(out, rTok{kind: "id", text: src[start:i], start: start, end: i})
			continue
		}
		if c >= '0' && c <= '9' {
			start := i
			i++
			for i < n && ((src[i] >= '0' && src[i] <= '9') || src[i] == '.') {
				i++
			}
			out = append(out, rTok{kind: "num", text: src[start:i], start: start, end: i})
			continue
		}
		if i+1 < n {
			two := src[i : i+2]
			if two == ":=" || two == "<=" || two == ">=" || two == "<>" || two == "!=" || two == "||" || two == "&&" {
				out = append(out, rTok{kind: "sym", text: two, start: i, end: i + 2})
				i += 2
				continue
			}
		}
		out = append(out, rTok{kind: "sym", text: string(c), start: i, end: i + 1})
		i++
	}
	return out
}

type rStmt interface{}

type rBlock struct{ body []rStmt }
type rIf struct {
	conds  []string
	blocks [][]rStmt
	elseB  []rStmt
}
type rWhile struct {
	cond string
	body []rStmt
}
type rLoop struct{ body []rStmt }
type rRepeat struct {
	body []rStmt
	cond string
}
type rCase struct {
	operand string
	whens   []string
	blocks  [][]rStmt
	elseB   []rStmt
}
type rDeclare struct {
	names   []string
	defExpr string
}
type rDeclareCursor struct {
	name  string
	query string
}
type rDeclareHandler struct {
	kind      string
	condition string
	body      []rStmt
}
type rDeclareCondition struct {
	name      string
	condition string
}
type rOpenCursor struct{ name string }
type rCloseCursor struct{ name string }
type rFetchCursor struct {
	name string
	vars []string
}
type rReturn struct{ expr string }
type rLeave struct{ label string }
type rIterate struct{ label string }
type rSQL struct{ sql string }
type rNoop struct{}

type rParser struct {
	src  string
	toks []rTok
	pos  int
}

func parseRoutineProgram(src string) ([]rStmt, error) {
	p := &rParser{src: src, toks: lexRoutineSQL(src)}
	p.skipSemi()
	if len(p.toks) == 0 {
		return nil, nil
	}
	stmts, err := p.parseStatementList(map[string]bool{})
	if err != nil {
		return nil, err
	}
	return stmts, nil
}

func (p *rParser) cur() rTok {
	if p.pos < len(p.toks) {
		return p.toks[p.pos]
	}
	return rTok{kind: "eof", start: len(p.src), end: len(p.src)}
}
func (p *rParser) peek(n int) rTok {
	if p.pos+n < len(p.toks) {
		return p.toks[p.pos+n]
	}
	return rTok{kind: "eof", start: len(p.src), end: len(p.src)}
}
func (p *rParser) isKw(kw string) bool {
	t := p.cur()
	return t.kind == "id" && strings.EqualFold(t.text, kw)
}
func (p *rParser) isSym(s string) bool { return p.cur().kind == "sym" && p.cur().text == s }
func (p *rParser) skipSemi() {
	for p.pos < len(p.toks) && p.isSym(";") {
		p.pos++
	}
}
func (p *rParser) expectKw(kw string) error {
	if !p.isKw(kw) {
		return fmt.Errorf("expected %s near %q", kw, p.cur().text)
	}
	p.pos++
	return nil
}
func (p *rParser) expectSym(s string) error {
	if !p.isSym(s) {
		return fmt.Errorf("expected %q near %q", s, p.cur().text)
	}
	p.pos++
	return nil
}

// sliceUntil scans tokens until a stop keyword/symbol at paren depth 0 and
// returns the raw SQL between the current token and the stop token.
func (p *rParser) sliceUntil(stop func(rTok) bool) string {
	start := p.cur().start
	depth := 0
	for p.pos < len(p.toks) {
		t := p.cur()
		if t.kind == "sym" && (t.text == "(" || t.text == "[") {
			depth++
		} else if t.kind == "sym" && (t.text == ")" || t.text == "]") && depth > 0 {
			depth--
		} else if depth == 0 && stop(t) {
			return strings.TrimSpace(p.src[start:t.start])
		}
		p.pos++
	}
	return strings.TrimSpace(p.src[start:p.cur().start])
}

func (p *rParser) readToSemicolon() string {
	raw := p.sliceUntil(func(t rTok) bool { return t.kind == "sym" && t.text == ";" })
	if p.isSym(";") {
		p.pos++
	}
	return raw
}

func (p *rParser) parseStatementList(stops map[string]bool) ([]rStmt, error) {
	var out []rStmt
	for {
		p.skipSemi()
		t := p.cur()
		if t.kind == "eof" {
			break
		}
		if t.kind == "id" && stops[strings.ToUpper(t.text)] {
			break
		}
		st, err := p.parseOneStatement()
		if err != nil {
			return nil, err
		}
		if st != nil {
			out = append(out, st)
		}
	}
	return out, nil
}

func (p *rParser) parseHandlerCondition() (string, error) {
	var conds []string
	for {
		c, err := p.parseOneHandlerCondition()
		if err != nil {
			return "", err
		}
		conds = append(conds, c)
		if p.isSym(",") {
			p.pos++
			continue
		}
		break
	}
	return strings.Join(conds, ","), nil
}

func (p *rParser) parseOneHandlerCondition() (string, error) {
	if p.isKw("SQLEXCEPTION") {
		p.pos++
		return "SQLEXCEPTION", nil
	}
	if p.isKw("SQLWARNING") {
		p.pos++
		return "SQLWARNING", nil
	}
	if p.isKw("NOT") {
		p.pos++
		if err := p.expectKw("FOUND"); err != nil {
			return "", err
		}
		return "NOT FOUND", nil
	}
	if p.isKw("SQLSTATE") {
		p.pos++
		if p.isKw("VALUE") {
			p.pos++
		}
		if p.cur().kind == "str" {
			s := strings.Trim(p.cur().text, "'\"")
			p.pos++
			return "SQLSTATE " + s, nil
		}
		if p.cur().kind == "num" || p.cur().kind == "id" {
			s := p.cur().text
			p.pos++
			return "SQLSTATE " + s, nil
		}
		return "", fmt.Errorf("expected SQLSTATE value near %q", p.cur().text)
	}
	if p.cur().kind == "num" {
		s := p.cur().text
		p.pos++
		return s, nil
	}
	if p.cur().kind == "id" {
		s := strings.ToLower(strings.Trim(p.cur().text, "`"))
		p.pos++
		return s, nil
	}
	return "", fmt.Errorf("expected handler condition near %q", p.cur().text)
}

func (p *rParser) parseOneStatement() (rStmt, error) {
	if p.cur().kind == "id" && p.peek(1).kind == "sym" && p.peek(1).text == ":" {
		// Labeled loop/block: label: LOOP ... END LOOP label
		p.pos += 2
		return p.parseOneStatement()
	}
	if p.cur().kind == "id" {
		switch strings.ToUpper(p.cur().text) {
		case "BEGIN":
			p.pos++
			body, err := p.parseStatementList(map[string]bool{"END": true})
			if err != nil {
				return nil, err
			}
			if err := p.expectKw("END"); err != nil {
				return nil, err
			}
			// Optional block label before next statement terminator.
			if p.cur().kind == "id" && !p.isKw("IF") && !p.isKw("WHILE") && !p.isKw("LOOP") && !p.isKw("REPEAT") && !p.isKw("CASE") {
				// label only if followed by semicolon/end
				if p.peek(1).kind == "eof" || (p.peek(1).kind == "sym" && p.peek(1).text == ";") {
					p.pos++
				}
			}
			return &rBlock{body: body}, nil
		case "IF":
			p.pos++
			var conds []string
			var blocks [][]rStmt
			cond := p.sliceUntil(func(t rTok) bool { return t.kind == "id" && strings.EqualFold(t.text, "THEN") })
			if err := p.expectKw("THEN"); err != nil {
				return nil, err
			}
			body, err := p.parseStatementList(map[string]bool{"ELSEIF": true, "ELSE": true, "END": true})
			if err != nil {
				return nil, err
			}
			conds = append(conds, cond)
			blocks = append(blocks, body)
			for p.isKw("ELSEIF") || p.isKw("ELSEIF") || p.isKw("ELSIF") {
				p.pos++
				c2 := p.sliceUntil(func(t rTok) bool { return t.kind == "id" && strings.EqualFold(t.text, "THEN") })
				if err := p.expectKw("THEN"); err != nil {
					return nil, err
				}
				b2, err := p.parseStatementList(map[string]bool{"ELSEIF": true, "ELSE": true, "END": true})
				if err != nil {
					return nil, err
				}
				conds = append(conds, c2)
				blocks = append(blocks, b2)
			}
			var elseB []rStmt
			if p.isKw("ELSE") {
				p.pos++
				var err error
				elseB, err = p.parseStatementList(map[string]bool{"END": true})
				if err != nil {
					return nil, err
				}
			}
			if err := p.expectKw("END"); err != nil {
				return nil, err
			}
			if err := p.expectKw("IF"); err != nil {
				return nil, err
			}
			if p.isSym(";") {
				p.pos++
			}
			return &rIf{conds: conds, blocks: blocks, elseB: elseB}, nil
		case "WHILE":
			p.pos++
			cond := p.sliceUntil(func(t rTok) bool { return t.kind == "id" && strings.EqualFold(t.text, "DO") })
			if err := p.expectKw("DO"); err != nil {
				return nil, err
			}
			body, err := p.parseStatementList(map[string]bool{"END": true})
			if err != nil {
				return nil, err
			}
			if err := p.expectKw("END"); err != nil {
				return nil, err
			}
			if err := p.expectKw("WHILE"); err != nil {
				return nil, err
			}
			if p.cur().kind == "id" {
				p.pos++
			}
			if p.isSym(";") {
				p.pos++
			}
			return &rWhile{cond: cond, body: body}, nil
		case "LOOP":
			p.pos++
			body, err := p.parseStatementList(map[string]bool{"END": true})
			if err != nil {
				return nil, err
			}
			if err := p.expectKw("END"); err != nil {
				return nil, err
			}
			if err := p.expectKw("LOOP"); err != nil {
				return nil, err
			}
			if p.cur().kind == "id" {
				p.pos++
			}
			if p.isSym(";") {
				p.pos++
			}
			return &rLoop{body: body}, nil
		case "REPEAT":
			p.pos++
			body, err := p.parseStatementList(map[string]bool{"UNTIL": true})
			if err != nil {
				return nil, err
			}
			if err := p.expectKw("UNTIL"); err != nil {
				return nil, err
			}
			cond := p.sliceUntil(func(t rTok) bool { return t.kind == "id" && strings.EqualFold(t.text, "END") })
			if err := p.expectKw("END"); err != nil {
				return nil, err
			}
			if err := p.expectKw("REPEAT"); err != nil {
				return nil, err
			}
			if p.cur().kind == "id" {
				p.pos++
			}
			if p.isSym(";") {
				p.pos++
			}
			return &rRepeat{body: body, cond: cond}, nil
		case "CASE":
			p.pos++
			var operand string
			if !p.isKw("WHEN") {
				operand = p.sliceUntil(func(t rTok) bool { return t.kind == "id" && strings.EqualFold(t.text, "WHEN") })
			}
			var whens []string
			var blocks [][]rStmt
			var elseB []rStmt
			for p.isKw("WHEN") {
				p.pos++
				w := p.sliceUntil(func(t rTok) bool { return t.kind == "id" && strings.EqualFold(t.text, "THEN") })
				if err := p.expectKw("THEN"); err != nil {
					return nil, err
				}
				b, err := p.parseStatementList(map[string]bool{"WHEN": true, "ELSE": true, "END": true})
				if err != nil {
					return nil, err
				}
				whens = append(whens, w)
				blocks = append(blocks, b)
			}
			if p.isKw("ELSE") {
				p.pos++
				var err error
				elseB, err = p.parseStatementList(map[string]bool{"END": true})
				if err != nil {
					return nil, err
				}
			}
			if err := p.expectKw("END"); err != nil {
				return nil, err
			}
			if err := p.expectKw("CASE"); err != nil {
				return nil, err
			}
			if p.isSym(";") {
				p.pos++
			}
			return &rCase{operand: operand, whens: whens, blocks: blocks, elseB: elseB}, nil
		case "DECLARE":
			p.pos++
			// Cursor / handler / condition declarations.
			if p.cur().kind == "id" {
				up0 := strings.ToUpper(p.cur().text)
				if (up0 == "CONTINUE" || up0 == "EXIT" || up0 == "UNDO") &&
					p.peek(1).kind == "id" && strings.EqualFold(p.peek(1).text, "HANDLER") {
					kind := up0
					if kind == "UNDO" {
						kind = "EXIT"
					}
					p.pos += 2 // kind HANDLER
					if err := p.expectKw("FOR"); err != nil {
						return nil, err
					}
					cond, err := p.parseHandlerCondition()
					if err != nil {
						return nil, err
					}
					if p.isSym(";") {
						p.pos++
					}
					body, err := p.parseOneStatement()
					if err != nil {
						return nil, err
					}
					if p.isSym(";") {
						p.pos++
					}
					var stmts []rStmt
					if body != nil {
						stmts = append(stmts, body)
					}
					return &rDeclareHandler{kind: kind, condition: cond, body: stmts}, nil
				}
				if p.peek(1).kind == "id" && strings.EqualFold(p.peek(1).text, "CURSOR") {
					name := strings.ToLower(strings.Trim(p.cur().text, "`"))
					p.pos += 2
					if err := p.expectKw("FOR"); err != nil {
						return nil, err
					}
					q := p.readToSemicolon()
					return &rDeclareCursor{name: name, query: q}, nil
				}
				if p.peek(1).kind == "id" && strings.EqualFold(p.peek(1).text, "CONDITION") {
					name := strings.ToLower(strings.Trim(p.cur().text, "`"))
					p.pos += 2
					if err := p.expectKw("FOR"); err != nil {
						return nil, err
					}
					cond, err := p.parseHandlerCondition()
					if err != nil {
						return nil, err
					}
					p.readToSemicolon()
					return &rDeclareCondition{name: name, condition: cond}, nil
				}
			}
			raw := p.readToSemicolon()
			decl := &rDeclare{}
			declToks := lexRoutineSQL(raw)
			di := 0
			for di < len(declToks) {
				t := declToks[di]
				if t.kind == "id" && strings.EqualFold(t.text, "DEFAULT") {
					if di+1 < len(declToks) {
						decl.defExpr = strings.TrimSpace(raw[declToks[di+1].start:])
					}
					break
				}
				if t.kind == "id" && di == 0 {
					decl.names = append(decl.names, strings.ToLower(strings.Trim(t.text, "`")))
					di++
					for di < len(declToks) && declToks[di].kind == "sym" && declToks[di].text == "," {
						di++
						if di < len(declToks) && declToks[di].kind == "id" {
							decl.names = append(decl.names, strings.ToLower(strings.Trim(declToks[di].text, "`")))
							di++
						}
					}
					// skip type tokens until DEFAULT or end
					continue
				}
				di++
			}
			return decl, nil
		case "OPEN":
			p.pos++
			name := ""
			if p.cur().kind == "id" {
				name = strings.ToLower(strings.Trim(p.cur().text, "`"))
				p.pos++
			}
			p.readToSemicolon()
			return &rOpenCursor{name: name}, nil
		case "CLOSE":
			p.pos++
			name := ""
			if p.cur().kind == "id" {
				name = strings.ToLower(strings.Trim(p.cur().text, "`"))
				p.pos++
			}
			p.readToSemicolon()
			return &rCloseCursor{name: name}, nil
		case "FETCH":
			p.pos++
			if p.isKw("NEXT") || p.isKw("PRIOR") || p.isKw("FIRST") || p.isKw("LAST") {
				p.pos++
			}
			if p.isKw("FROM") || p.isKw("IN") {
				p.pos++
			}
			name := ""
			if p.cur().kind == "id" {
				name = strings.ToLower(strings.Trim(p.cur().text, "`"))
				p.pos++
			}
			if p.isKw("INTO") {
				p.pos++
			}
			var vars []string
			for p.cur().kind == "id" {
				vars = append(vars, strings.ToLower(strings.Trim(p.cur().text, "`")))
				p.pos++
				if p.isSym(",") {
					p.pos++
					continue
				}
				break
			}
			p.readToSemicolon()
			return &rFetchCursor{name: name, vars: vars}, nil
		case "LEAVE":
			p.pos++
			label := ""
			if p.cur().kind == "id" {
				label = strings.ToLower(p.cur().text)
				p.pos++
			}
			p.readToSemicolon()
			return &rLeave{label: label}, nil
		case "ITERATE":
			p.pos++
			label := ""
			if p.cur().kind == "id" {
				label = strings.ToLower(p.cur().text)
				p.pos++
			}
			p.readToSemicolon()
			return &rIterate{label: label}, nil
		case "RETURN":
			p.pos++
			raw := p.readToSemicolon()
			return &rReturn{expr: raw}, nil
		}
	}
	raw := p.readToSemicolon()
	if raw == "" {
		p.pos++
		return &rNoop{}, nil
	}
	return &rSQL{sql: raw}, nil
}

type routineFlow struct {
	ret     bool
	retVal  any
	leave   string
	iterate string
}

var errRoutineNotFound = errors.New("no data - zero rows fetched, selected, or processed")

type routineCursor struct {
	open bool
	rows [][]any
	pos  int
}

type routineHandler struct {
	kind      string
	condition string
	body      []rStmt
}

type routineExec struct {
	db            *DB
	ctx           *evalCtx
	vars          map[string]any
	aliases       map[string]any
	depth         int
	cursors       map[string]*routineCursor
	cursorQueries map[string]string
	handlers      []routineHandler
	conditions    map[string]string
	isTrigger     bool
	triggerOld    map[string]any
	triggerNew    map[string]any
	lastRowCount  int64
	activeHandler map[int]bool
}

func (re *routineExec) ensureState() {
	if re.cursors == nil {
		re.cursors = map[string]*routineCursor{}
	}
	if re.cursorQueries == nil {
		re.cursorQueries = map[string]string{}
	}
	if re.conditions == nil {
		re.conditions = map[string]string{}
	}
}

func sqlStateForRoutineError(err error) string {
	if err == nil {
		return "00000"
	}
	if errors.Is(err, errRoutineNotFound) {
		return "02000"
	}
	var diag *mysqlDiagnosticError
	if errors.As(err, &diag) {
		if diag.state != "" {
			return diag.state
		}
		switch diag.code {
		case 1062, 1048, 1451, 1452:
			return "23000"
		case 1264, 1265, 1292, 1366, 1406, 1690:
			if diag.code == 1292 || diag.code == 1366 {
				return "22007"
			}
			return "22003"
		case 1365:
			return "22012"
		case 1329:
			return "02000"
		}
		return mysqlStateForCode(diag.code)
	}
	low := strings.ToLower(err.Error())
	switch {
	case strings.Contains(low, "not found") || strings.Contains(low, "no data"):
		return "02000"
	case strings.Contains(low, "duplicate"):
		return "23000"
	case strings.Contains(low, "does not exist") || strings.Contains(low, "doesn't exist"):
		return "42S02"
	case strings.Contains(low, "division by zero"):
		return "22012"
	}
	return "HY000"
}

func (re *routineExec) conditionMatches(cond string, err error) bool {
	cond = strings.TrimSpace(cond)
	up := strings.ToUpper(cond)
	state := sqlStateForRoutineError(err)
	switch {
	case up == "SQLEXCEPTION":
		return errors.Is(err, errRoutineNotFound) == false && !strings.HasPrefix(state, "01") && state != "02000"
	case up == "SQLWARNING":
		return strings.HasPrefix(state, "01")
	case up == "NOT FOUND":
		return errors.Is(err, errRoutineNotFound) || state == "02000"
	case strings.HasPrefix(up, "SQLSTATE "):
		want := strings.ToUpper(strings.TrimSpace(cond[len("SQLSTATE "):]))
		return strings.EqualFold(want, state)
	case up != "" && up[0] >= '0' && up[0] <= '9':
		var diag *mysqlDiagnosticError
		if errors.As(err, &diag) {
			return strconv.Itoa(diag.code) == up
		}
		return false
	default:
		// Declared condition name.
		if direct, ok := re.conditions[strings.ToLower(cond)]; ok {
			for _, part := range strings.Split(direct, ",") {
				if re.conditionMatches(part, err) {
					return true
				}
			}
		}
		return false
	}
}

func (re *routineExec) handleRoutineError(err error) (routineFlow, bool, error) {
	if err == nil {
		return routineFlow{}, false, nil
	}
	for i := len(re.handlers) - 1; i >= 0; i-- {
		if re.activeHandler != nil && re.activeHandler[i] {
			continue
		}
		h := re.handlers[i]
		matched := false
		for _, cond := range strings.Split(h.condition, ",") {
			if re.conditionMatches(cond, err) {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		if re.activeHandler == nil {
			re.activeHandler = map[int]bool{}
		}
		re.activeHandler[i] = true
		re.db.pushDiagStack()
		flow, herr := re.execStmts(h.body)
		re.db.popDiagStack()
		delete(re.activeHandler, i)
		if herr != nil {
			return routineFlow{}, true, herr
		}
		if strings.EqualFold(h.kind, "EXIT") {
			return routineFlow{ret: true}, true, nil
		}
		return flow, true, nil
	}
	return routineFlow{}, false, nil
}

func (re *routineExec) evalExprSQL(expr string) (any, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return nil, nil
	}
	if re.isTrigger {
		expr = substituteTriggerRefs(expr, re.triggerOld, re.triggerNew)
	}
	ctx := re.ctx
	if ctx == nil {
		ctx = newEvalCtx(re.db, nil, nil)
	}
	env := ctx.withRow(&rowCtx{rel: &relation{}, vals: nil})
	env.aliases = re.aliases
	uv := make(map[string]any, len(re.db.userVars)+len(re.vars))
	for k, v := range re.db.userVars {
		uv[k] = v
	}
	for k, v := range re.vars {
		uv[k] = v
	}
	env.userVars = uv
	env.bindVars = re.vars
	st, err := query.Parse("SELECT " + strings.TrimSpace(expr))
	if err != nil {
		return nil, err
	}
	if st.Kind != "select" || st.Select == nil || len(st.Select.Items) == 0 {
		return nil, fmt.Errorf("invalid procedure expression %q", expr)
	}
	return evalE(env, st.Select.Items[0].Expr)
}

func (re *routineExec) execProgram(stmts []rStmt) (routineFlow, error) {
	re.depth++
	if re.depth > 64 {
		re.depth--
		return routineFlow{}, fmt.Errorf("stored routine recursion limit exceeded")
	}
	defer func() { re.depth-- }()
	return re.execStmts(stmts)
}

func (re *routineExec) execStmts(stmts []rStmt) (routineFlow, error) {
	for _, st := range stmts {
		flow, err := re.execStmt(st)
		if err != nil {
			return routineFlow{}, err
		}
		if flow.ret || flow.leave != "" || flow.iterate != "" {
			return flow, nil
		}
	}
	return routineFlow{}, nil
}

func (re *routineExec) execStmt(st rStmt) (routineFlow, error) {
	switch x := st.(type) {
	case *rNoop:
		return routineFlow{}, nil
	case *rBlock:
		return re.execStmts(x.body)
	case *rIf:
		for i, cond := range x.conds {
			v, err := re.evalExprSQL(cond)
			if err != nil {
				return routineFlow{}, err
			}
			if ok, err := truthyValue(v); err == nil && ok {
				return re.execStmts(x.blocks[i])
			}
		}
		if x.elseB != nil {
			return re.execStmts(x.elseB)
		}
		return routineFlow{}, nil
	case *rWhile:
		for i := 0; i < 1000000; i++ {
			v, err := re.evalExprSQL(x.cond)
			if err != nil {
				return routineFlow{}, err
			}
			ok, err := truthyValue(v)
			if err != nil || !ok {
				break
			}
			flow, err := re.execStmts(x.body)
			if err != nil {
				return routineFlow{}, err
			}
			if flow.ret {
				return flow, nil
			}
			if flow.leave != "" {
				return routineFlow{}, nil
			}
		}
		return routineFlow{}, nil
	case *rLoop:
		for i := 0; i < 1000000; i++ {
			flow, err := re.execStmts(x.body)
			if err != nil {
				return routineFlow{}, err
			}
			if flow.ret {
				return flow, nil
			}
			if flow.leave != "" {
				return routineFlow{}, nil
			}
		}
		return routineFlow{}, nil
	case *rRepeat:
		for i := 0; i < 1000000; i++ {
			flow, err := re.execStmts(x.body)
			if err != nil {
				return routineFlow{}, err
			}
			if flow.ret {
				return flow, nil
			}
			if flow.leave != "" {
				return routineFlow{}, nil
			}
			v, err := re.evalExprSQL(x.cond)
			if err != nil {
				return routineFlow{}, err
			}
			if ok, err := truthyValue(v); err == nil && ok {
				break
			}
		}
		return routineFlow{}, nil
	case *rCase:
		var operand any
		var err error
		if x.operand != "" {
			operand, err = re.evalExprSQL(x.operand)
			if err != nil {
				return routineFlow{}, err
			}
		}
		for i, w := range x.whens {
			v, err := re.evalExprSQL(w)
			if err != nil {
				return routineFlow{}, err
			}
			matched := false
			if x.operand != "" {
				c, hasNull, cerr := compareSQL(operand, v)
				matched = cerr == nil && !hasNull && c == 0
			} else {
				matched, _ = truthyValue(v)
			}
			if matched {
				return re.execStmts(x.blocks[i])
			}
		}
		if x.elseB != nil {
			return re.execStmts(x.elseB)
		}
		return routineFlow{}, nil
	case *rDeclare:
		var defVal any
		if x.defExpr != "" {
			v, err := re.evalExprSQL(x.defExpr)
			if err != nil {
				return routineFlow{}, err
			}
			defVal = v
		}
		for _, name := range x.names {
			if _, exists := re.vars[name]; !exists {
				re.vars[name] = defVal
				re.aliases[name] = defVal
			}
			if re.vars[name] == nil && defVal != nil {
				re.vars[name] = defVal
				re.aliases[name] = defVal
			}
		}
		return routineFlow{}, nil
	case *rLeave:
		return routineFlow{leave: x.label}, nil
	case *rIterate:
		return routineFlow{iterate: x.label}, nil
	case *rReturn:
		v, err := re.evalExprSQL(x.expr)
		if err != nil {
			return routineFlow{}, err
		}
		return routineFlow{ret: true, retVal: v}, nil
	case *rSQL:
		err := re.execSimpleSQL(x.sql)
		trimUp := strings.ToUpper(strings.TrimSpace(stripSQLComments(x.sql)))
		skipDiag := strings.HasPrefix(trimUp, "GET ") && (strings.Contains(trimUp, "DIAGNOSTICS"))
		if err != nil {
			re.db.recordDiagError(x.sql, err)
			if flow, handled, herr := re.handleRoutineError(err); handled {
				return flow, herr
			}
			return routineFlow{}, err
		}
		if !skipDiag {
			re.db.recordDiagSuccess(x.sql, re.lastRowCount)
		}
		return routineFlow{}, nil
	case *rDeclareCursor:
		re.ensureState()
		re.cursorQueries[x.name] = x.query
		return routineFlow{}, nil
	case *rDeclareCondition:
		re.ensureState()
		re.conditions[x.name] = x.condition
		return routineFlow{}, nil
	case *rDeclareHandler:
		re.ensureState()
		re.handlers = append(re.handlers, routineHandler{kind: x.kind, condition: x.condition, body: x.body})
		return routineFlow{}, nil
	case *rOpenCursor:
		re.ensureState()
		q, ok := re.cursorQueries[x.name]
		if !ok {
			return routineFlow{}, fmt.Errorf("cursor %q is not declared", x.name)
		}
		subst := re.substituteVars(q)
		st, err := query.Parse(subst)
		if err != nil {
			return routineFlow{}, err
		}
		var rel *relation
		if st.Kind == "select" && st.Select != nil {
			rel, err = newEvalCtx(re.db, nil, nil).evalQuerySelect(st.Select)
			if err != nil {
				return routineFlow{}, err
			}
		}
		rows := [][]any(nil)
		if rel != nil {
			rows = rel.rows
		}
		re.cursors[x.name] = &routineCursor{open: true, rows: rows}
		return routineFlow{}, nil
	case *rCloseCursor:
		re.ensureState()
		if cur, ok := re.cursors[x.name]; ok {
			cur.open = false
		}
		return routineFlow{}, nil
	case *rFetchCursor:
		re.ensureState()
		cur, ok := re.cursors[x.name]
		if !ok || !cur.open {
			err := fmt.Errorf("cursor %q is not open", x.name)
			if flow, handled, herr := re.handleRoutineError(err); handled {
				return flow, herr
			}
			return routineFlow{}, err
		}
		if cur.pos >= len(cur.rows) {
			if flow, handled, herr := re.handleRoutineError(errRoutineNotFound); handled {
				return flow, herr
			}
			return routineFlow{}, errRoutineNotFound
		}
		row := cur.rows[cur.pos]
		cur.pos++
		for i, raw := range x.vars {
			var v any
			if i < len(row) {
				v = row[i]
			}
			name := strings.ToLower(strings.Trim(raw, "`@ "))
			re.vars[name] = v
			re.aliases[name] = v
			if strings.HasPrefix(raw, "@") {
				re.db.userVars[name] = v
			}
		}
		return routineFlow{}, nil
	}
	return routineFlow{}, nil
}

// substituteRoutineVars replaces identifier tokens matching local variables
// (and @user variables) with SQL literals, so DML statements executed through
// the query parser can reference routine variables.
func (re *routineExec) substituteVars(sql string) string {
	if len(re.vars) == 0 && len(re.aliases) == 0 && len(re.db.userVars) == 0 {
		return sql
	}
	lookup := func(name string) (any, bool) {
		low := strings.ToLower(name)
		if v, ok := re.vars[low]; ok {
			return v, true
		}
		if v, ok := re.aliases[low]; ok {
			return v, true
		}
		if strings.HasPrefix(low, "@") {
			low = low[1:]
			if v, ok := re.db.userVars[low]; ok {
				return v, true
			}
		}
		if v, ok := re.db.userVars[low]; ok {
			return v, true
		}
		return nil, false
	}
	toks := lexRoutineSQL(sql)
	// Mark identifiers that are column-list / assignment-LHS positions so they
	// are not replaced by same-named routine variables.
	skip := make([]bool, len(toks))
	markColumnList := func(startIdx int) {
		// Find the target table identifier then its optional '(' column list.
		j := startIdx
		for j < len(toks) && toks[j].kind == "id" &&
			(strings.EqualFold(toks[j].text, "INTO") || strings.EqualFold(toks[j].text, "FROM") || strings.EqualFold(toks[j].text, "TABLE")) {
			j++
		}
		if j < len(toks) && toks[j].kind == "id" {
			j++
			// qualified name
			for j+1 < len(toks) && toks[j].kind == "sym" && toks[j].text == "." && toks[j+1].kind == "id" {
				j += 2
			}
			if j < len(toks) && toks[j].kind == "sym" && toks[j].text == "(" {
				depth := 1
				j++
				for j < len(toks) && depth > 0 {
					if toks[j].kind == "sym" && toks[j].text == "(" {
						depth++
					} else if toks[j].kind == "sym" && toks[j].text == ")" {
						depth--
					} else if depth == 1 && toks[j].kind == "id" {
						skip[j] = true
					}
					j++
				}
			}
		}
	}
	markSetLHS := func(startIdx int) {
		depth := 0
		expectLHS := true
		for j := startIdx; j < len(toks); j++ {
			t := toks[j]
			if t.kind == "sym" {
				switch t.text {
				case "(":
					depth++
				case ")":
					if depth > 0 {
						depth--
					}
				case "=", ":=":
					if depth == 0 {
						expectLHS = false
					}
				case ",":
					if depth == 0 {
						expectLHS = true
					}
				}
				continue
			}
			if depth == 0 && expectLHS && t.kind == "id" {
				if strings.EqualFold(t.text, "SELECT") || strings.EqualFold(t.text, "WHERE") || strings.EqualFold(t.text, "ORDER") {
					break
				}
				skip[j] = true
			}
		}
	}
	for i, t := range toks {
		if t.kind != "id" {
			continue
		}
		up := strings.ToUpper(t.text)
		if up == "INTO" || (up == "UPDATE" && !(i > 0 && toks[i-1].kind == "id" && strings.EqualFold(toks[i-1].text, "FOR"))) ||
			(up == "FROM" && i > 0 && (strings.EqualFold(toks[0].text, "DELETE") || strings.EqualFold(toks[0].text, "UPDATE"))) {
			markColumnList(i)
		}
		if up == "SET" {
			markSetLHS(i + 1)
		}
		if i+1 < len(toks) && toks[i+1].kind == "sym" && toks[i+1].text == "." {
			skip[i] = true
		}
		if i > 0 && toks[i-1].kind == "sym" && toks[i-1].text == "." {
			skip[i] = true
		}
	}
	var b strings.Builder
	last := 0
	for ti, t := range toks {
		if t.kind != "id" || skip[ti] {
			continue
		}
		name := strings.TrimPrefix(strings.Trim(t.text, "`"), "@")
		if strings.HasPrefix(t.text, "@") {
			name = "@" + strings.ToLower(name)
		}
		v, ok := lookup(name)
		if !ok {
			// keyword or table alias: keep
			continue
		}
		b.WriteString(sql[last:t.start])
		b.WriteString(sqlLiteral(v))
		last = t.end
	}
	if last == 0 {
		return sql
	}
	b.WriteString(sql[last:])
	return b.String()
}

var reTriggerSetNew = regexp.MustCompile(`(?is)^\s*set\s+(new|old)\s*\.\s*` + "`?" + `([A-Za-z_][A-Za-z0-9_]*)` + "`?" + `\s*(?::=|=)\s*(.+?)\s*;?\s*$`)

func (re *routineExec) execSimpleSQL(stmt string) error {
	trimmed := strings.TrimSpace(stripSQLComments(stmt))
	re.lastRowCount = -1
	if trimmed == "" {
		return nil
	}
	up := strings.ToUpper(trimmed)
	switch {
	case strings.HasPrefix(up, "SIGNAL ") || strings.EqualFold(trimmed, "SIGNAL"):
		return re.execSignalStatement(trimmed, false)
	case strings.HasPrefix(up, "RESIGNAL ") || strings.EqualFold(trimmed, "RESIGNAL"):
		return re.execSignalStatement(trimmed, true)
	case strings.HasPrefix(up, "GET "):
		return re.execGetDiagnostics(trimmed)
	}
	re.db.clearWarnings()
	if re.isTrigger {
		if m := reTriggerSetNew.FindStringSubmatch(trimmed); m != nil {
			kind := strings.ToUpper(m[1])
			col := strings.ToLower(m[2])
			rhs := substituteTriggerRefs(strings.TrimSpace(m[3]), re.triggerOld, re.triggerNew)
			if kind == "NEW" {
				v, err := re.evalExprSQL(rhs)
				if err != nil {
					return err
				}
				if re.triggerNew == nil {
					return fmt.Errorf("cannot assign NEW in this trigger")
				}
				if _, ok := re.triggerNew[col]; !ok {
					return fmt.Errorf("Unknown column '%s' in 'NEW'", col)
				}
				re.triggerNew[col] = v
				return nil
			}
			return fmt.Errorf("cannot assign to OLD in a trigger")
		}
		subst := substituteTriggerRefs(trimmed, re.triggerOld, re.triggerNew)
		cp := *re
		cp.isTrigger = false
		return cp.execSimpleSQL(subst)
	}
	switch {
	case strings.HasPrefix(up, "PREPARE "):
		_, _, err := re.db.execPrepareSQL("prepare", re.substituteVars(trimmed), nil)
		return err
	case strings.HasPrefix(up, "EXECUTE "):
		_, _, err := re.db.execPrepareSQL("execute", re.substituteVars(trimmed), nil)
		return err
	case strings.HasPrefix(up, "DEALLOCATE ") || strings.HasPrefix(up, "DROP PREPARE"):
		_, _, err := re.db.execPrepareSQL("deallocate", trimmed, nil)
		return err
	case strings.HasPrefix(up, "SET "):
		re.lastRowCount = 0
		rest := strings.TrimSpace(trimmed[4:])
		// Multiple assignments separated by commas at top level.
		for _, part := range splitTopLevelCommaSQL(rest) {
			eq := findTopLevelAssign(part)
			if eq < 0 {
				if handled, err := re.db.execSetSQL("SET " + part); handled {
					if err != nil {
						return err
					}
					continue
				}
				if _, err := re.db.execSetUserVarSQL("SET " + part); err != nil {
					return err
				}
				continue
			}
			lhs := strings.TrimSpace(part[:eq])
			if !strings.HasPrefix(strings.TrimSpace(lhs), "@") {
				if handled, err := re.db.execSetSQL("SET " + part); handled {
					if err != nil {
						return err
					}
					continue
				}
			}
			rhs := strings.TrimSpace(strings.TrimLeft(part[eq+1:], "=:"))
			v, err := re.evalExprSQL(rhs)
			if err != nil {
				return fmt.Errorf("routine SET: %w", err)
			}
			name := strings.ToLower(strings.Trim(lhs, "`@ "))
			re.vars[name] = v
			re.aliases[name] = v
			if strings.HasPrefix(strings.TrimSpace(lhs), "@") {
				re.db.userVars[name] = v
			}
		}
		return nil
	case strings.HasPrefix(up, "SELECT ") || strings.HasPrefix(up, "WITH ") || strings.HasPrefix(up, "VALUES "):
		// SELECT ... INTO var1, var2
		if intoIdx := findTopLevelWord(trimmed, "INTO"); intoIdx >= 0 {
			selectPart := strings.TrimSpace(trimmed[:intoIdx])
			rest := strings.TrimSpace(trimmed[intoIdx+len("INTO"):])
			fromIdx := findTopLevelWord(rest, "FROM")
			var targets string
			if fromIdx >= 0 {
				targets = strings.TrimSpace(rest[:fromIdx])
				fromPart := strings.TrimSpace(rest[fromIdx:])
				// Reconstruct SELECT items + FROM ... and evaluate first row.
				st, err := query.Parse(re.substituteVars(selectPart) + " " + re.substituteVars(fromPart))
				if err == nil && st.Select != nil {
					if err := re.db.authorizeFrameStatement(st, selectPart+" "+fromPart); err != nil {
						return err
					}
					rel, err := newEvalCtx(re.db, nil, nil).evalQuerySelect(st.Select)
					if err != nil {
						return err
					}
					if len(rel.rows) == 0 {
						return errRoutineNotFound
					}
					names := splitTopLevelCommaSQL(targets)
					for i, name := range names {
						if i < len(rel.rows[0]) {
							nRaw := strings.TrimSpace(name)
							n := strings.ToLower(strings.Trim(nRaw, "`@ "))
							re.vars[n] = rel.rows[0][i]
							re.aliases[n] = rel.rows[0][i]
							if strings.HasPrefix(nRaw, "@") {
								re.db.userVars[n] = rel.rows[0][i]
							}
						}
					}
					re.lastRowCount = 1
					return nil
				}
			}
			items := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(selectPart, "SELECT"), "select"))
			names := splitTopLevelCommaSQL(targets)
			exprs := splitTopLevelCommaSQL(items)
			for i, name := range names {
				var v any
				if i < len(exprs) {
					var err error
					v, err = re.evalExprSQL(exprs[i])
					if err != nil {
						return err
					}
				}
				nRaw := strings.TrimSpace(name)
				n := strings.ToLower(strings.Trim(nRaw, "`@ "))
				re.vars[n] = v
				re.aliases[n] = v
				if strings.HasPrefix(nRaw, "@") {
					re.db.userVars[n] = v
				}
			}
			re.lastRowCount = 1
			return nil
		}
		subst := re.substituteVars(trimmed)
		st, err := query.Parse(subst)
		if err != nil {
			return err
		}
		if err := re.db.authorizeFrameStatement(st, subst); err != nil {
			return err
		}
		if st.Select != nil {
			// Evaluate the query; result rows are discarded in procedures.
			rel, err := newEvalCtx(re.db, nil, nil).evalQuerySelect(st.Select)
			if err == nil && rel != nil {
				re.lastRowCount = -1
			}
			return err
		}
		return nil
	case strings.HasPrefix(up, "INSERT ") || strings.HasPrefix(up, "UPDATE ") || strings.HasPrefix(up, "DELETE ") || strings.HasPrefix(up, "REPLACE "):
		subst := re.substituteVars(trimmed)
		st, err := query.Parse(subst)
		if err != nil {
			return err
		}
		if err := re.db.authorizeFrameStatement(st, subst); err != nil {
			return err
		}
		res, err := re.db.execStmtLocked(st, subst, nil)
		if err == nil {
			re.lastRowCount = res.RowsAffected
		}
		return err
	case strings.HasPrefix(up, "CALL "):
		local := map[string]any{}
		for k, v := range re.vars {
			local[k] = v
		}
		_, _, err := re.db.execCallSQLFull(trimmed, nil, local, func(name string, v any) {
			nRaw := strings.TrimSpace(name)
			n := strings.ToLower(strings.Trim(nRaw, "`@ "))
			re.vars[n] = v
			re.aliases[n] = v
			if strings.HasPrefix(nRaw, "@") {
				re.db.userVars[n] = v
			}
		})
		if err == nil {
			re.lastRowCount = 0
		}
		return err
	case strings.HasPrefix(up, "DO "):
		rest := strings.TrimSpace(trimmed[3:])
		for _, e := range splitTopLevelCommaSQL(rest) {
			if _, err := re.evalExprSQL(e); err != nil {
				return err
			}
		}
		re.lastRowCount = 0
		return nil
	case strings.HasPrefix(up, "SIGNAL "):
		return re.execSignalStatement(trimmed, false)
	case strings.HasPrefix(up, "DROP "), strings.HasPrefix(up, "TRUNCATE "), strings.HasPrefix(up, "ALTER "):
		st, err := query.Parse(trimmed)
		if err != nil {
			return err
		}
		if err := re.db.authorizeFrameStatement(st, trimmed); err != nil {
			return err
		}
		res, err := re.db.execStmtLocked(st, trimmed, nil)
		if err == nil {
			re.lastRowCount = res.RowsAffected
		}
		return err
	}
	return fmt.Errorf("unsupported statement in stored routine: %s", trimmed)
}

func findTopLevelAssign(s string) int {
	depth := 0
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote = c
			continue
		}
		switch c {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case '=':
			if depth == 0 {
				if i > 0 && (s[i-1] == ':' || s[i-1] == '<' || s[i-1] == '>' || s[i-1] == '!') {
					continue
				}
				return i
			}
		case ':':
			if depth == 0 && i+1 < len(s) && s[i+1] == '=' {
				return i
			}
		}
	}
	return -1
}

func findTopLevelWord(s, word string) int {
	depth := 0
	var quote byte
	wl := len(word)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote = c
			continue
		}
		switch c {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 && i+wl <= len(s) && strings.EqualFold(s[i:i+wl], word) {
				beforeOK := i == 0 || !isIdentChar(s[i-1])
				afterOK := i+wl >= len(s) || !isIdentChar(s[i+wl])
				if beforeOK && afterOK {
					return i
				}
			}
		}
	}
	return -1
}

// ---- stored function evaluation from expressions ----

func (db *DB) evalStoredFunction(fc *query.FuncCall, ctx *evalCtx) (any, bool, error) {
	if db == nil || fc == nil || fc.Over != nil {
		return nil, false, nil
	}
	name := cleanTableToken(strings.ToLower(fc.Name))
	rd, ok := db.routines[name]
	if !ok {
		return nil, false, nil
	}
	if rd.Kind == "udf" {
		args := make([]any, len(fc.Args))
		for i, a := range fc.Args {
			v, err := evalE(ctx, a)
			if err != nil {
				return nil, true, err
			}
			args[i] = v
		}
		if fnRaw, exists := udfLibraryRegistry.Load(udfLibraryKey(rd.Library, name)); exists {
			v, err := fnRaw.(UDFFunc)(args)
			return v, true, err
		}
		if fnRaw, exists := udfRegistry.Load(name); exists {
			v, err := fnRaw.(UDFFunc)(args)
			return v, true, err
		}
		if rd.Aggregate {
			if fnRaw, exists := udfAggregateRegistry.Load(name); exists {
				if fn, ok := fnRaw.(UDFAggregateFunc); ok {
					v, err := fn([][]any{args})
					return v, true, err
				}
			}
		}
		if UDFHelperCommand() != "" {
			v, err := callUDFHelperScalar(rd, args)
			if err != nil {
				return nil, true, err
			}
			return v, true, nil
		}
		lib := rd.Library
		return nil, true, &mysqlDiagnosticError{code: 1126, state: "HY000", message: fmt.Sprintf("Can't open shared library '%s' (errno: 0 %s: cannot open shared object file: No such file or directory)", lib, lib)}
	}
	if rd.Kind != "function" {
		return nil, false, nil
	}
	effUser, effRole, aerr := db.authorizeRoutineInvoke(rd, "FUNCTION")
	if aerr != nil {
		return nil, true, aerr
	}
	args := make([]any, len(fc.Args))
	for i, a := range fc.Args {
		v, err := evalE(ctx, a)
		if err != nil {
			return nil, true, err
		}
		args[i] = v
	}
	plist := parseRoutineParams(rd.ParamsSQL)
	vars := map[string]any{}
	aliases := map[string]any{}
	for i, p := range plist {
		var v any
		if i < len(args) {
			v = args[i]
		}
		vars[p.name] = v
		aliases[p.name] = v
	}
	if db.core.routineDepth.Add(1) > 64 {
		db.core.routineDepth.Add(-1)
		return nil, true, fmt.Errorf("stored function recursion limit exceeded")
	}
	defer db.core.routineDepth.Add(-1)
	prog, err := parseRoutineProgram(rd.BodySQL)
	if err != nil {
		return nil, true, fmt.Errorf("routine %s: %w", name, err)
	}
	re := &routineExec{db: db, ctx: ctx, vars: vars, aliases: aliases}
	db.pushSecurityFrame(effUser, effRole)
	flow, err := re.execProgram(prog)
	db.popSecurityFrame()
	if err != nil {
		return nil, true, err
	}
	if flow.ret {
		return flow.retVal, true, nil
	}
	return nil, true, nil
}

// ---- triggers ----

type triggerEvent struct {
	table   string
	event   string // insert, update, delete
	oldVals map[string]any
	newVals map[string]any
}

func decodeAnyRow(s *Schema, raw []byte) map[string]any {
	out := make(map[string]any, len(s.Columns))
	for i, c := range s.Columns {
		if c.Offset+c.Width > len(raw) {
			continue
		}
		v, err := DecodeColumn(s, i, raw)
		if err == nil {
			out[c.Name] = v
		}
	}
	return out
}

// queueTriggerEventLocked records a row-level trigger event when any trigger
// matches the table and inferred DML event.
func (db *DB) queueTriggerEventLocked(t *Table, oldRow, newRow []byte) {
	if len(db.triggers) == 0 || db.triggerDepth >= 8 {
		return
	}
	oldLive := len(oldRow) >= 1 && oldRow[0] == StatusLive
	newLive := len(newRow) >= 1 && newRow[0] == StatusLive
	event := ""
	switch {
	case !oldLive && newLive:
		event = "insert"
	case oldLive && newLive:
		event = "update"
	case oldLive && !newLive:
		event = "delete"
	default:
		return
	}
	matched := false
	for _, tr := range db.triggers {
		if tr.Enabled && tr.Event == event && strings.EqualFold(tr.Table, t.Schema.Name) {
			matched = true
			break
		}
	}
	if !matched {
		return
	}
	ev := triggerEvent{table: t.Schema.Name, event: event}
	if oldLive {
		ev.oldVals = decodeAnyRow(t.Schema, oldRow)
	}
	if newLive {
		ev.newVals = decodeAnyRow(t.Schema, newRow)
	}
	db.pendingTriggers = append(db.pendingTriggers, ev)
}

// runBeforeTriggersLocked executes matching BEFORE INSERT/UPDATE triggers and
// applies SET NEW.col mutations to newVals before the row is encoded.
func (db *DB) runBeforeTriggersLocked(schema *Schema, event string, oldVals, newVals map[string]any) error {
	if len(db.triggers) == 0 || db.triggerDepth >= 8 {
		return nil
	}
	var names []string
	for name, tr := range db.triggers {
		if tr.Enabled && strings.EqualFold(tr.Timing, "before") && tr.Event == event && strings.EqualFold(tr.Table, schema.Name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	sortStringsSimple(names)
	db.triggerDepth++
	defer func() { db.triggerDepth-- }()
	for _, nm := range names {
		tr := db.triggers[nm]
		prog, err := parseRoutineProgram(tr.BodySQL)
		if err != nil {
			return fmt.Errorf("trigger %s: %w", tr.Name, err)
		}
		re := &routineExec{
			db: db, ctx: newEvalCtx(db, nil, nil),
			vars: map[string]any{}, aliases: map[string]any{},
			isTrigger: true, triggerOld: oldVals, triggerNew: newVals,
		}
		if _, err := re.execProgram(prog); err != nil {
			return fmt.Errorf("trigger %s: %w", tr.Name, err)
		}
	}
	return nil
}

func sortStringsSimple(xs []string) {
	for i := 1; i < len(xs); i++ {
		for j := i; j > 0 && xs[j] < xs[j-1]; j-- {
			xs[j], xs[j-1] = xs[j-1], xs[j]
		}
	}
}

func (db *DB) firePendingTriggersLocked() error {
	if len(db.pendingTriggers) == 0 {
		return nil
	}
	db.triggerDepth++
	defer func() { db.triggerDepth-- }()
	for len(db.pendingTriggers) > 0 {
		ev := db.pendingTriggers[0]
		db.pendingTriggers = db.pendingTriggers[1:]
		var matching []*TriggerDef
		for _, tr := range db.triggers {
			if tr.Enabled && strings.EqualFold(tr.Timing, "after") && tr.Event == ev.event && strings.EqualFold(tr.Table, ev.table) {
				matching = append(matching, tr)
			}
		}
		for _, tr := range matching {
			body := substituteTriggerRefs(tr.BodySQL, ev.oldVals, ev.newVals)
			prog, err := parseRoutineProgram(body)
			if err != nil {
				return fmt.Errorf("trigger %s: %w", tr.Name, err)
			}
			re := &routineExec{db: db, ctx: newEvalCtx(db, nil, nil), vars: map[string]any{}, aliases: map[string]any{}}
			if _, err := re.execProgram(prog); err != nil {
				return fmt.Errorf("trigger %s: %w", tr.Name, err)
			}
		}
	}
	return nil
}

var reTriggerRef = regexp.MustCompile("(?i)\\b(NEW|OLD)\\s*\\.\\s*`?([A-Za-z_][A-Za-z0-9_]*)`?")

func sqlLiteral(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	case []byte:
		return "'" + strings.ReplaceAll(string(x), "'", "''") + "'"
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	default:
		return "'" + strings.ReplaceAll(fmt.Sprint(x), "'", "''") + "'"
	}
}

func substituteTriggerRefs(body string, oldVals, newVals map[string]any) string {
	return reTriggerRef.ReplaceAllStringFunc(body, func(m string) string {
		sm := reTriggerRef.FindStringSubmatch(m)
		kind := strings.ToUpper(sm[1])
		col := strings.ToLower(sm[2])
		if kind == "NEW" {
			if newVals != nil {
				if v, ok := newVals[col]; ok {
					return sqlLiteral(v)
				}
			}
			return "NULL"
		}
		if oldVals != nil {
			if v, ok := oldVals[col]; ok {
				return sqlLiteral(v)
			}
		}
		return "NULL"
	})
}

var (
	reCreateTrigger = regexp.MustCompile(`(?is)^\s*create\s+(?:or\s+replace\s+)?(?:definer\s*=\s*\S+\s+)?trigger\s+(?:if\s+not\s+exists\s+)?([^\s]+)\s+(before|after)\s+(insert|update|delete)\s+on\s+([^\s]+)\s+for\s+each\s+row\s+(.*)$`)
	reDropTrigger   = regexp.MustCompile(`(?is)^\s*drop\s+trigger\s+(if\s+exists\s+)?([^\s;]+)`)
	reCreateEvent   = regexp.MustCompile(`(?is)^\s*create\s+event\s+(if\s+not\s+exists\s+)?([^\s]+)\s+on\s+schedule\s+(.+?)\s+do\s+(.*)$`)
	reDropEvent     = regexp.MustCompile(`(?is)^\s*drop\s+event\s+(if\s+exists\s+)?([^\s;]+)`)
)

func (db *DB) execTriggerEventSQL(sql string) (Result, bool, error) {
	trimmed := strings.TrimSpace(stripSQLComments(sql))
	up := strings.ToUpper(trimmed)
	if m := reCreateTrigger.FindStringSubmatch(trimmed); m != nil {
		name := strings.ToLower(strings.Trim(strings.TrimSpace(m[1]), "`"))
		body := strings.TrimSpace(m[5])
		// Strip optional FOLLOWS/PRECEDES clause before body.
		upBody := strings.ToUpper(body)
		if strings.HasPrefix(upBody, "FOLLOWS ") || strings.HasPrefix(upBody, "PRECEDES ") {
			parts := strings.SplitN(body, " ", 3)
			if len(parts) == 3 {
				body = strings.TrimSpace(parts[2])
			}
		}
		tr := &TriggerDef{
			Name: name, Timing: strings.ToLower(m[2]), Event: strings.ToLower(m[3]),
			Table: cleanTableToken(strings.ToLower(m[4])), BodySQL: body, Enabled: true,
		}
		if db.triggers == nil {
			db.triggers = map[string]*TriggerDef{}
		}
		if _, exists := db.triggers[name]; exists && !strings.Contains(strings.ToUpper(trimmed[:40]), "OR REPLACE") {
			return Result{}, true, fmt.Errorf("trigger %q already exists", name)
		}
		db.triggers[name] = tr
		if db.cat.Triggers == nil {
			db.cat.Triggers = map[string]*TriggerDef{}
		}
		db.cat.Triggers[name] = tr
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("trigger %s created", name)}, true, nil
	}
	if m := reDropTrigger.FindStringSubmatch(trimmed); m != nil {
		name := strings.ToLower(strings.Trim(strings.TrimSpace(m[2]), "`"))
		if _, ok := db.triggers[name]; !ok {
			if strings.TrimSpace(m[1]) == "" {
				return Result{}, true, fmt.Errorf("trigger %q does not exist", name)
			}
		}
		delete(db.triggers, name)
		if db.cat.Triggers != nil {
			delete(db.cat.Triggers, name)
		}
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "trigger dropped"}, true, nil
	}
	if m := reCreateEvent.FindStringSubmatch(trimmed); m != nil {
		name := strings.ToLower(strings.Trim(strings.TrimSpace(m[2]), "`"))
		sched := strings.TrimSpace(m[3])
		body := strings.TrimSpace(m[4])
		// Strip event options between schedule and body.
		ev, err := parseEventSchedule(sched)
		if err != nil {
			return Result{}, true, err
		}
		ev.Name = name
		ev.BodySQL = body
		if ev.EveryMs > 0 && ev.NextRunMs == 0 {
			ev.NextRunMs = time.Now().UnixMilli() + ev.EveryMs
		}
		if db.events == nil {
			db.events = map[string]*EventDef{}
		}
		db.events[name] = ev
		if db.cat.Events == nil {
			db.cat.Events = map[string]*EventDef{}
		}
		db.cat.Events[name] = ev
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		db.ensureEventLoopLocked()
		return Result{Message: fmt.Sprintf("event %s created", name)}, true, nil
	}
	if m := reDropEvent.FindStringSubmatch(trimmed); m != nil {
		name := strings.ToLower(strings.Trim(strings.TrimSpace(m[2]), "`"))
		if _, ok := db.events[name]; !ok {
			if strings.TrimSpace(m[1]) == "" {
				return Result{}, true, fmt.Errorf("event %q does not exist", name)
			}
		}
		delete(db.events, name)
		if db.cat.Events != nil {
			delete(db.cat.Events, name)
		}
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "event dropped"}, true, nil
	}
	if strings.HasPrefix(up, "ALTER EVENT") {
		m := regexp.MustCompile(`(?is)^\s*alter\s+event\s+([^\s]+)\s+(.*)$`).FindStringSubmatch(trimmed)
		if m == nil {
			return Result{}, true, fmt.Errorf("invalid ALTER EVENT statement")
		}
		oldName := strings.ToLower(strings.Trim(strings.TrimSpace(m[1]), "`"))
		ev, ok := db.events[oldName]
		if !ok {
			return Result{}, true, fmt.Errorf("Unknown event '%s'", oldName)
		}
		rest := strings.TrimSpace(m[2])
		rest = strings.TrimSuffix(rest, ";")
		upRest := strings.ToUpper(rest)
		lowerRest := strings.ToLower(rest)
		// Find next clause boundary helper.
		findNext := func(from int, kws ...string) int {
			best := -1
			upper := strings.ToUpper(rest[from:])
			for _, kw := range kws {
				idx := strings.Index(upper, " "+kw)
				if idx >= 0 {
					if best < 0 || idx < best {
						best = idx
					}
				}
			}
			if best < 0 {
				return -1
			}
			return from + best + 1
		}
		if idx := strings.Index(upRest, "ON SCHEDULE "); idx >= 0 {
			start := idx + len("ON SCHEDULE ")
			end := findNext(start, "ON COMPLETION", "RENAME", "ENABLE", "DISABLE", "COMMENT", "DO ")
			if end < 0 {
				end = len(rest)
			}
			schedPart := strings.TrimSpace(rest[start:end])
			tmp, perr := parseEventSchedule(schedPart)
			if perr != nil {
				return Result{}, true, perr
			}
			ev.ScheduleSQL = tmp.ScheduleSQL
			ev.AtMs = tmp.AtMs
			ev.EveryMs = tmp.EveryMs
			ev.IntervalValue = tmp.IntervalValue
			ev.IntervalField = tmp.IntervalField
			ev.StartsMs = tmp.StartsMs
			ev.EndsMs = tmp.EndsMs
			ev.NextRunMs = tmp.NextRunMs
			ev.OneShot = tmp.OneShot
			ev.PreserveCompletion = tmp.PreserveCompletion
			if ev.EveryMs > 0 && ev.NextRunMs == 0 {
				ev.NextRunMs = time.Now().UnixMilli() + ev.EveryMs
			}
			// parseEventSchedule defaults Enabled=true; keep existing unless
			// status specified in the schedule part.
			ev.Enabled = true
		}
		if re := regexp.MustCompile(`(?is)\bon\s+completion\s+(not\s+)?preserve\b`); true {
			if mm := re.FindStringSubmatch(rest); mm != nil {
				ev.PreserveCompletion = strings.TrimSpace(mm[1]) == ""
			}
		}
		if mm := regexp.MustCompile(`(?is)\brename\s+to\s+([^\s;]+)`).FindStringSubmatch(rest); mm != nil {
			newName := strings.ToLower(strings.Trim(strings.TrimSpace(mm[1]), "`"))
			delete(db.events, oldName)
			if db.cat.Events != nil {
				delete(db.cat.Events, oldName)
			}
			ev.Name = newName
			if db.events == nil {
				db.events = map[string]*EventDef{}
			}
			db.events[newName] = ev
			if db.cat.Events == nil {
				db.cat.Events = map[string]*EventDef{}
			}
			db.cat.Events[newName] = ev
		}
		if mm := regexp.MustCompile(`(?is)\bcomment\s+'((?:[^']|'')*)'`).FindStringSubmatch(rest); mm != nil {
			ev.Comment = strings.ReplaceAll(mm[1], "''", "'")
		}
		if mm := regexp.MustCompile(`(?is)\bdisable\s+on\s+slave\b`).FindStringSubmatch(rest); mm != nil {
			ev.DisabledOnSlave = true
			ev.Enabled = false
		} else if mm := regexp.MustCompile(`(?is)\bdisable\b`).FindStringSubmatch(rest); mm != nil {
			ev.Enabled = false
		}
		if mm := regexp.MustCompile(`(?is)\benable\b`).FindStringSubmatch(rest); mm != nil && !strings.Contains(lowerRest, "disable on slave") {
			ev.Enabled = true
		}
		if idx := strings.Index(upRest, " DO "); idx >= 0 {
			body := strings.TrimSpace(rest[idx+4:])
			if body != "" {
				ev.BodySQL = body
			}
		}
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "event altered"}, true, nil
	}
	return Result{}, false, nil
}

var (
	reEventEvery   = regexp.MustCompile(`(?is)\bevery\s+(\d+)\s+(second|minute|hour|day|week)\b`)
	reEventAt      = regexp.MustCompile(`(?is)\bat\s+('[^']*'|[^\s]+)(?:\s*\+\s*interval\s+(\d+)\s+(second|minute|hour|day|week))?`)
	reEventNowPlus = regexp.MustCompile(`(?is)(?:current_timestamp|now\s*\(\s*\))\s*\+\s*interval\s+(\d+)\s+(second|minute|hour|day|week)`)
)

func eventUnitMs(unit string, n int64) int64 {
	switch strings.ToLower(unit) {
	case "second":
		return n * 1000
	case "minute":
		return n * 60 * 1000
	case "hour":
		return n * 3600 * 1000
	case "day":
		return n * 24 * 3600 * 1000
	case "week":
		return n * 7 * 24 * 3600 * 1000
	}
	return n * 1000
}

func parseEventTimestampClause(sched, keyword string) (int64, bool, error) {
	re := regexp.MustCompile(`(?is)\b` + keyword + `\s+(current_timestamp|now\s*\(\s*\)|'[^']*')(?:\s*\+\s*interval\s+(\d+)\s+(second|minute|hour|day|week))?`)
	m := re.FindStringSubmatch(sched)
	if m == nil {
		return 0, false, nil
	}
	ts := strings.Trim(strings.TrimSpace(m[1]), "'")
	var base int64
	switch {
	case strings.EqualFold(ts, "CURRENT_TIMESTAMP") || strings.EqualFold(strings.TrimSpace(ts), "NOW()"):
		base = time.Now().UnixMilli()
	default:
		layouts := []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02 15:04", "2006-01-02"}
		ok := false
		for _, lay := range layouts {
			if t, err := time.ParseInLocation(lay, ts, time.Local); err == nil {
				base = t.UnixMilli()
				ok = true
				break
			}
		}
		if !ok {
			return 0, true, fmt.Errorf("invalid event timestamp %q", ts)
		}
	}
	if len(m) >= 4 && m[2] != "" {
		n, _ := strconv.ParseInt(m[2], 10, 64)
		base += eventUnitMs(m[3], n)
	}
	return base, true, nil
}

func parseEventSchedule(sched string) (*EventDef, error) {
	ev := &EventDef{ScheduleSQL: strings.TrimSpace(sched), Enabled: true}
	// Parse STARTS/ENDS and completion/status options.
	if ms, found, err := parseEventTimestampClause(sched, "STARTS"); err != nil {
		return nil, err
	} else if found {
		ev.StartsMs = ms
	}
	if ms, found, err := parseEventTimestampClause(sched, "ENDS"); err != nil {
		return nil, err
	} else if found {
		ev.EndsMs = ms
	}
	if m := regexp.MustCompile(`(?is)\bon\s+completion\s+(not\s+)?preserve\b`).FindStringSubmatch(sched); m != nil {
		ev.PreserveCompletion = strings.TrimSpace(m[1]) == ""
	}
	if regexp.MustCompile(`(?is)\bdisable\s+on\s+slave\b`).MatchString(sched) {
		ev.DisabledOnSlave = true
		ev.Enabled = false
	} else if regexp.MustCompile(`(?is)(^|\s)disable(\s|$)`).MatchString(sched) {
		ev.Enabled = false
	}
	if regexp.MustCompile(`(?is)\benable\b`).MatchString(sched) && !regexp.MustCompile(`(?is)\bdisable\s+on\s+slave\b`).MatchString(sched) {
		ev.Enabled = true
	}
	// Strip option clauses for interval/AT parsing.
	coreSched := sched
	for _, kw := range []string{" STARTS ", " ENDS ", " ON COMPLETION", " ENABLE", " DISABLE", " COMMENT"} {
		if i := strings.Index(strings.ToUpper(coreSched), kw); i >= 0 {
			coreSched = coreSched[:i]
		}
	}
	if m := reEventEvery.FindStringSubmatch(coreSched); m != nil {
		n, _ := strconv.ParseInt(m[1], 10, 64)
		if n <= 0 {
			return nil, fmt.Errorf("invalid event interval")
		}
		ev.EveryMs = eventUnitMs(m[2], n)
		ev.IntervalValue = n
		ev.IntervalField = strings.ToUpper(m[2])
		if ev.StartsMs > 0 {
			ev.NextRunMs = ev.StartsMs
		} else {
			ev.NextRunMs = time.Now().UnixMilli() + ev.EveryMs
		}
		return ev, nil
	}
	if strings.Contains(strings.ToUpper(coreSched), "AT ") {
		// Parse the AT timestamp (+ optional interval).
		reAt := regexp.MustCompile(`(?is)\bat\s+(current_timestamp|now\s*\(\s*\)|'[^']*'|[^\s]+)(?:\s*\+\s*interval\s+(\d+)\s+(second|minute|hour|day|week))?`)
		m := reAt.FindStringSubmatch(coreSched)
		if m == nil {
			return nil, fmt.Errorf("unsupported event AT schedule %q", sched)
		}
		ts := strings.Trim(strings.TrimSpace(m[1]), "'")
		parsed := false
		var base int64
		if strings.EqualFold(ts, "CURRENT_TIMESTAMP") || strings.EqualFold(strings.TrimSpace(ts), "NOW()") {
			base = time.Now().UnixMilli()
			parsed = true
		} else {
			layouts := []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02 15:04", "2006-01-02"}
			for _, lay := range layouts {
				if t, err := time.ParseInLocation(lay, ts, time.Local); err == nil {
					base = t.UnixMilli()
					parsed = true
					break
				}
			}
		}
		if !parsed {
			return nil, fmt.Errorf("invalid event AT schedule %q", ts)
		}
		if len(m) >= 4 && m[2] != "" {
			n, _ := strconv.ParseInt(m[2], 10, 64)
			base += eventUnitMs(m[3], n)
		}
		ev.NextRunMs = base
		ev.AtMs = base
		ev.OneShot = true
		return ev, nil
	}
	return nil, fmt.Errorf("unsupported event schedule %q", sched)
}

func (db *DB) ensureEventLoopLocked() {
	r := db.rootView()
	if r.core.eventLoopStarted || r.core.eventStop != nil {
		return
	}
	stop := make(chan struct{})
	r.core.eventStop = stop
	r.core.eventLoopStarted = true
	r.core.eventWG.Add(1)
	go func() {
		defer r.core.eventWG.Done()
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				r.runDueEvents()
			}
		}
	}()
}

func (db *DB) rootView() *DB {
	if db.root != nil {
		return db.root
	}
	return db
}

func (db *DB) stopEventLoop() {
	r := db.rootView()
	db.mu.Lock()
	stop := r.core.eventStop
	r.core.eventStop = nil
	r.core.eventLoopStarted = false
	db.mu.Unlock()
	if stop != nil {
		close(stop)
		r.core.eventWG.Wait()
	}
}

func (db *DB) runDueEvents() {
	db.catMu.Lock()
	defer db.catMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	if len(db.events) == 0 {
		return
	}
	now := time.Now().UnixMilli()
	for name, ev := range db.events {
		// ENDS: stop scheduling once the window has elapsed.
		if ev.EndsMs > 0 && now >= ev.EndsMs {
			if !ev.PreserveCompletion {
				delete(db.events, name)
				if db.cat.Events != nil {
					delete(db.cat.Events, name)
				}
				_ = writeCatalog(db.dir, db.cat)
			} else {
				ev.Enabled = false
				ev.NextRunMs = 0
			}
			continue
		}
		if !ev.Enabled || ev.NextRunMs == 0 || now < ev.NextRunMs {
			continue
		}
		prog, err := parseRoutineProgram(ev.BodySQL)
		if err == nil {
			re := &routineExec{db: db, ctx: newEvalCtx(db, nil, nil), vars: map[string]any{}, aliases: map[string]any{}}
			_, _ = re.execProgram(prog)
		}
		ev.LastRunMs = now
		if ev.EveryMs > 0 {
			next := now + ev.EveryMs
			if ev.EndsMs > 0 && next >= ev.EndsMs {
				if !ev.PreserveCompletion {
					delete(db.events, name)
					if db.cat.Events != nil {
						delete(db.cat.Events, name)
					}
					_ = writeCatalog(db.dir, db.cat)
				} else {
					ev.Enabled = false
					ev.NextRunMs = 0
				}
				continue
			}
			ev.NextRunMs = next
		} else {
			if !ev.PreserveCompletion {
				delete(db.events, name)
				if db.cat.Events != nil {
					delete(db.cat.Events, name)
				}
				_ = writeCatalog(db.dir, db.cat)
			} else {
				ev.Enabled = false
				ev.NextRunMs = 0
			}
		}
	}
}

func (db *DB) showTriggersResult() *ResultSet {
	cols := []string{"Trigger", "Event", "Table", "Statement", "Timing", "Created", "sql_mode", "Definer", "character_set_client", "collation_connection", "Database Collation"}
	var rows [][]any
	for _, tr := range db.triggers {
		rows = append(rows, []any{tr.Name, strings.ToUpper(tr.Event), tr.Table, tr.BodySQL, strings.ToUpper(tr.Timing), "", db.SQLMode(), "root@localhost", "utf8mb4", db.Collation(), "utf8mb4_general_ci"})
	}
	return &ResultSet{Columns: cols, Rows: rows}
}

func (db *DB) showEventsResult() *ResultSet {
	cols := []string{"Db", "Name", "Definer", "Time zone", "Type", "Execute at", "Interval value", "Interval field", "Starts", "Ends", "Status", "Originator", "character_set_client", "collation_connection", "Database Collation"}
	var rows [][]any
	for _, ev := range db.events {
		status := "ENABLED"
		if !ev.Enabled {
			status = "DISABLED"
		}
		if ev.DisabledOnSlave {
			status = "SLAVE"
		}
		evType := "RECURRING"
		execAt := ""
		if ev.OneShot {
			evType = "ONE TIME"
			if ev.NextRunMs > 0 {
				execAt = time.UnixMilli(ev.NextRunMs).Format("2006-01-02 15:04:05")
			} else if ev.AtMs > 0 {
				execAt = time.UnixMilli(ev.AtMs).Format("2006-01-02 15:04:05")
			}
		}
		iv := ev.IntervalValue
		field := ev.IntervalField
		if ev.EveryMs > 0 && field == "" {
			if ev.EveryMs%(24*3600*1000) == 0 {
				iv, field = ev.EveryMs/(24*3600*1000), "DAY"
			} else if ev.EveryMs%(3600*1000) == 0 {
				iv, field = ev.EveryMs/(3600*1000), "HOUR"
			} else if ev.EveryMs%(60*1000) == 0 {
				iv, field = ev.EveryMs/(60*1000), "MINUTE"
			} else {
				iv, field = ev.EveryMs/1000, "SECOND"
			}
		}
		starts, ends := "", ""
		if ev.StartsMs > 0 {
			starts = time.UnixMilli(ev.StartsMs).Format("2006-01-02 15:04:05")
		}
		if ev.EndsMs > 0 {
			ends = time.UnixMilli(ev.EndsMs).Format("2006-01-02 15:04:05")
		}
		rows = append(rows, []any{baseDirName(db.dir), ev.Name, "root@localhost", "SYSTEM", evType, execAt, iv, field, starts, ends, status, int64(0), "utf8mb4", db.Collation(), "utf8mb4_general_ci"})
	}
	return &ResultSet{Columns: cols, Rows: rows}
}

func (db *DB) showCreateEventSQL(name string) string {
	ev := db.events[strings.ToLower(strings.Trim(name, "`"))]
	if ev == nil {
		return ""
	}
	comp := "NOT PRESERVE"
	if ev.PreserveCompletion {
		comp = "PRESERVE"
	}
	status := "ENABLE"
	if !ev.Enabled {
		status = "DISABLE"
	}
	return fmt.Sprintf("CREATE DEFINER=`root`@`localhost` EVENT `%s` ON SCHEDULE %s ON COMPLETION %s %s DO %s", ev.Name, ev.ScheduleSQL, comp, status, ev.BodySQL)
}
