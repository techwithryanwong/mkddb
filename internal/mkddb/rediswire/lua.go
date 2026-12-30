package rediswire

import (
	"bufio"
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
)

// ---- Lua lexer ----

type luaToken struct {
	kind string // id, num, str, op, eof
	text string
	num  float64
}

type luaLexer struct {
	src []rune
	pos int
}

func (l *luaLexer) skipSpace() {
	for l.pos < len(l.src) {
		c := l.src[l.pos]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			l.pos++
			continue
		}
		if c == '-' && l.pos+1 < len(l.src) && l.src[l.pos+1] == '-' {
			l.pos += 2
			if l.pos+1 < len(l.src) && l.src[l.pos] == '[' && l.src[l.pos+1] == '[' {
				l.pos += 2
				for l.pos+1 < len(l.src) && !(l.src[l.pos] == ']' && l.src[l.pos+1] == ']') {
					l.pos++
				}
				if l.pos+1 < len(l.src) {
					l.pos += 2
				}
				continue
			}
			for l.pos < len(l.src) && l.src[l.pos] != '\n' {
				l.pos++
			}
			continue
		}
		break
	}
}

func (l *luaLexer) next() luaToken {
	l.skipSpace()
	if l.pos >= len(l.src) {
		return luaToken{kind: "eof"}
	}
	c := l.src[l.pos]
	if c == '[' && l.pos+1 < len(l.src) && (l.src[l.pos+1] == '[' || l.src[l.pos+1] == '=') {
		// Lua long bracket string [=[ ... ]=]
		eq := 0
		j := l.pos + 1
		for j < len(l.src) && l.src[j] == '=' {
			eq++
			j++
		}
		if j < len(l.src) && l.src[j] == '[' {
			j++
			if j < len(l.src) && l.src[j] == '\n' {
				j++
			}
			closer := "]" + strings.Repeat("=", eq) + "]"
			rest := string(l.src[j:])
			if idx := strings.Index(rest, closer); idx >= 0 {
				l.pos = j + idx + len([]rune(closer))
				return luaToken{kind: "str", text: rest[:idx]}
			}
			l.pos = len(l.src)
			return luaToken{kind: "str", text: rest}
		}
	}
	switch {
	case c == '\'' || c == '"':
		quote := c
		l.pos++
		var b strings.Builder
		for l.pos < len(l.src) {
			ch := l.src[l.pos]
			l.pos++
			if ch == quote {
				break
			}
			if ch == '\\' && l.pos < len(l.src) {
				esc := l.src[l.pos]
				l.pos++
				switch esc {
				case 'n':
					b.WriteByte('\n')
				case 't':
					b.WriteByte('\t')
				case 'r':
					b.WriteByte('\r')
				case '\\', '\'', '"':
					b.WriteRune(esc)
				case 'x':
					if l.pos+1 < len(l.src) {
						h := string(l.src[l.pos : l.pos+2])
						l.pos += 2
						if n, err := strconv.ParseUint(h, 16, 8); err == nil {
							b.WriteByte(byte(n))
						}
					}
				default:
					b.WriteRune(esc)
				}
				continue
			}
			b.WriteRune(ch)
		}
		return luaToken{kind: "str", text: b.String()}
	case c >= '0' && c <= '9', c == '.' && l.pos+1 < len(l.src) && l.src[l.pos+1] >= '0' && l.src[l.pos+1] <= '9':
		start := l.pos
		if c == '0' && l.pos+1 < len(l.src) && (l.src[l.pos+1] == 'x' || l.src[l.pos+1] == 'X') {
			l.pos += 2
			for l.pos < len(l.src) && ((l.src[l.pos] >= '0' && l.src[l.pos] <= '9') || (l.src[l.pos] >= 'a' && l.src[l.pos] <= 'f') || (l.src[l.pos] >= 'A' && l.src[l.pos] <= 'F')) {
				l.pos++
			}
			txt := string(l.src[start:l.pos])
			if n, err := strconv.ParseInt(txt[2:], 16, 64); err == nil {
				return luaToken{kind: "num", text: txt, num: float64(n)}
			}
			return luaToken{kind: "num", text: txt, num: 0}
		}
		for l.pos < len(l.src) && l.src[l.pos] >= '0' && l.src[l.pos] <= '9' {
			l.pos++
		}
		if l.pos < len(l.src) && l.src[l.pos] == '.' && !(l.pos+1 < len(l.src) && l.src[l.pos+1] == '.') {
			l.pos++
			for l.pos < len(l.src) && l.src[l.pos] >= '0' && l.src[l.pos] <= '9' {
				l.pos++
			}
		}
		if l.pos < len(l.src) && (l.src[l.pos] == 'e' || l.src[l.pos] == 'E') {
			l.pos++
			if l.pos < len(l.src) && (l.src[l.pos] == '+' || l.src[l.pos] == '-') {
				l.pos++
			}
			for l.pos < len(l.src) && l.src[l.pos] >= '0' && l.src[l.pos] <= '9' {
				l.pos++
			}
		}
		txt := string(l.src[start:l.pos])
		f, _ := strconv.ParseFloat(txt, 64)
		return luaToken{kind: "num", text: txt, num: f}
	case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_':
		start := l.pos
		l.pos++
		for l.pos < len(l.src) {
			ch := l.src[l.pos]
			if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' {
				l.pos++
			} else {
				break
			}
		}
		return luaToken{kind: "id", text: string(l.src[start:l.pos])}
	}
	// operators
	if l.pos+2 < len(l.src) && string(l.src[l.pos:l.pos+3]) == "..." {
		l.pos += 3
		return luaToken{kind: "op", text: "..."}
	}
	two := ""
	if l.pos+1 < len(l.src) {
		two = string(l.src[l.pos : l.pos+2])
	}
	switch two {
	case "==", "~=", "<=", ">=", "..":
		l.pos += 2
		return luaToken{kind: "op", text: two}
	}
	l.pos++
	return luaToken{kind: "op", text: string(c)}
}

// ---- Lua AST ----

type luaStmt interface{}
type luaExpr interface{}

type luaAssign struct {
	targets []luaExpr
	vals    []luaExpr
}
type luaLocal struct {
	names []string
	vals  []luaExpr
}
type luaExprStmt struct{ e luaExpr }
type luaReturn struct{ vals []luaExpr }
type luaBreak struct{}
type luaIf struct {
	conds  []luaExpr
	blocks [][]luaStmt
	elseB  []luaStmt
}
type luaWhile struct {
	cond luaExpr
	body []luaStmt
}
type luaForNum struct {
	name              string
	start, stop, step luaExpr
	body              []luaStmt
}
type luaForIn struct {
	names []string
	iters []luaExpr
	body  []luaStmt
}
type luaLocalFunc struct {
	name string
	fn   *luaFuncExpr
}
type luaRepeat struct {
	body []luaStmt
	cond luaExpr
}
type luaVararg struct{}
type luaParen struct{ x luaExpr }

type luaLit struct{ v any }
type luaVar struct{ name string }
type luaField struct {
	obj  luaExpr
	name string
}
type luaIndex struct {
	tbl luaExpr
	key luaExpr
}
type luaCall struct {
	fn   luaExpr
	args []luaExpr
}
type luaMethodCall struct {
	obj  luaExpr
	name string
	args []luaExpr
}
type luaBin struct {
	op   string
	l, r luaExpr
}
type luaUn struct {
	op string
	x  luaExpr
}
type luaTableExpr struct {
	fields []luaTableField
}
type luaTableField struct {
	key   luaExpr // nil for positional
	name  string  // for name=expr
	value luaExpr
}
type luaFuncExpr struct {
	params []string
	vararg bool
	body   []luaStmt
}

// ---- Lua parser ----

type luaParser struct {
	toks []luaToken
	pos  int
}

func parseLua(src string) ([]luaStmt, error) {
	lex := &luaLexer{src: []rune(src)}
	var toks []luaToken
	for {
		t := lex.next()
		toks = append(toks, t)
		if t.kind == "eof" {
			break
		}
	}
	p := &luaParser{toks: toks}
	stmts, err := p.parseBlock(map[string]bool{})
	if err != nil {
		return nil, err
	}
	if p.cur().kind != "eof" {
		return nil, fmt.Errorf("unexpected token %q", p.cur().text)
	}
	return stmts, nil
}

func (p *luaParser) cur() luaToken { return p.toks[p.pos] }
func (p *luaParser) peek(n int) luaToken {
	if p.pos+n < len(p.toks) {
		return p.toks[p.pos+n]
	}
	return luaToken{kind: "eof"}
}
func (p *luaParser) advance() luaToken {
	t := p.toks[p.pos]
	if p.pos < len(p.toks)-1 {
		p.pos++
	}
	return t
}
func (p *luaParser) is(text string) bool {
	t := p.cur()
	return t.text == text && (t.kind == "op" || t.kind == "id")
}
func (p *luaParser) accept(text string) bool {
	if p.is(text) {
		p.advance()
		return true
	}
	return false
}
func (p *luaParser) expect(text string) error {
	if !p.accept(text) {
		return fmt.Errorf("expected %q, got %q", text, p.cur().text)
	}
	return nil
}

func (p *luaParser) parseBlock(stops map[string]bool) ([]luaStmt, error) {
	var out []luaStmt
	for p.cur().kind != "eof" {
		if p.cur().kind == "id" && stops[p.cur().text] {
			break
		}
		if p.accept(";") {
			continue
		}
		st, err := p.parseStmt()
		if err != nil {
			return nil, err
		}
		if st != nil {
			out = append(out, st)
		}
	}
	return out, nil
}

func (p *luaParser) parseStmt() (luaStmt, error) {
	if p.cur().kind == "id" {
		switch p.cur().text {
		case "if":
			p.advance()
			var conds []luaExpr
			var blocks [][]luaStmt
			cond, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expect("then"); err != nil {
				return nil, err
			}
			body, err := p.parseBlock(map[string]bool{"elseif": true, "else": true, "end": true})
			if err != nil {
				return nil, err
			}
			conds = append(conds, cond)
			blocks = append(blocks, body)
			for p.accept("elseif") {
				c2, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				if err := p.expect("then"); err != nil {
					return nil, err
				}
				b2, err := p.parseBlock(map[string]bool{"elseif": true, "else": true, "end": true})
				if err != nil {
					return nil, err
				}
				conds = append(conds, c2)
				blocks = append(blocks, b2)
			}
			var elseB []luaStmt
			if p.accept("else") {
				elseB, err = p.parseBlock(map[string]bool{"end": true})
				if err != nil {
					return nil, err
				}
			}
			if err := p.expect("end"); err != nil {
				return nil, err
			}
			return &luaIf{conds: conds, blocks: blocks, elseB: elseB}, nil
		case "while":
			p.advance()
			cond, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expect("do"); err != nil {
				return nil, err
			}
			body, err := p.parseBlock(map[string]bool{"end": true})
			if err != nil {
				return nil, err
			}
			if err := p.expect("end"); err != nil {
				return nil, err
			}
			return &luaWhile{cond: cond, body: body}, nil
		case "for":
			p.advance()
			if p.cur().kind != "id" {
				return nil, fmt.Errorf("expected loop variable")
			}
			first := p.advance().text
			if p.accept("=") {
				start, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				if err := p.expect(","); err != nil {
					return nil, err
				}
				stop, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				var step luaExpr
				if p.accept(",") {
					step, err = p.parseExpr()
					if err != nil {
						return nil, err
					}
				}
				if err := p.expect("do"); err != nil {
					return nil, err
				}
				body, err := p.parseBlock(map[string]bool{"end": true})
				if err != nil {
					return nil, err
				}
				if err := p.expect("end"); err != nil {
					return nil, err
				}
				return &luaForNum{name: first, start: start, stop: stop, step: step, body: body}, nil
			}
			names := []string{first}
			for p.accept(",") {
				if p.cur().kind != "id" {
					return nil, fmt.Errorf("expected loop variable")
				}
				names = append(names, p.advance().text)
			}
			if err := p.expect("in"); err != nil {
				return nil, err
			}
			iters, err := p.parseExprList()
			if err != nil {
				return nil, err
			}
			if err := p.expect("do"); err != nil {
				return nil, err
			}
			body, err := p.parseBlock(map[string]bool{"end": true})
			if err != nil {
				return nil, err
			}
			if err := p.expect("end"); err != nil {
				return nil, err
			}
			return &luaForIn{names: names, iters: iters, body: body}, nil
		case "return":
			p.advance()
			var vals []luaExpr
			if p.cur().kind != "eof" && !p.is("end") && !p.is("else") && !p.is("elseif") && !p.is(";") {
				var err error
				vals, err = p.parseExprList()
				if err != nil {
					return nil, err
				}
			}
			return &luaReturn{vals: vals}, nil
		case "break":
			p.advance()
			return &luaBreak{}, nil
		case "repeat":
			p.advance()
			body, err := p.parseBlock(map[string]bool{"until": true})
			if err != nil {
				return nil, err
			}
			if err := p.expect("until"); err != nil {
				return nil, err
			}
			cond, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			return &luaRepeat{body: body, cond: cond}, nil
		case "local":
			p.advance()
			if p.accept("function") {
				if p.cur().kind != "id" {
					return nil, fmt.Errorf("expected function name")
				}
				name := p.advance().text
				fn, err := p.parseFuncBody()
				if err != nil {
					return nil, err
				}
				return &luaLocalFunc{name: name, fn: fn}, nil
			}
			var names []string
			if p.cur().kind != "id" {
				return nil, fmt.Errorf("expected local variable name")
			}
			names = append(names, p.advance().text)
			for p.accept(",") {
				if p.cur().kind != "id" {
					return nil, fmt.Errorf("expected local variable name")
				}
				names = append(names, p.advance().text)
			}
			var vals []luaExpr
			if p.accept("=") {
				var err error
				vals, err = p.parseExprList()
				if err != nil {
					return nil, err
				}
			}
			return &luaLocal{names: names, vals: vals}, nil
		case "function":
			p.advance()
			if p.cur().kind != "id" {
				return nil, fmt.Errorf("expected function name")
			}
			var target luaExpr = &luaVar{name: p.advance().text}
			for p.accept(".") {
				if p.cur().kind != "id" {
					return nil, fmt.Errorf("expected field name")
				}
				target = &luaField{obj: target, name: p.advance().text}
			}
			implicitSelf := false
			if p.accept(":") {
				if p.cur().kind != "id" {
					return nil, fmt.Errorf("expected method name")
				}
				target = &luaField{obj: target, name: p.advance().text}
				implicitSelf = true
			}
			fn, err := p.parseFuncBody()
			if err != nil {
				return nil, err
			}
			if implicitSelf {
				fn.params = append([]string{"self"}, fn.params...)
			}
			return &luaAssign{targets: []luaExpr{target}, vals: []luaExpr{fn}}, nil
		}
	}
	// assignment or expression statement
	e, err := p.parsePostfix()
	if err != nil {
		return nil, err
	}
	if p.is("=") || p.is(",") {
		targets := []luaExpr{e}
		for p.accept(",") {
			t2, err := p.parsePostfix()
			if err != nil {
				return nil, err
			}
			targets = append(targets, t2)
		}
		if err := p.expect("="); err != nil {
			return nil, err
		}
		vals, err := p.parseExprList()
		if err != nil {
			return nil, err
		}
		return &luaAssign{targets: targets, vals: vals}, nil
	}
	return &luaExprStmt{e: e}, nil
}

func (p *luaParser) parseFuncBody() (*luaFuncExpr, error) {
	if err := p.expect("("); err != nil {
		return nil, err
	}
	var params []string
	vararg := false
	if !p.is(")") {
		for {
			if p.is("...") {
				vararg = true
				p.advance()
				break
			} else if p.cur().kind == "id" {
				params = append(params, p.advance().text)
			} else {
				return nil, fmt.Errorf("expected parameter name")
			}
			if !p.accept(",") {
				break
			}
		}
	}
	if err := p.expect(")"); err != nil {
		return nil, err
	}
	body, err := p.parseBlock(map[string]bool{"end": true})
	if err != nil {
		return nil, err
	}
	if err := p.expect("end"); err != nil {
		return nil, err
	}
	return &luaFuncExpr{params: params, vararg: vararg, body: body}, nil
}

func (p *luaParser) parseExprList() ([]luaExpr, error) {
	var out []luaExpr
	e, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	out = append(out, e)
	for p.accept(",") {
		e2, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		out = append(out, e2)
	}
	return out, nil
}

func (p *luaParser) parseExpr() (luaExpr, error) { return p.parseOr() }

func (p *luaParser) parseOr() (luaExpr, error) {
	l, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.accept("or") {
		r, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		l = &luaBin{op: "or", l: l, r: r}
	}
	return l, nil
}
func (p *luaParser) parseAnd() (luaExpr, error) {
	l, err := p.parseCmp()
	if err != nil {
		return nil, err
	}
	for p.accept("and") {
		r, err := p.parseCmp()
		if err != nil {
			return nil, err
		}
		l = &luaBin{op: "and", l: l, r: r}
	}
	return l, nil
}
func (p *luaParser) parseCmp() (luaExpr, error) {
	l, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	for {
		op := ""
		for _, cand := range []string{"==", "~=", "<=", ">=", "<", ">"} {
			if p.is(cand) {
				op = cand
				p.advance()
				break
			}
		}
		if op == "" {
			break
		}
		r, err := p.parseConcat()
		if err != nil {
			return nil, err
		}
		l = &luaBin{op: op, l: l, r: r}
	}
	return l, nil
}
func (p *luaParser) parseConcat() (luaExpr, error) {
	l, err := p.parseAdd()
	if err != nil {
		return nil, err
	}
	if p.accept("..") {
		r, err := p.parseConcat()
		if err != nil {
			return nil, err
		}
		return &luaBin{op: "..", l: l, r: r}, nil
	}
	return l, nil
}
func (p *luaParser) parseAdd() (luaExpr, error) {
	l, err := p.parseMul()
	if err != nil {
		return nil, err
	}
	for p.is("+") || p.is("-") {
		op := p.advance().text
		r, err := p.parseMul()
		if err != nil {
			return nil, err
		}
		l = &luaBin{op: op, l: l, r: r}
	}
	return l, nil
}
func (p *luaParser) parseMul() (luaExpr, error) {
	l, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.is("*") || p.is("/") || p.is("%") {
		op := p.advance().text
		r, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		l = &luaBin{op: op, l: l, r: r}
	}
	return l, nil
}
func (p *luaParser) parseUnary() (luaExpr, error) {
	if p.is("not") || p.is("-") || p.is("#") {
		op := p.advance().text
		x, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &luaUn{op: op, x: x}, nil
	}
	return p.parsePow()
}
func (p *luaParser) parsePow() (luaExpr, error) {
	base, err := p.parsePostfix()
	if err != nil {
		return nil, err
	}
	if p.accept("^") {
		exp, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &luaBin{op: "^", l: base, r: exp}, nil
	}
	return base, nil
}

func (p *luaParser) parsePostfix() (luaExpr, error) {
	e, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for {
		switch {
		case p.accept("."):
			if p.cur().kind != "id" {
				return nil, fmt.Errorf("expected field name")
			}
			e = &luaField{obj: e, name: p.advance().text}
		case p.accept("["):
			key, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expect("]"); err != nil {
				return nil, err
			}
			e = &luaIndex{tbl: e, key: key}
		case p.accept(":"):
			if p.cur().kind != "id" {
				return nil, fmt.Errorf("expected method name")
			}
			name := p.advance().text
			if err := p.expect("("); err != nil {
				return nil, err
			}
			args, err := p.parseCallArgs()
			if err != nil {
				return nil, err
			}
			e = &luaMethodCall{obj: e, name: name, args: args}
		case p.accept("("):
			args, err := p.parseCallArgs()
			if err != nil {
				return nil, err
			}
			e = &luaCall{fn: e, args: args}
		default:
			return e, nil
		}
	}
}

func (p *luaParser) parseCallArgs() ([]luaExpr, error) {
	var args []luaExpr
	if p.accept(")") {
		return args, nil
	}
	var err error
	args, err = p.parseExprList()
	if err != nil {
		return nil, err
	}
	if err := p.expect(")"); err != nil {
		return nil, err
	}
	return args, nil
}

func (p *luaParser) parsePrimary() (luaExpr, error) {
	t := p.cur()
	switch t.kind {
	case "num":
		p.advance()
		return &luaLit{v: t.num}, nil
	case "str":
		p.advance()
		return &luaLit{v: t.text}, nil
	case "id":
		switch t.text {
		case "nil":
			p.advance()
			return &luaLit{v: nil}, nil
		case "true":
			p.advance()
			return &luaLit{v: true}, nil
		case "false":
			p.advance()
			return &luaLit{v: false}, nil
		case "function":
			p.advance()
			fn, err := p.parseFuncBody()
			if err != nil {
				return nil, err
			}
			return fn, nil
		}
		p.advance()
		return &luaVar{name: t.text}, nil
	case "op":
		if t.text == "..." {
			p.advance()
			return &luaVararg{}, nil
		}
		if t.text == "(" {
			p.advance()
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expect(")"); err != nil {
				return nil, err
			}
			return &luaParen{x: e}, nil
		}
		if t.text == "{" {
			return p.parseTable()
		}
	}
	return nil, fmt.Errorf("unexpected token %q", t.text)
}

func (p *luaParser) parseTable() (luaExpr, error) {
	if err := p.expect("{"); err != nil {
		return nil, err
	}
	tbl := &luaTableExpr{}
	for !p.is("}") {
		if p.accept("[") {
			key, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expect("]"); err != nil {
				return nil, err
			}
			if err := p.expect("="); err != nil {
				return nil, err
			}
			val, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			tbl.fields = append(tbl.fields, luaTableField{key: key, value: val})
		} else if p.cur().kind == "id" && p.peek(1).text == "=" && p.peek(1).kind == "op" {
			name := p.advance().text
			p.advance()
			val, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			tbl.fields = append(tbl.fields, luaTableField{name: name, value: val})
		} else {
			val, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			tbl.fields = append(tbl.fields, luaTableField{value: val})
		}
		if p.accept(",") || p.accept(";") {
			continue
		}
		break
	}
	if err := p.expect("}"); err != nil {
		return nil, err
	}
	return tbl, nil
}

// ---- Lua runtime values ----

type luaTable struct {
	arr    []any
	fields map[string]any
	meta   *luaTable
}

func newLuaTable() *luaTable { return &luaTable{fields: map[string]any{}} }

func (t *luaTable) getKey(k any) any {
	switch x := k.(type) {
	case string:
		if t.fields != nil {
			if v, ok := t.fields[x]; ok {
				return v
			}
		}
		if n, err := strconv.Atoi(x); err == nil {
			return t.getIndex(n)
		}
	case float64:
		return t.getIndex(int(x))
	case int64:
		return t.getIndex(int(x))
	case int:
		return t.getIndex(x)
	}
	return nil
}

func (t *luaTable) getIndex(i int) any {
	if i >= 1 && i <= len(t.arr) {
		return t.arr[i-1]
	}
	return nil
}

func (t *luaTable) setKey(k, v any) {
	switch x := k.(type) {
	case string:
		if t.fields == nil {
			t.fields = map[string]any{}
		}
		if v == nil {
			delete(t.fields, x)
		} else {
			t.fields[x] = v
		}
	case float64:
		t.setIndex(int(x), v)
	case int64:
		t.setIndex(int(x), v)
	case int:
		t.setIndex(x, v)
	}
}

func (t *luaTable) setIndex(i int, v any) {
	if i < 1 {
		return
	}
	if v == nil {
		if i <= len(t.arr) {
			t.arr[i-1] = nil
			for len(t.arr) > 0 && t.arr[len(t.arr)-1] == nil {
				t.arr = t.arr[:len(t.arr)-1]
			}
		}
		return
	}
	for len(t.arr) < i {
		t.arr = append(t.arr, nil)
	}
	t.arr[i-1] = v
}

func (t *luaTable) rawGet(k any) (any, bool) {
	switch x := k.(type) {
	case string:
		if t.fields != nil {
			if v, ok := t.fields[x]; ok {
				return v, true
			}
		}
		if n, err := strconv.Atoi(x); err == nil {
			if n >= 1 && n <= len(t.arr) && t.arr[n-1] != nil {
				return t.arr[n-1], true
			}
		}
	case float64:
		i := int(x)
		if i >= 1 && i <= len(t.arr) && t.arr[i-1] != nil {
			return t.arr[i-1], true
		}
	case int64:
		i := int(x)
		if i >= 1 && i <= len(t.arr) && t.arr[i-1] != nil {
			return t.arr[i-1], true
		}
	case int:
		if x >= 1 && x <= len(t.arr) && t.arr[x-1] != nil {
			return t.arr[x-1], true
		}
	}
	return nil, false
}

func (t *luaTable) length() int {
	n := len(t.arr)
	for n > 0 && t.arr[n-1] == nil {
		n--
	}
	return n
}

type luaBuiltin func(*luaVM, []any) (any, error)

type luaFunc struct {
	params []string
	vararg bool
	body   []luaStmt
	env    *luaEnv
}

type luaIter struct {
	tbl   *luaTable
	array bool
	index int
}

type luaEnv struct {
	vars   map[string]any
	parent *luaEnv
}

func newLuaEnv(parent *luaEnv) *luaEnv {
	return &luaEnv{vars: map[string]any{}, parent: parent}
}

func (e *luaEnv) get(name string) any {
	for cur := e; cur != nil; cur = cur.parent {
		if v, ok := cur.vars[name]; ok {
			return v
		}
	}
	return nil
}

func (e *luaEnv) declare(name string, v any) {
	e.vars[name] = v
}

func (e *luaEnv) set(name string, v any) {
	for cur := e; cur != nil; cur = cur.parent {
		if _, ok := cur.vars[name]; ok {
			cur.vars[name] = v
			return
		}
	}
	// global assignment to root
	root := e
	for root.parent != nil {
		root = root.parent
	}
	root.vars[name] = v
}

func luaTruthy(v any) bool {
	if v == nil {
		return false
	}
	if b, ok := v.(bool); ok {
		return b
	}
	return true
}

func luaNum(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	}
	return 0, false
}

func luaStr(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case float64:
		if x == math.Trunc(x) && math.Abs(x) < 1e18 {
			return strconv.FormatInt(int64(x), 10), true
		}
		return strconv.FormatFloat(x, 'g', -1, 64), true
	}
	return "", false
}

type luaResults []any

type luaCoEvent struct {
	vals []any
	err  error
	done bool
}

type luaCoroutine struct {
	vm       *luaVM
	fn       any
	status   string
	started  bool
	resumeCh chan []any
	eventCh  chan luaCoEvent
	abortCh  chan struct{}
	abortOne sync.Once
}

func (co *luaCoroutine) abort() {
	co.abortOne.Do(func() { close(co.abortCh) })
	if co.status != "dead" {
		co.status = "dead"
	}
}

// ---- Lua execution ----

type luaControl struct {
	ret  bool
	brk  bool
	vals []any
}

type luaRuntimeError struct{ msg string }

func (e *luaRuntimeError) Error() string { return e.msg }

type luaValueError struct {
	msg string
	val any
}

func (e *luaValueError) Error() string { return e.msg }

type luaVM struct {
	sess        *session
	keys        []string
	argv        []string
	mutatedKeys []string
	checkpoint  bool
	evicted     bool
	callDepth   int
	currentCo   *luaCoroutine
	coroutines  []*luaCoroutine
	rootEnv     *luaEnv
	strTbl      *luaTable
	strMeta     *luaTable
}

func newLuaVM(sess *session, keys, argv []string) *luaVM {
	return &luaVM{sess: sess, keys: keys, argv: argv}
}

func luaTableFromStrings(items []string) *luaTable {
	t := newLuaTable()
	t.arr = make([]any, len(items))
	for i, s := range items {
		t.arr[i] = s
	}
	return t
}

func (vm *luaVM) installBuiltins(root *luaEnv) {
	root.vars["KEYS"] = luaTableFromStrings(vm.keys)
	root.vars["ARGV"] = luaTableFromStrings(vm.argv)

	redisTbl := newLuaTable()
	redisTbl.fields["call"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		return vm.redisCall(args, true)
	})
	redisTbl.fields["pcall"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		return vm.redisCall(args, false)
	})
	redisTbl.fields["log"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) { return nil, nil })
	redisTbl.fields["status_reply"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t := newLuaTable()
		t.fields["ok"] = luaArgStringArg(args, 0)
		return t, nil
	})
	redisTbl.fields["error_reply"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t := newLuaTable()
		t.fields["err"] = luaArgStringArg(args, 0)
		return t, nil
	})
	redisTbl.fields["sha1hex"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		s := luaArgStringArg(args, 0)
		h := sha1.Sum([]byte(s))
		return hex.EncodeToString(h[:]), nil
	})
	root.vars["redis"] = redisTbl

	strTbl := newLuaTable()
	strTbl.fields["upper"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		return strings.ToUpper(luaArgStringArg(args, 0)), nil
	})
	strTbl.fields["lower"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		return strings.ToLower(luaArgStringArg(args, 0)), nil
	})
	strTbl.fields["len"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		return float64(len(luaArgStringArg(args, 0))), nil
	})
	strTbl.fields["rep"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		s := luaArgStringArg(args, 0)
		n, ok := luaNum(luaArgAny(args, 1))
		if !ok || n < 0 {
			return nil, &luaRuntimeError{"bad argument #2 to 'rep' (number expected)"}
		}
		return strings.Repeat(s, int(n)), nil
	})
	strTbl.fields["sub"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		s := luaArgStringArg(args, 0)
		n := 0
		if f, ok := luaNum(luaArgAny(args, 1)); ok {
			n = int(f)
		}
		m := math.MaxInt
		if len(args) >= 3 {
			if f, ok := luaNum(luaArgAny(args, 2)); ok {
				m = int(f)
			}
		}
		return luaSubString(s, n, m), nil
	})
	strTbl.fields["reverse"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		r := []rune(luaArgStringArg(args, 0))
		for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
			r[i], r[j] = r[j], r[i]
		}
		return string(r), nil
	})
	strTbl.fields["format"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) == 0 {
			return "", nil
		}
		format := luaArgStringArg(args, 0)
		return luaSimpleFormat(format, args[1:]), nil
	})
	root.vars["string"] = strTbl

	tblTbl := newLuaTable()
	tblTbl.fields["insert"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) < 2 {
			return nil, &luaRuntimeError{"wrong number of arguments to 'insert'"}
		}
		t, ok := args[0].(*luaTable)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'insert' (table expected)"}
		}
		if len(args) == 3 {
			pos := 1
			if f, ok := luaNum(luaArgAny(args, 1)); ok {
				pos = int(f)
			}
			t.setIndex(pos, args[2])
			return nil, nil
		}
		for _, v := range args[1:] {
			t.arr = append(t.arr, v)
		}
		return nil, nil
	})
	tblTbl.fields["remove"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) < 1 {
			return nil, &luaRuntimeError{"wrong number of arguments to 'remove'"}
		}
		t, ok := args[0].(*luaTable)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'remove' (table expected)"}
		}
		n := len(t.arr)
		if n == 0 {
			return nil, nil
		}
		idx := n
		if len(args) >= 2 {
			if f, ok := luaNum(luaArgAny(args, 1)); ok {
				idx = int(f)
			}
		}
		if idx < 1 || idx > n {
			return nil, nil
		}
		v := t.arr[idx-1]
		t.arr = append(t.arr[:idx-1], t.arr[idx:]...)
		return v, nil
	})
	tblTbl.fields["concat"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) < 1 {
			return "", nil
		}
		t, ok := args[0].(*luaTable)
		if !ok {
			return nil, nil
		}
		sep := ""
		if len(args) > 1 {
			sep = luaArgStringArg(args, 1)
		}
		parts := make([]string, 0, len(t.arr))
		for _, v := range t.arr {
			if s, ok := luaStr(v); ok {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, sep), nil
	})
	tblTbl.fields["getn"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) > 0 {
			if t, ok := args[0].(*luaTable); ok {
				return float64(t.length()), nil
			}
		}
		return float64(0), nil
	})
	root.vars["table"] = tblTbl

	mathTbl := newLuaTable()
	mathTbl.fields["floor"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		return math.Floor(f), nil
	})
	mathTbl.fields["ceil"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		return math.Ceil(f), nil
	})
	mathTbl.fields["abs"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		return math.Abs(f), nil
	})
	mathTbl.fields["max"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		best := math.Inf(-1)
		for _, a := range args {
			if f, ok := luaNum(a); ok && f > best {
				best = f
			}
		}
		return best, nil
	})
	mathTbl.fields["min"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		best := math.Inf(1)
		for _, a := range args {
			if f, ok := luaNum(a); ok && f < best {
				best = f
			}
		}
		return best, nil
	})
	root.vars["math"] = mathTbl

	root.vars["tonumber"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		v := luaArgAny(args, 0)
		if f, ok := luaNum(v); ok {
			return f, nil
		}
		if s, ok := v.(string); ok {
			base := 10
			if len(args) > 1 {
				if b, ok := luaNum(args[1]); ok && b > 0 {
					base = int(b)
				}
			}
			n, err := strconv.ParseInt(strings.TrimSpace(s), base, 64)
			if err == nil {
				return float64(n), nil
			}
			if f, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil {
				return f, nil
			}
		}
		return nil, nil
	})
	root.vars["tostring"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		v := luaArgAny(args, 0)
		if v == nil {
			return "nil", nil
		}
		if b, ok := v.(bool); ok {
			if b {
				return "true", nil
			}
			return "false", nil
		}
		if s, ok := luaStr(v); ok {
			return s, nil
		}
		return fmt.Sprint(v), nil
	})
	root.vars["type"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		switch luaArgAny(args, 0).(type) {
		case nil:
			return "nil", nil
		case bool:
			return "boolean", nil
		case float64, int64, int:
			return "number", nil
		case string:
			return "string", nil
		case *luaTable:
			return "table", nil
		case *luaFunc, luaBuiltin:
			return "function", nil
		}
		return "nil", nil
	})
	root.vars["error"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		msg, _ := luaStr(luaArgAny(args, 0))
		return nil, &luaRuntimeError{msg}
	})
	root.vars["assert"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if !luaTruthy(luaArgAny(args, 0)) {
			msg := "assertion failed!"
			if len(args) > 1 {
				if s, ok := luaStr(args[1]); ok {
					msg = s
				}
			}
			return nil, &luaRuntimeError{msg}
		}
		return luaArgAny(args, 0), nil
	})
	root.vars["unpack"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if t, ok := luaArgAny(args, 0).(*luaTable); ok && len(t.arr) > 0 {
			return t.arr[0], nil
		}
		return nil, nil
	})
	root.vars["select"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if s, ok := luaArgAny(args, 0).(string); ok && strings.HasPrefix(s, "#") {
			return float64(len(args) - 1), nil
		}
		if n, ok := luaNum(luaArgAny(args, 0)); ok {
			idx := int(n)
			if idx == 0 || idx >= len(args) {
				return nil, nil
			}
			return args[idx], nil
		}
		return nil, nil
	})
	root.vars["ipairs"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t, _ := luaArgAny(args, 0).(*luaTable)
		if t == nil {
			t = newLuaTable()
		}
		return &luaIter{tbl: t, array: true}, nil
	})
	root.vars["pairs"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t, _ := luaArgAny(args, 0).(*luaTable)
		if t == nil {
			t = newLuaTable()
		}
		return &luaIter{tbl: t, array: false}, nil
	})

	cjson := newLuaTable()
	cjson.fields["encode"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		b, err := json.Marshal(luaToJSON(luaArgAny(args, 0)))
		if err != nil {
			return nil, &luaRuntimeError{err.Error()}
		}
		return string(b), nil
	})
	cjson.fields["decode"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		var v any
		if err := json.Unmarshal([]byte(luaArgStringArg(args, 0)), &v); err != nil {
			return nil, &luaRuntimeError{err.Error()}
		}
		return jsonToLua(v), nil
	})
	root.vars["cjson"] = cjson

	root.vars["pcall"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) == 0 {
			return false, nil
		}
		_, err := vm.callValue(args[0], args[1:])
		if err != nil {
			return false, nil
		}
		return true, nil
	})
}

func luaArgAny(args []any, i int) any {
	if i >= 0 && i < len(args) {
		return args[i]
	}
	return nil
}

func luaArgStringArg(args []any, i int) string {
	if s, ok := luaStr(luaArgAny(args, i)); ok {
		return s
	}
	return ""
}

func luaSubString(s string, start, end int) string {
	r := []rune(s)
	n := len(r)
	if start < 0 {
		start = n + start + 1
	}
	if end < 0 {
		end = n + end + 1
	}
	if start < 1 {
		start = 1
	}
	if end > n {
		end = n
	}
	if start > end || start > n {
		return ""
	}
	return string(r[start-1 : end])
}

func luaSimpleFormat(format string, args []any) string {
	var b strings.Builder
	ai := 0
	for i := 0; i < len(format); i++ {
		if format[i] == '%' && i+1 < len(format) {
			i++
			switch format[i] {
			case '%':
				b.WriteByte('%')
			case 's':
				if ai < len(args) {
					if s, ok := luaStr(args[ai]); ok {
						b.WriteString(s)
					}
				}
				ai++
			case 'd', 'i':
				if ai < len(args) {
					if f, ok := luaNum(args[ai]); ok {
						b.WriteString(strconv.FormatInt(int64(f), 10))
					}
				}
				ai++
			case 'f':
				if ai < len(args) {
					if f, ok := luaNum(args[ai]); ok {
						b.WriteString(strconv.FormatFloat(f, 'f', 6, 64))
					}
				}
				ai++
			default:
				b.WriteByte('%')
				b.WriteByte(format[i])
			}
			continue
		}
		b.WriteByte(format[i])
	}
	return b.String()
}

func luaToJSON(v any) any {
	switch x := v.(type) {
	case nil, bool, string:
		return x
	case float64:
		return x
	case *luaTable:
		if len(x.fields) > 0 && len(x.arr) == 0 {
			m := map[string]any{}
			for k, fv := range x.fields {
				m[k] = luaToJSON(fv)
			}
			return m
		}
		arr := make([]any, 0, len(x.arr))
		for _, av := range x.arr {
			arr = append(arr, luaToJSON(av))
		}
		return arr
	}
	return nil
}

func jsonToLua(v any) any {
	switch x := v.(type) {
	case nil, bool, string:
		return x
	case float64:
		return x
	case []any:
		t := newLuaTable()
		for _, e := range x {
			t.arr = append(t.arr, jsonToLua(e))
		}
		return t
	case map[string]any:
		t := newLuaTable()
		for k, e := range x {
			t.fields[k] = jsonToLua(e)
		}
		return t
	}
	return nil
}

func (vm *luaVM) run(src string) (any, error) {
	stmts, err := parseLua(src)
	if err != nil {
		return nil, fmt.Errorf("Error compiling script: %v", err)
	}
	root := newLuaEnv(nil)
	vm.installBuiltins(root)
	vm.extendBuiltins(root)
	defer func() {
		for _, co := range vm.coroutines {
			if co.status != "dead" {
				co.abort()
			}
		}
	}()
	ctrl, err := vm.execBlock(stmts, root)
	if err != nil {
		return nil, err
	}
	if ctrl.ret && len(ctrl.vals) > 0 {
		return ctrl.vals[0], nil
	}
	return nil, nil
}

func (vm *luaVM) execBlock(stmts []luaStmt, env *luaEnv) (luaControl, error) {
	for _, st := range stmts {
		ctrl, err := vm.execStmt(st, env)
		if err != nil {
			return luaControl{}, err
		}
		if ctrl.ret || ctrl.brk {
			return ctrl, nil
		}
	}
	return luaControl{}, nil
}

func (vm *luaVM) execStmt(st luaStmt, env *luaEnv) (luaControl, error) {
	switch x := st.(type) {
	case *luaAssign:
		vals, err := vm.evalList(x.vals, env)
		if err != nil {
			return luaControl{}, err
		}
		for i, tgt := range x.targets {
			var v any
			if i < len(vals) {
				v = vals[i]
			}
			switch tv := tgt.(type) {
			case *luaVar:
				env.set(tv.name, v)
			case *luaField:
				obj, err := vm.evalExpr(tv.obj, env)
				if err != nil {
					return luaControl{}, err
				}
				if err := vm.luaSet(obj, tv.name, v); err != nil {
					return luaControl{}, err
				}
			case *luaIndex:
				obj, err := vm.evalExpr(tv.tbl, env)
				if err != nil {
					return luaControl{}, err
				}
				key, err := vm.evalExpr(tv.key, env)
				if err != nil {
					return luaControl{}, err
				}
				if err := vm.luaSet(obj, key, v); err != nil {
					return luaControl{}, err
				}
			default:
				return luaControl{}, &luaRuntimeError{"invalid assignment target"}
			}
		}
		return luaControl{}, nil
	case *luaLocal:
		vals, err := vm.evalList(x.vals, env)
		if err != nil {
			return luaControl{}, err
		}
		for i, name := range x.names {
			var v any
			if i < len(vals) {
				v = vals[i]
			}
			env.declare(name, v)
		}
		return luaControl{}, nil
	case *luaLocalFunc:
		env.declare(x.name, &luaFunc{params: x.fn.params, vararg: x.fn.vararg, body: x.fn.body, env: env})
		return luaControl{}, nil
	case *luaExprStmt:
		_, err := vm.evalExpr(x.e, env)
		return luaControl{}, err
	case *luaReturn:
		vals, err := vm.evalList(x.vals, env)
		if err != nil {
			return luaControl{}, err
		}
		return luaControl{ret: true, vals: vals}, nil
	case *luaBreak:
		return luaControl{brk: true}, nil
	case *luaIf:
		for i, cond := range x.conds {
			cv, err := vm.evalExpr(cond, env)
			if err != nil {
				return luaControl{}, err
			}
			if luaTruthy(cv) {
				return vm.execBlock(x.blocks[i], newLuaEnv(env))
			}
		}
		if x.elseB != nil {
			return vm.execBlock(x.elseB, newLuaEnv(env))
		}
		return luaControl{}, nil
	case *luaWhile:
		for iter := 0; iter < 1000000; iter++ {
			cv, err := vm.evalExpr(x.cond, env)
			if err != nil {
				return luaControl{}, err
			}
			if !luaTruthy(cv) {
				break
			}
			ctrl, err := vm.execBlock(x.body, newLuaEnv(env))
			if err != nil {
				return luaControl{}, err
			}
			if ctrl.ret {
				return ctrl, nil
			}
			if ctrl.brk {
				break
			}
		}
		return luaControl{}, nil
	case *luaForNum:
		sv, err := vm.evalExpr(x.start, env)
		if err != nil {
			return luaControl{}, err
		}
		ev, err := vm.evalExpr(x.stop, env)
		if err != nil {
			return luaControl{}, err
		}
		step := 1.0
		if x.step != nil {
			stv, err := vm.evalExpr(x.step, env)
			if err != nil {
				return luaControl{}, err
			}
			if f, ok := luaNum(stv); ok {
				step = f
			}
		}
		start, ok1 := luaNum(sv)
		stop, ok2 := luaNum(ev)
		if !ok1 || !ok2 {
			return luaControl{}, &luaRuntimeError{"numeric for loop bounds must be numbers"}
		}
		if step == 0 {
			return luaControl{}, &luaRuntimeError{"for step is zero"}
		}
		for i := 0; i < 1000000; i++ {
			cur := start + float64(i)*step
			if (step > 0 && cur > stop) || (step < 0 && cur < stop) {
				break
			}
			child := newLuaEnv(env)
			child.declare(x.name, cur)
			ctrl, err := vm.execBlock(x.body, child)
			if err != nil {
				return luaControl{}, err
			}
			if ctrl.ret {
				return ctrl, nil
			}
			if ctrl.brk {
				break
			}
		}
		return luaControl{}, nil
	case *luaForIn:
		vals, err := vm.evalList(x.iters, env)
		if err != nil {
			return luaControl{}, err
		}
		if len(vals) == 0 || vals[0] == nil {
			return luaControl{}, &luaRuntimeError{"attempt to iterate over a non-table value"}
		}
		if iter, ok := vals[0].(*luaIter); ok {
			for idx := 0; idx < 1000000; idx++ {
				var k, v any
				done := false
				if iter.array {
					if iter.index >= len(iter.tbl.arr) || iter.tbl.arr[iter.index] == nil {
						done = true
					} else {
						k = float64(iter.index + 1)
						v = iter.tbl.arr[iter.index]
						iter.index++
					}
				} else {
					keys := make([]string, 0, len(iter.tbl.fields))
					for key := range iter.tbl.fields {
						keys = append(keys, key)
					}
					sortStrings(keys)
					if iter.index >= len(keys) {
						done = true
					} else {
						k = keys[iter.index]
						v = iter.tbl.fields[keys[iter.index]]
						iter.index++
					}
				}
				if done {
					break
				}
				child := newLuaEnv(env)
				if len(x.names) > 0 {
					child.declare(x.names[0], k)
				}
				if len(x.names) > 1 {
					child.declare(x.names[1], v)
				}
				ctrl, err := vm.execBlock(x.body, child)
				if err != nil {
					return luaControl{}, err
				}
				if ctrl.ret {
					return ctrl, nil
				}
				if ctrl.brk {
					break
				}
			}
			return luaControl{}, nil
		}
		// Generic iterator protocol: f, s, var = explist; var = f(s, var)
		fn := vals[0]
		var state any
		if len(vals) > 1 {
			state = vals[1]
		}
		var control any
		if len(vals) > 2 {
			control = vals[2]
		}
		for idx := 0; idx < 1000000; idx++ {
			rets, err := vm.callMulti(fn, []any{state, control})
			if err != nil {
				return luaControl{}, err
			}
			if len(rets) == 0 || rets[0] == nil {
				break
			}
			control = rets[0]
			child := newLuaEnv(env)
			for i, name := range x.names {
				var v any
				if i < len(rets) {
					v = rets[i]
				}
				child.declare(name, v)
			}
			ctrl, err := vm.execBlock(x.body, child)
			if err != nil {
				return luaControl{}, err
			}
			if ctrl.ret {
				return ctrl, nil
			}
			if ctrl.brk {
				break
			}
		}
		return luaControl{}, nil
	case *luaRepeat:
		for iter := 0; iter < 1000000; iter++ {
			child := newLuaEnv(env)
			ctrl, err := vm.execBlock(x.body, child)
			if err != nil {
				return luaControl{}, err
			}
			if ctrl.ret {
				return ctrl, nil
			}
			brk := ctrl.brk
			cv, err := vm.evalExpr(x.cond, child)
			if err != nil {
				return luaControl{}, err
			}
			if luaTruthy(cv) || brk {
				break
			}
		}
		return luaControl{}, nil
	}
	return luaControl{}, nil
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func (vm *luaVM) evalList(exprs []luaExpr, env *luaEnv) ([]any, error) {
	if len(exprs) == 0 {
		return nil, nil
	}
	var out []any
	for i, e := range exprs {
		if i == len(exprs)-1 {
			vals, err := vm.evalMultiExpr(e, env)
			if err != nil {
				return nil, err
			}
			out = append(out, vals...)
		} else {
			v, err := vm.evalExpr(e, env)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
	}
	return out, nil
}

func (vm *luaVM) evalMultiExpr(e luaExpr, env *luaEnv) ([]any, error) {
	switch x := e.(type) {
	case *luaCall:
		fn, err := vm.evalExpr(x.fn, env)
		if err != nil {
			return nil, err
		}
		args, err := vm.evalList(x.args, env)
		if err != nil {
			return nil, err
		}
		return vm.callMulti(fn, args)
	case *luaMethodCall:
		obj, err := vm.evalExpr(x.obj, env)
		if err != nil {
			return nil, err
		}
		fn, err := vm.luaGet(obj, x.name)
		if err != nil {
			return nil, err
		}
		args, err := vm.evalList(x.args, env)
		if err != nil {
			return nil, err
		}
		return vm.callMulti(fn, append([]any{obj}, args...))
	case *luaVararg:
		if v := env.get("..."); v != nil {
			if arr, ok := v.([]any); ok {
				return append([]any(nil), arr...), nil
			}
		}
		return nil, nil
	default:
		v, err := vm.evalExpr(e, env)
		if err != nil {
			return nil, err
		}
		return []any{v}, nil
	}
}

func (vm *luaVM) evalExpr(e luaExpr, env *luaEnv) (any, error) {
	switch x := e.(type) {
	case *luaLit:
		return x.v, nil
	case *luaVar:
		return env.get(x.name), nil
	case *luaVararg:
		vals, err := vm.evalMultiExpr(x, env)
		if err != nil {
			return nil, err
		}
		if len(vals) == 0 {
			return nil, nil
		}
		return vals[0], nil
	case *luaParen:
		return vm.evalExpr(x.x, env)
	case *luaField:
		obj, err := vm.evalExpr(x.obj, env)
		if err != nil {
			return nil, err
		}
		return vm.luaGet(obj, x.name)
	case *luaIndex:
		tbl, err := vm.evalExpr(x.tbl, env)
		if err != nil {
			return nil, err
		}
		key, err := vm.evalExpr(x.key, env)
		if err != nil {
			return nil, err
		}
		return vm.luaGet(tbl, key)
	case *luaUn:
		v, err := vm.evalExpr(x.x, env)
		if err != nil {
			return nil, err
		}
		switch x.op {
		case "not":
			return !luaTruthy(v), nil
		case "-":
			f, ok := luaNum(v)
			if ok {
				return -f, nil
			}
			if mm := vm.metaField(v, "__unm"); mm != nil {
				return vm.callValue(mm, []any{v})
			}
			return nil, &luaRuntimeError{"attempt to perform arithmetic on a non-number value"}
		case "#":
			switch t := v.(type) {
			case string:
				return float64(len(t)), nil
			case *luaTable:
				return float64(t.length()), nil
			}
			return nil, &luaRuntimeError{"attempt to get length of a non-table value"}
		}
	case *luaBin:
		if x.op == "and" {
			lv, err := vm.evalExpr(x.l, env)
			if err != nil {
				return nil, err
			}
			if !luaTruthy(lv) {
				return lv, nil
			}
			return vm.evalExpr(x.r, env)
		}
		if x.op == "or" {
			lv, err := vm.evalExpr(x.l, env)
			if err != nil {
				return nil, err
			}
			if luaTruthy(lv) {
				return lv, nil
			}
			return vm.evalExpr(x.r, env)
		}
		lv, err := vm.evalExpr(x.l, env)
		if err != nil {
			return nil, err
		}
		rv, err := vm.evalExpr(x.r, env)
		if err != nil {
			return nil, err
		}
		return vm.luaBinary(x.op, lv, rv)
	case *luaTableExpr:
		t := newLuaTable()
		for fi, f := range x.fields {
			if f.key == nil && f.name == "" && fi == len(x.fields)-1 {
				switch f.value.(type) {
				case *luaCall, *luaMethodCall, *luaVararg:
					vals, err := vm.evalMultiExpr(f.value, env)
					if err != nil {
						return nil, err
					}
					t.arr = append(t.arr, vals...)
					continue
				}
			}
			v, err := vm.evalExpr(f.value, env)
			if err != nil {
				return nil, err
			}
			if f.key != nil {
				k, err := vm.evalExpr(f.key, env)
				if err != nil {
					return nil, err
				}
				t.setKey(k, v)
			} else if f.name != "" {
				if v == nil {
					delete(t.fields, f.name)
				} else {
					t.fields[f.name] = v
				}
			} else {
				t.arr = append(t.arr, v)
			}
		}
		return t, nil
	case *luaFuncExpr:
		return &luaFunc{params: x.params, vararg: x.vararg, body: x.body, env: env}, nil
	case *luaCall:
		vals, err := vm.evalMultiExpr(x, env)
		if err != nil {
			return nil, err
		}
		if len(vals) == 0 {
			return nil, nil
		}
		return vals[0], nil
	case *luaMethodCall:
		vals, err := vm.evalMultiExpr(x, env)
		if err != nil {
			return nil, err
		}
		if len(vals) == 0 {
			return nil, nil
		}
		return vals[0], nil
	}
	return nil, nil
}

func (vm *luaVM) luaBinary(op string, l, r any) (any, error) {
	switch op {
	case "+", "-", "*", "/", "%", "^":
		if lf, ok1 := luaNum(l); ok1 {
			if rf, ok2 := luaNum(r); ok2 {
				switch op {
				case "+":
					return lf + rf, nil
				case "-":
					return lf - rf, nil
				case "*":
					return lf * rf, nil
				case "/":
					return lf / rf, nil
				case "%":
					return lf - math.Floor(lf/rf)*rf, nil
				default:
					return math.Pow(lf, rf), nil
				}
			}
		}
		mmName := map[string]string{"+": "__add", "-": "__sub", "*": "__mul", "/": "__div", "%": "__mod", "^": "__pow"}[op]
		if mm := vm.metaField(l, mmName); mm != nil {
			return vm.callValue(mm, []any{l, r})
		}
		if mm := vm.metaField(r, mmName); mm != nil {
			return vm.callValue(mm, []any{l, r})
		}
		return nil, &luaRuntimeError{"attempt to perform arithmetic on a non-number value"}
	case "..":
		if ls, ok1 := luaStr(l); ok1 {
			if rs, ok2 := luaStr(r); ok2 {
				return ls + rs, nil
			}
		}
		if mm := vm.metaField(l, "__concat"); mm != nil {
			return vm.callValue(mm, []any{l, r})
		}
		if mm := vm.metaField(r, "__concat"); mm != nil {
			return vm.callValue(mm, []any{l, r})
		}
		return nil, &luaRuntimeError{"attempt to concatenate a non-string value"}
	case "==":
		if luaEqual(l, r) {
			return true, nil
		}
		if lt, ok := l.(*luaTable); ok {
			if rt, ok := r.(*luaTable); ok {
				if mm := vm.metaField(lt, "__eq"); mm != nil {
					v, err := vm.callValue(mm, []any{lt, rt})
					return luaTruthy(v), err
				}
				if mm := vm.metaField(rt, "__eq"); mm != nil {
					v, err := vm.callValue(mm, []any{lt, rt})
					return luaTruthy(v), err
				}
			}
		}
		return false, nil
	case "~=":
		v, err := vm.luaBinary("==", l, r)
		if err != nil {
			return nil, err
		}
		return !luaTruthy(v), nil
	case "<", "<=", ">", ">=":
		switch op {
		case "<", "<=":
			if _, ok := luaNum(l); ok {
				if _, ok2 := luaNum(r); ok2 {
					lf, _ := luaNum(l)
					rf, _ := luaNum(r)
					if op == "<" {
						return lf < rf, nil
					}
					return lf <= rf, nil
				}
			}
			if ls, ok := l.(string); ok {
				if rs, ok2 := r.(string); ok2 {
					if op == "<" {
						return ls < rs, nil
					}
					return ls <= rs, nil
				}
			}
			mmName := "__lt"
			if op == "<=" {
				mmName = "__le"
			}
			if mm := vm.metaField(l, mmName); mm != nil {
				v, err := vm.callValue(mm, []any{l, r})
				return luaTruthy(v), err
			}
			if mm := vm.metaField(r, mmName); mm != nil {
				v, err := vm.callValue(mm, []any{l, r})
				return luaTruthy(v), err
			}
		case ">", ">=":
			if lf, ok := luaNum(l); ok {
				if rf, ok2 := luaNum(r); ok2 {
					if op == ">" {
						return lf > rf, nil
					}
					return lf >= rf, nil
				}
			}
			if ls, ok := l.(string); ok {
				if rs, ok2 := r.(string); ok2 {
					if op == ">" {
						return ls > rs, nil
					}
					return ls >= rs, nil
				}
			}
			mmName := "__lt"
			if op == ">=" {
				mmName = "__le"
			}
			if mm := vm.metaField(r, mmName); mm != nil {
				v, err := vm.callValue(mm, []any{r, l})
				return luaTruthy(v), err
			}
			if mm := vm.metaField(l, mmName); mm != nil {
				v, err := vm.callValue(mm, []any{r, l})
				return luaTruthy(v), err
			}
		}
		return nil, &luaRuntimeError{"attempt to compare incompatible values"}
	}
	return nil, nil
}

func luaEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if fa, ok := luaNum(a); ok {
		if fb, ok := luaNum(b); ok {
			return fa == fb
		}
	}
	if sa, ok := a.(string); ok {
		if sb, ok := b.(string); ok {
			return sa == sb
		}
	}
	if ba, ok := a.(bool); ok {
		if bb, ok := b.(bool); ok {
			return ba == bb
		}
	}
	if ta, ok := a.(*luaTable); ok {
		if tb, ok := b.(*luaTable); ok {
			return ta == tb
		}
	}
	return a == b
}

func (vm *luaVM) callMulti(fn any, args []any) ([]any, error) {
	if fn == nil {
		return nil, &luaRuntimeError{"attempt to call a nil value"}
	}
	if t, ok := fn.(*luaTable); ok {
		if mm := vm.metaField(t, "__call"); mm != nil {
			return vm.callMulti(mm, append([]any{t}, args...))
		}
		return nil, &luaRuntimeError{"attempt to call a table value"}
	}
	vm.callDepth++
	if vm.callDepth > 200 {
		vm.callDepth--
		return nil, &luaRuntimeError{"stack overflow"}
	}
	defer func() { vm.callDepth-- }()
	switch f := fn.(type) {
	case luaBuiltin:
		v, err := f(vm, args)
		if err != nil {
			return nil, err
		}
		if res, ok := v.(luaResults); ok {
			return []any(res), nil
		}
		return []any{v}, nil
	case *luaFunc:
		child := newLuaEnv(f.env)
		for i, name := range f.params {
			var v any
			if i < len(args) {
				v = args[i]
			}
			child.declare(name, v)
		}
		if f.vararg {
			var extra []any
			if len(args) > len(f.params) {
				extra = append([]any(nil), args[len(f.params):]...)
			}
			child.declare("...", extra)
		}
		ctrl, err := vm.execBlock(f.body, child)
		if err != nil {
			return nil, err
		}
		if ctrl.ret {
			return ctrl.vals, nil
		}
		return nil, nil
	}
	return nil, &luaRuntimeError{"attempt to call a non-function value"}
}

func (vm *luaVM) callValue(fn any, args []any) (any, error) {
	vals, err := vm.callMulti(fn, args)
	if err != nil {
		return nil, err
	}
	if len(vals) == 0 {
		return nil, nil
	}
	return vals[0], nil
}

func (vm *luaVM) metaField(v any, name string) any {
	switch x := v.(type) {
	case *luaTable:
		if x.meta != nil {
			if f, ok := x.meta.rawGet(name); ok {
				return f
			}
		}
	case string:
		if vm.strMeta != nil {
			if f, ok := vm.strMeta.rawGet(name); ok {
				return f
			}
		}
	}
	return nil
}

func (vm *luaVM) setMetatable(t *luaTable, mt *luaTable) error {
	if t.meta != nil {
		if protect, ok := t.meta.rawGet("__metatable"); ok && protect != nil {
			return &luaRuntimeError{"cannot change a protected metatable"}
		}
	}
	t.meta = mt
	return nil
}

func (vm *luaVM) getMetatableValue(v any) any {
	var mt *luaTable
	switch x := v.(type) {
	case *luaTable:
		mt = x.meta
	case string:
		mt = vm.strMeta
	}
	if mt == nil {
		return nil
	}
	if protect, ok := mt.rawGet("__metatable"); ok && protect != nil {
		return protect
	}
	return mt
}

func (vm *luaVM) luaGet(obj any, key any) (any, error) {
	switch x := obj.(type) {
	case *luaTable:
		if v, ok := x.rawGet(key); ok {
			return v, nil
		}
		if x.meta != nil {
			if idx, ok := x.meta.rawGet("__index"); ok && idx != nil {
				if mt, ok := idx.(*luaTable); ok {
					return vm.luaGet(mt, key)
				}
				return vm.callValue(idx, []any{x, key})
			}
		}
		return nil, nil
	case string:
		if n, ok := luaNum(key); ok {
			idx := int(n)
			if idx >= 1 && idx <= len(x) {
				return string(x[idx-1]), nil
			}
			return nil, nil
		}
		if vm.strTbl != nil {
			if fn, ok := vm.strTbl.rawGet(key); ok {
				return fn, nil
			}
		}
		return nil, nil
	case nil:
		return nil, &luaRuntimeError{"attempt to index a nil value"}
	}
	return nil, &luaRuntimeError{"attempt to index a non-table value"}
}

func (vm *luaVM) luaSet(obj, key, val any) error {
	tab, ok := obj.(*luaTable)
	if !ok {
		if obj == nil {
			return &luaRuntimeError{"attempt to index a nil value"}
		}
		return &luaRuntimeError{"attempt to index a non-table value"}
	}
	if _, exists := tab.rawGet(key); exists {
		tab.setKey(key, val)
		return nil
	}
	if tab.meta != nil {
		if ni, ok := tab.meta.rawGet("__newindex"); ok && ni != nil {
			if mt, ok := ni.(*luaTable); ok {
				return vm.luaSet(mt, key, val)
			}
			_, err := vm.callValue(ni, []any{tab, key, val})
			return err
		}
	}
	tab.setKey(key, val)
	return nil
}

// redisCall executes a Redis command from Lua via a captured RESP reply.
// raise=true raises a Lua runtime error on command errors (redis.call);
// raise=false returns a Lua table {err=...} (redis.pcall).
func (vm *luaVM) redisCall(args []any, raise bool) (any, error) {
	val, err := vm.redisCallExec(args)
	if err != nil {
		if raise {
			return nil, err
		}
		t := newLuaTable()
		t.fields["err"] = luaScriptError(err)
		return t, nil
	}
	return val, nil
}

func (vm *luaVM) redisCallExec(args []any) (any, error) {
	if len(args) == 0 {
		return nil, &luaRuntimeError{"ERR Please specify at least one argument for this redis lib call"}
	}
	cmd, ok := luaStr(args[0])
	if !ok {
		return nil, &luaRuntimeError{"ERR Lua redis lib command arguments must be strings or integers"}
	}
	upper := strings.ToUpper(cmd)
	switch upper {
	case "EVAL", "EVALSHA", "SCRIPT", "SUBSCRIBE", "PSUBSCRIBE", "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH", "REPLICAOF", "SLAVEOF", "SYNC", "PSYNC":
		return nil, &luaRuntimeError{"ERR This Redis command is not allowed from script"}
	}
	raw := make([][]byte, len(args))
	raw[0] = []byte(cmd)
	for i := 1; i < len(args); i++ {
		switch x := args[i].(type) {
		case string:
			raw[i] = []byte(x)
		case float64:
			if x == math.Trunc(x) && math.Abs(x) < 1e18 {
				raw[i] = []byte(strconv.FormatInt(int64(x), 10))
			} else {
				raw[i] = []byte(strconv.FormatFloat(x, 'g', -1, 64))
			}
		default:
			return nil, &luaRuntimeError{"ERR Lua redis lib command arguments must be strings or integers"}
		}
	}
	sess := vm.sess
	capSess := &session{srv: sess.srv, proto: 2, connID: sess.connID, applyingReplica: sess.applyingReplica}
	var buf bytes.Buffer
	capSess.bw = bufio.NewWriter(&buf)
	capSess.dispatchInner(raw)
	_ = capSess.bw.Flush()
	val, isErr, errMsg, _, perr := parseRESPValue(buf.Bytes(), 0)
	if perr != nil {
		return nil, &luaRuntimeError{"ERR " + perr.Error()}
	}
	if isErr {
		return nil, &luaRuntimeError{errMsg}
	}
	if mutatingRedisCommands[upper] {
		protected := ""
		if len(raw) > 1 {
			protected = string(raw[1])
		}
		if sess.srv.store.EnforceMemoryLimit(protected) > 0 {
			vm.evicted = true
		}
		keys, cp := commandAOFKeys(raw)
		vm.mutatedKeys = append(vm.mutatedKeys, keys...)
		if cp {
			vm.checkpoint = true
		}
	}
	return respToLua(val, isErr), nil
}

func (vm *luaVM) redisErr(msg string, raise bool) error {
	if raise {
		return &luaRuntimeError{msg}
	}
	t := newLuaTable()
	t.fields["err"] = msg
	return nil
}

// parseRESPValue parses one RESP2/3 value from b at off.
func parseRESPValue(b []byte, off int) (val any, isErr bool, errMsg string, next int, err error) {
	if off >= len(b) {
		return nil, false, "", off, fmt.Errorf("empty RESP")
	}
	lineEnd := bytes.Index(b[off:], []byte("\r\n"))
	if lineEnd < 0 {
		return nil, false, "", off, fmt.Errorf("incomplete RESP line")
	}
	prefix := b[off]
	line := string(b[off+1 : off+lineEnd])
	next = off + lineEnd + 2
	switch prefix {
	case '+':
		return line, false, "", next, nil
	case '-':
		return nil, true, line, next, nil
	case ':':
		n, _ := strconv.ParseInt(line, 10, 64)
		return n, false, "", next, nil
	case '_':
		return nil, false, "", next, nil
	case '$':
		n, perr := strconv.Atoi(line)
		if perr != nil {
			return nil, false, "", off, perr
		}
		if n < 0 {
			return nil, false, "", next, nil
		}
		if next+n+2 > len(b) {
			return nil, false, "", off, fmt.Errorf("incomplete bulk string")
		}
		return string(b[next : next+n]), false, "", next + n + 2, nil
	case '*', '%':
		n, perr := strconv.Atoi(line)
		if perr != nil {
			return nil, false, "", off, perr
		}
		if n < 0 {
			return nil, false, "", next, nil
		}
		count := n
		if prefix == '%' {
			count *= 2
		}
		arr := make([]any, 0, count)
		cur := next
		for i := 0; i < count; i++ {
			v, _, _, nx, e := parseRESPValue(b, cur)
			if e != nil {
				return nil, false, "", off, e
			}
			arr = append(arr, v)
			cur = nx
		}
		return arr, false, "", cur, nil
	}
	return nil, false, "", off, fmt.Errorf("unknown RESP prefix %q", prefix)
}

func respToLua(val any, isErr bool) any {
	switch x := val.(type) {
	case nil:
		return false
	case int64:
		return float64(x)
	case string:
		return x
	case []any:
		t := newLuaTable()
		for _, e := range x {
			t.arr = append(t.arr, respToLua(e, false))
		}
		return t
	}
	return val
}

func (sess *session) writeLuaValue(v any) {
	switch x := v.(type) {
	case nil:
		sess.writeNullBulk()
	case bool:
		if x {
			sess.writeInt(1)
		} else {
			sess.writeNullBulk()
		}
	case int64:
		sess.writeInt(x)
	case float64:
		sess.writeInt(int64(x))
	case string:
		sess.writeBulkString(x)
	case *luaIter:
		sess.writeNullBulk()
	case *luaTable:
		if e, ok := x.fields["err"]; ok {
			if s, ok := luaStr(e); ok {
				sess.writeError(s)
				return
			}
		}
		if o, ok := x.fields["ok"]; ok {
			if s, ok := luaStr(o); ok {
				sess.writeSimple(s)
				return
			}
		}
		sess.writeArrayHeader(len(x.arr))
		for _, e := range x.arr {
			sess.writeLuaValue(e)
		}
	default:
		sess.writeNullBulk()
	}
}

func sha1Hex(s string) string {
	h := sha1.Sum([]byte(s))
	return hex.EncodeToString(h[:])
}

func luaScriptError(err error) string {
	if err == nil {
		return ""
	}
	var lr *luaRuntimeError
	if errors.As(err, &lr) {
		return lr.msg
	}
	var lv *luaValueError
	if errors.As(err, &lv) {
		return lv.msg
	}
	return err.Error()
}
