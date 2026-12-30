package query

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

func (p *parser) parseExpr() (Expr, error) {
	left, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.acceptSym(":=") {
		right, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		return &BinaryExpr{Op: ":=", Left: left, Right: right}, nil
	}
	return left, nil
}

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseXor()
	if err != nil {
		return nil, err
	}
	for p.isKW("OR") || p.isSym("||") {
		concatOp := p.isSym("||") && p.opts.PipesAsConcat
		p.advance()
		right, err := p.parseXor()
		if err != nil {
			return nil, err
		}
		if concatOp {
			left = &FuncCall{Name: "CONCAT", Args: []Expr{left, right}}
		} else {
			left = &BinaryExpr{Op: "OR", Left: left, Right: right}
		}
	}
	return left, nil
}

func (p *parser) parseXor() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.acceptKW("XOR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "XOR", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.isKW("AND") || p.isSym("&&") {
		p.advance()
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "AND", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseNot() (Expr, error) {
	if p.opts.HighNotPrecedence {
		// With HIGH_NOT_PRECEDENCE, NOT binds tighter than comparison and is
		// consumed at the unary level (parseUnary).
		return p.parseComparison()
	}
	if p.acceptKW("NOT") || p.acceptSym("!") {
		x, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: "NOT", X: x}, nil
	}
	return p.parseComparison()
}

func (p *parser) parseComparison() (Expr, error) {
	left, err := p.parseBitOr()
	if err != nil {
		return nil, err
	}
	for {
		// IS [NOT] NULL / TRUE / FALSE / UNKNOWN
		if p.acceptKW("IS") {
			neg := p.acceptKW("NOT")
			what := ""
			switch {
			case p.acceptKW("NULL"):
				what = "NULL"
			case p.acceptKW("TRUE"):
				what = "TRUE"
			case p.acceptKW("FALSE"):
				what = "FALSE"
			case p.acceptKW("UNKNOWN"):
				what = "UNKNOWN"
			default:
				return nil, p.errf("expected NULL, TRUE, FALSE, or UNKNOWN after IS")
			}
			left = &IsNullExpr{X: left, What: what, Not: neg}
			continue
		}
		// [NOT] BETWEEN / IN / LIKE / REGEXP / RLIKE / MEMBER OF
		neg := false
		if p.isKW("NOT") {
			nxt := p.peek(1)
			if nxt.Kind == tokIdent && !nxt.Quoted {
				up := upper(nxt.Text)
				if up == "BETWEEN" || up == "IN" || up == "LIKE" || up == "REGEXP" || up == "RLIKE" || up == "MEMBER" {
					p.advance()
					neg = true
				}
			}
		}
		if p.acceptKW("BETWEEN") {
			low, err := p.parseBitOr()
			if err != nil {
				return nil, err
			}
			if err := p.expectKW("AND"); err != nil {
				return nil, err
			}
			high, err := p.parseBitOr()
			if err != nil {
				return nil, err
			}
			left = &BetweenExpr{X: left, Low: low, High: high, Not: neg}
			continue
		}
		if p.isKW("IN") && p.noInOp == 0 {
			nxt := p.peek(1)
			isMatchModifier := nxt.Kind == tokIdent && !nxt.Quoted &&
				(strings.EqualFold(nxt.Text, "BOOLEAN") || strings.EqualFold(nxt.Text, "NATURAL"))
			if !isMatchModifier {
				p.advance()
				if p.cur().Kind == tokBindVar && strings.HasPrefix(p.cur().Text, "::") {
					// Vitess list bind variable: IN ::list
					p.advance()
					left = &InExpr{X: left, Not: neg}
					continue
				}
				if !p.isSym("(") {
					return nil, p.errf("expected '(' after IN")
				}
				p.advance()
				if p.startsQueryExpr() {
					q, err := p.parseQueryExpr()
					if err != nil {
						return nil, err
					}
					if err := p.expectSym(")"); err != nil {
						return nil, err
					}
					left = &InExpr{X: left, Query: q, Not: neg}
					continue
				}
				var list []Expr
				if !p.isSym(")") {
					for {
						item, err := p.parseExpr()
						if err != nil {
							return nil, err
						}
						list = append(list, item)
						if p.acceptSym(",") {
							continue
						}
						break
					}
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
				left = &InExpr{X: left, List: list, Not: neg}
				continue
			}
		}
		if p.acceptKW("LIKE") {
			pattern, err := p.parseBitOr()
			if err != nil {
				return nil, err
			}
			var esc Expr
			if p.acceptKW("ESCAPE") {
				esc, err = p.parseBitOr()
				if err != nil {
					return nil, err
				}
			}
			left = &LikeExpr{X: left, Pattern: pattern, Escape: esc, Op: "LIKE", Not: neg}
			continue
		}
		if p.acceptKW("REGEXP") || p.acceptKW("RLIKE") {
			pattern, err := p.parseBitOr()
			if err != nil {
				return nil, err
			}
			left = &LikeExpr{X: left, Pattern: pattern, Op: "REGEXP", Not: neg}
			continue
		}
		if p.acceptKW("SOUNDS") {
			if err := p.expectKW("LIKE"); err != nil {
				return nil, err
			}
			pattern, err := p.parseBitOr()
			if err != nil {
				return nil, err
			}
			left = &LikeExpr{X: left, Pattern: pattern, Op: "SOUNDS LIKE"}
			continue
		}
		if p.acceptKW("MEMBER") {
			if err := p.expectKW("OF"); err != nil {
				return nil, err
			}
			var set Expr
			var err error
			if p.acceptSym("(") {
				set, err = p.parseExpr()
				if err != nil {
					return nil, err
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
			} else {
				set, err = p.parseBitOr()
				if err != nil {
					return nil, err
				}
			}
			left = &MemberOfExpr{X: left, Set: set, Not: neg}
			continue
		}
		if neg {
			return nil, p.errf("unexpected NOT")
		}
		// Ordinary comparison operators.
		t := p.cur()
		if t.Kind == tokSymbol {
			switch t.Text {
			case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=":
				p.advance()
				op := t.Text
				if op == "<>" {
					op = "!="
				}
				right, err := p.parseBitOr()
				if err != nil {
					return nil, err
				}
				left = &BinaryExpr{Op: op, Left: left, Right: right}
				continue
			}
		}
		break
	}
	return left, nil
}

func (p *parser) parseBitOr() (Expr, error) {
	left, err := p.parseBitAnd()
	if err != nil {
		return nil, err
	}
	for p.isSym("|") {
		p.advance()
		right, err := p.parseBitAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "|", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseBitAnd() (Expr, error) {
	left, err := p.parseShift()
	if err != nil {
		return nil, err
	}
	for p.isSym("&") {
		p.advance()
		right, err := p.parseShift()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "&", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseShift() (Expr, error) {
	left, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	for p.isSym("<<") || p.isSym(">>") {
		op := p.advance().Text
		right, err := p.parseAdditive()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAdditive() (Expr, error) {
	left, err := p.parseMultiplicative()
	if err != nil {
		return nil, err
	}
	for p.isSym("+") || p.isSym("-") {
		op := p.advance().Text
		right, err := p.parseMultiplicative()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseMultiplicative() (Expr, error) {
	left, err := p.parseBitXor()
	if err != nil {
		return nil, err
	}
	for {
		op := ""
		if p.isSym("*") || p.isSym("/") || p.isSym("%") {
			op = p.advance().Text
		} else if p.acceptKW("DIV") {
			op = "DIV"
		} else if p.acceptKW("MOD") {
			op = "MOD"
		} else {
			break
		}
		right, err := p.parseBitXor()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseBitXor() (Expr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.isSym("^") {
		p.advance()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "^", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseUnary() (Expr, error) {
	if p.isSym("-") || p.isSym("+") || p.isSym("~") || p.isSym("!") {
		op := p.advance().Text
		x, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		if op == "!" {
			op = "NOT"
		}
		return &UnaryExpr{Op: op, X: x}, nil
	}
	if p.acceptKW("BINARY") {
		x, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: "BINARY", X: x}, nil
	}
	if p.acceptKW("NOT") {
		x, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: "NOT", X: x}, nil
	}
	return p.parsePostfix()
}

func (p *parser) parsePostfix() (Expr, error) {
	e, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for {
		if p.acceptKW("COLLATE") {
			coll, err := p.parseIdentOrString()
			if err != nil {
				return nil, err
			}
			e = &CollateExpr{X: e, Collation: coll}
			continue
		}
		if p.isSym("->") || p.isSym("->>") {
			op := p.advance().Text
			right, err := p.parsePrimary()
			if err != nil {
				return nil, err
			}
			e = &BinaryExpr{Op: op, Left: e, Right: right}
			continue
		}
		break
	}
	return e, nil
}

func (p *parser) parsePrimary() (Expr, error) {
	t := p.cur()
	switch t.Kind {
	case tokNumber:
		p.advance()
		return numberLiteral(t.Text)
	case tokString:
		p.advance()
		s := t.Text
		for p.cur().Kind == tokString {
			s += p.advance().Text
		}
		return &Literal{Value: s}, nil
	case tokBindVar:
		p.advance()
		return &VariableExpr{Kind: "bind", Name: strings.TrimPrefix(t.Text, ":")}, nil
	case tokUserVar:
		p.advance()
		return &VariableExpr{Kind: "user", Name: strings.TrimPrefix(t.Text, "@")}, nil
	case tokSystemVar:
		p.advance()
		return &VariableExpr{Kind: "system", Name: strings.TrimPrefix(t.Text, "@@")}, nil
	case tokSymbol:
		switch t.Text {
		case "?":
			p.advance()
			idx := p.placeholders
			p.placeholders++
			return &Placeholder{Index: idx}, nil
		case "(":
			p.advance()
			if p.startsQueryExpr() {
				q, err := p.parseQueryExpr()
				if err != nil {
					return nil, err
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
				return &SubqueryExpr{Query: q}, nil
			}
			if p.acceptSym(")") {
				return &TupleExpr{}, nil
			}
			first, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if p.acceptSym(",") {
				vals := []Expr{first}
				for {
					v, err := p.parseExpr()
					if err != nil {
						return nil, err
					}
					vals = append(vals, v)
					if p.acceptSym(",") {
						continue
					}
					break
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
				return &TupleExpr{Values: vals}, nil
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			return first, nil
		case "*":
			return nil, p.errf("unexpected '*'")
		case "@":
			return nil, p.errf("unexpected '@'")
		}
	case tokIdent:
		return p.parseIdentExpr()
	}
	return nil, p.errf("expected expression")
}

func numberLiteral(text string) (Expr, error) {
	low := strings.ToLower(text)
	if strings.HasPrefix(low, "0x") {
		digits := text[2:]
		if len(digits) == 0 {
			return nil, fmt.Errorf("invalid hex number %q", text)
		}
		for i := 0; i < len(digits); i++ {
			if !isHexDigit(digits[i]) {
				return nil, fmt.Errorf("invalid hex number %q", text)
			}
		}
		// MySQL unquoted 0x literals are binary strings at any width; odd digit
		// counts are left-padded with a leading zero.
		if len(digits)%2 == 1 {
			digits = "0" + digits
		}
		raw, err := hex.DecodeString(digits)
		if err != nil {
			return nil, fmt.Errorf("invalid hex number %q", text)
		}
		return &Literal{Value: raw}, nil
	}
	if strings.HasPrefix(low, "0b") {
		u, err := strconv.ParseUint(text[2:], 2, 64)
		if err != nil {
			for i := 2; i < len(text); i++ {
				if text[i] != '0' && text[i] != '1' {
					return nil, fmt.Errorf("invalid bit number %q", text)
				}
			}
			return &Literal{Value: text}, nil
		}
		if u <= 1<<63-1 {
			return &Literal{Value: int64(u)}, nil
		}
		return &Literal{Value: u}, nil
	}
	if strings.ContainsAny(text, ".eE") {
		f, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid number %q", text)
		}
		return &Literal{Value: f, Raw: text}, nil
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err == nil {
		return &Literal{Value: n, Raw: text}, nil
	}
	u, uerr := strconv.ParseUint(text, 10, 64)
	if uerr == nil {
		return &Literal{Value: u}, nil
	}
	return nil, fmt.Errorf("invalid number %q", text)
}

func (p *parser) parseIdentExpr() (Expr, error) {
	t := p.cur()
	if t.Quoted {
		return p.parseDottedIdentExpr()
	}
	kw := upper(t.Text)

	// String literal introducers: N'...', X'...', B'...', DATE'...', TIME'...', TIMESTAMP'...', _charset'...'
	if p.peek(1).Kind == tokString {
		switch {
		case kw == "N" || kw == "DATE" || kw == "TIME" || kw == "TIMESTAMP" || strings.HasPrefix(kw, "_"):
			p.advance()
			s := p.advance().Text
			for p.cur().Kind == tokString {
				s += p.advance().Text
			}
			return &Literal{Value: s}, nil
		case kw == "X":
			p.advance()
			s := p.advance().Text
			for p.cur().Kind == tokString {
				s += p.advance().Text
			}
			if len(s)%2 != 0 {
				return nil, p.errf("hex literal must have an even number of digits")
			}
			for i := 0; i < len(s); i++ {
				if !isHexDigit(s[i]) {
					return nil, p.errf("invalid hex literal")
				}
			}
			raw, err := hex.DecodeString(s)
			if err != nil {
				return nil, p.errf("invalid hex literal")
			}
			return &Literal{Value: raw}, nil
		case kw == "B":
			p.advance()
			s := p.advance().Text
			for p.cur().Kind == tokString {
				s += p.advance().Text
			}
			for i := 0; i < len(s); i++ {
				if s[i] != '0' && s[i] != '1' {
					return nil, p.errf("invalid bit literal")
				}
			}
			raw := make([]byte, (len(s)+7)/8)
			pad := (8 - len(s)%8) % 8
			for i := 0; i < len(s); i++ {
				if s[i] == '1' {
					pos := i + pad
					raw[pos/8] |= 1 << uint(7-pos%8)
				}
			}
			return &Literal{Value: raw}, nil
		}
	}

	switch kw {
	case "NULL":
		p.advance()
		return &Literal{Value: nil}, nil
	case "TRUE":
		p.advance()
		return &Literal{Value: true}, nil
	case "FALSE":
		p.advance()
		return &Literal{Value: false}, nil
	case "CASE":
		return p.parseCaseExpr()
	case "EXISTS":
		p.advance()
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
		return &ExistsExpr{Query: q}, nil
	case "CAST":
		return p.parseCastExpr()
	case "CONVERT":
		return p.parseConvertExpr()
	case "EXTRACT":
		return p.parseExtractExpr()
	case "TRIM":
		if p.peek(1).Kind == tokSymbol && p.peek(1).Text == "(" {
			return p.parseTrimExpr()
		}
	case "POSITION":
		if p.peek(1).Kind == tokSymbol && p.peek(1).Text == "(" {
			return p.parsePositionExpr()
		}
	case "MATCH":
		if p.peek(1).Kind == tokSymbol && p.peek(1).Text == "(" {
			return p.parseMatchExpr()
		}
	case "INTERVAL":
		if p.peek(1).Kind == tokSymbol && p.peek(1).Text == "(" {
			// INTERVAL(...) as a function name
			p.advance()
			return p.parseFunctionCall(nil, "INTERVAL")
		}
		return p.parseIntervalExpr()
	case "DEFAULT":
		p.advance()
		if p.acceptSym("(") {
			parts, err := p.parseQualifiedName(false)
			if err != nil {
				return nil, err
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			return &DefaultExpr{Column: strings.Join(parts, ".")}, nil
		}
		return &DefaultExpr{}, nil
	case "ROW":
		if p.peek(1).Kind == tokSymbol && p.peek(1).Text == "(" {
			p.advance()
			p.advance()
			var vals []Expr
			if !p.isSym(")") {
				for {
					e, err := p.parseExpr()
					if err != nil {
						return nil, err
					}
					vals = append(vals, e)
					if p.acceptSym(",") {
						continue
					}
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			return &RowExpr{Values: vals}, nil
		}
	case "ANY", "SOME", "ALL":
		if p.peek(1).Kind == tokSymbol && p.peek(1).Text == "(" {
			nxt2 := p.peek(2)
			// Treat as quantified subquery if followed by a query expression start.
			if p.queryTokenAt(p.pos + 2) {
				p.advance()
				p.advance()
				q, err := p.parseQueryExpr()
				if err != nil {
					return nil, err
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
				return &FuncCall{Name: kw, Args: []Expr{&SubqueryExpr{Query: q}}}, nil
			}
			_ = nxt2
		}
	}
	// Functions with reserved or non-reserved names are recognized when followed by '('.
	if p.peek(1).Kind == tokSymbol && p.peek(1).Text == "(" {
		if !p.opts.IgnoreSpace && isIgnoreSpaceBuiltin(t.Text) {
			tok := p.cur()
			end := tok.Pos + len(tok.Text)
			if tok.Quoted {
				end += 2
			}
			if p.peek(1).Pos > end {
				return nil, p.errf("syntax error: function name %q requires whitespace-free '(' or IGNORE_SPACE", t.Text)
			}
		}
		p.advance()
		return p.parseFunctionCall(nil, t.Text)
	}
	// Zero-argument current-time/user functions usable without parentheses.
	switch kw {
	case "CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_USER", "LOCALTIME", "LOCALTIMESTAMP", "UTC_DATE", "UTC_TIME", "UTC_TIMESTAMP", "SYSDATE", "CURTIME", "CURRENT_ROLE":
		p.advance()
		return p.parseFuncPostfix(&FuncCall{Name: kw})
	}
	return p.parseDottedIdentExpr()
}

func (p *parser) parseDottedIdentExpr() (Expr, error) {
	first := p.cur()
	if first.Kind != tokIdent {
		return nil, p.errf("expected expression")
	}
	if !first.Quoted && isReservedKeyword(first.Text) {
		return nil, p.errf("reserved keyword %q cannot be used as an unquoted identifier", first.Text)
	}
	p.advance()
	parts := []string{first.Text}
	for p.isSym(".") {
		p.advance()
		if p.acceptSym("*") {
			return &StarExpr{Qualifiers: parts}, nil
		}
		t := p.cur()
		if t.Kind != tokIdent {
			return nil, p.errf("expected identifier after '.'")
		}
		// Qualified identifiers may use words that are reserved unqualified (e.g. users.order).
		p.advance()
		parts = append(parts, t.Text)
	}
	if p.isSym("(") {
		name := parts[len(parts)-1]
		if len(parts) == 1 && !p.opts.IgnoreSpace && isIgnoreSpaceBuiltin(name) {
			identTok := p.toks[p.pos-1]
			end := identTok.Pos + len(identTok.Text)
			if identTok.Quoted {
				end += 2
			}
			if p.cur().Pos > end {
				return nil, p.errf("syntax error: function name %q requires whitespace-free '(' or IGNORE_SPACE", name)
			}
		}
		return p.parseFunctionCall(parts[:len(parts)-1], name)
	}
	if len(parts) == 1 {
		return &ColumnRef{Name: parts[0]}, nil
	}
	return &ColumnRef{Qualifiers: parts[:len(parts)-1], Name: parts[len(parts)-1]}, nil
}

func isIgnoreSpaceBuiltin(name string) bool {
	switch strings.ToUpper(name) {
	case "COUNT", "SUM", "AVG", "MIN", "MAX", "GROUP_CONCAT", "STD", "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "VARIANCE", "VAR_POP", "VAR_SAMP",
		"ABS", "CEIL", "CEILING", "FLOOR", "ROUND", "TRUNCATE", "MOD", "POW", "POWER", "SQRT", "EXP", "LN", "LOG", "LOG2", "LOG10", "RAND", "SIGN",
		"CONCAT", "CONCAT_WS", "SUBSTRING", "SUBSTR", "LEFT", "RIGHT", "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "UPPER", "LOWER", "TRIM", "LTRIM",
		"RTRIM", "REPLACE", "LOCATE", "INSTR", "LPAD", "RPAD", "REPEAT", "REVERSE", "SPACE", "INSERT", "FIND_IN_SET", "FIELD", "ELT", "FORMAT", "HEX",
		"UNHEX", "ASCII", "ORD", "CHAR", "BIT_LENGTH", "OCTET_LENGTH", "SOUNDEX", "QUOTE", "REGEXP_LIKE", "REGEXP_REPLACE", "REGEXP_SUBSTR", "REGEXP_INSTR",
		"NOW", "CURDATE", "CURTIME", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "DATE", "TIME", "YEAR", "MONTH", "DAY", "DAYOFMONTH", "HOUR",
		"MINUTE", "SECOND", "DATE_ADD", "DATE_SUB", "DATEDIFF", "TIMEDIFF", "TIMESTAMPDIFF", "TIMESTAMPADD", "DATE_FORMAT", "STR_TO_DATE", "UNIX_TIMESTAMP",
		"FROM_UNIXTIME", "EXTRACT", "LAST_DAY", "MAKEDATE", "MAKETIME", "PERIOD_ADD", "PERIOD_DIFF", "QUARTER", "WEEK", "WEEKDAY", "WEEKOFYEAR", "YEARWEEK",
		"IF", "IFNULL", "NULLIF", "COALESCE", "GREATEST", "LEAST", "ISNULL", "CAST", "CONVERT", "CONVERT_TZ", "BINARY", "INTERVAL",
		"JSON_OBJECT", "JSON_ARRAY", "JSON_EXTRACT", "JSON_UNQUOTE", "JSON_VALID", "JSON_TYPE", "JSON_LENGTH", "JSON_KEYS", "JSON_SET",
		"JSON_INSERT", "JSON_REPLACE", "JSON_REMOVE", "JSON_MERGE_PATCH", "JSON_MERGE_PRESERVE", "JSON_CONTAINS", "JSON_CONTAINS_PATH", "JSON_DEPTH",
		"JSON_QUOTE", "JSON_ARRAY_APPEND", "JSON_ARRAY_INSERT", "JSON_PRETTY", "JSON_VALUE", "JSON_SEARCH",
		"CHARSET", "COLLATION", "COERCIBILITY", "INET_ATON", "INET_NTOA", "UUID", "UUID_SHORT", "MD5", "SHA", "SHA1", "SHA2", "AES_ENCRYPT", "AES_DECRYPT",
		"ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE", "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE", "CUME_DIST", "PERCENT_RANK",
		"ROW_COUNT", "FOUND_ROWS", "LAST_INSERT_ID", "DATABASE", "SCHEMA", "USER", "CURRENT_USER", "VERSION", "SLEEP", "BENCHMARK",
		"BIT_AND", "BIT_OR", "BIT_XOR", "ANY_VALUE":
		return true
	}
	return false
}

func (p *parser) parseFunctionCall(qualifiers []string, name string) (Expr, error) {
	low := strings.ToLower(name)
	if low == "values" && !p.allowValuesFunc {
		return nil, p.errf("VALUES() is only allowed in ON DUPLICATE KEY UPDATE")
	}
	switch low {
	case "cast":
		return p.parseCastExprTail(qualifiers, name)
	case "convert":
		return p.parseConvertExprTail()
	case "extract":
		return p.parseExtractExprTail()
	case "trim":
		return p.parseTrimExprTail()
	case "position":
		return p.parsePositionExprTail()
	case "group_concat":
		return p.parseGroupConcatTail(qualifiers, name)
	case "json_value":
		return p.parseJSONValueTail(qualifiers, name)
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	fc := &FuncCall{Qualifiers: qualifiers, Name: name}
	if p.acceptSym(")") {
		return p.parseFuncPostfix(fc)
	}
	if p.acceptKW("DISTINCT") || p.acceptKW("DISTINCTROW") {
		fc.Distinct = true
	} else {
		p.acceptKW("ALL")
	}
	if p.acceptSym("*") {
		fc.Star = true
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return p.parseFuncPostfix(fc)
	}
	if (low == "timestampadd" || low == "timestampdiff") && p.cur().Kind == tokIdent &&
		p.peek(1).Kind == tokSymbol && p.peek(1).Text == "," {
		unit := p.advance().Text
		p.advance() // comma
		fc.Args = append(fc.Args, &Literal{Value: unit})
		for {
			arg, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			fc.Args = append(fc.Args, arg)
			if p.acceptSym(",") {
				continue
			}
			break
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return p.parseFuncPostfix(fc)
	}
	for {
		arg, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		fc.Args = append(fc.Args, arg)
		if p.acceptSym(",") {
			continue
		}
		break
	}
	if low == "weight_string" && p.acceptKW("AS") {
		t := p.cur()
		if t.Kind != tokIdent {
			return nil, p.errf("expected CHAR or BINARY")
		}
		p.advance()
		mode := upper(t.Text)
		if mode != "CHAR" && mode != "BINARY" {
			return nil, p.errf("expected CHAR or BINARY")
		}
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		n, err := p.expectNonNegIntToken()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		fc.WeightAs = mode
		fc.WeightLen = int(n)
	}
	if low == "char" && p.acceptKW("USING") {
		cs, err := p.parseIdentOrString()
		if err != nil {
			return nil, err
		}
		fc.UsingCharset = cs
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	if low == "json_arrayagg" && len(fc.Args) != 1 {
		return nil, p.errf("JSON_ARRAYAGG requires exactly one argument")
	}
	if low == "json_objectagg" && len(fc.Args) != 2 {
		return nil, p.errf("JSON_OBJECTAGG requires exactly two arguments")
	}
	return p.parseFuncPostfix(fc)
}

func (p *parser) parseFuncPostfix(fc *FuncCall) (Expr, error) {
	for {
		if p.isKW("IGNORE") && p.peek(1).Kind == tokIdent && strings.EqualFold(p.peek(1).Text, "NULLS") {
			p.advance()
			p.advance()
			fc.NullTreatment = "IGNORE NULLS"
			continue
		}
		if p.isKW("RESPECT") && p.peek(1).Kind == tokIdent && strings.EqualFold(p.peek(1).Text, "NULLS") {
			p.advance()
			p.advance()
			fc.NullTreatment = "RESPECT NULLS"
			continue
		}
		if p.isKW("FROM") {
			nxt := p.peek(1)
			if nxt.Kind == tokIdent && (strings.EqualFold(nxt.Text, "FIRST") || strings.EqualFold(nxt.Text, "LAST")) {
				p.advance()
				fc.FromPosition = "FROM " + upper(p.advance().Text)
				continue
			}
		}
		if p.acceptKW("OVER") {
			spec, err := p.parseWindowSpec()
			if err != nil {
				return nil, err
			}
			fc.Over = spec
			continue
		}
		break
	}
	return fc, nil
}

func (p *parser) parseWindowSpec() (*WindowSpec, error) {
	if p.acceptSym("(") {
		spec := &WindowSpec{}
		// Optional reference to an existing window name at the start.
		if p.cur().Kind == tokIdent && !p.isAnyKW("PARTITION", "ORDER", "ROWS", "RANGE", "GROUPS") {
			if name, err := p.expectIdent(); err == nil {
				spec.Ref = name
			}
		}
		if p.acceptKW("PARTITION") {
			if err := p.expectKW("BY"); err != nil {
				return nil, err
			}
			for {
				e, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				spec.PartitionBy = append(spec.PartitionBy, e)
				if !p.acceptSym(",") {
					break
				}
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
			spec.OrderBy = ob
		}
		if p.isKW("ROWS") || p.isKW("RANGE") || p.isKW("GROUPS") {
			spec.Unit = upper(p.advance().Text)
			for p.cur().Kind != tokEOF && !p.isSym(")") {
				t := p.advance()
				if t.Kind == tokSymbol && (t.Text == "," || t.Text == "(" || t.Text == ")") {
					continue
				}
				spec.Frame = append(spec.Frame, t.Text)
				if t.Kind == tokSymbol && t.Text == "," {
					break
				}
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return spec, nil
	}
	name, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	return &WindowSpec{Ref: name}, nil
}

func (p *parser) parseCaseExpr() (Expr, error) {
	p.advance() // CASE
	ce := &CaseExpr{}
	if !p.isKW("WHEN") {
		op, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		ce.Operand = op
	}
	for p.acceptKW("WHEN") {
		cond, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectKW("THEN"); err != nil {
			return nil, err
		}
		val, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		ce.Whens = append(ce.Whens, CaseWhen{Cond: cond, Value: val})
	}
	if len(ce.Whens) == 0 {
		return nil, p.errf("CASE requires at least one WHEN")
	}
	if p.acceptKW("ELSE") {
		el, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		ce.Else = el
	}
	if err := p.expectKW("END"); err != nil {
		return nil, err
	}
	return ce, nil
}

func (p *parser) parseCastExpr() (Expr, error) {
	p.advance() // CAST
	return p.parseCastExprTail(nil, "CAST")
}

func (p *parser) parseCastExprTail(qualifiers []string, name string) (Expr, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	x, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if err := p.expectKW("AS"); err != nil {
		return nil, err
	}
	ts, err := p.parseDataType()
	if err != nil {
		return nil, err
	}
	cs := ""
	if p.acceptKW("CHARSET") || p.acceptKW("CHARACTER") {
		if strings.EqualFold(p.toks[p.pos-1].Text, "CHARACTER") {
			if err := p.expectKW("SET"); err != nil {
				return nil, err
			}
		}
		cs, err = p.parseIdentOrString()
		if err != nil {
			return nil, err
		}
	} else if p.acceptKW("ARRAY") {
		// CAST(x AS type ARRAY) in MySQL
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return &CastExpr{X: x, Type: ts, Charset: cs}, nil
}

func (p *parser) parseConvertExpr() (Expr, error) {
	p.advance() // CONVERT
	return p.parseConvertExprTail()
}

func (p *parser) parseConvertExprTail() (Expr, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	x, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if p.acceptKW("USING") {
		cs, err := p.parseIdentOrString()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return &CastExpr{X: x, Charset: cs, Convert: true}, nil
	}
	if err := p.expectSym(","); err != nil {
		return nil, err
	}
	ts, err := p.parseDataType()
	if err != nil {
		return nil, err
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return &CastExpr{X: x, Type: ts, Convert: true}, nil
}

func (p *parser) parseExtractExpr() (Expr, error) {
	p.advance() // EXTRACT
	return p.parseExtractExprTail()
}

func (p *parser) parseExtractExprTail() (Expr, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	unitTok, err := p.expectAnyIdent()
	if err != nil {
		return nil, err
	}
	if err := p.expectKW("FROM"); err != nil {
		return nil, err
	}
	x, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return &ExtractExpr{Unit: unitTok, X: x}, nil
}

func (p *parser) parseTrimExpr() (Expr, error) {
	p.advance() // TRIM
	return p.parseTrimExprTail()
}

func (p *parser) parseTrimExprTail() (Expr, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	tr := &TrimExpr{}
	switch {
	case p.acceptKW("BOTH"):
		tr.Mode = "BOTH"
	case p.acceptKW("LEADING"):
		tr.Mode = "LEADING"
	case p.acceptKW("TRAILING"):
		tr.Mode = "TRAILING"
	}
	if p.acceptKW("FROM") {
		x, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		tr.X = x
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return tr, nil
	}
	first, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if p.acceptKW("FROM") {
		tr.Rem = first
		tr.HasRem = true
		x, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		tr.X = x
	} else {
		tr.X = first
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return tr, nil
}

func (p *parser) parsePositionExpr() (Expr, error) {
	p.advance() // POSITION
	return p.parsePositionExprTail()
}

func (p *parser) parsePositionExprTail() (Expr, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	p.noInOp++
	sub, err := p.parseExpr()
	p.noInOp--
	if err != nil {
		return nil, err
	}
	if err := p.expectKW("IN"); err != nil {
		return nil, err
	}
	str, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return &PositionExpr{Substr: sub, Str: str}, nil
}

func (p *parser) parseMatchExpr() (Expr, error) {
	p.advance() // MATCH
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	var cols []Expr
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		cols = append(cols, e)
		if p.acceptSym(",") {
			continue
		}
		break
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	if err := p.expectKW("AGAINST"); err != nil {
		return nil, err
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	against, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	modifier := ""
	if p.acceptKW("IN") {
		if p.acceptKW("BOOLEAN") {
			if err := p.expectKW("MODE"); err != nil {
				return nil, err
			}
			modifier = "IN BOOLEAN MODE"
		} else if p.acceptKW("NATURAL") {
			if err := p.expectKW("LANGUAGE"); err != nil {
				return nil, err
			}
			if err := p.expectKW("MODE"); err != nil {
				return nil, err
			}
			modifier = "IN NATURAL LANGUAGE MODE"
			if p.acceptKW("WITH") {
				if err := p.expectKW("QUERY"); err != nil {
					return nil, err
				}
				if err := p.expectKW("EXPANSION"); err != nil {
					return nil, err
				}
				modifier += " WITH QUERY EXPANSION"
			}
		} else {
			return nil, p.errf("expected BOOLEAN or NATURAL after IN")
		}
	} else if p.acceptKW("WITH") {
		if err := p.expectKW("QUERY"); err != nil {
			return nil, err
		}
		if err := p.expectKW("EXPANSION"); err != nil {
			return nil, err
		}
		modifier = "WITH QUERY EXPANSION"
	}
	if modifier == "IN BOOLEAN MODE" && p.isKW("WITH") {
		return nil, p.errf("WITH QUERY EXPANSION is not allowed with IN BOOLEAN MODE")
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return &MatchExpr{Columns: cols, Against: against, Modifier: modifier}, nil
}

func (p *parser) parseIntervalExpr() (Expr, error) {
	p.advance() // INTERVAL
	val, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	unitTok, err := p.expectAnyIdent()
	if err != nil {
		return nil, err
	}
	return &IntervalExpr{Value: val, Unit: upper(unitTok)}, nil
}

func (p *parser) parseGroupConcatTail(qualifiers []string, name string) (Expr, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	fc := &FuncCall{Qualifiers: qualifiers, Name: name}
	if p.acceptKW("DISTINCT") || p.acceptKW("DISTINCTROW") {
		fc.Distinct = true
	} else {
		p.acceptKW("ALL")
	}
	for !p.isKW("ORDER") && !p.isKW("SEPARATOR") && !p.isKW("LIMIT") && !p.isSym(")") {
		arg, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		fc.Args = append(fc.Args, arg)
		if p.acceptSym(",") {
			continue
		}
		break
	}
	if p.acceptKW("ORDER") {
		if err := p.expectKW("BY"); err != nil {
			return nil, err
		}
		items, err := p.parseOrderByList()
		if err != nil {
			return nil, err
		}
		fc.OrderBy = items
	}
	if p.acceptKW("SEPARATOR") {
		sep, err := p.parseString()
		if err != nil {
			return nil, err
		}
		fc.Separator = sep
	}
	if p.acceptKW("LIMIT") {
		lim, err := p.parseLimitExprs()
		if err != nil {
			return nil, err
		}
		fc.Limit = lim
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return p.parseFuncPostfix(fc)
}

func (p *parser) parseJSONValueTail(qualifiers []string, name string) (Expr, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	fc := &FuncCall{Qualifiers: qualifiers, Name: name}
	for {
		arg, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		fc.Args = append(fc.Args, arg)
		if p.acceptSym(",") {
			continue
		}
		break
	}
	if p.acceptKW("RETURNING") {
		if _, err := p.parseDataType(); err != nil {
			return nil, err
		}
		if p.acceptKW("CHARSET") || p.acceptKW("CHARACTER") {
			if strings.EqualFold(p.toks[p.pos-1].Text, "CHARACTER") {
				if err := p.expectKW("SET"); err != nil {
					return nil, err
				}
			}
			if _, err := p.parseIdentOrString(); err != nil {
				return nil, err
			}
		}
	}
	// {NULL | ERROR | DEFAULT expr} ON EMPTY / ERROR clauses
	for i := 0; i < 2; i++ {
		if p.isSym(")") {
			break
		}
		if p.acceptKW("NULL") || p.acceptKW("ERROR") {
			// nothing
		} else if p.acceptKW("DEFAULT") {
			if _, err := p.parseExpr(); err != nil {
				return nil, err
			}
		} else {
			return nil, p.errf("expected NULL, ERROR, or DEFAULT in JSON_VALUE clause")
		}
		if err := p.expectKW("ON"); err != nil {
			return nil, err
		}
		if !p.acceptKW("EMPTY") && !p.acceptKW("ERROR") {
			return nil, p.errf("expected EMPTY or ERROR after ON")
		}
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return p.parseFuncPostfix(fc)
}
