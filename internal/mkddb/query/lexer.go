package query

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

type tokenKind int

const (
	tokEOF tokenKind = iota
	tokIdent
	tokNumber
	tokString
	tokSymbol
	tokUserVar
	tokSystemVar
	tokBindVar
)

type token struct {
	Kind   tokenKind
	Text   string
	Pos    int
	Line   int
	Quoted bool
}

type lexer struct {
	src  string
	i    int
	line int
}

func lexAll(src string) ([]token, error) {
	expanded, err := expandVersionedComments(src)
	if err != nil {
		return nil, err
	}
	l := &lexer{src: expanded, line: 1}
	var out []token
	for {
		t, err := l.next()
		if err != nil {
			return nil, err
		}
		out = append(out, t)
		if t.Kind == tokEOF {
			return out, nil
		}
	}
}

// expandVersionedComments implements MySQL executable comments: /*! ... */
// content is tokenized as SQL, and a leading 5-digit version number is stripped.
func expandVersionedComments(src string) (string, error) {
	var b strings.Builder
	i := 0
	for i < len(src) {
		c := src[i]
		// Copy quoted strings/identifiers and comments verbatim so /*! inside them is not expanded.
		if c == '\'' || c == '"' || c == '`' {
			quote := c
			j := i + 1
			for j < len(src) {
				if src[j] == '\\' && j+1 < len(src) && quote != '`' {
					j += 2
					continue
				}
				if src[j] == quote {
					if j+1 < len(src) && src[j+1] == quote {
						j += 2
						continue
					}
					j++
					break
				}
				j++
			}
			if j > len(src) {
				j = len(src)
			}
			b.WriteString(src[i:j])
			i = j
			continue
		}
		if c == '-' && i+1 < len(src) && src[i+1] == '-' && (i+2 >= len(src) || src[i+2] == ' ' || src[i+2] == '\t' || src[i+2] == '\r' || src[i+2] == '\n') {
			j := i + 2
			for j < len(src) && src[j] != '\n' {
				j++
			}
			if j < len(src) {
				j++
			}
			b.WriteString(src[i:j])
			i = j
			continue
		}
		if c == '#' {
			j := i
			for j < len(src) && src[j] != '\n' {
				j++
			}
			if j < len(src) {
				j++
			}
			b.WriteString(src[i:j])
			i = j
			continue
		}
		if c == '/' && i+1 < len(src) && src[i+1] == '*' {
			if i+2 < len(src) && src[i+2] == '!' {
				closeRel := strings.Index(src[i+3:], "*/")
				if closeRel < 0 {
					return "", fmt.Errorf("line %d: unterminated versioned comment", lineAt(src, i))
				}
				inner := src[i+3 : i+3+closeRel]
				if len(inner) >= 5 && allDigits(inner[:5]) {
					inner = inner[5:]
				}
				b.WriteByte(' ')
				b.WriteString(inner)
				b.WriteByte(' ')
				i = i + 3 + closeRel + 2
				continue
			}
			closeRel := strings.Index(src[i+2:], "*/")
			if closeRel < 0 {
				// Leave for lexer to report unterminated block comment.
				b.WriteString(src[i:])
				i = len(src)
				continue
			}
			end := i + 2 + closeRel + 2
			b.WriteString(src[i:end])
			i = end
			continue
		}
		b.WriteByte(c)
		i++
	}
	return b.String(), nil
}

func allDigits(b string) bool {
	if b == "" {
		return false
	}
	for i := 0; i < len(b); i++ {
		if b[i] < '0' || b[i] > '9' {
			return false
		}
	}
	return true
}

func lineAt(s string, pos int) int {
	if pos > len(s) {
		pos = len(s)
	}
	return 1 + strings.Count(s[:pos], "\n")
}

func (l *lexer) next() (token, error) {
	for {
		if l.i >= len(l.src) {
			return token{Kind: tokEOF, Pos: l.i, Line: l.line}, nil
		}
		c := l.src[l.i]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			if c == '\n' {
				l.line++
			}
			l.i++
			continue
		}
		if c == '-' && l.i+1 < len(l.src) && l.src[l.i+1] == '-' {
			if l.i+2 >= len(l.src) || l.src[l.i+2] == ' ' || l.src[l.i+2] == '\t' || l.src[l.i+2] == '\r' || l.src[l.i+2] == '\n' {
				l.i += 2
				for l.i < len(l.src) && l.src[l.i] != '\n' {
					l.i++
				}
				continue
			}
		}
		if c == '#' {
			for l.i < len(l.src) && l.src[l.i] != '\n' {
				l.i++
			}
			continue
		}
		if c == '/' && l.i+1 < len(l.src) && l.src[l.i+1] == '/' {
			for l.i < len(l.src) && l.src[l.i] != '\n' {
				l.i++
			}
			continue
		}
		if c == '/' && l.i+1 < len(l.src) && l.src[l.i+1] == '*' {
			startLine := l.line
			l.i += 2
			closed := false
			for l.i+1 < len(l.src) {
				if l.src[l.i] == '*' && l.src[l.i+1] == '/' {
					l.i += 2
					closed = true
					break
				}
				if l.src[l.i] == '\n' {
					l.line++
				}
				l.i++
			}
			if !closed {
				return token{}, fmt.Errorf("line %d: unterminated block comment", startLine)
			}
			continue
		}
		break
	}
	start := l.i
	line := l.line
	c := l.src[l.i]
	// String literals: single or double quoted.
	if c == '\'' || c == '"' {
		quote := c
		l.i++
		var b strings.Builder
		for l.i < len(l.src) {
			ch := l.src[l.i]
			if ch == '\\' && l.i+1 < len(l.src) {
				next := l.src[l.i+1]
				switch next {
				case 'n':
					b.WriteByte('\n')
				case 't':
					b.WriteByte('\t')
				case 'r':
					b.WriteByte('\r')
				case '\\', '\'', '"':
					b.WriteByte(next)
				default:
					b.WriteByte(next)
				}
				l.i += 2
				continue
			}
			if ch == quote {
				if l.i+1 < len(l.src) && l.src[l.i+1] == quote {
					b.WriteByte(quote)
					l.i += 2
					continue
				}
				l.i++
				return token{Kind: tokString, Text: b.String(), Pos: start, Line: line}, nil
			}
			if ch == '\n' {
				l.line++
			}
			b.WriteByte(ch)
			l.i++
		}
		return token{}, fmt.Errorf("line %d: unterminated string literal", line)
	}
	// Backtick-quoted identifier.
	if c == '`' {
		l.i++
		var b strings.Builder
		for l.i < len(l.src) {
			ch := l.src[l.i]
			if ch == '`' {
				if l.i+1 < len(l.src) && l.src[l.i+1] == '`' {
					b.WriteByte('`')
					l.i += 2
					continue
				}
				l.i++
				return token{Kind: tokIdent, Text: b.String(), Pos: start, Line: line, Quoted: true}, nil
			}
			if ch == '\n' {
				l.line++
			}
			b.WriteByte(ch)
			l.i++
		}
		return token{}, fmt.Errorf("line %d: unterminated backtick identifier", line)
	}
	// Variables: @user / @@system.
	if c == '@' {
		if l.i+1 < len(l.src) && l.src[l.i+1] == '@' {
			l.i += 2
			if l.i >= len(l.src) || !isIdentStartAt(l.src, l.i) {
				return token{}, fmt.Errorf("line %d: expected system variable name after @@", line)
			}
			l.consumeVarTail()
			return token{Kind: tokSystemVar, Text: l.src[start:l.i], Pos: start, Line: line}, nil
		}
		if l.i+1 < len(l.src) && isIdentStartAt(l.src, l.i+1) {
			l.i++
			l.consumeVarTail()
			return token{Kind: tokUserVar, Text: l.src[start:l.i], Pos: start, Line: line}, nil
		}
		l.i++
		return token{Kind: tokSymbol, Text: "@", Pos: start, Line: line}, nil
	}
	// Bind variables: :name, ::name, :1, :a.part...
	if c == ':' {
		if l.i+1 < len(l.src) && l.src[l.i+1] == '=' {
			l.i += 2
			return token{Kind: tokSymbol, Text: ":=", Pos: start, Line: line}, nil
		}
		if l.i+1 < len(l.src) && l.src[l.i+1] == ':' {
			if l.i+2 < len(l.src) && isBindStartAt(l.src, l.i+2) {
				l.i += 2
				l.consumeBindTail()
				return token{Kind: tokBindVar, Text: l.src[start:l.i], Pos: start, Line: line}, nil
			}
			return token{}, fmt.Errorf("line %d: unexpected character ':'", line)
		}
		if l.i+1 < len(l.src) && l.src[l.i+1] >= '0' && l.src[l.i+1] <= '9' {
			l.i++
			for l.i < len(l.src) && l.src[l.i] >= '0' && l.src[l.i] <= '9' {
				l.i++
			}
			return token{Kind: tokBindVar, Text: l.src[start:l.i], Pos: start, Line: line}, nil
		}
		if l.i+1 < len(l.src) && isBindStartAt(l.src, l.i+1) {
			l.i++
			l.consumeBindTail()
			return token{Kind: tokBindVar, Text: l.src[start:l.i], Pos: start, Line: line}, nil
		}
		// Routine labels use `label:` (colon following an identifier). Emit a
		// plain symbol token so compound procedure bodies lex successfully.
		if start > 0 {
			prev := l.src[start-1]
			if prev == '_' || prev == '$' || prev == '`' || prev == '"' ||
				(prev >= 'a' && prev <= 'z') || (prev >= 'A' && prev <= 'Z') || (prev >= '0' && prev <= '9') {
				l.i++
				return token{Kind: tokSymbol, Text: ":", Pos: start, Line: line}, nil
			}
		}
		return token{}, fmt.Errorf("line %d: unexpected character ':'", line)
	}
	// Numbers.
	if c >= '0' && c <= '9' {
		if c == '0' && l.i+1 < len(l.src) && (l.src[l.i+1] == 'x' || l.src[l.i+1] == 'X') {
			l.i += 2
			digits := 0
			for l.i < len(l.src) && isHexDigit(l.src[l.i]) {
				l.i++
				digits++
			}
			if digits == 0 {
				return token{}, fmt.Errorf("line %d: invalid hex literal", line)
			}
			return token{Kind: tokNumber, Text: l.src[start:l.i], Pos: start, Line: line}, nil
		}
		if c == '0' && l.i+1 < len(l.src) && (l.src[l.i+1] == 'b' || l.src[l.i+1] == 'B') {
			l.i += 2
			digits := 0
			for l.i < len(l.src) && (l.src[l.i] == '0' || l.src[l.i] == '1') {
				l.i++
				digits++
			}
			if digits == 0 {
				return token{}, fmt.Errorf("line %d: invalid binary literal", line)
			}
			return token{Kind: tokNumber, Text: l.src[start:l.i], Pos: start, Line: line}, nil
		}
		j := l.i
		for j < len(l.src) && l.src[j] >= '0' && l.src[j] <= '9' {
			j++
		}
		hadDot := false
		hadExp := false
		if j < len(l.src) && l.src[j] == '.' {
			hadDot = true
			j++
			for j < len(l.src) && l.src[j] >= '0' && l.src[j] <= '9' {
				j++
			}
		}
		if j < len(l.src) && (l.src[j] == 'e' || l.src[j] == 'E') {
			k := j + 1
			if k < len(l.src) && (l.src[k] == '+' || l.src[k] == '-') {
				k++
			}
			dstart := k
			for k < len(l.src) && l.src[k] >= '0' && l.src[k] <= '9' {
				k++
			}
			if k > dstart {
				hadExp = true
				j = k
			}
		}
		// MySQL unquoted identifiers may begin with digits if followed by a letter/_/$ (e.g. 3t2).
		if !hadDot && !hadExp && j < len(l.src) && isIdentCharStartAt(l.src, j) {
			l.i = j
			for l.i < len(l.src) {
				r, sz := utf8.DecodeRuneInString(l.src[l.i:])
				if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '$' {
					l.i += sz
					continue
				}
				break
			}
			return token{Kind: tokIdent, Text: l.src[start:l.i], Pos: start, Line: line}, nil
		}
		l.i = j
		return token{Kind: tokNumber, Text: l.src[start:l.i], Pos: start, Line: line}, nil
	}
	if c == '.' && l.i+1 < len(l.src) && l.src[l.i+1] >= '0' && l.src[l.i+1] <= '9' {
		l.i++
		for l.i < len(l.src) && l.src[l.i] >= '0' && l.src[l.i] <= '9' {
			l.i++
		}
		if l.i < len(l.src) && (l.src[l.i] == 'e' || l.src[l.i] == 'E') {
			save := l.i
			l.i++
			if l.i < len(l.src) && (l.src[l.i] == '+' || l.src[l.i] == '-') {
				l.i++
			}
			expDigits := 0
			for l.i < len(l.src) && l.src[l.i] >= '0' && l.src[l.i] <= '9' {
				l.i++
				expDigits++
			}
			if expDigits == 0 {
				l.i = save
			}
		}
		return token{Kind: tokNumber, Text: l.src[start:l.i], Pos: start, Line: line}, nil
	}
	// Identifiers / keywords.
	if isIdentStartAt(l.src, l.i) {
		l.i++
		for l.i < len(l.src) {
			r, sz := utf8.DecodeRuneInString(l.src[l.i:])
			if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '$' {
				l.i += sz
				continue
			}
			break
		}
		return token{Kind: tokIdent, Text: l.src[start:l.i], Pos: start, Line: line}, nil
	}
	// Three-character symbols.
	if l.i+2 < len(l.src) {
		three := l.src[l.i : l.i+3]
		switch three {
		case "<=>", "->>":
			l.i += 3
			return token{Kind: tokSymbol, Text: three, Pos: start, Line: line}, nil
		}
	}
	// Two-character symbols.
	if l.i+1 < len(l.src) {
		two := l.src[l.i : l.i+2]
		switch two {
		case "<=", ">=", "<>", "!=", "&&", "||", "<<", ">>", "->", ":=":
			l.i += 2
			return token{Kind: tokSymbol, Text: two, Pos: start, Line: line}, nil
		}
	}
	// One-character symbols.
	switch c {
	case '(', ')', ',', '.', ';', '=', '<', '>', '+', '-', '*', '/', '%', '?', '!', '~', '^', '&', '|':
		l.i++
		return token{Kind: tokSymbol, Text: string(c), Pos: start, Line: line}, nil
	}
	return token{}, fmt.Errorf("line %d: unexpected character %q", line, string(c))
}

func (l *lexer) consumeVarTail() {
	l.consumeVarPiece()
	for l.i < len(l.src) && l.src[l.i] == '.' && l.i+1 < len(l.src) && isIdentStartAt(l.src, l.i+1) {
		l.i++
		l.consumeVarPiece()
	}
}

func (l *lexer) consumeVarPiece() {
	if l.i >= len(l.src) {
		return
	}
	if l.src[l.i] == '`' {
		l.i++
		for l.i < len(l.src) {
			if l.src[l.i] == '`' {
				if l.i+1 < len(l.src) && l.src[l.i+1] == '`' {
					l.i += 2
					continue
				}
				l.i++
				return
			}
			l.i++
		}
		return
	}
	for l.i < len(l.src) {
		r, sz := utf8.DecodeRuneInString(l.src[l.i:])
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '$' {
			l.i += sz
			continue
		}
		break
	}
}

func (l *lexer) consumeBindTail() {
	for l.i < len(l.src) {
		r, sz := utf8.DecodeRuneInString(l.src[l.i:])
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '$' {
			l.i += sz
			continue
		}
		break
	}
	for l.i+1 < len(l.src) && l.src[l.i] == '.' && isBindStartAt(l.src, l.i+1) {
		l.i++
		for l.i < len(l.src) {
			r, sz := utf8.DecodeRuneInString(l.src[l.i:])
			if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '$' {
				l.i += sz
				continue
			}
			break
		}
	}
}

func isIdentStartAt(s string, i int) bool {
	if i >= len(s) {
		return false
	}
	if s[i] == '`' {
		return true
	}
	return isIdentCharStartAt(s, i)
}

func isIdentCharStartAt(s string, i int) bool {
	if i >= len(s) {
		return false
	}
	c := s[i]
	if c == '_' || c == '$' {
		return true
	}
	if c < 128 {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
	}
	r, _ := utf8.DecodeRuneInString(s[i:])
	return unicode.IsLetter(r)
}

func isBindStartAt(s string, i int) bool {
	if i >= len(s) {
		return false
	}
	c := s[i]
	if c == '_' || c == '$' {
		return true
	}
	if c < 128 {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
	}
	r, _ := utf8.DecodeRuneInString(s[i:])
	return unicode.IsLetter(r)
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}
