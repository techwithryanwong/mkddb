package mkddb

import (
	"fmt"
	"regexp"
	"strings"
)

func routineSyntaxErrNear(near string) error {
	near = strings.TrimSpace(near)
	if len(near) > 80 {
		near = near[:80]
	}
	return &mysqlDiagnosticError{
		code:    1064,
		state:   "42000",
		message: fmt.Sprintf("You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near '%s' at line 1", near),
	}
}

func skipRoutineSpaces(s string) string {
	return strings.TrimLeft(s, " \t\r\n")
}

func isRoutineIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '$'
}

// consumeRoutineWord consumes a leading keyword/word from s (case-insensitive).
// It returns the consumed word and the remaining string; ok is false when the
// next token is not an unquoted identifier-like word or does not match match.
func consumeRoutineWord(s, match string) (rest string, ok bool) {
	s = skipRoutineSpaces(s)
	if len(s) < len(match) {
		return s, false
	}
	if !strings.EqualFold(s[:len(match)], match) {
		return s, false
	}
	if len(s) > len(match) && isRoutineIdentChar(s[len(match)]) {
		return s, false
	}
	return skipRoutineSpaces(s[len(match):]), true
}

func peekRoutineWord(s string) (string, string) {
	s = skipRoutineSpaces(s)
	i := 0
	for i < len(s) && isRoutineIdentChar(s[i]) {
		i++
	}
	if i == 0 {
		return "", s
	}
	return strings.ToLower(s[:i]), s[i:]
}

// consumeRoutineStringLiteral parses a MySQL single/double quoted string.
func consumeRoutineStringLiteral(s string) (val string, rest string, ok bool) {
	s = skipRoutineSpaces(s)
	if s == "" || (s[0] != '\'' && s[0] != '"') {
		return "", s, false
	}
	q := s[0]
	var b strings.Builder
	i := 1
	for i < len(s) {
		c := s[i]
		if c == '\\' && i+1 < len(s) {
			i++
			switch s[i] {
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			case '0':
				b.WriteByte(0)
			default:
				b.WriteByte(s[i])
			}
			i++
			continue
		}
		if c == q {
			if i+1 < len(s) && s[i+1] == q {
				b.WriteByte(q)
				i += 2
				continue
			}
			return b.String(), s[i+1:], true
		}
		b.WriteByte(c)
		i++
	}
	return "", s, false
}

// consumeRoutineName parses a routine name (possibly db-qualified or backtick
// quoted). It rejects a following parameter list when rejectParens is true.
func consumeRoutineName(s string, rejectParens bool) (name string, rest string, ok bool) {
	cur := skipRoutineSpaces(s)
	if cur == "" {
		return "", s, false
	}
	readPart := func(in string) (part string, after string, ok bool) {
		if in == "" {
			return "", in, false
		}
		if in[0] == '`' {
			var b strings.Builder
			i := 1
			for i < len(in) {
				if in[i] == '`' {
					if i+1 < len(in) && in[i+1] == '`' {
						b.WriteByte('`')
						i += 2
						continue
					}
					return b.String(), in[i+1:], true
				}
				b.WriteByte(in[i])
				i++
			}
			return "", in, false
		}
		i := 0
		for i < len(in) && isRoutineIdentChar(in[i]) {
			i++
		}
		if i == 0 {
			return "", in, false
		}
		return in[:i], in[i:], true
	}
	lastPart := ""
	for {
		part, after, okp := readPart(cur)
		if !okp {
			return "", s, false
		}
		lastPart = part
		cur = skipRoutineSpaces(after)
		if strings.HasPrefix(cur, ".") {
			cur = skipRoutineSpaces(cur[1:])
			continue
		}
		break
	}
	name = cleanTableToken(lastPart)
	if name == "" {
		return "", cur, false
	}
	if rejectParens && strings.HasPrefix(strings.TrimSpace(cur), "(") {
		return "", cur, false
	}
	return name, cur, true
}

type routineCharacteristics struct {
	Deterministic    bool
	DeterministicSet bool
	DataAccess       string
	DataAccessSet    bool
	Security         string
	SecuritySet      bool
	Comment          string
	CommentSet       bool
}

// parseRoutineCharacteristics parses routine characteristic clauses from the
// start of rest and returns the remaining body text. When allowDeterministic
// is false (ALTER FUNCTION/PROCEDURE), a DETERMINISTIC clause is rejected with
// MySQL's syntax error.
func parseRoutineCharacteristics(rest string, allowDeterministic bool) (chars routineCharacteristics, body string, err error) {
	chars.DataAccess = "CONTAINS SQL"
	chars.Security = "DEFINER"
	for {
		rest = skipRoutineSpaces(rest)
		word, afterWord := peekRoutineWord(rest)
		switch word {
		case "deterministic":
			if !allowDeterministic {
				return chars, rest, routineSyntaxErrNear(rest)
			}
			chars.Deterministic = true
			chars.DeterministicSet = true
			rest = skipRoutineSpaces(afterWord)
		case "not":
			rest2 := skipRoutineSpaces(afterWord)
			w2, after2 := peekRoutineWord(rest2)
			if w2 != "deterministic" {
				return chars, rest, nil
			}
			if !allowDeterministic {
				return chars, rest, routineSyntaxErrNear(rest)
			}
			chars.Deterministic = false
			chars.DeterministicSet = true
			rest = skipRoutineSpaces(after2)
		case "language":
			rest2 := skipRoutineSpaces(afterWord)
			if r, ok := consumeRoutineWord(rest2, "sql"); ok {
				rest = r
				continue
			}
			return chars, rest, nil
		case "contains", "reads", "modifies":
			rest2 := skipRoutineSpaces(afterWord)
			if r, ok := consumeRoutineWord(rest2, "sql"); ok {
				switch word {
				case "contains":
					chars.DataAccess = "CONTAINS SQL"
				case "reads":
					if r2, ok2 := consumeRoutineWord(r, "data"); ok2 {
						chars.DataAccess = "READS SQL DATA"
						chars.DataAccessSet = true
						rest = r2
						continue
					}
					return chars, rest, nil
				case "modifies":
					if r2, ok2 := consumeRoutineWord(r, "data"); ok2 {
						chars.DataAccess = "MODIFIES SQL DATA"
						chars.DataAccessSet = true
						rest = r2
						continue
					}
					return chars, rest, nil
				}
				chars.DataAccessSet = true
				rest = r
				continue
			}
			return chars, rest, nil
		case "no":
			rest2 := skipRoutineSpaces(afterWord)
			if r, ok := consumeRoutineWord(rest2, "sql"); ok {
				chars.DataAccess = "NO SQL"
				chars.DataAccessSet = true
				rest = r
				continue
			}
			return chars, rest, nil
		case "sql":
			rest2 := skipRoutineSpaces(afterWord)
			if r, ok := consumeRoutineWord(rest2, "security"); ok {
				w, after := peekRoutineWord(r)
				if w != "definer" && w != "invoker" {
					return chars, rest, routineSyntaxErrNear(r)
				}
				chars.Security = strings.ToUpper(w)
				chars.SecuritySet = true
				rest = skipRoutineSpaces(after)
				continue
			}
			return chars, rest, nil
		case "comment":
			val, r, ok := consumeRoutineStringLiteral(afterWord)
			if !ok {
				return chars, rest, routineSyntaxErrNear(afterWord)
			}
			chars.Comment = val
			chars.CommentSet = true
			rest = skipRoutineSpaces(r)
		default:
			body = strings.TrimSpace(rest)
			return chars, body, nil
		}
	}
}

func trimStoredRoutineBody(s string) string {
	s = strings.TrimSpace(s)
	if strings.HasSuffix(s, ";") {
		s = strings.TrimSpace(strings.TrimSuffix(s, ";"))
	}
	return s
}

var reRoutineDefinerPrefix = regexp.MustCompile(`(?is)\bdefiner\s*=\s*(.+?)\s*$`)

func parseRoutineDefinerSQL(prefix string) string {
	m := reRoutineDefinerPrefix.FindStringSubmatch(prefix)
	if m == nil {
		return ""
	}
	raw := strings.TrimSpace(m[1])
	if strings.HasPrefix(strings.ToUpper(raw), "CURRENT_USER") {
		return ""
	}
	if i := strings.IndexByte(raw, '@'); i >= 0 {
		u := strings.TrimSpace(raw[:i])
		h := strings.TrimSpace(raw[i+1:])
		u = strings.Trim(u, "'`\"")
		h = strings.Trim(h, "'`\"")
		if u != "" && h != "" {
			return u + "@" + h
		}
	}
	return strings.Trim(raw, "'`\"")
}

func routineDefinerTextDef(d string) string {
	if d == "" {
		return "root@localhost"
	}
	return d
}

// parseStoredRoutineCreate parses CREATE PROCEDURE/FUNCTION SQL including
// routine characteristics.
func parseStoredRoutineCreate(kindWord, sql string) (*RoutineDef, bool, error) {
	s := strings.TrimSpace(stripSQLComments(sql))
	upAll := strings.ToUpper(s)
	if strings.HasPrefix(upAll, "CREATE AGGREGATE") {
		return nil, false, routineSyntaxErrNear(s[len("CREATE AGGREGATE"):])
	}
	orReplace := strings.Contains(upAll, "CREATE OR REPLACE")
	// Locate the PROCEDURE/FUNCTION keyword outside quotes/identifiers.
	idx := -1
	pos := 0
	for {
		i := strings.Index(strings.ToUpper(s[pos:]), kindWord)
		if i < 0 {
			break
		}
		abs := pos + i
		beforeOK := abs == 0 || !isRoutineIdentChar(s[abs-1])
		after := abs + len(kindWord)
		afterOK := after >= len(s) || !isRoutineIdentChar(s[after])
		if beforeOK && afterOK {
			idx = abs
			break
		}
		pos = abs + len(kindWord)
	}
	if idx < 0 {
		return nil, false, routineSyntaxErrNear(s)
	}
	rest := strings.TrimSpace(s[idx+len(kindWord):])
	name, rest, ok := consumeRoutineName(rest, false)
	if !ok || name == "" {
		return nil, false, routineSyntaxErrNear(rest)
	}
	definer := parseRoutineDefinerSQL(s[:idx])
	params := ""
	rest = skipRoutineSpaces(rest)
	if strings.HasPrefix(rest, "(") {
		depth := 0
		var quote byte
		end := -1
		for i := 0; i < len(rest); i++ {
			c := rest[i]
			if quote != 0 {
				if c == '\\' && i+1 < len(rest) {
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
			} else if c == '(' {
				depth++
			} else if c == ')' {
				depth--
				if depth == 0 {
					end = i
					break
				}
			}
		}
		if end < 0 {
			return nil, false, routineSyntaxErrNear(rest)
		}
		params = strings.TrimSpace(rest[1:end])
		rest = strings.TrimSpace(rest[end+1:])
	}
	rd := &RoutineDef{Name: name, Kind: strings.ToLower(kindWord), ParamsSQL: params, Definer: definer}
	if strings.EqualFold(kindWord, "FUNCTION") {
		var okRet bool
		rest, okRet = consumeRoutineWord(rest, "returns")
		if !okRet {
			// Legacy engine syntax allowed CREATE FUNCTION without a RETURNS
			// clause; default to INT for compatibility.
			rd.ReturnType = "int"
		} else {
			rest = skipRoutineSpaces(rest)
			// Return type: word plus optional parenthesized arguments.
			i := 0
			for i < len(rest) && (isRoutineIdentChar(rest[i]) || rest[i] == ' ') {
				if rest[i] == ' ' {
					// multi-word types such as DOUBLE PRECISION
					next := skipRoutineSpaces(rest[i:])
					w, _ := peekRoutineWord(next)
					if w == "precision" || w == "varying" || w == "character" {
						i = len(rest) - len(next)
						continue
					}
					break
				}
				i++
			}
			typeWord := strings.TrimSpace(rest[:i])
			rest = skipRoutineSpaces(rest[i:])
			if strings.HasPrefix(rest, "(") {
				if inner, closeIdx, okp := extractBalancedGroup(rest, 0); okp {
					typeWord += "(" + inner + ")"
					rest = skipRoutineSpaces(rest[closeIdx+1:])
				} else {
					return nil, false, routineSyntaxErrNear(rest)
				}
			}
			if typeWord == "" {
				return nil, false, routineSyntaxErrNear(rest)
			}
			rd.ReturnType = strings.ToLower(typeWord)
		}
	}
	chars, body, err := parseRoutineCharacteristics(rest, true)
	if err != nil {
		return nil, false, err
	}
	rd.Deterministic = chars.Deterministic
	rd.DataAccess = chars.DataAccess
	rd.Security = chars.Security
	rd.Comment = chars.Comment
	rd.BodySQL = trimStoredRoutineBody(body)
	return rd, orReplace, nil
}

// parseUDFCreate parses CREATE [AGGREGATE] FUNCTION name RETURNS type SONAME
// 'library' with MySQL's restricted loadable-function grammar.
func parseUDFCreate(sql string) (*RoutineDef, bool, error) {
	s := strings.TrimSpace(stripSQLComments(sql))
	s = strings.TrimSpace(strings.TrimSuffix(s, ";"))
	var rest string
	var ok bool
	if rest, ok = consumeRoutineWord(s, "create"); !ok {
		return nil, false, routineSyntaxErrNear(s)
	}
	orReplace := false
	if w, _ := peekRoutineWord(rest); w == "or" {
		rest, _ = consumeRoutineWord(rest, "or")
		rest, ok = consumeRoutineWord(rest, "replace")
		if !ok {
			return nil, false, routineSyntaxErrNear(rest)
		}
		orReplace = true
	}
	agg := false
	if w, _ := peekRoutineWord(rest); w == "aggregate" {
		rest, _ = consumeRoutineWord(rest, "aggregate")
		agg = true
	}
	rest, ok = consumeRoutineWord(rest, "function")
	if !ok {
		return nil, false, routineSyntaxErrNear(rest)
	}
	nameRest := skipRoutineSpaces(rest)
	if strings.Contains(nameRest, ".") {
		// Check for an unquoted or qualified name before RETURNS.
		up := strings.ToUpper(nameRest)
		if ri := strings.Index(up, "RETURNS"); ri > 0 {
			namePart := strings.TrimSpace(nameRest[:ri])
			if strings.Contains(namePart, ".") {
				return nil, false, routineSyntaxErrNear(nameRest[ri:])
			}
		}
	}
	name, afterName, ok := consumeRoutineName(rest, true)
	if !ok || name == "" {
		// Provide a syntax error pointing at the remainder similar to MySQL.
		return nil, false, routineSyntaxErrNear(skipRoutineSpaces(rest))
	}
	if strings.HasPrefix(skipRoutineSpaces(afterName), "(") {
		return nil, false, routineSyntaxErrNear(skipRoutineSpaces(afterName))
	}
	rest, ok = consumeRoutineWord(afterName, "returns")
	if !ok {
		return nil, false, routineSyntaxErrNear(afterName)
	}
	rest = skipRoutineSpaces(rest)
	w, afterType := peekRoutineWord(rest)
	if w == "" {
		return nil, false, routineSyntaxErrNear(rest)
	}
	switch w {
	case "string", "real", "integer", "int", "decimal", "dec":
	default:
		return nil, false, routineSyntaxErrNear(rest)
	}
	rest = skipRoutineSpaces(afterType)
	if strings.HasPrefix(rest, "(") {
		return nil, false, routineSyntaxErrNear(rest)
	}
	rest, ok = consumeRoutineWord(rest, "soname")
	if !ok {
		return nil, false, routineSyntaxErrNear(rest)
	}
	lib, afterLib, ok := consumeRoutineStringLiteral(rest)
	if !ok {
		return nil, false, routineSyntaxErrNear(rest)
	}
	afterLib = skipRoutineSpaces(afterLib)
	if afterLib != "" && afterLib != ";" {
		return nil, false, routineSyntaxErrNear(afterLib)
	}
	rd := &RoutineDef{
		Name:       name,
		Kind:       "udf",
		Library:    lib,
		ReturnType: w,
		Aggregate:  agg,
	}
	return rd, orReplace, nil
}

var reUDFCreateSQL = regexp.MustCompile(`(?is)^\s*create\s+(?:or\s+replace\s+)?(?:aggregate\s+)?function\b[^;]*\breturns\s+\S+\s+soname\b`)

func isUDFCreateSQL(sql string) bool {
	s := strings.TrimSpace(stripSQLComments(sql))
	return reUDFCreateSQL.MatchString(s)
}

func (db *DB) execCreateUDFSQL(sql string) (Result, bool, error) {
	rd, orReplace, err := parseUDFCreate(sql)
	if err != nil {
		return Result{}, true, err
	}
	if _, exists := db.routines[rd.Name]; exists && !orReplace {
		return Result{}, true, &mysqlDiagnosticError{code: 1125, state: "HY000", message: fmt.Sprintf("Function '%s' already exists", rd.Name)}
	}
	db.routines[rd.Name] = rd
	registerAggregateUDFName(rd.Name, rd.Aggregate)
	if db.cat.Routines == nil {
		db.cat.Routines = map[string]*RoutineDef{}
	}
	db.cat.Routines[rd.Name] = rd
	if err := writeCatalog(db.dir, db.cat); err != nil {
		return Result{}, true, err
	}
	return Result{Message: fmt.Sprintf("function %s created", rd.Name)}, true, nil
}

func (db *DB) execCreateStoredRoutineSQL(kind, sql string) (Result, bool, error) {
	kindWord := "PROCEDURE"
	rkind := "procedure"
	if kind == "create_function" {
		kindWord = "FUNCTION"
		rkind = "function"
	}
	rd, orReplace, err := parseStoredRoutineCreate(kindWord, sql)
	if err != nil {
		return Result{}, true, err
	}
	if err := db.checkRoutineDDLPrivilege("CREATE ROUTINE", rd.Name, kindWord); err != nil {
		return Result{}, true, err
	}
	if err := db.prepareRoutineDefiner(rd); err != nil {
		return Result{}, true, err
	}
	if _, exists := db.routines[rd.Name]; exists && !orReplace {
		return Result{}, true, &mysqlDiagnosticError{code: 1304, state: "42000", message: fmt.Sprintf("%s %s already exists", kindWord, rd.Name)}
	}
	db.routines[rd.Name] = rd
	if db.cat.Routines == nil {
		db.cat.Routines = map[string]*RoutineDef{}
	}
	db.cat.Routines[rd.Name] = rd
	if err := writeCatalog(db.dir, db.cat); err != nil {
		return Result{}, true, err
	}
	return Result{Message: fmt.Sprintf("%s %s created", rkind, rd.Name)}, true, nil
}

func routineMissingErr(kindWord, name string, qualified bool, dbName string) error {
	if qualified {
		return &mysqlDiagnosticError{code: 1305, state: "42000", message: fmt.Sprintf("%s %s.%s does not exist", kindWord, dbName, name)}
	}
	return &mysqlDiagnosticError{code: 1305, state: "42000", message: fmt.Sprintf("%s %s does not exist", kindWord, name)}
}

func (db *DB) execDropRoutineSQL(sql string) (Result, bool, error) {
	s := strings.TrimSpace(stripSQLComments(sql))
	rest, ok := consumeRoutineWord(s, "drop")
	if !ok {
		return Result{}, true, routineSyntaxErrNear(s)
	}
	targetKind := ""
	switch w, after := peekRoutineWord(rest); w {
	case "procedure":
		targetKind = "PROCEDURE"
		rest = skipRoutineSpaces(after)
	case "function":
		targetKind = "FUNCTION"
		rest = skipRoutineSpaces(after)
	default:
		return Result{}, true, routineSyntaxErrNear(rest)
	}
	ifExists := false
	if r, ok := consumeRoutineWord(rest, "if"); ok {
		r2, ok2 := consumeRoutineWord(r, "exists")
		if !ok2 {
			return Result{}, true, routineSyntaxErrNear(rest)
		}
		ifExists = true
		rest = r2
	}
	rest = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), ";"))
	if rest == "" {
		return Result{}, true, routineSyntaxErrNear(rest)
	}
	dbName := baseDirName(db.dir)
	deletedAny := false
	for _, raw := range splitTopLevelCommaSQL(rest) {
		nm := cleanTableToken(raw)
		if nm == "" {
			continue
		}
		rd, exists := db.routines[nm]
		kindMatch := exists && ((targetKind == "PROCEDURE" && rd.Kind == "procedure") || (targetKind == "FUNCTION" && (rd.Kind == "function" || rd.Kind == "udf")))
		if !kindMatch {
			if ifExists {
				continue
			}
			return Result{}, true, routineMissingErr(targetKind, nm, true, dbName)
		}
		if err := db.checkRoutineDDLPrivilege("ALTER ROUTINE", nm, targetKind); err != nil {
			return Result{}, true, err
		}
		delete(db.routines, nm)
		registerAggregateUDFName(nm, false)
		if db.cat.Routines != nil {
			delete(db.cat.Routines, nm)
		}
		deletedAny = true
	}
	if deletedAny {
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
	}
	return Result{Message: "routine dropped"}, true, nil
}

// execAlterRoutineSQL handles ALTER PROCEDURE/FUNCTION characteristics.
func (db *DB) execAlterRoutineSQL(sql string) (Result, bool, error) {
	s := strings.TrimSpace(stripSQLComments(sql))
	rest, ok := consumeRoutineWord(s, "alter")
	if !ok {
		return Result{}, false, nil
	}
	w, after := peekRoutineWord(rest)
	if w != "procedure" && w != "function" {
		return Result{}, false, nil
	}
	targetKind := "PROCEDURE"
	if w == "function" {
		targetKind = "FUNCTION"
	}
	rest = skipRoutineSpaces(after)
	name, afterName, ok := consumeRoutineName(rest, false)
	if !ok || name == "" {
		return Result{}, true, routineSyntaxErrNear(rest)
	}
	chars, body, err := parseRoutineCharacteristics(afterName, false)
	if err != nil {
		return Result{}, true, err
	}
	body = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(body), ";"))
	if body != "" {
		return Result{}, true, routineSyntaxErrNear(body)
	}
	if !chars.CommentSet && !chars.DataAccessSet && !chars.SecuritySet {
		return Result{}, true, routineSyntaxErrNear(afterName)
	}
	rd, exists := db.routines[name]
	kindMatch := exists && ((targetKind == "PROCEDURE" && rd.Kind == "procedure") ||
		(targetKind == "FUNCTION" && (rd.Kind == "function" || rd.Kind == "udf")))
	if !kindMatch {
		return Result{}, true, routineMissingErr(targetKind, name, true, baseDirName(db.dir))
	}
	if err := db.checkRoutineDDLPrivilege("ALTER ROUTINE", name, targetKind); err != nil {
		return Result{}, true, err
	}
	if chars.CommentSet {
		rd.Comment = chars.Comment
	}
	if chars.DataAccessSet {
		rd.DataAccess = chars.DataAccess
	}
	if chars.SecuritySet {
		rd.Security = chars.Security
	}
	if err := writeCatalog(db.dir, db.cat); err != nil {
		return Result{}, true, err
	}
	return Result{Message: "routine altered"}, true, nil
}
