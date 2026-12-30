package mkddb

import (
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"world.local/playground/internal/mkddb/query"
)

// UDFFunc is a Go-implemented scalar user-defined function.
type UDFFunc func(args []any) (any, error)

// UDFAggregateFunc is a Go-implemented aggregate UDF over argument rows.
type UDFAggregateFunc func(rows [][]any) (any, error)

var udfRegistry sync.Map
var udfLibraryRegistry sync.Map
var udfAggregateRegistry sync.Map
var udfAggregateNames sync.Map
var udfHelperCmdValue atomic.Value

func registerAggregateUDFName(name string, on bool) {
	key := strings.ToLower(strings.TrimSpace(name))
	if key == "" {
		return
	}
	if on {
		udfAggregateNames.Store(key, true)
	} else {
		udfAggregateNames.Delete(key)
	}
}

// RegisterUDF registers an in-process UDF callable from SQL after
// CREATE FUNCTION ... SONAME. This avoids loading native shared libraries while
// preserving UDF DDL/invocation semantics.
func RegisterUDF(name string, fn UDFFunc) {
	if name != "" && fn != nil {
		udfRegistry.Store(strings.ToLower(name), fn)
	}
}

func UnregisterUDF(name string) {
	udfRegistry.Delete(strings.ToLower(name))
}

func udfLibraryKey(library, name string) string {
	return strings.ToLower(strings.TrimSpace(library)) + "\x00" + strings.ToLower(strings.TrimSpace(name))
}

// RegisterUDFLibrary registers an in-process scalar UDF bound to a specific
// SONAME library.
func RegisterUDFLibrary(library, name string, fn UDFFunc) {
	if name != "" && fn != nil {
		udfLibraryRegistry.Store(udfLibraryKey(library, name), fn)
	}
}

func UnregisterUDFLibrary(library, name string) {
	udfLibraryRegistry.Delete(udfLibraryKey(library, name))
}

// RegisterAggregateUDF registers an in-process aggregate UDF over argument
// rows (one row per group row).
func RegisterAggregateUDF(name string, fn UDFAggregateFunc) {
	if name != "" && fn != nil {
		udfAggregateRegistry.Store(strings.ToLower(name), fn)
	}
}

func UnregisterAggregateUDF(name string) {
	udfAggregateRegistry.Delete(strings.ToLower(name))
}

// SetUDFHelperCommand configures an external helper command used to load
// native MySQL ABI UDF libraries (cmd/mkddb-udf). Empty disables helper loading.
func SetUDFHelperCommand(cmd string) {
	udfHelperCmdValue.Store(strings.TrimSpace(cmd))
}

func UDFHelperCommand() string {
	if v := udfHelperCmdValue.Load(); v != nil {
		return v.(string)
	}
	return ""
}

var reRoutineName = regexp.MustCompile(`(?is)^\s*([^\s(]+)\s*(?:\((.*)\))?\s*(.*)$`)
var reUDFSoname = regexp.MustCompile(`(?is)\bsoname\s+'([^']*)'`)
var reUDFReturns = regexp.MustCompile(`(?is)\breturns\s+([A-Za-z0-9_]+(?:\s*\([^)]*\))?)`)

func parseRoutineHeader(sql, kindWord string) (name, params, body string, orReplace bool, err error) {
	s := strings.TrimSpace(stripSQLComments(sql))
	up := strings.ToUpper(s)
	orReplace = strings.Contains(up, "CREATE OR REPLACE")
	idx := -1
	pos := 0
	for {
		i := strings.Index(strings.ToUpper(s[pos:]), kindWord)
		if i < 0 {
			break
		}
		abs := pos + i
		beforeOK := abs == 0 || !isIdentChar(s[abs-1])
		after := abs + len(kindWord)
		afterOK := after >= len(s) || !isIdentChar(s[after])
		if beforeOK && afterOK {
			idx = abs
			break
		}
		pos = abs + len(kindWord)
	}
	if idx < 0 {
		return "", "", "", false, fmt.Errorf("missing %s keyword", kindWord)
	}
	rest := strings.TrimSpace(s[idx+len(kindWord):])
	nameTok, rest := splitFirstToken(rest)
	name = cleanTableToken(nameTok)
	if name == "" {
		return "", "", "", false, fmt.Errorf("%s requires a name", kindWord)
	}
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
			return "", "", "", false, fmt.Errorf("unterminated %s parameter list", kindWord)
		}
		params = strings.TrimSpace(rest[1:end])
		rest = strings.TrimSpace(rest[end+1:])
	}
	// Optional characteristics (COMMENT, LANGUAGE SQL, DETERMINISTIC, SQL SECURITY...).
	upRest := strings.ToUpper(rest)
	if strings.HasPrefix(upRest, "BEGIN") || strings.HasPrefix(upRest, "SELECT") || strings.HasPrefix(upRest, "WITH") || strings.HasPrefix(upRest, "RETURN ") || upRest == "RETURN" || strings.HasPrefix(upRest, "INSERT") || strings.HasPrefix(upRest, "UPDATE") || strings.HasPrefix(upRest, "DELETE") {
		body = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), ";"))
	} else {
		// Find body keyword among common statement starters.
		for _, kw := range []string{"BEGIN", "SELECT", "RETURN", "INSERT", "UPDATE", "DELETE", "SET"} {
			if i := findTopLevelKeyword(rest, kw); i >= 0 {
				body = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest[i:]), ";"))
				break
			}
		}
		if body == "" {
			body = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), ";"))
		}
	}
	return name, params, body, orReplace, nil
}

func (db *DB) execRoutineSQL(kind, sql string) (Result, bool, error) {
	switch kind {
	case "create_procedure", "create_function":
		if kind == "create_function" && isUDFCreateSQL(sql) {
			return db.execCreateUDFSQL(sql)
		}
		return db.execCreateStoredRoutineSQL(kind, sql)
	case "drop_routine":
		return db.execDropRoutineSQL(sql)
	}
	return Result{}, false, nil
}

func (db *DB) execRoutineSQLLegacy(kind, sql string) (Result, bool, error) {
	switch kind {
	case "create_procedure", "create_function":
		if kind == "create_function" {
			if sm := reUDFSoname.FindStringSubmatch(sql); sm != nil {
				upSQL := strings.ToUpper(sql)
				isAgg := strings.Contains(upSQL, "AGGREGATE")
				name, _, _, orReplace, err := parseRoutineHeader(sql, "FUNCTION")
				if err != nil {
					return Result{}, true, err
				}
				if _, exists := db.routines[name]; exists && !orReplace {
					return Result{}, true, fmt.Errorf("function %q already exists", name)
				}
				retType := ""
				if rm := reUDFReturns.FindStringSubmatch(sql); rm != nil {
					retType = strings.TrimSpace(rm[1])
				}
				rd := &RoutineDef{Name: name, Kind: "udf", Library: sm[1], ReturnType: retType, Aggregate: isAgg}
				db.routines[name] = rd
				if db.cat.Routines == nil {
					db.cat.Routines = map[string]*RoutineDef{}
				}
				db.cat.Routines[name] = rd
				if err := writeCatalog(db.dir, db.cat); err != nil {
					return Result{}, true, err
				}
				return Result{Message: fmt.Sprintf("function %s created", name)}, true, nil
			}
		}
		kindWord := "PROCEDURE"
		rkind := "procedure"
		if kind == "create_function" {
			kindWord = "FUNCTION"
			rkind = "function"
		}
		name, params, body, orReplace, err := parseRoutineHeader(sql, kindWord)
		if err != nil {
			return Result{}, true, err
		}
		if _, exists := db.routines[name]; exists && !orReplace {
			return Result{}, true, fmt.Errorf("%s %q already exists", rkind, name)
		}
		rd := &RoutineDef{Name: name, Kind: rkind, ParamsSQL: params, BodySQL: body}
		if kind == "create_function" {
			if rm := reUDFReturns.FindStringSubmatch(sql); rm != nil {
				rd.ReturnType = strings.TrimSpace(rm[1])
			}
		}
		db.routines[name] = rd
		if db.cat.Routines == nil {
			db.cat.Routines = map[string]*RoutineDef{}
		}
		db.cat.Routines[name] = rd
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("%s %s created", rkind, name)}, true, nil
	case "drop_routine":
		s := strings.TrimSpace(stripSQLComments(sql))
		up := strings.ToUpper(s)
		dropIdx := strings.Index(up, "DROP")
		if dropIdx < 0 {
			return Result{}, true, fmt.Errorf("invalid DROP routine statement")
		}
		rest := strings.TrimSpace(s[dropIdx+4:])
		// optional PROCEDURE|FUNCTION
		word, rest2 := splitFirstToken(rest)
		if strings.EqualFold(word, "PROCEDURE") || strings.EqualFold(word, "FUNCTION") {
			rest = rest2
		}
		ifExists := false
		if strings.HasPrefix(strings.ToUpper(rest), "IF EXISTS ") {
			ifExists = true
			rest = strings.TrimSpace(rest[len("IF EXISTS "):])
		}
		rest = strings.TrimSpace(strings.TrimSuffix(rest, ";"))
		var names []string
		for _, n := range strings.Split(rest, ",") {
			nm := cleanTableToken(n)
			if nm != "" {
				names = append(names, nm)
			}
		}
		for _, nm := range names {
			if _, ok := db.routines[nm]; !ok {
				if ifExists {
					continue
				}
				return Result{}, true, fmt.Errorf("routine %q does not exist", nm)
			}
			delete(db.routines, nm)
			delete(db.cat.Routines, nm)
		}
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "routine dropped"}, true, nil
	}
	return Result{}, false, nil
}

type routineParam struct {
	mode string
	name string
}

func parseRoutineParams(params string) []routineParam {
	if strings.TrimSpace(params) == "" {
		return nil
	}
	var out []routineParam
	for _, part := range splitTopLevelCommaSQL(params) {
		fields := strings.Fields(part)
		if len(fields) == 0 {
			continue
		}
		mode := "in"
		name := fields[0]
		up := strings.ToUpper(name)
		if up == "IN" || up == "OUT" || up == "INOUT" {
			mode = strings.ToLower(up)
			if len(fields) > 1 {
				name = fields[1]
			}
		}
		out = append(out, routineParam{mode: mode, name: cleanTableToken(name)})
	}
	return out
}

func (db *DB) execCallSQL(sql string, params []any) (Result, bool, error) {
	return db.execCallSQLFull(sql, params, nil, nil)
}

func isBareIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$' || c == '.') {
			return false
		}
	}
	return !(s[0] >= '0' && s[0] <= '9')
}

func (db *DB) execCallSQLFull(sql string, params []any, localVars map[string]any, callback func(name string, val any)) (Result, bool, error) {
	s := strings.TrimSpace(stripSQLComments(sql))
	low := strings.ToLower(s)
	i := strings.Index(low, "call")
	if i < 0 {
		return Result{}, true, fmt.Errorf("invalid CALL statement")
	}
	rest := strings.TrimSpace(s[i+4:])
	nameTok, rest := splitFirstToken(rest)
	name := cleanTableToken(nameTok)
	if name == "" {
		return Result{}, true, fmt.Errorf("CALL requires a routine name")
	}
	argSQL := ""
	if strings.HasPrefix(rest, "(") {
		depth := 0
		end := -1
		var quote byte
		for j := 0; j < len(rest); j++ {
			c := rest[j]
			if quote != 0 {
				if c == '\\' && j+1 < len(rest) {
					j++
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
					end = j
					break
				}
			}
		}
		if end < 0 {
			return Result{}, true, fmt.Errorf("unterminated CALL argument list")
		}
		argSQL = strings.TrimSpace(rest[1:end])
	}
	rd, ok := db.routines[name]
	if !ok {
		return Result{}, true, &mysqlDiagnosticError{code: 1305, state: "42000", message: fmt.Sprintf("PROCEDURE %s does not exist", name)}
	}
	if rd.Kind != "procedure" {
		return Result{}, true, fmt.Errorf("%s is not a PROCEDURE", name)
	}
	effUser, effRole, aerr := db.authorizeRoutineInvoke(rd, "PROCEDURE")
	if aerr != nil {
		return Result{}, true, aerr
	}
	plist := parseRoutineParams(rd.ParamsSQL)
	argTexts := splitTopLevelCommaSQL(argSQL)
	if strings.TrimSpace(argSQL) == "" {
		argTexts = nil
	}
	if len(argTexts) != len(plist) {
		return Result{}, true, &mysqlDiagnosticError{code: 1318, message: fmt.Sprintf("Incorrect number of arguments for PROCEDURE %s; expected %d, got %d", name, len(plist), len(argTexts))}
	}
	ctx := newEvalCtx(db, params, nil)
	envEmpty := ctx.withRow(&rowCtx{rel: &relation{}, vals: nil})
	mergedVars := map[string]any{}
	for k, v := range db.userVars {
		mergedVars[k] = v
	}
	for k, v := range localVars {
		mergedVars[strings.ToLower(k)] = v
	}
	envEmpty.userVars = mergedVars
	argVals := make([]any, len(plist))
	targets := make([]string, len(plist))
	for i, p := range plist {
		if i >= len(argTexts) {
			break
		}
		at := strings.TrimSpace(argTexts[i])
		mode := strings.ToLower(p.mode)
		targetVar := ""
		if strings.HasPrefix(at, "@") && isBareIdentifier(at[1:]) {
			targetVar = at
		} else if isBareIdentifier(at) {
			if localVars != nil {
				if _, exists := localVars[strings.ToLower(at)]; exists {
					targetVar = at
				}
			}
		}
		if mode == "out" {
			if targetVar == "" {
				return Result{}, true, fmt.Errorf("OUT argument to procedure %s must be a variable", name)
			}
			targets[i] = targetVar
			argVals[i] = nil
			continue
		}
		if targetVar != "" {
			if strings.HasPrefix(targetVar, "@") {
				argVals[i] = db.userVars[strings.ToLower(strings.TrimPrefix(targetVar, "@"))]
			} else {
				argVals[i] = localVars[strings.ToLower(targetVar)]
			}
			if mode == "inout" {
				targets[i] = targetVar
			}
			continue
		}
		v, err := evalRawSelectExpr(envEmpty, reSubstituteLocalVars(at, localVars))
		if err != nil {
			return Result{}, true, fmt.Errorf("CALL argument: %w", err)
		}
		argVals[i] = v
	}
	vars := map[string]any{}
	aliases := map[string]any{}
	for i, p := range plist {
		v := argVals[i]
		vars[p.name] = v
		aliases[p.name] = v
	}
	prog, perr := parseRoutineProgram(rd.BodySQL)
	if perr != nil {
		return Result{}, true, fmt.Errorf("routine %s: %w", name, perr)
	}
	re := &routineExec{db: db, ctx: ctx, vars: vars, aliases: aliases}
	db.pushSecurityFrame(effUser, effRole)
	if _, err := re.execProgram(prog); err != nil {
		db.popSecurityFrame()
		return Result{}, true, err
	}
	db.popSecurityFrame()
	for i, p := range plist {
		if p.mode != "out" && p.mode != "inout" {
			continue
		}
		target := targets[i]
		if target == "" {
			continue
		}
		val := vars[p.name]
		if callback != nil {
			callback(target, val)
			continue
		}
		if strings.HasPrefix(target, "@") {
			if db.userVars == nil {
				db.userVars = map[string]any{}
			}
			db.userVars[strings.ToLower(strings.TrimPrefix(target, "@"))] = val
		}
	}
	return Result{Message: "CALL completed"}, true, nil
}

// reSubstituteLocalVars replaces bare local variable identifiers with SQL
// literals in CALL argument expressions.
func reSubstituteLocalVars(expr string, localVars map[string]any) string {
	if len(localVars) == 0 {
		return expr
	}
	toks := lexRoutineSQL(expr)
	var b strings.Builder
	last := 0
	for _, t := range toks {
		if t.kind != "id" || strings.HasPrefix(t.text, "@") {
			continue
		}
		v, ok := localVars[strings.ToLower(t.text)]
		if !ok {
			continue
		}
		b.WriteString(expr[last:t.start])
		b.WriteString(sqlLiteral(v))
		last = t.end
	}
	if last == 0 {
		return expr
	}
	b.WriteString(expr[last:])
	return b.String()
}

func splitTopLevelSemicolonSQL(s string) []string {
	var out []string
	depth := 0
	var quote byte
	var cur strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			cur.WriteByte(c)
			if c == '\\' && i+1 < len(s) {
				i++
				cur.WriteByte(s[i])
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
			cur.WriteByte(c)
		case '(':
			depth++
			cur.WriteByte(c)
		case ')':
			if depth > 0 {
				depth--
			}
			cur.WriteByte(c)
		case ';':
			if depth == 0 {
				out = append(out, strings.TrimSpace(cur.String()))
				cur.Reset()
				continue
			}
			cur.WriteByte(c)
		default:
			cur.WriteByte(c)
		}
	}
	if strings.TrimSpace(cur.String()) != "" {
		out = append(out, strings.TrimSpace(cur.String()))
	}
	return out
}

func (db *DB) execRoutineStmt(ctx *evalCtx, stmt string, aliases, vars map[string]any) error {
	up := strings.ToUpper(strings.TrimSpace(stmt))
	switch {
	case strings.HasPrefix(up, "DECLARE "):
		fields := strings.Fields(stmt)
		if len(fields) >= 2 {
			name := strings.ToLower(fields[1])
			vars[name] = nil
			aliases[name] = nil
		}
		return nil
	case strings.HasPrefix(up, "SET "):
		rest := strings.TrimSpace(stmt[4:])
		eq := strings.IndexAny(rest, "=")
		if eq < 0 {
			// SET @var := expr etc handled by execSetUserVarSQL
			_, err := db.execSetUserVarSQL(stmt)
			return err
		}
		name := strings.TrimSpace(rest[:eq])
		name = strings.TrimPrefix(name, "=")
		name = strings.ToLower(strings.Trim(name, "`@ "))
		exprText := strings.TrimSpace(strings.TrimLeft(rest[eq+1:], "=:"))
		env := ctx.withRow(&rowCtx{rel: &relation{}, vals: nil})
		env.aliases = aliases
		env.userVars = vars
		v, err := evalRawSelectExpr(env, exprText)
		if err != nil {
			return fmt.Errorf("routine SET: %w", err)
		}
		vars[name] = v
		aliases[name] = v
		if strings.HasPrefix(strings.TrimSpace(rest), "@") {
			db.userVars[name] = v
		}
		return nil
	case strings.HasPrefix(up, "SELECT "), strings.HasPrefix(up, "WITH "), strings.HasPrefix(up, "VALUES "):
		st, err := query.Parse(stmt)
		if err != nil {
			return err
		}
		env := ctx.withRow(&rowCtx{rel: &relation{}, vals: nil})
		env.aliases = aliases
		env.userVars = vars
		if st.Select != nil {
			// Evaluate item expressions (result ignored by Exec API).
			for _, it := range st.Select.Items {
				if it.Expr == nil {
					continue
				}
				if _, err := evalE(env, it.Expr); err != nil {
					return err
				}
			}
		}
		return nil
	case strings.HasPrefix(up, "RETURN "):
		_, err := evalRawSelectExpr(ctx, strings.TrimSpace(stmt[7:]))
		return err
	default:
		return fmt.Errorf("unsupported statement in stored routine: %s", stmt)
	}
}
