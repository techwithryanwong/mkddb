package mkddb

import (
	"fmt"
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// Warning is one session diagnostic recorded for SHOW WARNINGS.
type Warning struct {
	Level   string
	Code    int
	Message string
}

func (db *DB) clearWarnings() {
	if db == nil {
		return
	}
	db.warnMu.Lock()
	db.warnings = nil
	db.warnMu.Unlock()
}

func (db *DB) addWarning(level string, code int, msg string) {
	if db == nil {
		return
	}
	db.warnMu.Lock()
	db.warnings = append(db.warnings, Warning{Level: level, Code: code, Message: msg})
	db.warnMu.Unlock()
}

func (db *DB) addWarnings(ws []Warning) {
	if db == nil || len(ws) == 0 {
		return
	}
	db.warnMu.Lock()
	db.warnings = append(db.warnings, ws...)
	db.warnMu.Unlock()
}

// Warnings returns a copy of the session's warnings from the last statement.
func (db *DB) Warnings() []Warning {
	if db == nil {
		return nil
	}
	db.warnMu.Lock()
	defer db.warnMu.Unlock()
	return append([]Warning(nil), db.warnings...)
}

func (db *DB) warningCount() int64 {
	if db == nil {
		return 0
	}
	db.warnMu.Lock()
	defer db.warnMu.Unlock()
	return int64(len(db.warnings))
}

func (db *DB) errorCount() int64 {
	if db == nil {
		return 0
	}
	db.warnMu.Lock()
	defer db.warnMu.Unlock()
	n := int64(0)
	for _, w := range db.warnings {
		if strings.EqualFold(w.Level, "Error") {
			n++
		}
	}
	return n
}

func (db *DB) strictMode() bool {
	if db == nil {
		return false
	}
	return db.sqlModeHas("STRICT_TRANS_TABLES") || db.sqlModeHas("STRICT_ALL_TABLES") || db.sqlModeHas("TRADITIONAL")
}

func (db *DB) noZeroDate() bool {
	if db == nil {
		return false
	}
	return db.sqlModeHas("NO_ZERO_DATE") || db.sqlModeHas("TRADITIONAL")
}

func (db *DB) noZeroInDate() bool {
	if db == nil {
		return false
	}
	return db.sqlModeHas("NO_ZERO_IN_DATE") || db.sqlModeHas("TRADITIONAL")
}

func (db *DB) ansiQuotes() bool {
	if db == nil {
		return false
	}
	return db.sqlModeHas("ANSI_QUOTES") || db.sqlModeHas("ANSI")
}

func (db *DB) errorForDivisionByZero() bool {
	if db == nil {
		return false
	}
	return db.sqlModeHas("ERROR_FOR_DIVISION_BY_ZERO") || db.sqlModeHas("TRADITIONAL")
}

func (db *DB) pipesAsConcat() bool {
	return db != nil && (db.sqlModeHas("PIPES_AS_CONCAT") || db.sqlModeHas("ANSI"))
}

func (db *DB) highNotPrecedence() bool {
	return db != nil && db.sqlModeHas("HIGH_NOT_PRECEDENCE")
}

func (db *DB) noBackslashEscapes() bool {
	return db != nil && db.sqlModeHas("NO_BACKSLASH_ESCAPES")
}

func (db *DB) padCharToFullLength() bool {
	return db != nil && db.sqlModeHas("PAD_CHAR_TO_FULL_LENGTH")
}

func (db *DB) noUnsignedSubtraction() bool {
	return db != nil && db.sqlModeHas("NO_UNSIGNED_SUBTRACTION")
}

func (db *DB) realAsFloat() bool {
	return db != nil && db.sqlModeHas("REAL_AS_FLOAT")
}

var validSQLModeNames = map[string]bool{
	"ALLOW_INVALID_DATES": true, "ANSI": true, "ANSI_QUOTES": true,
	"ERROR_FOR_DIVISION_BY_ZERO": true, "HIGH_NOT_PRECEDENCE": true,
	"IGNORE_SPACE": true, "NO_AUTO_CREATE_USER": true, "NO_AUTO_VALUE_ON_ZERO": true,
	"NO_BACKSLASH_ESCAPES": true, "NO_DIR_IN_CREATE": true, "NO_ENGINE_SUBSTITUTION": true,
	"NO_FIELD_OPTIONS": true, "NO_KEY_OPTIONS": true, "NO_TABLE_OPTIONS": true,
	"NO_UNSIGNED_SUBTRACTION": true, "NO_ZERO_DATE": true, "NO_ZERO_IN_DATE": true,
	"ONLY_FULL_GROUP_BY": true, "PAD_CHAR_TO_FULL_LENGTH": true, "PIPES_AS_CONCAT": true,
	"REAL_AS_FLOAT": true, "STRICT_ALL_TABLES": true, "STRICT_TRANS_TABLES": true,
	"TIME_TRUNCATE_FRACTIONAL": true, "TRADITIONAL": true, "MYSQL323": true, "MYSQL40": true,
	"POSTGRESQL": true, "ORACLE": true, "MSSQL": true, "DB2": true, "MAXDB": true,
}

func sqlModeCompositeExpand(up string) []string {
	switch up {
	case "TRADITIONAL":
		return []string{"STRICT_TRANS_TABLES", "STRICT_ALL_TABLES", "NO_ZERO_IN_DATE", "NO_ZERO_DATE", "ERROR_FOR_DIVISION_BY_ZERO", "NO_ENGINE_SUBSTITUTION"}
	case "ANSI":
		return []string{"REAL_AS_FLOAT", "PIPES_AS_CONCAT", "ANSI_QUOTES", "IGNORE_SPACE", "ONLY_FULL_GROUP_BY"}
	case "ORACLE", "POSTGRESQL", "MSSQL":
		return []string{"PIPES_AS_CONCAT", "ANSI_QUOTES", "IGNORE_SPACE", "NO_KEY_OPTIONS", "NO_TABLE_OPTIONS", "NO_FIELD_OPTIONS"}
	case "DB2", "MAXDB", "MYSQL323", "MYSQL40":
		return []string{"NO_KEY_OPTIONS", "NO_TABLE_OPTIONS", "NO_FIELD_OPTIONS"}
	}
	return nil
}

// SetSQLModeChecked validates and stores a normalized session SQL mode.
func (db *DB) SetSQLModeChecked(mode string) error {
	parts := strings.FieldsFunc(mode, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' })
	for _, p := range parts {
		up := strings.ToUpper(strings.TrimSpace(p))
		if up == "" {
			continue
		}
		if !validSQLModeNames[up] {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'sql_mode' can't be set to the value of '%s'", up)}
		}
	}
	db.SetSQLMode(mode)
	return nil
}

// preprocessSQLForMode applies SQL-mode-dependent lexical rewrites before
// parsing: ANSI_QUOTES turns "ident" into `ident`, and NO_BACKSLASH_ESCAPES
// doubles backslashes inside string literals so the lexer preserves them.
func preprocessSQLForMode(sql string, ansiQuotes, noBackslashEscapes bool) string {
	if !ansiQuotes && !noBackslashEscapes {
		return sql
	}
	var b strings.Builder
	b.Grow(len(sql) + 8)
	writeString := func(lit string) {
		if !noBackslashEscapes {
			b.WriteString(lit)
			return
		}
		for i := 0; i < len(lit); i++ {
			if lit[i] == '\\' {
				b.WriteString(`\\`)
				continue
			}
			b.WriteByte(lit[i])
		}
	}
	for i := 0; i < len(sql); i++ {
		c := sql[i]
		switch c {
		case '\'':
			start := i
			i++
			for i < len(sql) {
				if !noBackslashEscapes && sql[i] == '\\' && i+1 < len(sql) {
					i += 2
					continue
				}
				if sql[i] == '\'' {
					if i+1 < len(sql) && sql[i+1] == '\'' {
						i += 2
						continue
					}
					break
				}
				i++
			}
			if i >= len(sql) {
				i = len(sql) - 1
			}
			if noBackslashEscapes {
				writeString(sql[start : i+1])
			} else {
				b.WriteString(sql[start : i+1])
			}
		case '`':
			start := i
			i++
			for i < len(sql) {
				if sql[i] == '`' {
					if i+1 < len(sql) && sql[i+1] == '`' {
						i += 2
						continue
					}
					break
				}
				i++
			}
			if i >= len(sql) {
				i = len(sql) - 1
			}
			b.WriteString(sql[start : i+1])
		case '-':
			if i+1 < len(sql) && sql[i+1] == '-' {
				start := i
				for i < len(sql) && sql[i] != '\n' {
					i++
				}
				if i > start {
					b.WriteString(sql[start:i])
				}
				if i < len(sql) {
					b.WriteByte(sql[i])
				}
			} else {
				b.WriteByte(c)
			}
		case '#':
			start := i
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
			if i > start {
				b.WriteString(sql[start:i])
			}
			if i < len(sql) {
				b.WriteByte(sql[i])
			}
		case '/':
			if i+1 < len(sql) && sql[i+1] == '*' {
				start := i
				i += 2
				for i+1 < len(sql) && !(sql[i] == '*' && sql[i+1] == '/') {
					i++
				}
				if i+1 < len(sql) {
					i++
				}
				if i >= len(sql) {
					i = len(sql) - 1
				}
				b.WriteString(sql[start : i+1])
			} else {
				b.WriteByte(c)
			}
		case '"':
			if !ansiQuotes {
				start := i
				i++
				for i < len(sql) {
					if !noBackslashEscapes && sql[i] == '\\' && i+1 < len(sql) {
						i += 2
						continue
					}
					if sql[i] == '"' {
						if i+1 < len(sql) && sql[i+1] == '"' {
							i += 2
							continue
						}
						break
					}
					i++
				}
				if i >= len(sql) {
					i = len(sql) - 1
				}
				if noBackslashEscapes {
					writeString(sql[start : i+1])
				} else {
					b.WriteString(sql[start : i+1])
				}
				continue
			}
			i++
			var ident strings.Builder
			for i < len(sql) {
				if sql[i] == '"' {
					if i+1 < len(sql) && sql[i+1] == '"' {
						ident.WriteByte('"')
						i += 2
						continue
					}
					break
				}
				if sql[i] == '`' {
					ident.WriteString("``")
				} else {
					ident.WriteByte(sql[i])
				}
				i++
			}
			b.WriteByte('`')
			b.WriteString(ident.String())
			b.WriteByte('`')
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// SetSQLMode stores a normalized session SQL mode. TRADITIONAL expands to
// STRICT_TRANS_TABLES + STRICT_ALL_TABLES; flags are space/comma separated.
func (db *DB) SetSQLMode(mode string) {
	db.sqlModeSet = true
	parts := strings.FieldsFunc(mode, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' })
	seen := map[string]bool{}
	var out []string
	add := func(m string) {
		m = strings.ToUpper(strings.TrimSpace(m))
		if m == "" || seen[m] {
			return
		}
		seen[m] = true
		out = append(out, m)
	}
	for _, p := range parts {
		up := strings.ToUpper(strings.TrimSpace(p))
		if up == "" {
			continue
		}
		for _, ex := range sqlModeCompositeExpand(up) {
			add(ex)
		}
		add(up)
	}
	sort.SliceStable(out, func(i, j int) bool {
		ri, iok := sqlModeCanonicalRank[out[i]]
		rj, jok := sqlModeCanonicalRank[out[j]]
		if !iok {
			ri = 1000
		}
		if !jok {
			rj = 1000
		}
		return ri < rj
	})
	var bits uint64
	for _, name := range out {
		if bit, ok := sqlModeBitFor(name); ok {
			bits |= bit
		}
	}
	db.sqlMode = strings.Join(out, ",")
	db.sqlModeBits = bits
}

// sqlModeOrder matches MySQL 8's @@sql_mode output ordering.
var sqlModeOrder = []string{
	"REAL_AS_FLOAT", "PIPES_AS_CONCAT", "ANSI_QUOTES", "IGNORE_SPACE",
	"ONLY_FULL_GROUP_BY", "ANSI", "NO_UNSIGNED_SUBTRACTION", "NO_DIR_IN_CREATE",
	"NO_AUTO_VALUE_ON_ZERO", "ALLOW_INVALID_DATES", "NO_BACKSLASH_ESCAPES",
	"STRICT_TRANS_TABLES", "STRICT_ALL_TABLES", "NO_ZERO_IN_DATE", "NO_ZERO_DATE",
	"ERROR_FOR_DIVISION_BY_ZERO", "TRADITIONAL", "HIGH_NOT_PRECEDENCE",
	"NO_ENGINE_SUBSTITUTION", "PAD_CHAR_TO_FULL_LENGTH", "TIME_TRUNCATE_FRACTIONAL",
	"POSTGRESQL", "ORACLE", "MSSQL", "DB2", "MAXDB", "MYSQL323", "MYSQL40",
	"NO_FIELD_OPTIONS", "NO_KEY_OPTIONS", "NO_TABLE_OPTIONS", "NO_AUTO_CREATE_USER",
}

var sqlModeCanonicalRank = func() map[string]int {
	m := make(map[string]int, len(sqlModeOrder))
	for i, name := range sqlModeOrder {
		m[name] = i
	}
	return m
}()

// SQLMode returns the current session SQL mode string.
func (db *DB) SQLMode() string { return db.sqlMode }

// SetCollation sets the session connection collation name.
func (db *DB) SetCollation(c string) {
	norm, err := normalizeCollation(c)
	if err != nil {
		norm = "utf8mb4_general_ci"
	}
	db.collationConn = norm
}

// Collation returns the session connection collation name.
func (db *DB) Collation() string {
	if db.collationConn == "" {
		return "utf8mb4_general_ci"
	}
	return db.collationConn
}

func isShowWarningsSQL(sql string) bool {
	low := strings.ToLower(strings.TrimSpace(sql))
	return strings.HasPrefix(low, "show warnings") || strings.HasPrefix(low, "show errors") ||
		(strings.HasPrefix(low, "show count") && (strings.Contains(low, "warnings") || strings.Contains(low, "errors")))
}

func sqlModeBitFor(flag string) (uint64, bool) {
	switch flag {
	case "REAL_AS_FLOAT":
		return sqlModeBitRealAsFloat, true
	case "PIPES_AS_CONCAT":
		return sqlModeBitPipesAsConcat, true
	case "ANSI_QUOTES":
		return sqlModeBitAnsiQuotes, true
	case "IGNORE_SPACE":
		return sqlModeBitIgnoreSpace, true
	case "ONLY_FULL_GROUP_BY":
		return sqlModeBitOnlyFullGroupBy, true
	case "ANSI":
		return sqlModeBitAnsi, true
	case "NO_UNSIGNED_SUBTRACTION":
		return sqlModeBitNoUnsignedSub, true
	case "NO_DIR_IN_CREATE":
		return sqlModeBitNoDirInCreate, true
	case "NO_AUTO_VALUE_ON_ZERO":
		return sqlModeBitNoAutoValueOnZero, true
	case "ALLOW_INVALID_DATES":
		return sqlModeBitAllowInvalidDates, true
	case "NO_BACKSLASH_ESCAPES":
		return sqlModeBitNoBackslashEscapes, true
	case "STRICT_TRANS_TABLES":
		return sqlModeBitStrictTrans, true
	case "STRICT_ALL_TABLES":
		return sqlModeBitStrictAll, true
	case "NO_ZERO_IN_DATE":
		return sqlModeBitNoZeroInDate, true
	case "NO_ZERO_DATE":
		return sqlModeBitNoZeroDate, true
	case "ERROR_FOR_DIVISION_BY_ZERO":
		return sqlModeBitErrorDivZero, true
	case "TRADITIONAL":
		return sqlModeBitTraditional, true
	case "HIGH_NOT_PRECEDENCE":
		return sqlModeBitHighNot, true
	case "NO_ENGINE_SUBSTITUTION":
		return sqlModeBitNoEngineSub, true
	case "PAD_CHAR_TO_FULL_LENGTH":
		return sqlModeBitPadChar, true
	case "TIME_TRUNCATE_FRACTIONAL":
		return sqlModeBitTimeTruncateFrac, true
	}
	return 0, false
}

const (
	sqlModeBitRealAsFloat uint64 = 1 << iota
	sqlModeBitPipesAsConcat
	sqlModeBitAnsiQuotes
	sqlModeBitIgnoreSpace
	sqlModeBitOnlyFullGroupBy
	sqlModeBitAnsi
	sqlModeBitNoUnsignedSub
	sqlModeBitNoDirInCreate
	sqlModeBitNoAutoValueOnZero
	sqlModeBitAllowInvalidDates
	sqlModeBitNoBackslashEscapes
	sqlModeBitStrictTrans
	sqlModeBitStrictAll
	sqlModeBitNoZeroInDate
	sqlModeBitNoZeroDate
	sqlModeBitErrorDivZero
	sqlModeBitTraditional
	sqlModeBitHighNot
	sqlModeBitNoEngineSub
	sqlModeBitPadChar
	sqlModeBitTimeTruncateFrac
)

func (db *DB) sqlModeHas(flag string) bool {
	if bit, ok := sqlModeBitFor(flag); ok {
		if db.sqlModeBits&bit != 0 {
			return true
		}
		if db.sqlModeBits == 0 && db.sqlMode != "" {
			// Defensive fallback for DB values constructed before bits were
			// populated; never mutate the stored mode string.
			mode := db.sqlMode
			for len(mode) > 0 {
				i := strings.IndexAny(mode, ", \t")
				part := mode
				if i >= 0 {
					part = mode[:i]
					mode = mode[i+1:]
				} else {
					mode = ""
				}
				if strings.EqualFold(strings.TrimSpace(part), flag) {
					db.sqlModeBits = rebuildSQLModeBits(db.sqlMode)
					return true
				}
			}
			return false
		}
		return false
	}
	flag = strings.ToUpper(flag)
	for _, p := range strings.Split(db.SQLMode(), ",") {
		if strings.TrimSpace(p) == flag {
			return true
		}
	}
	return false
}

func rebuildSQLModeBits(mode string) uint64 {
	var bits uint64
	for len(mode) > 0 {
		i := strings.IndexAny(mode, ", \t")
		part := mode
		if i >= 0 {
			part = mode[:i]
			mode = mode[i+1:]
		} else {
			mode = ""
		}
		if bit, ok := sqlModeBitFor(strings.TrimSpace(part)); ok {
			bits |= bit
		}
	}
	return bits
}

func isAggregateFuncName(name string) bool {
	switch strings.ToUpper(name) {
	case "COUNT", "SUM", "AVG", "MIN", "MAX", "GROUP_CONCAT", "STD", "STDDEV", "VARIANCE", "BIT_AND", "BIT_OR", "BIT_XOR":
		return true
	}
	return false
}

// collectNonAggColumns returns column references that are evaluated per-row
// (not inside an aggregate call or subquery).
func collectNonAggColumns(e query.Expr, out *[]string) {
	if e == nil {
		return
	}
	switch x := e.(type) {
	case *query.ColumnRef:
		*out = append(*out, strings.ToLower(x.Name))
	case *query.FuncCall:
		if x.Over == nil && isAggregateFuncName(x.Name) {
			return
		}
		for _, a := range x.Args {
			collectNonAggColumns(a, out)
		}
		for _, o := range x.OrderBy {
			collectNonAggColumns(o.Expr, out)
		}
	case *query.UnaryExpr:
		collectNonAggColumns(x.X, out)
	case *query.BinaryExpr:
		collectNonAggColumns(x.Left, out)
		collectNonAggColumns(x.Right, out)
	case *query.BetweenExpr:
		collectNonAggColumns(x.X, out)
		collectNonAggColumns(x.Low, out)
		collectNonAggColumns(x.High, out)
	case *query.InExpr:
		collectNonAggColumns(x.X, out)
		for _, it := range x.List {
			collectNonAggColumns(it, out)
		}
	case *query.IsNullExpr:
		collectNonAggColumns(x.X, out)
	case *query.LikeExpr:
		collectNonAggColumns(x.X, out)
		collectNonAggColumns(x.Pattern, out)
	case *query.CaseExpr:
		collectNonAggColumns(x.Operand, out)
		for _, w := range x.Whens {
			collectNonAggColumns(w.Cond, out)
			collectNonAggColumns(w.Value, out)
		}
		collectNonAggColumns(x.Else, out)
	case *query.CastExpr:
		collectNonAggColumns(x.X, out)
	case *query.CollateExpr:
		collectNonAggColumns(x.X, out)
	case *query.RowExpr:
		for _, v := range x.Values {
			collectNonAggColumns(v, out)
		}
	case *query.TupleExpr:
		for _, v := range x.Values {
			collectNonAggColumns(v, out)
		}
	case *query.MatchExpr:
		collectNonAggColumns(x.Against, out)
	}
}

// enforceOnlyFullGroupBy validates a grouped SELECT when ONLY_FULL_GROUP_BY is
// enabled: every non-aggregated column reference in SELECT/HAVING must be in
// GROUP BY (or functionally covered by a selected GROUP BY expression).
func (ctx *evalCtx) enforceOnlyFullGroupBy(sel *query.Select) error {
	if ctx == nil || ctx.db == nil || !ctx.db.sqlModeHas("ONLY_FULL_GROUP_BY") || sel == nil {
		return nil
	}
	hasAgg := selHasAggregate(sel)
	if len(sel.GroupBy) == 0 && !hasAgg {
		return nil
	}
	groupCols := map[string]bool{}
	for _, g := range sel.GroupBy {
		if g.Column != "" {
			groupCols[strings.ToLower(g.Column)] = true
		}
		e := g.Expr
		if e == nil && g.Column != "" {
			e = &query.ColumnRef{Name: g.Column}
		}
		if ref, ok := e.(*query.ColumnRef); ok {
			groupCols[strings.ToLower(ref.Name)] = true
			if len(ref.Qualifiers) == 0 {
				if aliasExpr, ok := selectAliasExpr(sel, ref.Name); ok && !exprHasAggregate(aliasExpr) {
					var refs []string
					collectNonAggColumns(aliasExpr, &refs)
					for _, r := range refs {
						groupCols[r] = true
					}
				}
			}
		}
	}
	for _, it := range sel.Items {
		if it.Star || it.Expr == nil {
			continue
		}
		var refs []string
		collectNonAggColumns(it.Expr, &refs)
		for _, r := range refs {
			if !groupCols[r] {
				return fmt.Errorf("Expression of SELECT list is not in GROUP BY clause and contains nonaggregated column '%s'", r)
			}
		}
	}
	if sel.Having != nil {
		var refs []string
		collectNonAggColumns(sel.Having, &refs)
		// Aliases in HAVING referring to selected aggregates are allowed; an
		// alias matching a select item name is accepted.
		aliases := map[string]bool{}
		for _, it := range sel.Items {
			if it.HasAlias {
				aliases[strings.ToLower(it.Alias)] = true
			}
		}
		for _, r := range refs {
			if !groupCols[r] && !aliases[r] {
				// If identifier is not a table column (aggregate alias), allow.
				if ctx.db != nil && len(refs) > 0 {
					// checked against select aliases above
					return fmt.Errorf("Expression of HAVING clause is not in GROUP BY clause and contains nonaggregated column '%s'", r)
				}
			}
		}
	}
	return nil
}
