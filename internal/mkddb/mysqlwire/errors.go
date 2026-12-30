package mysqlwire

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"world.local/playground/internal/mkddb"
	"world.local/playground/internal/mkddb/query"
)

// classifyWireError maps engine errors onto the closest MySQL server error code
// and SQLSTATE.
func classifyWireError(err error) (uint16, string) {
	if err == nil {
		return 1105, "HY000"
	}
	var coder interface{ MySQLCode() int }
	if errors.As(err, &coder) {
		code := uint16(coder.MySQLCode())
		state := "HY000"
		var sc interface{ MySQLState() string }
		if errors.As(err, &sc) {
			if s := sc.MySQLState(); len(s) == 5 {
				state = s
			}
		}
		if state == "HY000" {
			state = wireStateForCode(code)
		}
		return code, state
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return 3024, "HY000"
	}
	if errors.Is(err, mkddb.ErrDeadlock) {
		return 1213, "40001"
	}
	if errors.Is(err, mkddb.ErrLockWaitTimeout) {
		return 1205, "HY000"
	}
	var synErr *query.SyntaxError
	if errors.As(err, &synErr) {
		return 1064, "42000"
	}
	low := strings.ToLower(err.Error())
	switch {
	case strings.Contains(low, "unknown system variable"):
		return 1193, "HY000"
	case strings.Contains(low, "invalid json text"):
		if strings.Contains(low, "in argument") {
			return 3141, "22032"
		}
		return 3140, "22032"
	case strings.Contains(low, "invalid json path"):
		return 3143, "42000"
	case strings.Contains(low, "invalid default value"):
		return 1067, "42000"
	case (strings.Contains(low, "can't specify target table") || strings.Contains(low, "cannot specify target table")) && strings.Contains(low, "from clause"):
		return 1093, "HY000"
	case strings.Contains(low, "number of partitions") && strings.Contains(low, "not an allowed value"):
		return 1504, "HY000"
	case strings.Contains(low, "truncated incorrect"):
		return 1292, "22007"
	case strings.Contains(low, "cannot add or update a child row"):
		return 1452, "23000"
	case strings.Contains(low, "cannot delete or update a parent row"):
		return 1451, "23000"
	case strings.Contains(low, "no database selected"):
		return 1046, "3D000"
	case strings.Contains(low, "database exists"):
		return 1007, "HY000"
	case strings.Contains(low, "database") && strings.Contains(low, "doesn't exist") && strings.Contains(low, "drop"):
		return 1008, "HY000"
	case strings.Contains(low, "multiple primary key"):
		return 1068, "42000"
	case strings.Contains(low, "key column") && strings.Contains(low, "doesn't exist"):
		return 1072, "42000"
	case strings.Contains(low, "incorrect table definition") || (strings.Contains(low, "auto column") && strings.Contains(low, "key")):
		return 1075, "42000"
	case strings.Contains(low, "can't drop") || strings.Contains(low, "cannot drop"):
		return 1091, "42000"
	case strings.Contains(low, "column") && strings.Contains(low, "specified twice"):
		return 1110, "42000"
	case strings.Contains(low, "unknown storage engine"):
		return 1286, "42000"
	case strings.Contains(low, "tablespace") && strings.Contains(low, "does not exist"):
		return 3118, "HY000"
	case strings.Contains(low, "tablespace") && strings.Contains(low, "exists"):
		return 1813, "HY000"
	case strings.Contains(low, "tablespace") && strings.Contains(low, "not empty"):
		return 3120, "HY000"
	case strings.Contains(low, "savepoint") && strings.Contains(low, "does not exist"):
		return 1305, "42000"
	case strings.Contains(low, "unknown prepared statement handler") || strings.Contains(low, "unknown statement handler"):
		return 1243, "HY000"
	case strings.Contains(low, "access denied"):
		return 1045, "28000"
	case strings.Contains(low, "is not in group by"):
		return 1055, "42000"
	case strings.Contains(low, "command denied to user"):
		return 1142, "42000"
	case strings.Contains(low, "need (at least one of)"):
		return 1044, "42000"
	case strings.Contains(low, "deadlock"):
		return 1213, "40001"
	case strings.Contains(low, "lock wait timeout"):
		return 1205, "HY000"
	case strings.Contains(low, "subquery returns more than 1 row"):
		return 1242, "21000"
	case strings.Contains(low, "operand should contain 1 column") || strings.Contains(low, "more than 1 column"):
		return 1241, "21000"
	case (strings.Contains(low, "table") && (strings.Contains(low, "does not exist") || strings.Contains(low, "doesn't exist"))) || strings.Contains(low, "unknown table"):
		return 1146, "42S02"
	case strings.Contains(low, "table") && strings.Contains(low, "already exists"):
		return 1050, "42S01"
	case strings.Contains(low, "duplicate column"):
		return 1060, "42S21"
	case strings.Contains(low, "duplicate index name") || strings.Contains(low, "duplicate key name"):
		return 1061, "42000"
	case strings.Contains(low, "duplicate key") || strings.Contains(low, "duplicate primary key") || strings.Contains(low, "duplicate entry") || strings.Contains(low, "duplicate assignment"):
		return 1062, "23000"
	case strings.Contains(low, "is ambiguous") || strings.Contains(low, "ambiguous column"):
		return 1052, "23000"
	case strings.Contains(low, "unknown order by column") || strings.Contains(low, "unknown group by column"):
		return 1054, "42S22"
	case strings.Contains(low, "unknown column") || (strings.Contains(low, "column reference") && strings.Contains(low, "not allowed")) || strings.Contains(low, "does not exist in table"):
		return 1054, "42S22"
	case strings.Contains(low, "is not null") || strings.Contains(low, "cannot be null"):
		return 1048, "23000"
	case strings.Contains(low, "check constraint"):
		return 3819, "HY000"
	case strings.Contains(low, "foreign key") && (strings.Contains(low, "prevents deleting") || strings.Contains(low, "prevents updating") || strings.Contains(low, "referenced row")):
		return 1451, "23000"
	case strings.Contains(low, "foreign key") && (strings.Contains(low, "constraint failed") || strings.Contains(low, "missing table") || strings.Contains(low, "references missing") || strings.Contains(low, "column count mismatch")):
		return 1452, "23000"
	case strings.Contains(low, "column count") || (strings.Contains(low, "count") && strings.Contains(low, "does not match")) ||
		(strings.Contains(low, "values but") && strings.Contains(low, "columns")):
		return 1136, "21S01"
	case strings.Contains(low, "out of range") || strings.Contains(low, "overflow") || strings.Contains(low, "would overflow"):
		return 1264, "22003"
	case strings.Contains(low, "exceeds") && (strings.Contains(low, "slot") || strings.Contains(low, "width") || strings.Contains(low, "fixed") || strings.Contains(low, "length")):
		return 1406, "22001"
	case strings.Contains(low, "fixed-width") || strings.Contains(low, "fixed slot width"):
		return 1406, "22001"
	case strings.Contains(low, "division by zero"):
		return 1365, "22012"
	case strings.Contains(low, "unknown database"):
		return 1049, "42000"
	case strings.Contains(low, "missing bind parameter"):
		return 1210, "HY000"
	case strings.Contains(low, "not supported") || strings.Contains(low, "unsupported"):
		return 1235, "42000"
	case strings.Contains(low, "no default value") || (strings.Contains(low, "default") && strings.Contains(low, "not available")):
		return 1364, "HY000"
	case strings.Contains(low, "incorrect") && (strings.Contains(low, "integer") || strings.Contains(low, "value")):
		return 1366, "HY000"
	case strings.Contains(low, "line ") && (strings.Contains(low, "near") || strings.Contains(low, "unexpected") || strings.Contains(low, "empty sql")):
		return 1064, "42000"
	default:
		return 1105, "HY000"
	}
}

func wireStateForCode(code uint16) string {
	switch code {
	case 1045, 1251:
		return "28000"
	case 1048, 1052, 1062, 1451, 1452:
		return "23000"
	case 1007, 1008, 1044, 1049, 1055, 1061, 1064, 1067, 1072, 1075, 1091, 1094, 1110, 1115, 1142, 1193, 1231, 1243, 1253, 1305, 1524, 3143:
		return "42000"
	case 1046:
		return "3D000"
	case 1050:
		return "42S01"
	case 1051:
		return "42S02"
	case 1054:
		return "42S22"
	case 1060:
		return "42S21"
	case 1136:
		return "21S01"
	case 1146:
		return "42S02"
	case 1213:
		return "40001"
	case 1264, 1690:
		return "22003"
	case 1370, 1227, 1235, 1583, 3632:
		return "42000"
	case 1286, 1813, 3118, 3120, 3099, 3101, 3104, 3105, 3106, 3159:
		return "HY000"
	case 1406:
		return "22001"
	case 1416:
		return "22003"
	case 3037:
		return "22023"
	case 3516:
		return "22S01"
	case 3726:
		return "22S00"
	case 3140, 3141:
		return "22032"
	case 1292:
		return "22007"
	case 1366:
		return "HY000"
	case 1365:
		return "22012"
	case 1265:
		return "01000"
	case 1329:
		return "02000"
	case 1644:
		return "45000"
	default:
		return "HY000"
	}
}

var (
	reParserErrLine  = regexp.MustCompile(`(?i)line\s+(\d+)\s+near\s+"([^"]*)"`)
	reParserErrLine2 = regexp.MustCompile(`(?i)line\s+(\d+)\s*[:\-]\s*(.*)`)
	reQuotedIdent    = regexp.MustCompile(`(?:"([^"]+)"|'([^']+)'|` + "`([^`]+)`" + `|([A-Za-z0-9_$@.:]+))`)
)

func firstIdentAfter(s, marker string) string {
	idx := strings.Index(strings.ToLower(s), strings.ToLower(marker))
	if idx < 0 {
		return ""
	}
	rest := s[idx+len(marker):]
	m := reQuotedIdent.FindStringSubmatch(rest)
	if m == nil {
		return ""
	}
	for _, g := range m[1:] {
		if g != "" {
			return g
		}
	}
	return ""
}

func stripDBPrefix(name string) string {
	name = strings.Trim(name, "`")
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		return name[i+1:]
	}
	return name
}

func columnClauseContext(sql, col string) string {
	low := strings.ToLower(sql)
	marker := strings.ToLower(col)
	pos := -1
	if marker != "" {
		if idx := strings.Index(low, marker); idx >= 0 {
			pos = idx
		}
	}
	best := -1
	clause := "field list"
	search := func(needle, name string) {
		from := 0
		for {
			i := strings.Index(low[from:], needle)
			if i < 0 {
				break
			}
			abs := from + i
			if (pos < 0 || abs < pos) && abs > best {
				best = abs
				clause = name
			}
			from = abs + len(needle)
		}
	}
	search(" where ", "where clause")
	search(" order by ", "order clause")
	search(" group by ", "group statement")
	search(" having ", "having clause")
	search(" on ", "on clause")
	search(" using ", "on clause")
	return clause
}

func canonicalSyntaxErrorMessage(err error, sql string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if strings.HasPrefix(msg, "You have an error in your SQL syntax") {
		return msg
	}
	line := 1
	near := ""
	var synErr *query.SyntaxError
	if errors.As(err, &synErr) {
		line = synErr.Line
		if line <= 0 {
			line = 1
		}
		if synErr.Offset >= 0 && synErr.Offset <= len(sql) {
			near = sql[synErr.Offset:]
			if len(near) > 80 {
				near = near[:80]
			}
		} else {
			near = strings.TrimSpace(synErr.Near)
		}
		if near == "" || strings.EqualFold(strings.TrimSpace(near), "EOF") {
			near = ""
		}
		return fmt.Sprintf("You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near '%s' at line %d", near, line)
	}
	if m := reParserErrLine.FindStringSubmatch(msg); m != nil {
		fmt.Sscanf(m[1], "%d", &line)
		near = m[2]
	} else if m := reParserErrLine2.FindStringSubmatch(msg); m != nil {
		fmt.Sscanf(m[1], "%d", &line)
		near = ""
	} else {
		near = strings.TrimSpace(sql)
	}
	if strings.EqualFold(strings.TrimSpace(near), "EOF") {
		near = ""
	}
	if near != "" && sql != "" {
		// MySQL reports the remainder of the statement starting at the error
		// token (up to ~80 characters) rather than only the token itself.
		lines := strings.Split(sql, "\n")
		searchFrom := ""
		if line > 0 && line <= len(lines) {
			searchFrom = lines[line-1]
		}
		needle := near
		idx := -1
		if searchFrom != "" {
			idx = strings.Index(searchFrom, needle)
		}
		if idx < 0 {
			idx = strings.Index(sql, needle)
		}
		if idx >= 0 {
			rest := sql[idx:]
			if len(rest) > 80 {
				rest = rest[:80]
			}
			near = rest
		}
	}
	return fmt.Sprintf("You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near '%s' at line %d", near, line)
}

// canonicalWireErrorMessage rewrites engine diagnostics into MySQL's canonical
// message text for the mapped error code.
func canonicalWireErrorMessage(err error, code uint16, currentDB, sql string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	rowNum := 1
	if m := regexp.MustCompile(`^row (\d+): `).FindStringSubmatch(msg); m != nil {
		fmt.Sscanf(m[1], "%d", &rowNum)
		msg = msg[len(m[0]):]
	}
	switch code {
	case 1062:
		if strings.HasPrefix(msg, "Duplicate entry '") {
			return msg
		}
		if m := regexp.MustCompile(`(?i)duplicate primary key(?: id)?\s+([^\s]+)`).FindStringSubmatch(msg); m != nil {
			return fmt.Sprintf("Duplicate entry '%s' for key '%s.PRIMARY'", strings.Trim(m[1], "`'\""), guessTableFromMessage(msg))
		}
		if m := regexp.MustCompile(`(?i)duplicate key for unique column\s+([^\s]+)`).FindStringSubmatch(msg); m != nil {
			return fmt.Sprintf("Duplicate entry '' for key '%s.%s'", guessTableFromMessage(msg), strings.Trim(m[1], "`'\""))
		}
		return msg
	case 3819:
		if strings.HasPrefix(msg, "Check constraint '") {
			return msg
		}
		if idx := strings.Index(strings.ToLower(msg), "check constraint failed: "); idx >= 0 {
			expr := msg[idx+len("check constraint failed: "):]
			return fmt.Sprintf("Check constraint '%s' is violated.", strings.Map(func(r rune) rune {
				if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
					return r
				}
				return '_'
			}, expr))
		}
		return msg
	case 1048:
		if strings.HasPrefix(msg, "Column '") && strings.HasSuffix(msg, "cannot be null") {
			return msg
		}
		col := firstIdentAfter(msg, "primary key ")
		if col == "" {
			col = firstIdentAfter(msg, "column ")
		}
		if col != "" {
			return fmt.Sprintf("Column '%s' cannot be null", stripDBPrefix(col))
		}
		return msg
	case 1049:
		if strings.HasPrefix(msg, "Unknown database '") {
			return msg
		}
		db := firstIdentAfter(msg, "unknown database")
		if db != "" {
			return fmt.Sprintf("Unknown database '%s'", strings.Trim(db, "`'\"."))
		}
		return msg
	case 1050:
		if strings.HasPrefix(msg, "Table '") && strings.HasSuffix(msg, "already exists") {
			return msg
		}
		name := firstIdentAfter(msg, "table ")
		if name == "" {
			name = firstIdentAfter(msg, "already exists")
		}
		name = stripDBPrefix(name)
		if name != "" {
			return fmt.Sprintf("Table '%s' already exists", name)
		}
		return msg
	case 1052:
		if strings.HasPrefix(msg, "Column '") && strings.HasSuffix(msg, "is ambiguous") {
			return msg
		}
		col := firstIdentAfter(msg, "column reference ")
		if col == "" {
			col = firstIdentAfter(msg, "ambiguous ")
		}
		if col == "" {
			if m := regexp.MustCompile(`(?i)column\s+["'\x60]?([A-Za-z0-9_$]+)["'\x60]?\s+is ambiguous`).FindStringSubmatch(msg); m != nil {
				col = m[1]
			}
		}
		if col != "" {
			col = stripDBPrefix(col)
			return fmt.Sprintf("Column '%s' in %s is ambiguous", col, columnClauseContext(sql, col))
		}
		return msg
	case 1051:
		if strings.HasPrefix(msg, "Unknown table '") {
			name := msg[len("Unknown table '"):]
			if i := strings.IndexByte(name, '\''); i >= 0 {
				name = name[:i]
			}
			if currentDB != "" {
				name = currentDB + "." + stripDBPrefix(name)
			}
			return fmt.Sprintf("Unknown table '%s'", name)
		}
		tbl := stripDBPrefix(firstIdentAfter(msg, "table "))
		if tbl != "" {
			if currentDB != "" {
				tbl = currentDB + "." + tbl
			}
			return fmt.Sprintf("Unknown table '%s'", tbl)
		}
		return msg
	case 1054:
		if strings.HasPrefix(msg, "Unknown column '") {
			return msg
		}
		col := ""
		clause := ""
		if m := regexp.MustCompile(`(?i)unknown\s+(order\s+by|group\s+by)\s+column\s+["'\x60]?([^"'\x60\s,]+)`).FindStringSubmatch(msg); m != nil {
			col = m[2]
			if strings.Contains(strings.ToLower(m[1]), "order") {
				clause = "order clause"
			} else {
				clause = "group statement"
			}
		}
		if col == "" {
			if m := regexp.MustCompile(`(?i)unknown column\s+["'\x60]?([^"'\x60\s,]+)`).FindStringSubmatch(msg); m != nil {
				col = m[1]
			} else if m := regexp.MustCompile(`(?i)column reference\s+["'\x60]?([^"'\x60\s,]+)`).FindStringSubmatch(msg); m != nil {
				col = m[1]
			} else if m := regexp.MustCompile(`(?i)column\s+["'\x60]?([^"'\x60\s,]+)\s+does not exist`).FindStringSubmatch(msg); m != nil {
				col = m[1]
			}
		}
		if col != "" {
			// MySQL preserves table/alias/database qualifiers in unknown-column
			// diagnostics (e.g. 'Unknown column 'a.id' in 'where clause'').
			col = strings.Trim(col, ".,;")
			if clause == "" {
				clause = columnClauseContext(sql, col)
			}
			return fmt.Sprintf("Unknown column '%s' in '%s'", col, clause)
		}
		return msg
	case 1060:
		if strings.HasPrefix(msg, "Duplicate column name '") {
			return msg
		}
		col := firstIdentAfter(msg, "duplicate column name")
		if col == "" {
			col = firstIdentAfter(msg, "duplicate column")
		}
		if col != "" {
			return fmt.Sprintf("Duplicate column name '%s'", stripDBPrefix(col))
		}
		return msg
	case 1061:
		if strings.HasPrefix(msg, "Duplicate key name '") {
			return msg
		}
		name := firstIdentAfter(msg, "duplicate index name")
		if name == "" {
			name = firstIdentAfter(msg, "duplicate key name")
		}
		if name != "" {
			return fmt.Sprintf("Duplicate key name '%s'", stripDBPrefix(name))
		}
		return msg
	case 1064:
		return canonicalSyntaxErrorMessage(err, sql)
	case 1136:
		if strings.HasPrefix(msg, "Column count doesn't match") {
			return msg
		}
		row := 1
		if m := regexp.MustCompile(`(?i)\brow\s+(\d+)`).FindStringSubmatch(msg); m != nil {
			fmt.Sscanf(m[1], "%d", &row)
		}
		return fmt.Sprintf("Column count doesn't match value count at row %d", row)
	case 1146:
		if strings.HasPrefix(msg, "Table '") && strings.Contains(msg, "doesn't exist") {
			return msg
		}
		name := firstIdentAfter(msg, "no such table:")
		if name == "" {
			name = firstIdentAfter(msg, "table ")
		}
		if name == "" {
			name = firstIdentAfter(msg, "from ")
		}
		if name != "" {
			name = strings.Trim(name, ".,;`'\"")
			if !strings.Contains(name, ".") {
				if currentDB != "" {
					name = currentDB + "." + name
				}
			}
			return fmt.Sprintf("Table '%s' doesn't exist", name)
		}
		return msg
	case 1364:
		if strings.HasPrefix(msg, "Field '") && strings.HasSuffix(msg, "doesn't have a default value") {
			return msg
		}
		col := ""
		if m := regexp.MustCompile(`(?i)(?:column|field)\s+["'\x60]?([A-Za-z0-9_$]+)["'\x60]?`).FindStringSubmatch(msg); m != nil {
			col = m[1]
		}
		if col != "" {
			return fmt.Sprintf("Field '%s' doesn't have a default value", stripDBPrefix(col))
		}
		return msg
	case 1365:
		return "Division by 0"
	case 1406:
		if strings.HasPrefix(msg, "Data too long for column '") {
			return msg
		}
		if m := regexp.MustCompile(`(?i)column\s+["'\x60]?([^"'\x60\s:]+)["'\x60]?:\s*value length \d+ exceeds`).FindStringSubmatch(msg); m != nil {
			return fmt.Sprintf("Data too long for column '%s' at row %d", m[1], rowNum)
		}
		return msg
	case 1451, 1452:
		if currentDB != "" {
			re := regexp.MustCompile("fails \\(`[^`]+`")
			msg = re.ReplaceAllString(msg, "fails (`"+currentDB+"`")
		}
		return msg
	case 1007:
		if strings.HasPrefix(msg, "Can't create database '") {
			return msg
		}
		name := extractDatabaseNameFromError(msg)
		if name == "" {
			name = currentDB
		}
		return fmt.Sprintf("Can't create database '%s'; database exists", name)
	case 1008:
		if strings.HasPrefix(msg, "Can't drop database '") {
			return msg
		}
		name := extractDatabaseNameFromError(msg)
		if name == "" {
			name = currentDB
		}
		return fmt.Sprintf("Can't drop database '%s'; database doesn't exist", name)
	case 1046:
		return "No database selected"
	case 1068:
		return "Multiple primary key defined"
	case 1072:
		if strings.HasPrefix(msg, "Key column '") {
			return msg
		}
		col := firstIdentAfter(msg, "key column")
		if col == "" {
			col = firstIdentAfter(msg, "column ")
		}
		if col == "" {
			return msg
		}
		col = stripDBPrefix(strings.Trim(col, "`'\""))
		return fmt.Sprintf("Key column '%s' doesn't exist in table", col)
	case 1075:
		if strings.HasPrefix(msg, "Incorrect table definition") {
			return msg
		}
		return "Incorrect table definition; there can be only one auto column and it must be defined as a key"
	case 1091:
		if strings.HasPrefix(msg, "Can't DROP '") {
			return msg
		}
		name := firstIdentAfter(msg, "can't drop")
		if name == "" {
			name = firstIdentAfter(msg, "cannot drop")
		}
		if name == "" {
			name = firstIdentAfter(msg, "column ")
		}
		if name == "" {
			name = firstIdentAfter(msg, "key ")
		}
		name = stripDBPrefix(strings.Trim(name, "`'\""))
		if name == "" {
			return msg
		}
		return fmt.Sprintf("Can't DROP '%s'; check that column/key exists", name)
	case 1110:
		if strings.HasPrefix(msg, "Column '") && strings.HasSuffix(msg, "specified twice") {
			return msg
		}
		col := firstIdentAfter(msg, "column ")
		if col == "" {
			col = firstIdentAfter(msg, "specified twice")
		}
		if col == "" {
			return msg
		}
		return fmt.Sprintf("Column '%s' specified twice", stripDBPrefix(strings.Trim(col, "`'\"")))
	case 1193:
		if strings.HasPrefix(msg, "Unknown system variable '") {
			return msg
		}
		name := firstIdentAfter(msg, "unknown system variable")
		if name == "" {
			name = firstIdentAfter(msg, "variable ")
		}
		if name == "" {
			return msg
		}
		return fmt.Sprintf("Unknown system variable '%s'", strings.Trim(name, "`'\""))
	case 1231:
		if strings.HasPrefix(msg, "Variable '") {
			return msg
		}
		name := firstIdentAfter(msg, "variable ")
		if name == "" {
			return msg
		}
		return fmt.Sprintf("Variable '%s' can't be set to the value of '%s'", strings.Trim(name, "`'\""), strings.TrimSpace(sql))
	case 1242:
		if strings.HasPrefix(msg, "Subquery returns more than 1 row") {
			return msg
		}
		return "Subquery returns more than 1 row"
	case 1305:
		if strings.HasPrefix(msg, "SAVEPOINT ") && strings.Contains(msg, "does not exist") {
			return msg
		}
		name := firstIdentAfter(msg, "savepoint ")
		if name == "" {
			return msg
		}
		return fmt.Sprintf("SAVEPOINT %s does not exist", strings.Trim(name, "`'\"\"."))
	case 1286:
		if strings.HasPrefix(msg, "Unknown storage engine '") {
			return msg
		}
		eng := firstIdentAfter(msg, "unknown storage engine")
		if eng == "" {
			eng = firstIdentAfter(msg, "engine")
		}
		if eng == "" {
			return msg
		}
		return fmt.Sprintf("Unknown storage engine '%s'", strings.Trim(eng, "`'\""))
	case 1264, 1690:
		if strings.HasPrefix(msg, "Out of range value") {
			return msg
		}
		return msg
	case 1067:
		if strings.HasPrefix(msg, "Invalid default value for '") {
			return msg
		}
		if m := regexp.MustCompile(`(?i)invalid default value for\s+["'\x60]?([^"'\x60\s]+)`).FindStringSubmatch(msg); m != nil {
			return fmt.Sprintf("Invalid default value for '%s'", strings.Trim(m[1], "`'\""))
		}
		return msg
	case 1093:
		if strings.HasPrefix(msg, "You can't specify target table '") {
			return msg
		}
		tbl := firstIdentAfter(msg, "target table")
		if tbl == "" {
			tbl = firstIdentAfter(msg, "table")
		}
		if tbl != "" {
			return fmt.Sprintf("You can't specify target table '%s' for update in FROM clause", strings.Trim(tbl, "`'\"."))
		}
		return msg
	case 3141:
		if strings.HasPrefix(msg, "Invalid JSON text in argument ") {
			return msg
		}
		return msg
	case 3143:
		if strings.HasPrefix(msg, "Invalid JSON path expression.") {
			return msg
		}
		return msg
	case 1504:
		if strings.HasPrefix(msg, "Number of partitions") {
			return msg
		}
		return msg
	case 1292:
		if strings.HasPrefix(msg, "Truncated incorrect ") {
			return msg
		}
		return msg
	}
	return msg
}

func extractDatabaseNameFromError(msg string) string {
	if m := regexp.MustCompile(`(?i)database\s+['"\x60]([^'"\x60]+)['"\x60]`).FindStringSubmatch(msg); m != nil {
		return m[1]
	}
	if m := regexp.MustCompile(`(?i)database\s+([A-Za-z0-9_$-]+)`).FindStringSubmatch(msg); m != nil {
		v := m[1]
		switch strings.ToLower(v) {
		case "exists", "doesn't", "doesnt", "does", "not", "drop", "create":
			return ""
		}
		return v
	}
	return ""
}

func guessTableFromMessage(msg string) string {
	low := strings.ToLower(msg)
	if idx := strings.Index(low, "table "); idx >= 0 {
		rest := msg[idx+len("table "):]
		m := reQuotedIdent.FindStringSubmatch(rest)
		if m != nil {
			for _, g := range m[1:] {
				if g != "" {
					return stripDBPrefix(g)
				}
			}
		}
	}
	return ""
}

func wireErrorDetails(err error, currentDB, sql string) (uint16, string, string) {
	code, state := classifyWireError(err)
	msg := canonicalWireErrorMessage(err, code, currentDB, sql)
	return code, state, msg
}
