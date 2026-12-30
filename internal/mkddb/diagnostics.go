package mkddb

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// diagCondition is one condition in a MySQL diagnostics area (warning, error,
// or user SIGNAL condition).
type diagCondition struct {
	Number         int
	SQLState       string
	ErrNo          int
	MessageText    string
	SchemaName     string
	TableName      string
	ColumnName     string
	ConstraintName string
	CursorName     string
	ClassOrigin    string
	SubclassOrigin string
}

type diagArea struct {
	conditions []diagCondition
	rowCount   int64
	statement  string
}

func warningCondition(w Warning) diagCondition {
	state := mysqlStateForCode(w.Code)
	if strings.EqualFold(w.Level, "Warning") && w.Code != 1265 && w.Code != 1406 {
		if state == "HY000" {
			state = "01000"
		}
	}
	if w.Code == 1265 {
		state = "01000"
	}
	return diagCondition{SQLState: state, ErrNo: w.Code, MessageText: w.Message}
}

func conditionFromError(err error) diagCondition {
	if err == nil {
		return diagCondition{SQLState: "00000"}
	}
	var diag *mysqlDiagnosticError
	if errors.As(err, &diag) {
		return diagCondition{SQLState: diag.MySQLState(), ErrNo: diag.code, MessageText: diag.message}
	}
	low := strings.ToLower(err.Error())
	switch {
	case strings.Contains(low, "wkb value is a geometry") || strings.Contains(low, "wkt value is a geometry"):
		return diagCondition{SQLState: "22S01", ErrNo: 3516, MessageText: err.Error()}
	case strings.Contains(low, "invalid gis data"):
		return diagCondition{SQLState: "22023", ErrNo: 3037, MessageText: err.Error()}
	case strings.Contains(low, "unknown system variable"):
		return diagCondition{SQLState: "HY000", ErrNo: 1193, MessageText: err.Error()}
	case strings.Contains(low, "access denied for user"):
		return diagCondition{SQLState: "28000", ErrNo: 1045, MessageText: err.Error()}
	case strings.Contains(low, "no database selected"):
		return diagCondition{SQLState: "3D000", ErrNo: 1046, MessageText: err.Error()}
	case strings.Contains(low, "unknown database"):
		return diagCondition{SQLState: "42000", ErrNo: 1049, MessageText: err.Error()}
	case strings.Contains(low, "is not in group by"):
		return diagCondition{SQLState: "42000", ErrNo: 1055, MessageText: err.Error()}
	case strings.Contains(low, "data too long"):
		return diagCondition{SQLState: "22001", ErrNo: 1406, MessageText: err.Error()}
	case strings.Contains(low, "unknown or incorrect time zone"):
		return diagCondition{SQLState: "HY000", ErrNo: 1298, MessageText: err.Error()}
	case strings.Contains(low, "maximum statement execution time") || strings.Contains(low, "query execution was interrupted"):
		return diagCondition{SQLState: "HY000", ErrNo: 3024, MessageText: err.Error()}
	case strings.Contains(low, "execute command denied to user"):
		return diagCondition{SQLState: "42000", ErrNo: 1370, MessageText: err.Error()}
	case strings.Contains(low, "the user specified as a definer") && strings.Contains(low, "does not exist"):
		return diagCondition{SQLState: "HY000", ErrNo: 1449, MessageText: err.Error()}
	case strings.Contains(low, "resource group") && strings.Contains(low, "does not exist"):
		return diagCondition{SQLState: "HY000", ErrNo: 3651, MessageText: err.Error()}
	case strings.Contains(low, "resource group") && strings.Contains(low, "exists"):
		return diagCondition{SQLState: "HY000", ErrNo: 3650, MessageText: err.Error()}
	case strings.Contains(low, "invalid cpu id"):
		return diagCondition{SQLState: "HY000", ErrNo: 3652, MessageText: err.Error()}
	case strings.Contains(low, "invalid thread priority"):
		return diagCondition{SQLState: "HY000", ErrNo: 3653, MessageText: err.Error()}
	case strings.Contains(low, "unknown table"):
		return diagCondition{SQLState: "42S02", ErrNo: 1051, MessageText: err.Error()}
	case errors.Is(err, errRoutineNotFound) || strings.Contains(low, "not found") || strings.Contains(low, "no data"):
		return diagCondition{SQLState: "02000", ErrNo: 1329, MessageText: err.Error()}
	case strings.Contains(low, "duplicate key") || strings.Contains(low, "duplicate entry"):
		return diagCondition{SQLState: "23000", ErrNo: 1062, MessageText: err.Error()}
	case strings.Contains(low, "foreign key") && strings.Contains(low, "prevents"):
		return diagCondition{SQLState: "23000", ErrNo: 1451, MessageText: err.Error()}
	case strings.Contains(low, "foreign key"):
		return diagCondition{SQLState: "23000", ErrNo: 1452, MessageText: err.Error()}
	case strings.Contains(low, "is not null") || strings.Contains(low, "cannot be null"):
		return diagCondition{SQLState: "23000", ErrNo: 1048, MessageText: err.Error()}
	case strings.Contains(low, "division by zero"):
		return diagCondition{SQLState: "22012", ErrNo: 1365, MessageText: err.Error()}
	case strings.Contains(low, "does not exist") || strings.Contains(low, "doesn't exist"):
		return diagCondition{SQLState: "42S02", ErrNo: 1146, MessageText: err.Error()}
	case strings.Contains(low, "unknown column"):
		return diagCondition{SQLState: "42S22", ErrNo: 1054, MessageText: err.Error()}
	case strings.Contains(low, "out of range") || strings.Contains(low, "overflow"):
		return diagCondition{SQLState: "22003", ErrNo: 1264, MessageText: err.Error()}
	}
	return diagCondition{SQLState: "HY000", ErrNo: 1105, MessageText: err.Error()}
}

func (db *DB) recordDiagSuccess(stmt string, rowCount int64) {
	if db == nil {
		return
	}
	db.warnMu.Lock()
	defer db.warnMu.Unlock()
	area := diagArea{rowCount: rowCount, statement: stmt}
	for _, w := range db.warnings {
		area.conditions = append(area.conditions, warningCondition(w))
	}
	for i := range area.conditions {
		area.conditions[i].Number = i + 1
	}
	db.diagCurrent = area
}

func (db *DB) recordDiagError(stmt string, err error) {
	if db == nil || err == nil {
		return
	}
	cond := conditionFromError(err)
	cond.Number = 1
	db.warnMu.Lock()
	db.diagCurrent = diagArea{conditions: []diagCondition{cond}, rowCount: -1, statement: stmt}
	db.warnMu.Unlock()
}

func (db *DB) pushDiagStack() {
	if db == nil {
		return
	}
	db.warnMu.Lock()
	db.diagStack = append(db.diagStack, db.diagCurrent)
	db.diagCurrent = diagArea{rowCount: -1}
	db.warnMu.Unlock()
}

func (db *DB) popDiagStack() {
	if db == nil {
		return
	}
	db.warnMu.Lock()
	if n := len(db.diagStack); n > 0 {
		db.diagStack = db.diagStack[:n-1]
	}
	db.warnMu.Unlock()
}

func (db *DB) stackedDiagArea() diagArea {
	if db == nil {
		return diagArea{}
	}
	db.warnMu.Lock()
	defer db.warnMu.Unlock()
	if n := len(db.diagStack); n > 0 {
		return db.diagStack[n-1]
	}
	return diagArea{}
}

func (db *DB) currentDiagArea() diagArea {
	if db == nil {
		return diagArea{}
	}
	db.warnMu.Lock()
	defer db.warnMu.Unlock()
	return db.diagCurrent
}

func (re *routineExec) assignDiagTarget(target string, val any) {
	t := strings.TrimSpace(target)
	if strings.HasPrefix(t, "@") {
		name := strings.ToLower(strings.Trim(t[1:], "` "))
		if re.db.userVars == nil {
			re.db.userVars = map[string]any{}
		}
		re.db.userVars[name] = val
		return
	}
	name := strings.ToLower(strings.Trim(t, "` "))
	if re.vars == nil {
		re.vars = map[string]any{}
	}
	if re.aliases == nil {
		re.aliases = map[string]any{}
	}
	re.vars[name] = val
	re.aliases[name] = val
}

func splitFirstDiagToken(s string) (string, string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", ""
	}
	if s[0] == '(' {
		inner, closeIdx, ok := extractBalancedGroup(s, 0)
		if ok {
			return s[:closeIdx+1], strings.TrimSpace(s[closeIdx+1:])
		}
		_ = inner
	}
	i := 0
	if s[0] == '@' {
		i = 1
	}
	for i < len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '@' || c == '.' || c == '$' || c == '`' || c == '-' {
			i++
			continue
		}
		break
	}
	if i == 0 {
		return s[:1], strings.TrimSpace(s[1:])
	}
	return s[:i], strings.TrimSpace(s[i:])
}

// execGetDiagnostics implements GET [CURRENT|STACKED] DIAGNOSTICS.
func (re *routineExec) execGetDiagnostics(stmt string) error {
	s := strings.TrimSpace(stripSQLComments(stmt))
	up := strings.ToUpper(s)
	if !strings.HasPrefix(up, "GET") {
		return fmt.Errorf("invalid GET DIAGNOSTICS")
	}
	rest := strings.TrimSpace(s[len("GET"):])
	scope := "CURRENT"
	upRest := strings.ToUpper(rest)
	if strings.HasPrefix(upRest, "CURRENT") && len(upRest) > len("CURRENT") && !isDiagIdentChar(upRest[len("CURRENT")]) {
		rest = strings.TrimSpace(rest[len("CURRENT"):])
	} else if strings.HasPrefix(upRest, "STACKED") {
		scope = "STACKED"
		rest = strings.TrimSpace(rest[len("STACKED"):])
	}
	upRest = strings.ToUpper(rest)
	if !strings.HasPrefix(upRest, "DIAGNOSTICS") {
		return fmt.Errorf("GET DIAGNOSTICS: expected DIAGNOSTICS")
	}
	rest = strings.TrimSpace(rest[len("DIAGNOSTICS"):])
	area := re.db.currentDiagArea()
	if scope == "STACKED" {
		area = re.db.stackedDiagArea()
	}
	condNum := 0
	if strings.HasPrefix(strings.ToUpper(rest), "CONDITION") && len(rest) >= len("CONDITION") && (len(rest) == len("CONDITION") || !isDiagIdentChar(rest[len("CONDITION")])) {
		rest = strings.TrimSpace(rest[len("CONDITION"):])
		tok, tail := splitFirstDiagToken(rest)
		if tok == "" {
			return fmt.Errorf("GET DIAGNOSTICS: expected condition number")
		}
		v, err := re.evalExprSQL(tok)
		if err != nil {
			return err
		}
		n, ok := intSQL(v)
		if !ok {
			return fmt.Errorf("GET DIAGNOSTICS: invalid condition number %q", tok)
		}
		condNum = int(n)
		rest = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(tail), ","))
	}
	if rest == "" {
		return fmt.Errorf("GET DIAGNOSTICS: expected at least one item")
	}
	for _, item := range splitTopLevelCommaSQL(rest) {
		eq := findTopLevelAssign(item)
		if eq < 0 {
			return fmt.Errorf("GET DIAGNOSTICS: expected target = item near %q", item)
		}
		target := strings.TrimSpace(item[:eq])
		name := strings.ToUpper(strings.TrimSpace(item[eq+1:]))
		var val any
		switch name {
		case "NUMBER":
			val = int64(len(area.conditions))
		case "ROW_COUNT":
			val = area.rowCount
		default:
			cond := diagCondition{}
			if condNum >= 1 && condNum <= len(area.conditions) {
				cond = area.conditions[condNum-1]
			}
			switch name {
			case "RETURNED_SQLSTATE":
				if cond.SQLState == "" {
					val = "00000"
				} else {
					val = cond.SQLState
				}
			case "MYSQL_ERRNO", "CONDITION_NUMBER":
				if name == "CONDITION_NUMBER" {
					val = int64(condNum)
				} else {
					val = int64(cond.ErrNo)
				}
			case "MESSAGE_TEXT":
				val = cond.MessageText
			case "SCHEMA_NAME":
				val = cond.SchemaName
			case "TABLE_NAME":
				val = cond.TableName
			case "COLUMN_NAME":
				val = cond.ColumnName
			case "CONSTRAINT_NAME":
				val = cond.ConstraintName
			case "CURSOR_NAME":
				val = cond.CursorName
			case "CATALOG_NAME":
				val = "def"
			case "CLASS_ORIGIN":
				val = cond.ClassOrigin
			case "SUBCLASS_ORIGIN":
				val = cond.SubclassOrigin
			default:
				return fmt.Errorf("GET DIAGNOSTICS: unknown condition information item %s", name)
			}
		}
		re.assignDiagTarget(target, val)
	}
	return nil
}

func isDiagIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
}

func (re *routineExec) resolveSignalCondition(condPart string) (diagCondition, error) {
	part := strings.TrimSpace(condPart)
	if part == "" {
		return diagCondition{}, nil
	}
	up := strings.ToUpper(part)
	if strings.HasPrefix(up, "SQLSTATE") && (len(up) == len("SQLSTATE") || !isDiagIdentChar(up[len("SQLSTATE")])) {
		val := strings.TrimSpace(part[len("SQLSTATE"):])
		val = strings.TrimSpace(strings.Trim(val, "'\""))
		if len(val) != 5 {
			return diagCondition{}, &mysqlDiagnosticError{code: 1064, state: "42000", message: fmt.Sprintf("Invalid SQLSTATE '%s'", val)}
		}
		return diagCondition{SQLState: strings.ToUpper(val), ErrNo: 1644}, nil
	}
	// Declared condition name.
	name := strings.ToLower(strings.Trim(strings.TrimSpace(part), "`"))
	re.ensureState()
	if declared, ok := re.conditions[name]; ok {
		return re.resolveSignalCondition(declared)
	}
	// Bare numeric error code.
	if n, err := strconv.Atoi(part); err == nil {
		return diagCondition{ErrNo: n, SQLState: mysqlStateForCode(n)}, nil
	}
	// Well-known SQL condition class names.
	switch strings.ToUpper(name) {
	case "SQLEXCEPTION":
		return diagCondition{SQLState: "HY000", ErrNo: 1644}, nil
	case "SQLWARNING":
		return diagCondition{SQLState: "01000", ErrNo: 1644}, nil
	case "NOT FOUND":
		return diagCondition{SQLState: "02000", ErrNo: 1329}, nil
	}
	return diagCondition{}, &mysqlDiagnosticError{code: 1105, state: "HY000", message: fmt.Sprintf("Unknown condition '%s'", name)}
}

// execSignalStatement implements SIGNAL and RESIGNAL.
func (re *routineExec) execSignalStatement(stmt string, isResignal bool) error {
	s := strings.TrimSpace(stripSQLComments(stmt))
	keyword := "SIGNAL"
	if isResignal {
		keyword = "RESIGNAL"
	}
	if len(s) < len(keyword) || !strings.EqualFold(s[:len(keyword)], keyword) {
		return fmt.Errorf("invalid %s statement", keyword)
	}
	rest := strings.TrimSpace(s[len(keyword):])
	condPart := rest
	setPart := ""
	if idx := findTopLevelWord(rest, "SET"); idx >= 0 {
		condPart = strings.TrimSpace(rest[:idx])
		setPart = strings.TrimSpace(rest[idx+len("SET"):])
	}
	var cond diagCondition
	if condPart != "" {
		c, err := re.resolveSignalCondition(condPart)
		if err != nil {
			return err
		}
		cond = c
	} else if isResignal {
		stacked := re.db.stackedDiagArea()
		if len(stacked.conditions) == 0 {
			return &mysqlDiagnosticError{code: 1645, state: "0K0Z", message: "RESIGNAL when handler not active"}
		}
		cond = stacked.conditions[0]
	} else {
		return &mysqlDiagnosticError{code: 1064, state: "42000", message: "SIGNAL requires a condition value"}
	}
	if cond.SQLState == "" || cond.SQLState == "00000" {
		cond.SQLState = "45000"
	}
	if cond.ErrNo == 0 {
		cond.ErrNo = 1644
	}
	if cond.MessageText == "" && cond.SQLState != "01000" && cond.SQLState != "02000" {
		cond.MessageText = "Unhandled user-defined exception condition"
	}
	if setPart != "" {
		for _, item := range splitTopLevelCommaSQL(setPart) {
			eq := findTopLevelAssign(item)
			if eq < 0 {
				return &mysqlDiagnosticError{code: 1064, state: "42000", message: fmt.Sprintf("invalid %s SET item", keyword)}
			}
			name := strings.ToUpper(strings.TrimSpace(item[:eq]))
			expr := strings.TrimSpace(item[eq+1:])
			v, err := re.evalExprSQL(expr)
			if err != nil {
				return err
			}
			switch name {
			case "MESSAGE_TEXT":
				if s, ok := v.(string); ok {
					cond.MessageText = s
				} else if v == nil {
					cond.MessageText = ""
				} else {
					cond.MessageText = fmt.Sprint(v)
				}
			case "MYSQL_ERRNO":
				n, ok := intSQL(v)
				if !ok {
					return &mysqlDiagnosticError{code: 1064, state: "42000", message: "MYSQL_ERRNO must be an integer"}
				}
				cond.ErrNo = int(n)
			case "RETURNED_SQLSTATE":
				s, _ := v.(string)
				if len(s) != 5 {
					return &mysqlDiagnosticError{code: 1064, state: "42000", message: "Invalid SQLSTATE"}
				}
				cond.SQLState = strings.ToUpper(s)
			case "SCHEMA_NAME":
				cond.SchemaName, _ = v.(string)
			case "TABLE_NAME":
				cond.TableName, _ = v.(string)
			case "COLUMN_NAME":
				cond.ColumnName, _ = v.(string)
			case "CONSTRAINT_NAME":
				cond.ConstraintName, _ = v.(string)
			case "CURSOR_NAME":
				cond.CursorName, _ = v.(string)
			case "CLASS_ORIGIN":
				cond.ClassOrigin, _ = v.(string)
			case "SUBCLASS_ORIGIN":
				cond.SubclassOrigin, _ = v.(string)
			default:
				return &mysqlDiagnosticError{code: 1064, state: "42000", message: fmt.Sprintf("Unknown condition information item '%s'", strings.ToLower(name))}
			}
		}
	}
	return &mysqlDiagnosticError{code: cond.ErrNo, state: cond.SQLState, message: cond.MessageText}
}
