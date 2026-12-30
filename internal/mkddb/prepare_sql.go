package mkddb

import (
	"fmt"
	"regexp"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

var reSetUserVar = regexp.MustCompile(`(?is)^\s*set\s+@([A-Za-z0-9_.$]+)\s*(?::=|=)\s*(.+)$`)
var reSetOneUserVar = regexp.MustCompile(`(?is)^@([A-Za-z0-9_.$]+)\s*(?::=|=)\s*(.+)$`)
var rePrepare = regexp.MustCompile(`(?is)^\s*prepare\s+([A-Za-z0-9_$]+)\s+from\s+(.+)$`)
var reExecute = regexp.MustCompile(`(?is)^\s*execute\s+([A-Za-z0-9_$]+)(?:\s+using\s+(.+))?$`)
var reDeallocate = regexp.MustCompile(`(?is)^\s*(?:deallocate|drop)\s+prepare\s+([A-Za-z0-9_$]+)\s*;?\s*$`)

var reSetSys = regexp.MustCompile(`(?is)^\s*set\s+(?:(session|local|global|persist|persist_only)\s+|@@(?:(session|local|global|persist|persist_only)\.)?)?([a-z_][a-z0-9_]*)\s*=\s*(.+?)\s*;?\s*$`)

// execSetSQL applies session SET statements (sql_mode, collation_connection,
// SET NAMES, ...) in the embedded engine.
func (db *DB) execSetSQL(sql string) (bool, error) {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sql), ";"))
	low := strings.ToLower(trimmed)
	if strings.HasPrefix(low, "set names ") || strings.HasPrefix(low, "set character set ") {
		prefix := "set names "
		if strings.HasPrefix(low, "set character set ") {
			prefix = "set character set "
		}
		rest := strings.Fields(trimmed[len(prefix):])
		if len(rest) > 0 {
			cs, err := normalizeCharset(rest[0])
			if err != nil {
				return true, err
			}
			coll := defaultCollationForCharset(cs)
			if len(rest) >= 3 && strings.EqualFold(rest[1], "collate") {
				c2, err := normalizeCollation(rest[2])
				if err != nil {
					return true, err
				}
				if charsetOfCollation(c2) != cs {
					return true, &mysqlDiagnosticError{code: 1253, state: "42000", message: fmt.Sprintf("COLLATION '%s' is not valid for CHARACTER SET '%s'", c2, cs)}
				}
				coll = c2
			}
			db.SetCollation(coll)
			if db.sessionVars == nil {
				db.sessionVars = map[string]string{}
			}
			db.sessionVars["character_set_client"] = cs
			db.sessionVars["character_set_connection"] = cs
			db.sessionVars["character_set_results"] = cs
		}
		return true, nil
	}
	if strings.HasPrefix(low, "set default role") || strings.HasPrefix(low, "set role") {
		return false, nil
	}
	if !strings.HasPrefix(low, "set ") {
		return false, nil
	}
	rest := strings.TrimSpace(trimmed[4:])
	// Skip password/user-variable/transaction syntaxes handled elsewhere.
	if strings.HasPrefix(strings.ToLower(rest), "@") && !strings.HasPrefix(strings.ToLower(rest), "@@") {
		return false, nil
	}
	parts := splitTopLevelCommaSQL(rest)
	applied := false
	for _, part := range parts {
		m := reSetSys.FindStringSubmatch("SET " + part)
		if m == nil {
			continue
		}
		scope := m[1]
		if scope == "" {
			scope = m[2]
		}
		name := strings.ToLower(m[3])
		val := strings.TrimSpace(m[4])
		val = strings.TrimSpace(strings.TrimSuffix(val, ";"))
		if strings.EqualFold(val, "DEFAULT") {
			val = ""
		} else if len(val) >= 2 && (val[0] == '\'' || val[0] == '"') && val[len(val)-1] == val[0] {
			val = strings.ReplaceAll(val[1:len(val)-1], "''", "'")
		}
		if strings.HasPrefix(name, "group_replication_") {
			if !db.pluginInstalled("group_replication") {
				return true, &mysqlDiagnosticError{code: 1193, state: "HY000", message: fmt.Sprintf("Unknown system variable '%s'", name)}
			}
			if err := db.GroupSetVariable(name, val); err != nil {
				return true, err
			}
			applied = true
			continue
		}
		if !db.isKnownServerVar(name) {
			continue
		}
		if err := db.setServerVarSQL(scope, name, val); err != nil {
			return true, err
		}
		applied = true
	}
	return applied, nil
}

// TakePreparedQueryResult returns and clears the result set produced by the
// most recent SQL-level EXECUTE of a SELECT, if any.
func (db *DB) TakePreparedQueryResult() *ResultSet {
	rs := db.preparedResult
	db.preparedResult = nil
	return rs
}

// UserVar returns a session user variable value.
func (db *DB) UserVar(name string) (any, bool) {
	if db == nil || db.userVars == nil {
		return nil, false
	}
	v, ok := db.userVars[strings.ToLower(strings.TrimPrefix(strings.TrimSpace(name), "@"))]
	return v, ok
}

func (db *DB) execSetUserVarSQL(sql string) (bool, error) {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sql), ";"))
	low := strings.ToLower(trimmed)
	if !strings.HasPrefix(low, "set ") {
		return false, nil
	}
	rest := strings.TrimSpace(trimmed[4:])
	if strings.HasPrefix(strings.ToLower(rest), "@@") {
		return false, nil
	}
	parts := splitTopLevelCommaSQL(rest)
	handled := false
	for _, part := range parts {
		part = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(part), ";"))
		if part == "" {
			continue
		}
		if strings.HasPrefix(part, "@") && !strings.HasPrefix(part, "@@") {
			m := reSetOneUserVar.FindStringSubmatch(part)
			if m == nil {
				continue
			}
			ctx := newEvalCtx(db, nil, nil)
			env := ctx.withRow(&rowCtx{rel: &relation{}, vals: nil})
			v, err := evalRawSelectExpr(env, strings.TrimSpace(strings.TrimSuffix(m[2], ";")))
			if err != nil {
				return true, err
			}
			if db.userVars == nil {
				db.userVars = map[string]any{}
			}
			db.userVars[strings.ToLower(m[1])] = v
			handled = true
			continue
		}
		if ok, err := db.execSetSQL("SET " + part); err != nil {
			return true, err
		} else if ok {
			handled = true
		}
	}
	if handled {
		return true, nil
	}
	m := reSetUserVar.FindStringSubmatch(sql)
	if m == nil {
		return false, nil
	}
	ctx := newEvalCtx(db, nil, nil)
	env := ctx.withRow(&rowCtx{rel: &relation{}, vals: nil})
	v, err := evalRawSelectExpr(env, strings.TrimSpace(strings.TrimSuffix(m[2], ";")))
	if err != nil {
		return true, err
	}
	db.userVars[strings.ToLower(m[1])] = v
	return true, nil
}

func (db *DB) execPrepareSQL(kind, sql string, params []any) (Result, bool, error) {
	sql = stripSQLComments(sql)
	switch kind {
	case "prepare":
		m := rePrepare.FindStringSubmatch(sql)
		if m == nil {
			return Result{}, true, fmt.Errorf("invalid PREPARE statement")
		}
		name := strings.ToLower(m[1])
		src := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(m[2]), ";"))
		var stmtSQL string
		if strings.HasPrefix(src, "@") {
			v, ok := db.userVars[strings.ToLower(strings.TrimPrefix(src, "@"))]
			if !ok || v == nil {
				return Result{}, true, fmt.Errorf("PREPARE source variable %s is NULL or unset", src)
			}
			stmtSQL = stringSQL(v)
		} else if strings.HasPrefix(src, "'") || strings.HasPrefix(src, "\"") {
			stmtSQL = unquoteSQLString(src)
		} else {
			return Result{}, true, fmt.Errorf("PREPARE FROM requires a string literal or user variable")
		}
		if _, err := query.Parse(stmtSQL); err != nil {
			return Result{}, true, fmt.Errorf("PREPARE invalid SQL: %w", err)
		}
		db.prepared[name] = stmtSQL
		return Result{Message: fmt.Sprintf("statement %s prepared", name)}, true, nil
	case "execute":
		m := reExecute.FindStringSubmatch(sql)
		if m == nil {
			return Result{}, true, fmt.Errorf("invalid EXECUTE statement")
		}
		db.preparedResult = nil
		name := strings.ToLower(m[1])
		stmtSQL, ok := db.prepared[name]
		if !ok {
			return Result{}, true, fmt.Errorf("unknown prepared statement %q", name)
		}
		var execParams []any
		if strings.TrimSpace(m[2]) != "" {
			for _, v := range splitTopLevelCommaSQL(m[2]) {
				v = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), ";"))
				if strings.HasPrefix(v, "@") {
					execParams = append(execParams, db.userVars[strings.ToLower(strings.TrimPrefix(v, "@"))])
				} else {
					ctx := newEvalCtx(db, params, nil)
					env := ctx.withRow(&rowCtx{rel: &relation{}, vals: nil})
					val, err := evalRawSelectExpr(env, v)
					if err != nil {
						return Result{}, true, err
					}
					execParams = append(execParams, val)
				}
			}
		}
		st, err := query.Parse(stmtSQL)
		if err != nil {
			return Result{}, true, err
		}
		if st.PlaceholderCount != len(execParams) {
			return Result{}, true, fmt.Errorf("EXECUTE argument count mismatch: statement has %d placeholders, got %d", st.PlaceholderCount, len(execParams))
		}
		// Already holding db.mu write lock; call unlocked execution helpers.
		switch st.Kind {
		case "select", "with_select", "values":
			rs, err := db.execQuerySelect(st.Select, execParams)
			if err != nil {
				return Result{}, true, err
			}
			db.preparedResult = rs
		case "insert", "replace":
			if _, err := db.execInsert(st.Insert, execParams); err != nil {
				return Result{}, true, err
			}
		case "update":
			if _, err := db.execUpdate(st.Update, execParams); err != nil {
				return Result{}, true, err
			}
		case "delete":
			if _, err := db.execDelete(st.Delete, execParams); err != nil {
				return Result{}, true, err
			}
		case "prepare", "execute", "deallocate", "drop_prepare":
			return Result{}, true, fmt.Errorf("EXECUTE of %s is not supported", st.Kind)
		default:
			if _, err := db.execStmtLocked(st, stmtSQL, execParams); err != nil {
				return Result{}, true, err
			}
		}
		return Result{Message: "EXECUTE completed"}, true, nil
	case "deallocate", "drop_prepare":
		name := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(strings.ToUpper(sql), "DEALLOCATE"), "PREPARE")))
		if m := reDeallocate.FindStringSubmatch(sql); m != nil {
			name = strings.ToLower(m[1])
		}
		if name == "" {
			return Result{}, true, fmt.Errorf("DEALLOCATE PREPARE requires a statement name")
		}
		if _, ok := db.prepared[name]; !ok {
			return Result{}, true, fmt.Errorf("unknown prepared statement %q", name)
		}
		delete(db.prepared, name)
		return Result{Message: "prepared statement deallocated"}, true, nil
	}
	return Result{}, false, nil
}
