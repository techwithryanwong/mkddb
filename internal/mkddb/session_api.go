package mkddb

import (
	"strconv"
	"strings"
)

// SessionVariable returns a session/system variable value as the embedded
// expression evaluator would expose it via @@name.
func (db *DB) SessionVariable(name string) (any, bool) {
	if db == nil {
		return nil, false
	}
	n := strings.ToLower(strings.TrimSpace(name))
	for _, pf := range []string{"session.", "global.", "local."} {
		if strings.HasPrefix(n, pf) {
			n = n[len(pf):]
			break
		}
	}
	switch n {
	case "sql_mode":
		return db.SQLMode(), true
	case "resultset_metadata":
		if v, ok := db.sessionVars[n]; ok && v != "" {
			return v, true
		}
		return "FULL", true
	case "collation_connection", "collation_database", "collation_server":
		if v, ok := db.sessionVars[n]; ok && v != "" {
			return v, true
		}
		return db.Collation(), true
	case "character_set_client", "character_set_connection", "character_set_results", "character_set_database", "character_set_server":
		if v, ok := db.sessionVars[n]; ok && v != "" {
			return v, true
		}
		if n == "character_set_server" {
			return "utf8mb4", true
		}
		return charsetOfCollation(db.Collation()), true
	case "warning_count":
		return db.warningCount(), true
	case "optimizer_trace":
		return db.optimizerTraceDisplayValue(), true
	case "optimizer_trace_max_mem_size":
		if db != nil && db.optimizerTrace != nil {
			st := db.optimizerTrace
			st.mu.Lock()
			n := st.maxMem
			st.mu.Unlock()
			return n, true
		}
		return int64(defaultOptimizerTraceMaxMem), true
	case "error_count":
		return db.errorCount(), true
	case "row_count":
		return db.lastAffected, true
	case "last_insert_id", "identity":
		return db.lastInsertID, true
	case "autocommit":
		if v, ok := db.sessionVars["autocommit"]; ok && v != "" {
			switch strings.ToUpper(v) {
			case "ON", "TRUE":
				return int64(1), true
			case "OFF", "FALSE":
				return int64(0), true
			}
			if iv, err := strconv.ParseInt(v, 10, 64); err == nil {
				return iv, true
			}
		}
		return int64(1), true
	default:
		if strings.HasPrefix(n, "group_replication_") {
			if v, ok := db.GroupVariable(n); ok {
				return v, true
			}
		}
		if v, ok := db.sessionVars[n]; ok && v != "" {
			if iv, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
				return iv, true
			}
			switch strings.ToUpper(v) {
			case "ON", "TRUE":
				return int64(1), true
			case "OFF", "FALSE":
				return int64(0), true
			}
			return v, true
		}
	}
	if v, ok := db.serverVarValue(n); ok {
		if serverBoolVars[n] {
			switch x := v.(type) {
			case int64:
				return int64FromBool(x != 0), true
			case string:
				if on, ok2 := parseOnOff(x); ok2 {
					return int64FromBool(on), true
				}
			}
		}
		return v, true
	}
	if v := systemVarValueSQL(n); v != nil {
		return v, true
	}
	return nil, false
}

// AllVariableNames returns every system/group variable name exposed by the
// engine (defaults, global overrides, persisted values and group replication).
func (db *DB) AllVariableNames() []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(systemVarNames)+24)
	add := func(n string) {
		n = strings.ToLower(strings.TrimSpace(n))
		if n == "" || seen[n] {
			return
		}
		seen[n] = true
		out = append(out, n)
	}
	for _, n := range systemVarNames {
		add(n)
	}
	if db != nil {
		for _, n := range db.serverVariableNames() {
			add(n)
		}
		for _, n := range db.GroupVariableNames() {
			add(n)
		}
	}
	return out
}

// VariableDisplayValue returns the textual value used by SHOW VARIABLES.
func (db *DB) VariableDisplayValue(name string) (string, bool) {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(name)), "group_replication_") {
		if v, ok := db.GroupShowVariable(name); ok {
			return v, true
		}
	}
	v, ok := db.SessionVariable(name)
	if !ok || v == nil {
		return "", false
	}
	if strings.EqualFold(strings.TrimSpace(name), "autocommit") {
		if iv, ok2 := v.(int64); ok2 {
			return boolONOFF(iv != 0), true
		}
	}
	return varDisplayText(name, v), true
}

// ClearSessionWarnings drops the session diagnostics area.
func (db *DB) ClearSessionWarnings() {
	if db != nil {
		db.clearWarnings()
	}
}

// SessionWarningCount returns the current warning count.
func (db *DB) SessionWarningCount() int64 {
	if db == nil {
		return 0
	}
	return db.warningCount()
}
