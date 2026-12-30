package mkddb

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func persistedVarsPath(dir string) string { return filepath.Join(dir, "mysqld-auto.json") }

var serverBoolVars = map[string]bool{
	"rpl_semi_sync_source_enabled":  true,
	"rpl_semi_sync_master_enabled":  true,
	"rpl_semi_sync_replica_enabled": true,
	"rpl_semi_sync_slave_enabled":   true,
	"log_bin":                       true,
	"enforce_gtid_consistency":      true,
	"sync_binlog":                   false,
	"read_only":                     false,
	"backfill_row":                  true,
	"truncaterow_on_compact":        true,
	"local_infile":                  true,
	"performance_schema":            true,
	"foreign_key_checks":            true,
	"unique_checks":                 true,
	"sql_auto_is_null":              true,
}

var serverGlobalOnlyVars = map[string]bool{
	"binlog_checksum":                             true,
	"max_binlog_size":                             true,
	"binlog_row_metadata":                         true,
	"binlog_format":                               true,
	"gtid_mode":                                   true,
	"gtid_purged":                                 true,
	"gtid_executed":                               true,
	"enforce_gtid_consistency":                    true,
	"server_uuid":                                 true,
	"server_id":                                   true,
	"rpl_semi_sync_source_enabled":                true,
	"rpl_semi_sync_master_enabled":                true,
	"rpl_semi_sync_replica_enabled":               true,
	"rpl_semi_sync_slave_enabled":                 true,
	"rpl_semi_sync_source_timeout":                true,
	"rpl_semi_sync_master_timeout":                true,
	"rpl_semi_sync_source_wait_for_replica_count": true,
	"rpl_semi_sync_source_wait_point":             true,
	"log_bin":                                     true,
	"sync_binlog":                                 true,
	"binlog_expire_logs_seconds":                  true,
	"default_storage_engine":                      true,
	"require_secure_transport":                    true,
	"backfill_row":                                true,
	"truncaterow_on_compact":                      true,
	"local_infile":                                true,
}

func (db *DB) initServerVars(dir string) {
	c := db.core
	c.varsMu.Lock()
	defer c.varsMu.Unlock()
	c.globalVars = map[string]string{}
	c.persistVars = map[string]string{}
	c.globalVars["binlog_checksum"] = c.binlogChecksum
	c.globalVars["max_binlog_size"] = strconv.FormatInt(c.binlogMaxSize, 10)
	c.globalVars["binlog_row_metadata"] = c.binlogRowMetadata
	c.globalVars["binlog_format"] = "ROW"
	c.globalVars["gtid_mode"] = c.gtidMode
	c.globalVars["enforce_gtid_consistency"] = "ON"
	c.globalVars["server_uuid"] = c.serverUUID
	c.globalVars["server_id"] = strconv.FormatUint(uint64(c.serverIDLocked()), 10)
	c.globalVars["log_bin"] = "ON"
	c.globalVars["sync_binlog"] = "1"
	c.globalVars["binlog_expire_logs_seconds"] = "2592000"
	c.globalVars["default_storage_engine"] = "InnoDB"
	c.globalVars["require_secure_transport"] = "OFF"
	c.globalVars["backfill_row"] = "OFF"
	c.globalVars["truncaterow_on_compact"] = "OFF"
	c.globalVars["rpl_semi_sync_source_enabled"] = boolONOFF(c.semiSyncEnabled)
	c.globalVars["rpl_semi_sync_master_enabled"] = boolONOFF(c.semiSyncEnabled)
	timeout := c.semiSyncTimeoutMs
	if timeout <= 0 {
		timeout = 10000
	}
	c.semiSyncTimeoutMs = timeout
	c.globalVars["rpl_semi_sync_source_timeout"] = strconv.FormatInt(timeout, 10)
	c.globalVars["rpl_semi_sync_master_timeout"] = strconv.FormatInt(timeout, 10)
	c.globalVars["rpl_semi_sync_source_wait_for_replica_count"] = "1"
	c.globalVars["rpl_semi_sync_source_wait_point"] = "AFTER_SYNC"
	c.globalVars["rpl_semi_sync_replica_enabled"] = "OFF"
	c.globalVars["rpl_semi_sync_slave_enabled"] = "OFF"
	if b, err := os.ReadFile(persistedVarsPath(dir)); err == nil {
		var m map[string]string
		if json.Unmarshal(b, &m) == nil {
			for k, v := range m {
				c.persistVars[strings.ToLower(k)] = v
				if err := c.applyServerVarLocked(dir, strings.ToLower(k), v); err == nil {
					c.globalVars[strings.ToLower(k)] = v
				}
			}
		}
	}
}

func boolONOFF(v bool) string {
	if v {
		return "ON"
	}
	return "OFF"
}

func parseOnOff(v string) (bool, bool) {
	switch strings.ToUpper(strings.TrimSpace(v)) {
	case "ON", "1", "TRUE", "YES":
		return true, true
	case "OFF", "0", "FALSE", "NO":
		return false, true
	}
	return false, false
}

// applyServerVarLocked applies a global-scope system variable value to live
// engine state. Caller holds c.varsMu.
func (c *dbCore) applyServerVarLocked(dir, name, val string) error {
	name = strings.ToLower(strings.TrimSpace(name))
	val = strings.TrimSpace(val)
	val = strings.Trim(val, "'\"")
	switch name {
	case "binlog_checksum":
		up := strings.ToUpper(val)
		if up != binlogChecksumCRC32 && up != binlogChecksumNone {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'binlog_checksum' can't be set to the value of '%s'", val)}
		}
		c.binlogMu.Lock()
		c.binlogChecksum = up
		c.binlogMu.Unlock()
	case "max_binlog_size":
		n, err := strconv.ParseInt(val, 10, 64)
		if err != nil || n < 4096 {
			return &mysqlDiagnosticError{code: 1232, state: "42000", message: fmt.Sprintf("Incorrect argument for max_binlog_size: %s", val)}
		}
		c.binlogMu.Lock()
		c.binlogMaxSize = n
		c.binlogMu.Unlock()
	case "binlog_row_metadata":
		up := strings.ToUpper(val)
		if up != "MINIMAL" && up != "FULL" {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'binlog_row_metadata' can't be set to the value of '%s'", val)}
		}
		c.binlogMu.Lock()
		c.binlogRowMetadata = up
		c.binlogMu.Unlock()
	case "binlog_format":
		up := strings.ToUpper(val)
		if up != "ROW" && up != "STATEMENT" && up != "MIXED" {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'binlog_format' can't be set to the value of '%s'", val)}
		}
		// mkddb always logs row events; accept the setting for compatibility.
	case "gtid_mode":
		up := strings.ToUpper(val)
		switch up {
		case "OFF", "OFF_PERMISSIVE", "ON_PERMISSIVE", "ON":
		default:
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'gtid_mode' can't be set to the value of '%s'", val)}
		}
		c.binlogMu.Lock()
		c.gtidMode = up
		c.binlogMu.Unlock()
	case "enforce_gtid_consistency":
		if _, ok := parseOnOff(val); !ok {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'enforce_gtid_consistency' can't be set to the value of '%s'", val)}
		}
	case "gtid_purged":
		gs, err := parseGTIDSet(val)
		if err != nil {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'gtid_purged' can't be set to the value of '%s'", val)}
		}
		c.binlogMu.Lock()
		c.gtidPurged = gs
		persistGTIDSet(dir, gtidPurgedPath(dir), gs)
		c.binlogMu.Unlock()
	case "server_uuid":
		if val != "" && !strings.EqualFold(val, c.serverUUID) {
			return &mysqlDiagnosticError{code: 1238, state: "HY000", message: "Variable 'server_uuid' is a read only variable"}
		}
	case "server_id":
		n, err := strconv.ParseUint(val, 10, 32)
		if err != nil || n == 0 {
			return &mysqlDiagnosticError{code: 1232, state: "42000", message: fmt.Sprintf("Incorrect argument for server_id: %s", val)}
		}
		c.serverID = uint32(n)
	case "rpl_semi_sync_source_enabled", "rpl_semi_sync_master_enabled":
		on, ok := parseOnOff(val)
		if !ok {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable '%s' can't be set to the value of '%s'", name, val)}
		}
		c.semiSyncEnabled = on
		c.globalVars["rpl_semi_sync_source_enabled"] = boolONOFF(on)
		c.globalVars["rpl_semi_sync_master_enabled"] = boolONOFF(on)
	case "rpl_semi_sync_replica_enabled", "rpl_semi_sync_slave_enabled":
		on, ok := parseOnOff(val)
		if !ok {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable '%s' can't be set to the value of '%s'", name, val)}
		}
		c.globalVars["rpl_semi_sync_replica_enabled"] = boolONOFF(on)
		c.globalVars["rpl_semi_sync_slave_enabled"] = boolONOFF(on)
	case "rpl_semi_sync_source_timeout", "rpl_semi_sync_master_timeout":
		n, err := strconv.ParseInt(val, 10, 64)
		if err != nil || n < 0 {
			return &mysqlDiagnosticError{code: 1232, state: "42000", message: fmt.Sprintf("Incorrect argument for %s: %s", name, val)}
		}
		c.semiSyncTimeoutMs = n
		c.globalVars["rpl_semi_sync_source_timeout"] = strconv.FormatInt(n, 10)
		c.globalVars["rpl_semi_sync_master_timeout"] = strconv.FormatInt(n, 10)
	case "rpl_semi_sync_source_wait_for_replica_count":
		n, err := strconv.ParseInt(val, 10, 64)
		if err != nil || n < 1 {
			return &mysqlDiagnosticError{code: 1232, state: "42000", message: fmt.Sprintf("Incorrect argument for %s: %s", name, val)}
		}
		c.globalVars[name] = strconv.FormatInt(n, 10)
	case "rpl_semi_sync_source_wait_point":
		up := strings.ToUpper(val)
		if up != "AFTER_SYNC" && up != "AFTER_COMMIT" {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable '%s' can't be set to the value of '%s'", name, val)}
		}
		c.globalVars[name] = up
	case "require_secure_transport", "log_bin", "read_only":
		if _, ok := parseOnOff(val); !ok {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable '%s' can't be set to the value of '%s'", name, val)}
		}
		c.globalVars[name] = boolONOFF(strings.EqualFold(val, "ON") || val == "1" || strings.EqualFold(val, "TRUE"))
	case "sync_binlog", "binlog_expire_logs_seconds":
		n, err := strconv.ParseInt(val, 10, 64)
		if err != nil || n < 0 {
			return &mysqlDiagnosticError{code: 1232, state: "42000", message: fmt.Sprintf("Incorrect argument for %s: %s", name, val)}
		}
		c.globalVars[name] = strconv.FormatInt(n, 10)
	case "local_infile":
		on, ok := parseOnOff(val)
		if !ok {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable '%s' can't be set to the value of '%s'", name, val)}
		}
		c.localInfileAllowed = on
		c.globalVars[name] = boolONOFF(on)
	case "time_zone":
		if strings.TrimSpace(val) == "" || strings.EqualFold(strings.TrimSpace(val), "DEFAULT") {
			c.globalVars[name] = "SYSTEM"
			return nil
		}
		canon, err := normalizeTimeZoneSetting(val)
		if err != nil {
			return err
		}
		c.globalVars[name] = canon
	case "foreign_key_checks", "unique_checks", "sql_auto_is_null":
		on, ok := parseOnOff(val)
		if !ok {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable '%s' can't be set to the value of '%s'", name, val)}
		}
		c.globalVars[name] = boolONOFF(on)
	case "performance_schema":
		return &mysqlDiagnosticError{code: 1238, state: "HY000", message: "Variable 'performance_schema' is a read only variable"}
	case "backfill_row", "truncaterow_on_compact":
		on, ok := parseOnOff(val)
		if !ok {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable '%s' can't be set to the value of '%s'", name, val)}
		}
		c.globalVars[name] = boolONOFF(on)
	case "default_storage_engine":
		if val == "" {
			val = "InnoDB"
		}
		c.globalVars[name] = val
	default:
		c.globalVars[name] = val
	}
	return nil
}

// isIntServerVar is listed above; dirOfCore removed.
func dirOfCore(c *dbCore) string { return "" }

// serverVarValue returns the live value of a system variable, consulting
// session overrides first (for session scope) and global/persisted values
// next. The bool return reports whether the variable is known.
// GlobalVarText returns a global server variable's stored text value.
func (db *DB) GlobalVarText(name string) (string, bool) {
	if db == nil || db.core == nil {
		return "", false
	}
	db.core.varsMu.Lock()
	defer db.core.varsMu.Unlock()
	if v, ok := db.core.globalVars[strings.ToLower(strings.TrimSpace(name))]; ok {
		return v, true
	}
	return "", false
}

func (db *DB) serverVarValue(name string) (any, bool) {
	raw := strings.ToLower(strings.TrimSpace(name))
	scopeGlobal := false
	for _, pf := range []string{"session.", "local."} {
		if strings.HasPrefix(raw, pf) {
			raw = raw[len(pf):]
			break
		}
	}
	for _, pf := range []string{"global.", "persist.", "persist_only."} {
		if strings.HasPrefix(raw, pf) {
			raw = raw[len(pf):]
			scopeGlobal = true
			break
		}
	}
	if raw == "performance_schema" {
		return int64(1), true
	}
	if raw == "local_infile" {
		if db != nil {
			return int64FromBool(db.LocalInfileAllowed()), true
		}
		return int64(0), true
	}
	if raw == "resultset_metadata" {
		if scopeGlobal {
			return nil, false
		}
		if db != nil && db.sessionVars != nil {
			if v, ok := db.sessionVars[raw]; ok && v != "" {
				return v, true
			}
		}
		return "FULL", true
	}
	if !scopeGlobal && db != nil && db.sessionVars != nil {
		if v, ok := db.sessionVars[raw]; ok && v != "" {
			if serverBoolVars[raw] {
				if on, ok2 := parseOnOff(v); ok2 {
					return int64FromBool(on), true
				}
			}
			if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
				return n, true
			}
			return v, true
		}
	}
	if db != nil && db.core != nil {
		db.core.varsMu.Lock()
		if v, ok := db.core.globalVars[raw]; ok {
			db.core.varsMu.Unlock()
			if serverBoolVars[raw] {
				if on, ok2 := parseOnOff(v); ok2 {
					return int64FromBool(on), true
				}
			}
			if isIntServerVar(raw) {
				if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
					return n, true
				}
			}
			return v, true
		}
		db.core.varsMu.Unlock()
	}
	switch raw {
	case "time_zone":
		if db == nil {
			return "SYSTEM", true
		}
		if scopeGlobal {
			return db.GlobalTimeZoneSetting(), true
		}
		return db.SessionTimeZoneSetting(), true
	case "system_time_zone":
		return systemTimeZoneName, true
	case "foreign_key_checks", "unique_checks":
		return int64(1), true
	case "sql_auto_is_null":
		return int64(0), true
	case "gtid_executed":
		if db != nil && db.core != nil {
			db.core.binlogMu.Lock()
			s := ""
			if db.core.gtidExecuted != nil {
				s = db.core.gtidExecuted.String()
			}
			db.core.binlogMu.Unlock()
			return s, true
		}
		return "", true
	case "gtid_purged":
		if db != nil && db.core != nil {
			db.core.binlogMu.Lock()
			s := ""
			if db.core.gtidPurged != nil {
				s = db.core.gtidPurged.String()
			}
			db.core.binlogMu.Unlock()
			return s, true
		}
		return "", true
	case "warning_count":
		return db.warningCount(), true
	case "optimizer_trace":
		if db != nil {
			return db.optimizerTraceDisplayValue(), true
		}
		return "enabled=off,one_line=off", true
	case "optimizer_trace_max_mem_size":
		if db != nil && db.optimizerTrace != nil {
			st := db.optimizerTrace
			st.mu.Lock()
			n := st.maxMem
			st.mu.Unlock()
			return n, true
		}
		return int64(defaultOptimizerTraceMaxMem), true
	case "optimizer_trace_features", "end_markers_in_json":
		if db != nil && db.sessionVars != nil {
			if v, ok := db.sessionVars[raw]; ok && v != "" {
				return v, true
			}
		}
		return "", true
	case "error_count":
		return db.errorCount(), true
	case "last_insert_id", "identity":
		if db != nil {
			return db.lastInsertID, true
		}
		return int64(0), true
	case "sql_mode":
		if db != nil {
			return db.SQLMode(), true
		}
		return "", true
	case "collation_connection", "collation_database", "collation_server":
		if db != nil {
			return db.Collation(), true
		}
		return "utf8mb4_general_ci", true
	case "character_set_client", "character_set_connection", "character_set_results", "character_set_database", "character_set_server":
		if db != nil {
			return charsetOfCollation(db.Collation()), true
		}
		return "utf8mb4", true
	case "div_precision_increment":
		if db != nil {
			return db.divPrecisionIncrement(), true
		}
		return int64(4), true
	case "transaction_isolation", "tx_isolation":
		if db != nil && !scopeGlobal {
			if lvl := db.effectiveIsolation(); lvl != "" {
				return isolationDisplayName(lvl), true
			}
		}
		return "READ-COMMITTED", true
	}
	return nil, false
}

// normalizeIsolationLevel validates a MySQL isolation level spelling and
// returns its canonical hyphenated display form. Empty/DEFAULT maps to the
// engine default READ-COMMITTED.
func normalizeIsolationLevel(val string) (string, bool) {
	v := strings.ToUpper(strings.TrimSpace(val))
	if v == "" || v == "DEFAULT" {
		return "READ-COMMITTED", true
	}
	v = strings.NewReplacer("-", " ", "_", " ").Replace(v)
	v = strings.Join(strings.Fields(v), " ")
	switch v {
	case "READ UNCOMMITTED":
		return "READ-UNCOMMITTED", true
	case "READ COMMITTED":
		return "READ-COMMITTED", true
	case "REPEATABLE READ":
		return "REPEATABLE-READ", true
	case "SERIALIZABLE":
		return "SERIALIZABLE", true
	default:
		return "", false
	}
}

// isolationDisplayName formats a normalized isolation level with hyphens.
func isolationDisplayName(lvl string) string {
	up := strings.ToUpper(strings.TrimSpace(lvl))
	up = strings.NewReplacer("-", " ", "_", " ").Replace(up)
	up = strings.Join(strings.Fields(up), " ")
	switch up {
	case "READ UNCOMMITTED":
		return "READ-UNCOMMITTED"
	case "READ COMMITTED":
		return "READ-COMMITTED"
	case "REPEATABLE READ":
		return "REPEATABLE-READ"
	case "SERIALIZABLE":
		return "SERIALIZABLE"
	default:
		return lvl
	}
}

func int64FromBool(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func (db *DB) serverBoolVarGlobal(name string) bool {
	if db == nil || db.core == nil {
		return false
	}
	db.core.varsMu.Lock()
	v := db.core.globalVars[name]
	db.core.varsMu.Unlock()
	on, _ := parseOnOff(v)
	return on
}

// BackfillRowGlobalEnabled reports whether the backfill_row server setting is on.
func (db *DB) BackfillRowGlobalEnabled() bool {
	return db.serverBoolVarGlobal("backfill_row")
}

// SetDefaultBackfillRow sets the serve-level global backfill_row default only
// when backfill_row is not explicitly persisted in mysqld-auto.json. Persisted
// values and explicit SET GLOBAL/PERSIST updates are left untouched. It reports
// whether the default was applied.
func (db *DB) SetDefaultBackfillRow(on bool) bool {
	if db == nil || db.core == nil {
		return false
	}
	db.core.varsMu.Lock()
	defer db.core.varsMu.Unlock()
	if _, persisted := db.core.persistVars["backfill_row"]; persisted {
		return false
	}
	if db.core.globalVars == nil {
		db.core.globalVars = map[string]string{}
	}
	db.core.globalVars["backfill_row"] = boolONOFF(on)
	return true
}

// TruncateRowOnCompactEnabled reports whether COMPACT should run TRUNCATEROW on
// every table.
func (db *DB) TruncateRowOnCompactEnabled() bool {
	return db.serverBoolVarGlobal("truncaterow_on_compact")
}

// effectiveBackfillRow resolves per-table BACKFILL_ROW override vs global setting.
func (db *DB) effectiveBackfillRow(schema *Schema) bool {
	if schema != nil && schema.BackfillRow != nil {
		return *schema.BackfillRow
	}
	return db.BackfillRowGlobalEnabled()
}

// serverVariableNames returns dynamic global/persisted variable names.
func (db *DB) serverVariableNames() []string {
	if db == nil || db.core == nil {
		return nil
	}
	db.core.varsMu.Lock()
	defer db.core.varsMu.Unlock()
	seen := map[string]bool{}
	var out []string
	for k := range db.core.globalVars {
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	for k := range db.core.persistVars {
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	return out
}

func isIntServerVar(name string) bool {
	switch name {
	case "max_binlog_size", "rpl_semi_sync_source_timeout", "rpl_semi_sync_master_timeout",
		"rpl_semi_sync_source_wait_for_replica_count", "sync_binlog", "binlog_expire_logs_seconds":
		return true
	}
	return false
}

// setServerVarSQL handles SET [GLOBAL|SESSION|PERSIST|PERSIST_ONLY] name=value.
func (db *DB) isKnownServerVar(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if serverGlobalOnlyVars[name] || serverBoolVars[name] {
		return true
	}
	switch name {
	case "sql_mode", "collation_connection", "collation_database", "collation_server",
		"character_set_client", "character_set_connection", "character_set_results",
		"character_set_server", "character_set_database", "div_precision_increment",
		"gtid_next", "autocommit", "time_zone", "init_connect", "last_insert_id",
		"warning_count", "error_count", "sql_select_limit", "sql_auto_is_null",
		"foreign_key_checks", "unique_checks", "group_concat_max_len",
		"session_track_schema", "session_track_state_change",
		"session_track_system_variables", "session_track_transaction_info",
		"session_track_gtids", "names", "transaction_isolation", "transaction_read_only",
		"resultset_metadata", "optimizer_trace", "optimizer_trace_max_mem_size",
		"optimizer_trace_features", "end_markers_in_json":
		return true
	}
	for _, n := range systemVarNames {
		if n == name {
			return true
		}
	}
	if db != nil && db.core != nil {
		db.core.varsMu.Lock()
		_, ok := db.core.globalVars[name]
		db.core.varsMu.Unlock()
		if ok {
			return true
		}
	}
	return false
}

func (db *DB) setServerVarSQL(scope, name, val string) error {
	scope = strings.ToLower(strings.TrimSpace(scope))
	name = strings.ToLower(strings.TrimSpace(name))
	val = strings.TrimSpace(val)
	val = strings.Trim(val, "'\"")
	if name == "performance_schema" {
		return &mysqlDiagnosticError{code: 1238, state: "HY000", message: "Variable 'performance_schema' is a read only variable"}
	}
	if name == "system_time_zone" {
		return &mysqlDiagnosticError{code: 1238, state: "HY000", message: "Variable 'system_time_zone' is a read only variable"}
	}
	if name == "transaction_isolation" || name == "tx_isolation" {
		canon, ok := normalizeIsolationLevel(val)
		if !ok {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable '%s' can't be set to the value of '%s'", name, val)}
		}
		if scope == "global" || scope == "persist" || scope == "persist_only" {
			if db.core != nil {
				db.core.varsMu.Lock()
				if db.core.globalVars == nil {
					db.core.globalVars = map[string]string{}
				}
				db.core.globalVars["transaction_isolation"] = canon
				db.core.globalVars["tx_isolation"] = canon
				db.core.varsMu.Unlock()
			}
			return nil
		}
		if db.sessionVars == nil {
			db.sessionVars = map[string]string{}
		}
		if db.txIsolation != "" {
			// An explicit SET TRANSACTION override for the next transaction
			// takes precedence; keep the session default in sync too.
			db.sessionVars["transaction_isolation"] = canon
			db.sessionVars["tx_isolation"] = canon
			return nil
		}
		db.sessionVars["transaction_isolation"] = canon
		db.sessionVars["tx_isolation"] = canon
		return nil
	}
	if name == "resultset_metadata" {
		if scope == "global" || scope == "persist" || scope == "persist_only" || serverGlobalOnlyVars[name] {
			return &mysqlDiagnosticError{code: 1228, state: "HY000", message: "Variable 'resultset_metadata' is a SESSION variable and can't be used with SET GLOBAL"}
		}
		norm := strings.ToUpper(strings.TrimSpace(val))
		if norm == "" || norm == "DEFAULT" {
			norm = "FULL"
		}
		switch norm {
		case "FULL", "NONE":
		default:
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'resultset_metadata' can't be set to the value of '%s'", val)}
		}
		if norm == "NONE" && !db.optionalMetadataSupported {
			return &mysqlDiagnosticError{code: 3640, state: "HY000", message: "The client doesn't support optional metadata transfer"}
		}
		if db.sessionVars == nil {
			db.sessionVars = map[string]string{}
		}
		db.sessionVars[name] = norm
		return nil
	}
	if name == "gtid_next" {
		if strings.EqualFold(val, "AUTOMATIC") || val == "" {
			db.gtidNext = ""
			return nil
		}
		if _, _, err := parseSingleGTID(val); err != nil {
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'gtid_next' can't be set to the value of '%s'", val)}
		}
		db.gtidNext = strings.ToLower(val)
		return nil
	}
	if scope == "" && serverGlobalOnlyVars[name] {
		scope = "global"
	}
	if scope == "global" || scope == "persist" || scope == "persist_only" {
		c := db.core
		c.varsMu.Lock()
		err := c.applyServerVarLocked(db.dir, name, val)
		var storedVal string
		if err == nil {
			switch name {
			case "binlog_checksum":
				storedVal = c.binlogChecksum
			case "max_binlog_size":
				storedVal = strconv.FormatInt(c.binlogMaxSize, 10)
			case "binlog_row_metadata":
				storedVal = c.binlogRowMetadata
			case "gtid_mode":
				storedVal = c.gtidMode
			case "rpl_semi_sync_source_enabled", "rpl_semi_sync_master_enabled":
				storedVal = boolONOFF(c.semiSyncEnabled)
			case "rpl_semi_sync_source_timeout", "rpl_semi_sync_master_timeout":
				storedVal = strconv.FormatInt(c.semiSyncTimeoutMs, 10)
			case "backfill_row", "truncaterow_on_compact", "local_infile", "foreign_key_checks", "unique_checks", "sql_auto_is_null":
				storedVal = c.globalVars[name]
			case "gtid_purged":
				storedVal = val
			default:
				storedVal = val
			}
			if scope != "persist_only" {
				c.globalVars[name] = storedVal
			}
			if scope == "persist" || scope == "persist_only" {
				c.persistVars[name] = storedVal
				_ = persistServerVars(db.dir, c.persistVars)
			}
		}
		c.varsMu.Unlock()
		return err
	}
	// Session scope.
	switch name {
	case "optimizer_trace":
		if err := db.setOptimizerTraceValue(val); err != nil {
			return err
		}
		if db.sessionVars == nil {
			db.sessionVars = map[string]string{}
		}
		db.sessionVars[name] = db.optimizerTraceDisplayValue()
		return nil
	case "optimizer_trace_max_mem_size":
		n, err := strconv.ParseInt(strings.TrimSpace(val), 10, 64)
		if err != nil || n < 0 {
			return &mysqlDiagnosticError{code: 1232, state: "42000", message: fmt.Sprintf("Incorrect argument for optimizer_trace_max_mem_size: %s", val)}
		}
		st := db.ensureOptimizerTrace()
		st.mu.Lock()
		st.maxMem = n
		st.mu.Unlock()
		if db.sessionVars == nil {
			db.sessionVars = map[string]string{}
		}
		db.sessionVars[name] = strconv.FormatInt(n, 10)
		return nil
	case "optimizer_trace_features", "end_markers_in_json":
		if db.sessionVars == nil {
			db.sessionVars = map[string]string{}
		}
		db.sessionVars[name] = val
		return nil
	case "sql_mode":
		return db.SetSQLModeChecked(val)
	case "collation_connection", "collation_database", "collation_server":
		norm, err := normalizeCollation(val)
		if err != nil {
			return err
		}
		db.SetCollation(norm)
		if db.sessionVars == nil {
			db.sessionVars = map[string]string{}
		}
		db.sessionVars[name] = norm
	case "character_set_client", "character_set_connection", "character_set_results", "character_set_server", "character_set_database":
		if strings.EqualFold(val, "NULL") {
			// MySQL allows SET <charset var> = NULL to disable conversion
			// (used by connectors such as MySQL Connector/J on connect).
			if db.sessionVars == nil {
				db.sessionVars = map[string]string{}
			}
			db.sessionVars[name] = "NULL"
			return nil
		}
		cs, err := normalizeCharset(val)
		if err != nil {
			return err
		}
		if db.sessionVars == nil {
			db.sessionVars = map[string]string{}
		}
		db.sessionVars[name] = cs
	case "div_precision_increment":
		n, err := strconv.Atoi(strings.TrimSpace(val))
		if err != nil || n < 0 || n > 30 {
			return &mysqlDiagnosticError{code: 1232, state: "42000", message: fmt.Sprintf("Incorrect argument for div_precision_increment: %s", val)}
		}
		if db.sessionVars == nil {
			db.sessionVars = map[string]string{}
		}
		db.sessionVars[name] = strconv.Itoa(n)
	case "time_zone":
		if strings.TrimSpace(val) == "" || strings.EqualFold(strings.TrimSpace(val), "DEFAULT") {
			if db.sessionVars != nil {
				delete(db.sessionVars, name)
			}
			return nil
		}
		canon, err := normalizeTimeZoneSetting(val)
		if err != nil {
			return err
		}
		if db.sessionVars == nil {
			db.sessionVars = map[string]string{}
		}
		db.sessionVars[name] = canon
	default:
		if serverGlobalOnlyVars[name] {
			return &mysqlDiagnosticError{code: 1229, state: "HY000", message: fmt.Sprintf("Variable '%s' is a read only variable", name)}
		}
		if db.sessionVars == nil {
			db.sessionVars = map[string]string{}
		}
		if serverBoolVars[name] {
			on, ok := parseOnOff(val)
			if !ok {
				return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable '%s' can't be set to the value of '%s'", name, val)}
			}
			db.sessionVars[name] = boolONOFF(on)
			return nil
		}
		db.sessionVars[name] = val
	}
	return nil
}

func persistServerVars(dir string, m map[string]string) error {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(persistedVarsPath(dir), append(b, '\n'))
}

func (db *DB) resetPersistSQL(sql string) (Result, bool, error) {
	up := strings.ToUpper(strings.TrimSpace(sql))
	if !strings.HasPrefix(up, "RESET PERSIST") {
		return Result{}, false, nil
	}
	rest := strings.TrimSpace(sql[len("RESET PERSIST"):])
	rest = strings.TrimSpace(strings.TrimSuffix(rest, ";"))
	ifExists := false
	if strings.HasPrefix(strings.ToUpper(rest), "IF EXISTS") {
		ifExists = true
		rest = strings.TrimSpace(rest[len("IF EXISTS"):])
	}
	rest = strings.Trim(strings.TrimSpace(rest), "`'\"")
	c := db.core
	c.varsMu.Lock()
	defer c.varsMu.Unlock()
	if rest == "" || strings.EqualFold(rest, "PERSIST_REQUIRE_SERVER_VAR") {
		if !ifExists && len(c.persistVars) == 0 {
			return Result{Message: "0 persisted variables removed"}, true, nil
		}
		n := len(c.persistVars)
		c.persistVars = map[string]string{}
		_ = persistServerVars(db.dir, c.persistVars)
		return Result{Message: fmt.Sprintf("%d persisted variables removed", n)}, true, nil
	}
	name := strings.ToLower(rest)
	if _, ok := c.persistVars[name]; !ok {
		if ifExists {
			return Result{Message: "0 persisted variables removed"}, true, nil
		}
		return Result{}, true, &mysqlDiagnosticError{code: 1235, state: "42000", message: fmt.Sprintf("Variable '%s' is not persisted", name)}
	}
	delete(c.persistVars, name)
	_ = persistServerVars(db.dir, c.persistVars)
	return Result{Message: "1 persisted variable removed"}, true, nil
}

// varDisplayText formats a system variable for SHOW VARIABLES.
func varDisplayText(name string, val any) string {
	n := strings.ToLower(strings.TrimSpace(name))
	if serverBoolVars[n] {
		switch x := val.(type) {
		case int64:
			return boolONOFF(x != 0)
		case string:
			if on, ok := parseOnOff(x); ok {
				return boolONOFF(on)
			}
		}
	}
	return systemVarText(val)
}
