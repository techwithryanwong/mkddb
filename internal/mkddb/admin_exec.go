package mkddb

import (
	"fmt"
	"regexp"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

var reTruncate = regexp.MustCompile(`(?is)^\s*truncate(?:\s+table)?\s+([^\s;]+)`)
var reTruncateRow = regexp.MustCompile(`(?is)^\s*truncaterow(?:\s+table)?\s*\(?\s*['"]?([^\s;)'"]+)`)
var reRenameTables = regexp.MustCompile(`(?is)^\s*rename\s+table\s+(.+)$`)

func parseRenamePairs(rest string) [][2]string {
	rest = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), ";"))
	parts := strings.Split(rest, ",")
	var out [][2]string
	for _, p := range parts {
		low := strings.ToLower(p)
		i := strings.Index(low, " to ")
		if i < 0 {
			continue
		}
		a := strings.TrimSpace(p[:i])
		b := strings.TrimSpace(p[i+4:])
		// Rename can contain db qualifiers; cleanTableToken keeps last segment.
		out = append(out, [2]string{cleanTableToken(a), cleanTableToken(b)})
	}
	return out
}

func (db *DB) execAdminSQL(st *query.Statement, sql string, params []any) (Result, bool, error) {
	if res, handled, err := db.resetPersistSQL(sql); handled {
		return res, true, err
	}
	if res, handled, err := db.execResourceGroupSQL(sql); handled {
		return res, true, err
	}
	if res, handled, err := db.execTablespaceSQL(sql); handled {
		return res, true, err
	}
	if res, handled, err := db.execAuthzSQL(sql); handled {
		return res, true, err
	}
	if res, handled, err := db.execTriggerEventSQL(sql); handled {
		return res, true, err
	}
	if res, handled, err := db.execPluginSQL(sql); handled {
		return res, true, err
	}
	if res, handled, err := db.execReplicationSQL(sql); handled {
		return res, true, err
	}
	if res, handled, err := db.execXASQL(sql); handled {
		return res, true, err
	}
	switch st.Kind {
	case "set":
		if handled, err := db.execSetSQL(sql); handled {
			return Result{Message: "set accepted"}, true, err
		}
		if handled, err := db.execSetUserVarSQL(sql); handled {
			return Result{Message: "set accepted"}, true, err
		}
		return Result{Message: "SET accepted"}, true, nil
	case "use":
		if m := regexp.MustCompile(`(?is)^\s*use\s+([^\s;]+)`).FindStringSubmatch(sql); m != nil {
			db.SetCurrentDatabase(cleanTableToken(m[1]))
		}
		return Result{Message: "Database changed"}, true, nil
	case "transaction":
		return db.execTransactionSQL(sql)
	case "flush", "lock", "unlock", "reset", "kill", "grant":
		// Server-level/cache/lock/grant controls have no separate persistent
		// behavior in the embedded single-writer engine.
		return Result{Message: strings.ToUpper(st.Kind) + " accepted (no persistent state change)"}, true, nil
	case "purge", "revert", "stream", "vstream":
		return Result{Message: strings.ToUpper(st.Kind) + " accepted (no persistent state change)"}, true, nil
	case "create_database", "drop_database", "alter_database":
		return Result{Message: strings.ToUpper(st.Kind) + " accepted (mkddb uses one database directory)"}, true, nil
	case "alter_vschema", "alter_vitess_migration":
		return Result{Message: "Vitess-specific metadata command accepted as no-op by mkddb"}, true, nil
	case "create_other", "drop_other", "alter_other", "rename_other":
		if st.Kind == "alter_other" {
			if res, handled, err := db.execAlterRoutineSQL(sql); handled {
				return res, true, err
			}
		}
		return Result{Message: st.Kind + " accepted as no-op"}, true, nil
	case "table_admin":
		if handled, err := db.analyzeTablesFromSQL(sql); handled {
			if err != nil {
				return Result{}, true, err
			}
			return Result{Message: "table analyzed"}, true, nil
		}
		return Result{Message: "table admin command accepted"}, true, nil
	case "truncate":
		m := reTruncate.FindStringSubmatch(sql)
		if m == nil {
			return Result{}, true, fmt.Errorf("invalid TRUNCATE statement")
		}
		if err := db.truncateTableLocked(cleanTableToken(m[1])); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "table truncated"}, true, nil
	case "truncaterow":
		tbl := ""
		if st != nil {
			tbl = st.TruncateRowTable
		}
		if tbl == "" {
			if m := reTruncateRow.FindStringSubmatch(sql); m != nil {
				tbl = m[1]
			}
		}
		if tbl == "" {
			return Result{}, true, fmt.Errorf("invalid TRUNCATEROW statement")
		}
		report, err := db.truncateRowLocked(cleanTableToken(tbl))
		if err != nil {
			return Result{}, true, err
		}
		msg := fmt.Sprintf("table compacted: %d live row(s), %d slot(s) reclaimed, %d id(s) remapped, .fdb %d -> %d bytes",
			report.LiveRows, report.ReclaimedSlots, report.IDsRemapped, report.DataBytesBefore, report.DataBytesAfter)
		if !report.Changed {
			msg = fmt.Sprintf("table already compact: %d live row(s), %d slot(s)", report.LiveRows, report.SlotsBefore)
		}
		return Result{Message: msg}, true, nil
	case "rename_table":
		m := reRenameTables.FindStringSubmatch(sql)
		if m == nil {
			return Result{}, true, fmt.Errorf("invalid RENAME TABLE statement")
		}
		pairs := parseRenamePairs(m[1])
		if len(pairs) == 0 {
			return Result{}, true, fmt.Errorf("invalid RENAME TABLE statement")
		}
		if err := db.renameTablesAtomicLocked(pairs); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "table renamed"}, true, nil
	case "do":
		trimmed := strings.TrimSpace(sql)
		up := strings.ToUpper(trimmed)
		if strings.HasPrefix(up, "DO ") {
			rest := strings.TrimSpace(trimmed[3:])
			selSt, err := query.Parse("SELECT " + rest)
			if err != nil {
				return Result{}, true, err
			}
			if selSt.Kind == "select" && selSt.Select != nil {
				ctx := newEvalCtx(db, params, nil)
				env := ctx.withRow(&rowCtx{rel: &relation{}, vals: nil})
				for _, it := range selSt.Select.Items {
					if it.Expr == nil {
						continue
					}
					if _, err := evalE(env, it.Expr); err != nil {
						return Result{}, true, err
					}
				}
				return Result{Message: "0 row(s) affected"}, true, nil
			}
		}
		return Result{}, true, fmt.Errorf("invalid DO statement")
	case "alter_table":
		return db.execAlterTableSQL(sql, params)
	case "create_index", "drop_index":
		return db.execIndexSQL(st.Kind, sql)
	case "create_view", "drop_view", "alter_view":
		return db.execViewSQL(st.Kind, sql)
	case "create_procedure", "create_function", "drop_routine":
		return db.execRoutineSQL(st.Kind, sql)
	case "call":
		return db.execCallSQL(sql, params)
	case "prepare", "execute", "deallocate", "drop_prepare":
		return db.execPrepareSQL(st.Kind, sql, params)
	case "load":
		if res, handled, err := db.execLoadDataSQLSelf(sql, params, nil); handled {
			return res, true, err
		}
		return Result{}, true, fmt.Errorf("LOAD DATA is not supported yet")
	}
	return Result{}, false, nil
}

func (db *DB) execTransactionSQL(sql string) (Result, bool, error) {
	up := strings.ToUpper(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sql), ";")))
	switch {
	case strings.HasPrefix(up, "START TRANSACTION"), up == "BEGIN", up == "BEGIN WORK":
		if err := db.BeginTransaction(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "transaction started"}, true, nil
	case up == "COMMIT", up == "COMMIT WORK":
		if err := db.CommitTransaction(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "transaction committed"}, true, nil
	case strings.HasPrefix(up, "ROLLBACK"):
		if strings.HasPrefix(up, "ROLLBACK TO ") {
			name := strings.TrimSpace(sql[strings.Index(up, " TO ")+4:])
			if strings.HasPrefix(strings.ToUpper(name), "SAVEPOINT ") {
				name = strings.TrimSpace(name[len("SAVEPOINT "):])
			}
			if err := db.RollbackToSavepoint(name); err != nil {
				return Result{}, true, err
			}
			return Result{Message: "rolled back to savepoint"}, true, nil
		}
		if err := db.RollbackTransaction(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "transaction rolled back"}, true, nil
	case strings.HasPrefix(up, "SAVEPOINT "):
		name := strings.TrimSpace(sql[len("SAVEPOINT "):])
		name = strings.Trim(name, "`")
		if err := db.Savepoint(name); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "savepoint created"}, true, nil
	case strings.HasPrefix(up, "RELEASE SAVEPOINT "):
		name := strings.TrimSpace(sql[len("RELEASE SAVEPOINT "):])
		name = strings.Trim(name, "`")
		db.ReleaseSavepoint(name)
		return Result{Message: "savepoint released"}, true, nil
	}
	return Result{}, true, fmt.Errorf("unsupported transaction statement")
}
