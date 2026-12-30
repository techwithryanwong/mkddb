package mkddb

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// TablespaceDef is persisted InnoDB-style tablespace metadata.
type TablespaceDef struct {
	Name          string `json:"name"`
	Engine        string `json:"engine,omitempty"`
	File          string `json:"file,omitempty"`
	FileBlockSize int64  `json:"file_block_size,omitempty"`
	Encryption    string `json:"encryption,omitempty"`
	Comment       string `json:"comment,omitempty"`
}

var knownStorageEngines = map[string]string{
	"innodb": "InnoDB", "myisam": "MyISAM", "memory": "MEMORY", "heap": "MEMORY",
	"csv": "CSV", "archive": "ARCHIVE", "blackhole": "BLACKHOLE", "federated": "FEDERATED",
	"mrg_myisam": "MRG_MYISAM", "merge": "MRG_MYISAM", "performance_schema": "PERFORMANCE_SCHEMA",
	"mkddb": "mkddb", "default": "", "example": "EXAMPLE", "temp_table": "",
}

func normalizeStorageEngineName(v string) string {
	v = strings.TrimSpace(strings.Trim(v, "'\"`"))
	return strings.ToLower(v)
}

// resolveStorageEngine validates a requested engine against the known engine
// catalog, applying NO_ENGINE_SUBSTITUTION (error 1286) vs substitution warning.
func (db *DB) resolveStorageEngine(raw string) (string, error) {
	raw = strings.TrimSpace(strings.Trim(raw, "'\"`"))
	low := strings.ToLower(raw)
	if low == "" || low == "default" {
		if v, ok := db.serverVarValue("default_storage_engine"); ok {
			if s := fmt.Sprint(v); s != "" && s != "mkddb" {
				return s, nil
			}
		}
		return "InnoDB", nil
	}
	if canonical, ok := knownStorageEngines[low]; ok {
		if canonical == "" {
			return "InnoDB", nil
		}
		return canonical, nil
	}
	if db.sqlModeHas("NO_ENGINE_SUBSTITUTION") {
		return "", &mysqlDiagnosticError{code: 1286, state: "42000", message: fmt.Sprintf("Unknown storage engine '%s'", raw)}
	}
	db.addWarning("Warning", 1286, fmt.Sprintf("Unknown storage engine '%s'", raw))
	return "InnoDB", nil
}

func normalizeRowFormat(raw string) (string, error) {
	r := strings.ToUpper(strings.TrimSpace(raw))
	switch r {
	case "", "DEFAULT":
		return "", nil
	case "FIXED", "DYNAMIC", "COMPRESSED", "REDUNDANT", "COMPACT", "PAGE":
		return r, nil
	}
	return "", &mysqlDiagnosticError{code: 1235, state: "42000", message: fmt.Sprintf("Unsupported row format '%s'", raw)}
}

func (db *DB) tablespaceDef(name string) (*TablespaceDef, bool) {
	if db == nil || db.cat == nil || db.cat.Tablespaces == nil {
		return nil, false
	}
	d, ok := db.cat.Tablespaces[strings.ToLower(strings.Trim(name, "`'\" "))]
	return d, ok
}

func (db *DB) sortedTablespaceDefs() []*TablespaceDef {
	if db == nil || db.cat == nil {
		return nil
	}
	names := make([]string, 0, len(db.cat.Tablespaces))
	for n := range db.cat.Tablespaces {
		names = append(names, n)
	}
	sort.Strings(names)
	out := make([]*TablespaceDef, 0, len(names))
	for _, n := range names {
		if d := db.cat.Tablespaces[n]; d != nil {
			out = append(out, d)
		}
	}
	return out
}

// applyCreateTableOptions validates and applies table options captured by the
// parser (engine substitution, row format, tablespace, compression, etc.).
func (db *DB) applyCreateTableOptions(s *Schema, c *query.CreateTable) error {
	if db == nil || c == nil || s == nil {
		return nil
	}
	if c.Engine != "" {
		eng, err := db.resolveStorageEngine(c.Engine)
		if err != nil {
			return err
		}
		s.Engine = eng
	} else {
		eng, err := db.resolveStorageEngine("")
		if err != nil {
			return err
		}
		s.Engine = eng
	}
	if c.RowFormat != "" {
		rf, err := normalizeRowFormat(c.RowFormat)
		if err != nil {
			return err
		}
		s.RowFormat = rf
	}
	if c.Tablespace != "" {
		ts := strings.Trim(c.Tablespace, "`'\" ")
		if _, ok := db.tablespaceDef(ts); !ok {
			return &mysqlDiagnosticError{code: 3118, state: "HY000", message: fmt.Sprintf("Tablespace '%s' does not exist", ts)}
		}
		s.Tablespace = strings.ToLower(ts)
	}
	if c.Compression != "" {
		s.Compression = strings.ToUpper(strings.Trim(c.Compression, "'\"`"))
	}
	if c.Encryption != "" {
		s.Encryption = strings.ToUpper(strings.Trim(c.Encryption, "'\"`"))
	}
	if c.Comment != "" {
		s.Comment = c.Comment
	}
	if c.BackfillRow != "" {
		bf, err := parseBackfillRowSetting(c.BackfillRow)
		if err != nil {
			return err
		}
		s.BackfillRow = bf
	}
	if !db.sqlModeHas("NO_DIR_IN_CREATE") {
		if c.DataDirectory != "" {
			if err := validateTableDirectoryPath(c.DataDirectory); err != nil {
				return err
			}
			s.DataDirectory = strings.TrimSpace(c.DataDirectory)
		}
		if c.IndexDirectory != "" {
			if err := validateTableDirectoryPath(c.IndexDirectory); err != nil {
				return err
			}
			s.IndexDirectory = strings.TrimSpace(c.IndexDirectory)
		}
		if c.PartitionSQL != "" {
			for _, m := range rePartitionDirOption.FindAllStringSubmatch(c.PartitionSQL, -1) {
				if err := validateTableDirectoryPath(m[1]); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

var rePartitionDirOption = regexp.MustCompile(`(?i)\b(?:DATA|INDEX)\s+DIRECTORY\s*(?:=\s*)?'((?:[^'\\]|\\.)*)'`)

func validateTableDirectoryPath(path string) error {
	p := strings.TrimSpace(strings.Trim(path, "'\"`"))
	if p == "" || !strings.HasPrefix(p, "/") || strings.ContainsRune(p, 0) {
		return &mysqlDiagnosticError{code: 1525, state: "HY000", message: fmt.Sprintf("Incorrect path value: '%s'", p)}
	}
	return nil
}

var (
	reCreateTablespace = regexp.MustCompile(`(?is)^\s*create\s+tablespace\s+(if\s+not\s+exists\s+)?([^\s;]+)\s*(.*)$`)
	reAlterTablespace  = regexp.MustCompile(`(?is)^\s*alter\s+tablespace\s+([^\s;]+)\s+(.*)$`)
	reDropTablespace   = regexp.MustCompile(`(?is)^\s*drop\s+tablespace\s+(if\s+exists\s+)?([^\s;]+)\s*;?\s*$`)
	reTSOption         = regexp.MustCompile(`(?is)\b(add\s+datafile|datafile|file_block_size|engine|encryption|comment|rename\s+to)\b\s*(?:=\s*)?(?:'((?:[^'\\]|\\.)*)'|"((?:[^"\\]|\\.)*)"|([0-9A-Za-z_.-]+))`)
)

func parseTablespaceOptions(rest string, def *TablespaceDef) {
	for _, m := range reTSOption.FindAllStringSubmatch(rest, -1) {
		key := strings.ToUpper(strings.Join(strings.Fields(m[1]), " "))
		val := m[2]
		if val == "" {
			val = m[3]
		}
		if val == "" {
			val = m[4]
		}
		switch key {
		case "ADD DATAFILE", "DATAFILE":
			def.File = val
		case "FILE_BLOCK_SIZE":
			if n, err := strconv.ParseInt(val, 10, 64); err == nil {
				def.FileBlockSize = n
			}
		case "ENGINE":
			def.Engine = strings.Trim(val, "'\"")
		case "ENCRYPTION":
			def.Encryption = strings.ToUpper(strings.Trim(val, "'\""))
		case "COMMENT":
			def.Comment = val
		}
	}
}

func (db *DB) tablespaceDatafilePath(def *TablespaceDef) string {
	if def == nil {
		return ""
	}
	base := filepath.Base(strings.TrimSpace(def.File))
	if base == "." || base == "/" || base == "" || base == string(filepath.Separator) {
		base = def.Name + ".ibd"
	}
	return filepath.Join(db.dir, "tablespaces", base)
}

const tablespaceInitialSize = 12 << 20

func ensureTablespaceFile(path string) error {
	if path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if st, err := f.Stat(); err == nil && st.Size() == 0 {
		if _, err := f.WriteAt([]byte("MKDDTS01"), 0); err != nil {
			return err
		}
	}
	return f.Truncate(tablespaceInitialSize)
}

func removeTablespaceFile(path string) error {
	if path == "" {
		return nil
	}
	err := os.Remove(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (db *DB) ensureTablespaceFiles() {
	if db == nil || db.cat == nil {
		return
	}
	for _, d := range db.cat.Tablespaces {
		if d == nil {
			continue
		}
		_ = ensureTablespaceFile(db.tablespaceDatafilePath(d))
	}
}

func (db *DB) tablespaceFileSize(def *TablespaceDef) int64 {
	path := db.tablespaceDatafilePath(def)
	if path == "" {
		return 0
	}
	if st, err := os.Stat(path); err == nil {
		return st.Size()
	}
	return 0
}

func (db *DB) execTablespaceSQL(sql string) (Result, bool, error) {
	trimmed := strings.TrimSpace(stripSQLComments(sql))
	up := strings.ToUpper(trimmed)
	if strings.HasPrefix(up, "CREATE TABLESPACE") {
		m := reCreateTablespace.FindStringSubmatch(trimmed)
		if m == nil {
			return Result{}, true, fmt.Errorf("invalid CREATE TABLESPACE statement")
		}
		ifNotExists := strings.TrimSpace(m[1]) != ""
		name := strings.ToLower(strings.Trim(m[2], "`'\" "))
		if name == "" {
			return Result{}, true, &mysqlDiagnosticError{code: 1064, state: "42000", message: "CREATE TABLESPACE requires a name"}
		}
		if _, exists := db.tablespaceDef(name); exists {
			if ifNotExists {
				return Result{Message: fmt.Sprintf("Tablespace '%s' exists", name)}, true, nil
			}
			return Result{}, true, &mysqlDiagnosticError{code: 1813, state: "HY000", message: fmt.Sprintf("Tablespace '%s' exists", name)}
		}
		def := &TablespaceDef{Name: name, Engine: "InnoDB", File: name + ".ibd"}
		parseTablespaceOptions(strings.TrimSuffix(strings.TrimSpace(m[3]), ";"), def)
		if def.Engine != "" {
			eng, err := db.resolveStorageEngine(def.Engine)
			if err != nil {
				return Result{}, true, err
			}
			def.Engine = eng
		}
		if db.cat.Tablespaces == nil {
			db.cat.Tablespaces = map[string]*TablespaceDef{}
		}
		if err := ensureTablespaceFile(db.tablespaceDatafilePath(def)); err != nil {
			return Result{}, true, err
		}
		db.cat.Tablespaces[name] = def
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("Tablespace '%s' created", name)}, true, nil
	}
	if strings.HasPrefix(up, "ALTER TABLESPACE") {
		m := reAlterTablespace.FindStringSubmatch(trimmed)
		if m == nil {
			return Result{}, true, fmt.Errorf("invalid ALTER TABLESPACE statement")
		}
		name := strings.ToLower(strings.Trim(m[1], "`'\" "))
		def, exists := db.tablespaceDef(name)
		if !exists {
			return Result{}, true, &mysqlDiagnosticError{code: 3118, state: "HY000", message: fmt.Sprintf("Tablespace '%s' does not exist", name)}
		}
		rest := strings.TrimSuffix(strings.TrimSpace(m[2]), ";")
		parseTablespaceOptions(rest, def)
		if rn := regexp.MustCompile(`(?is)^rename\s+to\s+([^\s;]+)`).FindStringSubmatch(rest); rn != nil {
			newName := strings.ToLower(strings.Trim(rn[1], "`'\" "))
			if _, clash := db.tablespaceDef(newName); clash {
				return Result{}, true, &mysqlDiagnosticError{code: 1813, state: "HY000", message: fmt.Sprintf("Tablespace '%s' exists", newName)}
			}
			delete(db.cat.Tablespaces, name)
			def.Name = newName
			db.cat.Tablespaces[newName] = def
			for _, s := range db.cat.Tables {
				if strings.EqualFold(s.Tablespace, name) {
					s.Tablespace = newName
				}
			}
		}
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("Tablespace '%s' altered", def.Name)}, true, nil
	}
	if strings.HasPrefix(up, "DROP TABLESPACE") {
		m := reDropTablespace.FindStringSubmatch(trimmed)
		if m == nil {
			return Result{}, true, fmt.Errorf("invalid DROP TABLESPACE statement")
		}
		ifExists := strings.TrimSpace(m[1]) != ""
		name := strings.ToLower(strings.Trim(m[2], "`'\" "))
		if _, exists := db.tablespaceDef(name); !exists {
			if ifExists {
				return Result{Message: fmt.Sprintf("Tablespace '%s' does not exist", name)}, true, nil
			}
			return Result{}, true, &mysqlDiagnosticError{code: 3118, state: "HY000", message: fmt.Sprintf("Tablespace '%s' does not exist", name)}
		}
		for _, s := range db.cat.Tables {
			if strings.EqualFold(s.Tablespace, name) {
				return Result{}, true, &mysqlDiagnosticError{code: 3120, state: "HY000", message: fmt.Sprintf("Tablespace '%s' is not empty", name)}
			}
		}
		def, _ := db.tablespaceDef(name)
		if err := removeTablespaceFile(db.tablespaceDatafilePath(def)); err != nil {
			return Result{}, true, err
		}
		delete(db.cat.Tablespaces, name)
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("Tablespace '%s' dropped", name)}, true, nil
	}
	return Result{}, false, nil
}
