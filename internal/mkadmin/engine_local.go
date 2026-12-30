package mkadmin

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"world.local/playground/internal/mkddb"
	"world.local/playground/internal/mkddb/query"
)

// LocalEngine runs directly against an open mkddb data directory.
type LocalEngine struct {
	db  *mkddb.DB
	dir string
	mu  sync.Mutex
}

// OpenLocal opens a mkddb data directory for direct admin access.
func OpenLocal(dir string, disableHistory bool) (*LocalEngine, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	db, err := mkddb.OpenWithOptions(abs, mkddb.OpenOptions{DisableHistory: disableHistory})
	if err != nil {
		return nil, err
	}
	return &LocalEngine{db: db, dir: abs}, nil
}

func (e *LocalEngine) Kind() string { return "local" }

func (e *LocalEngine) Label() string { return e.dir }

func (e *LocalEngine) Dir() string { return e.dir }

func (e *LocalEngine) DB() *mkddb.DB { return e.db }

func (e *LocalEngine) Capabilities() Capabilities {
	return Capabilities{LocalFiles: true, Backup: true, Metrics: true, Users: true, Compact: true}
}

func (e *LocalEngine) Query(ctx context.Context, sql string, args []any, opts QueryOptions) (*QueryResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.queryLocked(ctx, sql, args, opts)
}

func (e *LocalEngine) queryLocked(ctx context.Context, sql string, args []any, opts QueryOptions) (*QueryResult, error) {
	start := time.Now()
	st, err := query.Parse(sql)
	if err != nil {
		return nil, normalizeErr(err)
	}
	ctx2, cancel := withTimeout(ctx, opts.Timeout)
	defer cancel()
	rs, err := e.db.QueryStatementContext(ctx2, st, sql, args...)
	if err != nil {
		return nil, normalizeErr(err)
	}
	res := &QueryResult{Read: true, Columns: append([]string(nil), rs.Columns...), DurationMs: durationMs(start)}
	rows := rs.Rows
	if opts.MaxRows > 0 && len(rows) > opts.MaxRows {
		rows = rows[:opts.MaxRows]
		res.Truncated = true
	}
	res.Rows = make([][]any, len(rows))
	for i, row := range rows {
		res.Rows[i] = normalizeRow(rs.Columns, row)
	}
	res.RowCount = len(res.Rows)
	return res, nil
}

func (e *LocalEngine) Exec(ctx context.Context, sql string, args []any) (*QueryResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.execLocked(sql, args)
}

func (e *LocalEngine) execLocked(sql string, args []any) (*QueryResult, error) {
	start := time.Now()
	res, err := e.db.ExecParams(sql, args...)
	if err != nil {
		return nil, normalizeErr(err)
	}
	return &QueryResult{
		RowsAffected: res.RowsAffected,
		LastInsertID: res.LastInsertID,
		Message:      res.Message,
		DurationMs:   durationMs(start),
	}, nil
}

func (e *LocalEngine) Run(ctx context.Context, sql string, args []any, opts QueryOptions) (*QueryResult, error) {
	read, err := ClassifySQL(sql)
	if err != nil {
		return nil, err
	}
	if read {
		return e.Query(ctx, sql, args, opts)
	}
	return e.Exec(ctx, sql, args)
}

func (e *LocalEngine) Stream(ctx context.Context, sql string, args []any, h StreamHandler) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	st, err := query.Parse(sql)
	if err != nil {
		return normalizeErr(err)
	}
	rs, err := e.db.QueryStatementContext(ctx, st, sql, args...)
	if err != nil {
		return normalizeErr(err)
	}
	if h.OnColumns != nil {
		if err := h.OnColumns(rs.Columns); err != nil {
			return err
		}
	}
	for _, row := range rs.Rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if h.OnRow != nil {
			if err := h.OnRow(normalizeRow(rs.Columns, row)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *LocalEngine) RunBatch(ctx context.Context, stmts []string, opts QueryOptions) ([]*QueryResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var results []*QueryResult
	for _, stmt := range stmts {
		st, err := query.Parse(stmt)
		if err != nil {
			return results, normalizeErr(err)
		}
		var res *QueryResult
		if IsReadKind(st.Kind) {
			res, err = e.queryLocked(ctx, stmt, nil, opts)
		} else {
			res, err = e.execLocked(stmt, nil)
		}
		if err != nil {
			return results, err
		}
		results = append(results, res)
	}
	return results, nil
}

func (e *LocalEngine) ImportCSV(ctx context.Context, table string, r io.Reader) (int64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	res, err := e.db.ImportCSV(table, r)
	if err != nil {
		return 0, normalizeErr(err)
	}
	return res.RowsAffected, nil
}

// Every method below is local-only and called via type assertion by handlers.

func (e *LocalEngine) BackupTo(dst string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.db.BackupTo(dst)
}

func (e *LocalEngine) Compact(resetBinlog bool) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.db.Compact(resetBinlog)
}

func (e *LocalEngine) TruncateRow(table string) (*mkddb.TableCompactReport, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.db.TruncateRow(table)
}

func (e *LocalEngine) MetricsSnapshot() map[string]int64 {
	return e.db.MetricsSnapshot()
}

func (e *LocalEngine) HistoryDisabled() bool {
	return e.db.HistoryDisabled()
}

func (e *LocalEngine) AtomicWriteFile(path string, data []byte, mode os.FileMode) error {
	return os.WriteFile(path, data, mode)
}

func (e *LocalEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.db == nil {
		return nil
	}
	err := e.db.Close()
	e.db = nil
	return err
}

// DiskFiles returns the file listing for the data directory.
func (e *LocalEngine) DiskFiles() ([]FileInfo, int64, error) {
	entries, err := os.ReadDir(e.dir)
	if err != nil {
		return nil, 0, err
	}
	var files []FileInfo
	var total int64
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		info, err := ent.Info()
		if err != nil {
			continue
		}
		files = append(files, FileInfo{Name: ent.Name(), Size: info.Size()})
		total += info.Size()
	}
	return files, total, nil
}

// LocalTableFiles returns on-disk file sizes for a table.
func (e *LocalEngine) TableFiles(table string) (map[string]int64, error) {
	sch, err := e.db.TableSchema(table)
	if err != nil || sch == nil {
		return nil, fmt.Errorf("schema unavailable: %v", err)
	}
	fdb, wal, hist := mkddb.TableFilePaths(e.dir, sch)
	out := map[string]int64{}
	for _, p := range []string{fdb, wal, hist} {
		if st, err := os.Stat(p); err == nil {
			out[filepath.Ext(p)] += st.Size()
		}
	}
	return out, nil
}

func durationMs(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000.0
}
