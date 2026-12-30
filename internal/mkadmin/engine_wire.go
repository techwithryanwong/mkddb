package mkadmin

import (
	"context"
	"database/sql"
	"encoding/csv"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"world.local/playground/internal/mkddb/query"
)

// WireEngine speaks the MySQL wire protocol via go-sql-driver/mysql.
type WireEngine struct {
	db    *sql.DB
	dsn   string
	label string
}

// OpenWire opens a MySQL-protocol connection pool.
func OpenWire(dsn string) (*WireEngine, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, normalizeErr(err)
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(5 * time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, normalizeErr(err)
	}
	return &WireEngine{db: db, dsn: dsn, label: sanitizeDSN(dsn)}, nil
}

func sanitizeDSN(dsn string) string {
	at := strings.LastIndex(dsn, "@")
	if at < 0 {
		return dsn
	}
	cred := dsn[:at]
	if colon := strings.Index(cred, ":"); colon >= 0 {
		cred = cred[:colon] + ":***"
	}
	return cred + dsn[at:]
}

func (e *WireEngine) Kind() string  { return "wire" }
func (e *WireEngine) Label() string { return e.label }
func (e *WireEngine) Capabilities() Capabilities {
	return Capabilities{LocalFiles: false, Backup: false, Metrics: false, Users: true, Compact: false}
}

type sqlQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

type sqlExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func wireQueryRows(ctx context.Context, q sqlQueryer, sqlText string, args []any, opts QueryOptions) (*QueryResult, error) {
	start := time.Now()
	ctx2, cancel := withTimeout(ctx, opts.Timeout)
	defer cancel()
	rows, err := q.QueryContext(ctx2, sqlText, args...)
	if err != nil {
		return nil, normalizeErr(err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, normalizeErr(err)
	}
	res := &QueryResult{Read: true, Columns: cols, DurationMs: durationMs(start)}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for rows.Next() {
		for i := range vals {
			vals[i] = nil
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, normalizeErr(err)
		}
		if opts.MaxRows > 0 && len(res.Rows) >= opts.MaxRows {
			res.Truncated = true
			break
		}
		res.Rows = append(res.Rows, normalizeRow(cols, vals))
	}
	if err := rows.Err(); err != nil {
		return nil, normalizeErr(err)
	}
	res.DurationMs = durationMs(start)
	res.RowCount = len(res.Rows)
	return res, nil
}

func wireExecOne(ctx context.Context, ex sqlExecer, sqlText string, args []any) (*QueryResult, error) {
	start := time.Now()
	res, err := ex.ExecContext(ctx, sqlText, args...)
	if err != nil {
		return nil, normalizeErr(err)
	}
	affected, _ := res.RowsAffected()
	lastID, _ := res.LastInsertId()
	return &QueryResult{RowsAffected: affected, LastInsertID: lastID, DurationMs: durationMs(start)}, nil
}

func (e *WireEngine) Query(ctx context.Context, sqlText string, args []any, opts QueryOptions) (*QueryResult, error) {
	return wireQueryRows(ctx, e.db, sqlText, args, opts)
}

func (e *WireEngine) Exec(ctx context.Context, sqlText string, args []any) (*QueryResult, error) {
	return wireExecOne(ctx, e.db, sqlText, args)
}

func (e *WireEngine) Run(ctx context.Context, sqlText string, args []any, opts QueryOptions) (*QueryResult, error) {
	st, err := query.Parse(sqlText)
	if err != nil {
		return nil, normalizeErr(err)
	}
	if IsReadKind(st.Kind) {
		return e.Query(ctx, sqlText, args, opts)
	}
	return e.Exec(ctx, sqlText, args)
}

func (e *WireEngine) RunBatch(ctx context.Context, stmts []string, opts QueryOptions) ([]*QueryResult, error) {
	conn, err := e.db.Conn(ctx)
	if err != nil {
		return nil, normalizeErr(err)
	}
	defer conn.Close()
	var results []*QueryResult
	for _, stmt := range stmts {
		st, perr := query.Parse(stmt)
		if perr != nil {
			return results, normalizeErr(perr)
		}
		var res *QueryResult
		if IsReadKind(st.Kind) {
			res, err = wireQueryRows(ctx, conn, stmt, nil, opts)
		} else {
			res, err = wireExecOne(ctx, conn, stmt, nil)
		}
		if err != nil {
			return results, err
		}
		results = append(results, res)
	}
	return results, nil
}

func (e *WireEngine) Stream(ctx context.Context, sqlText string, args []any, h StreamHandler) error {
	rows, err := e.db.QueryContext(ctx, sqlText, args...)
	if err != nil {
		return normalizeErr(err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return normalizeErr(err)
	}
	if h.OnColumns != nil {
		if err := h.OnColumns(cols); err != nil {
			return err
		}
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		for i := range vals {
			vals[i] = nil
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return normalizeErr(err)
		}
		if h.OnRow != nil {
			if err := h.OnRow(normalizeRow(cols, vals)); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return normalizeErr(err)
	}
	return nil
}

type wireColumn struct {
	Name     string
	DataType string
	Nullable bool
	IsInt    bool
	IsFloat  bool
}

func (e *WireEngine) tableColumns(ctx context.Context, table string) ([]wireColumn, error) {
	q := "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE FROM information_schema.columns WHERE TABLE_NAME = " + QuoteStringLiteral(table) + " ORDER BY ORDINAL_POSITION"
	res, err := e.Query(ctx, q, nil, QueryOptions{MaxRows: 5000})
	if err != nil {
		return nil, err
	}
	var cols []wireColumn
	for _, row := range res.Rows {
		if len(row) < 3 {
			continue
		}
		name := cellString(row[0])
		dt := strings.ToLower(cellString(row[1]))
		nullable := strings.EqualFold(cellString(row[2]), "YES")
		cols = append(cols, wireColumn{
			Name:     name,
			DataType: dt,
			Nullable: nullable,
			IsInt:    strings.Contains(dt, "int") || dt == "year",
			IsFloat:  strings.Contains(dt, "float") || strings.Contains(dt, "double") || strings.Contains(dt, "decimal") || strings.Contains(dt, "numeric") || dt == "real",
		})
	}
	return cols, nil
}

func cellString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

func convertCSVCell(cell string, col wireColumn) any {
	if cell == `\N` {
		return nil
	}
	if cell == "" && col.Nullable {
		return nil
	}
	if col.IsInt {
		if i, err := strconv.ParseInt(cell, 10, 64); err == nil {
			return i
		}
	}
	if col.IsFloat {
		if f, err := strconv.ParseFloat(cell, 64); err == nil {
			return f
		}
	}
	return cell
}

func (e *WireEngine) ImportCSV(ctx context.Context, table string, r io.Reader) (int64, error) {
	cols, err := e.tableColumns(ctx, table)
	if err != nil {
		return 0, err
	}
	if len(cols) == 0 {
		return 0, &SQLAdminError{Message: fmt.Sprintf("table %q not found or has no columns", table)}
	}
	byName := map[string]int{}
	for i, c := range cols {
		byName[strings.ToLower(c.Name)] = i
	}
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1
	header, err := cr.Read()
	if err == io.EOF {
		return 0, &SQLAdminError{Message: "CSV file is empty"}
	}
	if err != nil {
		return 0, &SQLAdminError{Message: "CSV header: " + err.Error()}
	}
	idx := make([]int, len(header))
	for i, h := range header {
		h = strings.TrimSpace(strings.TrimPrefix(h, "\ufeff"))
		ci, ok := byName[strings.ToLower(h)]
		if !ok {
			return 0, &SQLAdminError{Message: fmt.Sprintf("CSV column %q not found in table %s", h, table)}
		}
		idx[i] = ci
	}
	conn, err := e.db.Conn(ctx)
	if err != nil {
		return 0, normalizeErr(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "START TRANSACTION"); err != nil {
		return 0, normalizeErr(err)
	}
	rolledBack := false
	rollback := func() {
		if !rolledBack {
			rolledBack = true
			_, _ = conn.ExecContext(ctx, "ROLLBACK")
		}
	}
	batchSize := 500 / len(header)
	if batchSize < 1 {
		batchSize = 1
	}
	if batchSize > 100 {
		batchSize = 100
	}
	quotedTable := QuoteIdent(table)
	quotedCols := make([]string, len(header))
	for i := range header {
		quotedCols[i] = QuoteIdent(cols[idx[i]].Name)
	}
	prefix := "INSERT INTO " + quotedTable + " (" + strings.Join(quotedCols, ", ") + ") VALUES "
	rowPlaceholder := "(" + strings.TrimSuffix(strings.Repeat("?, ", len(header)), ", ") + ")"
	var batch [][]any
	var total int64
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		var b strings.Builder
		b.WriteString(prefix)
		for i := range batch {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(rowPlaceholder)
		}
		args := make([]any, 0, len(batch)*len(header))
		for _, row := range batch {
			args = append(args, row...)
		}
		if _, err := conn.ExecContext(ctx, b.String(), args...); err != nil {
			return normalizeErr(err)
		}
		total += int64(len(batch))
		batch = batch[:0]
		return nil
	}
	rowNum := 1
	for {
		rec, rerr := cr.Read()
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			rollback()
			return 0, &SQLAdminError{Message: fmt.Sprintf("CSV row %d: %v", rowNum+1, rerr)}
		}
		rowNum++
		if len(rec) != len(header) {
			rollback()
			return 0, &SQLAdminError{Message: fmt.Sprintf("CSV row %d: expected %d fields, got %d", rowNum, len(header), len(rec))}
		}
		vals := make([]any, len(header))
		for i, cell := range rec {
			vals[i] = convertCSVCell(cell, cols[idx[i]])
		}
		batch = append(batch, vals)
		if len(batch) >= batchSize {
			if err := flush(); err != nil {
				rollback()
				return 0, err
			}
		}
	}
	if err := flush(); err != nil {
		rollback()
		return 0, err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		rollback()
		return 0, normalizeErr(err)
	}
	return total, nil
}

func (e *WireEngine) Close() error {
	if e.db == nil {
		return nil
	}
	return e.db.Close()
}
