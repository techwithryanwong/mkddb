package mkadmin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/go-sql-driver/mysql"

	"world.local/playground/internal/mkddb"
)

// Capabilities describes optional engine features.
type Capabilities struct {
	LocalFiles bool `json:"local_files"`
	Backup     bool `json:"backup"`
	Metrics    bool `json:"metrics"`
	Users      bool `json:"users"`
	Compact    bool `json:"compact"`
}

// QueryOptions controls statement execution.
type QueryOptions struct {
	MaxRows int
	Timeout time.Duration
}

// QueryResult is a normalized result for either a query or an exec.
type QueryResult struct {
	Read         bool     `json:"read"`
	Columns      []string `json:"columns,omitempty"`
	Rows         [][]any  `json:"rows,omitempty"`
	RowCount     int      `json:"row_count,omitempty"`
	RowsAffected int64    `json:"rows_affected,omitempty"`
	LastInsertID int64    `json:"last_insert_id,omitempty"`
	Message      string   `json:"message,omitempty"`
	DurationMs   float64  `json:"duration_ms"`
	Truncated    bool     `json:"truncated,omitempty"`
}

// StreamHandler receives streaming query results.
type StreamHandler struct {
	OnColumns func([]string) error
	OnRow     func([]any) error
}

// Engine is the common interface implemented by the local and wire backends.
type Engine interface {
	Query(ctx context.Context, sql string, args []any, opts QueryOptions) (*QueryResult, error)
	Exec(ctx context.Context, sql string, args []any) (*QueryResult, error)
	Run(ctx context.Context, sql string, args []any, opts QueryOptions) (*QueryResult, error)
	Stream(ctx context.Context, sql string, args []any, h StreamHandler) error
	ImportCSV(ctx context.Context, table string, r io.Reader) (int64, error)
	Capabilities() Capabilities
	Kind() string
	Label() string
	Close() error
}

// BatchRunner executes a sequence of statements on one pinned session when the
// engine supports it (used for multi-statement SQL console requests).
type BatchRunner interface {
	RunBatch(ctx context.Context, stmts []string, opts QueryOptions) ([]*QueryResult, error)
}

// SQLAdminError carries MySQL-style error metadata for the UI.
type SQLAdminError struct {
	Code    int    `json:"code,omitempty"`
	State   string `json:"state,omitempty"`
	Message string `json:"message"`
}

func (e *SQLAdminError) Error() string { return e.Message }

func normalizeErr(err error) error {
	if err == nil {
		return nil
	}
	var ae *SQLAdminError
	if errors.As(err, &ae) {
		return ae
	}
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		state := ""
		if len(me.SQLState) > 0 {
			state = string(me.SQLState[:])
		}
		return &SQLAdminError{Code: int(me.Number), State: state, Message: me.Message}
	}
	if code, state := mkddb.ErrorCode(err); code != 0 || state != "" {
		return &SQLAdminError{Code: code, State: state, Message: err.Error()}
	}
	return &SQLAdminError{Message: err.Error()}
}

func withTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

func execErrorMessage(err error) string {
	if err == nil {
		return ""
	}
	var ae *SQLAdminError
	if errors.As(err, &ae) && ae.Code != 0 {
		return fmt.Sprintf("ERROR %d: %s", ae.Code, ae.Message)
	}
	return err.Error()
}
