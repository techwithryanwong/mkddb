package adminhttp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkadmin"
)

func (s *Server) liveSnapshot(ctx context.Context) map[string]any {
	eng := s.cfg.Engine
	snap := map[string]any{
		"time":   time.Now().UTC().Format(time.RFC3339Nano),
		"engine": eng.Kind(),
	}
	metrics := map[string]int64{}
	if le, ok := eng.(*mkadmin.LocalEngine); ok {
		for k, v := range le.MetricsSnapshot() {
			metrics[k] = v
		}
		snap["history_disabled"] = le.HistoryDisabled()
	} else {
		if res, err := eng.Query(ctx, "SHOW STATUS", nil, mkadmin.QueryOptions{MaxRows: 2000, Timeout: 5 * time.Second}); err == nil {
			status := map[string]string{}
			for _, row := range res.Rows {
				if len(row) < 2 {
					continue
				}
				k := exportCellString(row[0])
				v := exportCellString(row[1])
				status[k] = v
				if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
					metrics[k] = n
				}
			}
			snap["status"] = status
		}
	}
	snap["metrics"] = metrics
	if pl, err := mkadmin.Processlist(ctx, eng); err == nil {
		rows := pl.Rows
		if len(rows) > 100 {
			rows = rows[:100]
		}
		snap["processlist"] = map[string]any{"columns": pl.Columns, "rows": rows}
	} else {
		snap["processlist"] = map[string]any{"columns": []string{}, "rows": [][]any{}}
	}
	return snap
}

func (s *Server) handleStatusStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, &mkadmin.SQLAdminError{Message: "streaming unsupported"})
		return
	}
	interval := 2 * time.Second
	if v := r.URL.Query().Get("interval_ms"); v != "" {
		if ms, err := strconv.Atoi(v); err == nil {
			if ms < 500 {
				ms = 500
			}
			if ms > 10000 {
				ms = 10000
			}
			interval = time.Duration(ms) * time.Millisecond
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	send := func() bool {
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		snap := s.liveSnapshot(ctx)
		cancel()
		data, err := json.Marshal(snap)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", data); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}
	if !send() {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-s.stopCh:
			return
		case <-ticker.C:
			if !send() {
				return
			}
		}
	}
}

type slowLogEntry struct {
	Time         string  `json:"time,omitempty"`
	QueryTime    float64 `json:"query_time"`
	LockTime     float64 `json:"lock_time,omitempty"`
	RowsSent     int64   `json:"rows_sent,omitempty"`
	RowsExamined int64   `json:"rows_examined,omitempty"`
	Timestamp    int64   `json:"timestamp,omitempty"`
	SQL          string  `json:"sql"`
}

func parseSlowLogTail(path string, limit int) ([]slowLogEntry, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	const maxRead = 4 << 20
	size := st.Size()
	start := int64(0)
	if size > maxRead {
		start = size - maxRead
	}
	buf := make([]byte, size-start)
	if _, err := f.ReadAt(buf, start); err != nil && err != io.EOF {
		return nil, err
	}
	lines := strings.Split(string(buf), "\n")
	var entries []slowLogEntry
	var cur *slowLogEntry
	var sqlLines []string
	flush := func() {
		if cur == nil {
			return
		}
		cur.SQL = strings.TrimSpace(strings.Join(sqlLines, "\n"))
		if cur.SQL != "" || cur.Time != "" || cur.QueryTime != 0 {
			entries = append(entries, *cur)
		}
		cur = nil
		sqlLines = nil
	}
	var lastTime string
	for _, raw := range lines {
		line := strings.TrimRight(raw, "\r")
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "# Time: "):
			flush()
			lastTime = strings.TrimSpace(strings.TrimPrefix(line, "# Time: "))
			cur = &slowLogEntry{Time: lastTime}
		case strings.HasPrefix(line, "# Query_time:"):
			if cur == nil {
				cur = &slowLogEntry{Time: lastTime}
			}
			fields := strings.Fields(line)
			for i := 0; i+1 < len(fields); i++ {
				key := strings.TrimSuffix(fields[i], ":")
				val := fields[i+1]
				switch strings.ToLower(key) {
				case "query_time":
					cur.QueryTime, _ = strconv.ParseFloat(val, 64)
					i++
				case "lock_time":
					cur.LockTime, _ = strconv.ParseFloat(val, 64)
					i++
				case "rows_sent":
					cur.RowsSent, _ = strconv.ParseInt(val, 10, 64)
					i++
				case "rows_examined":
					cur.RowsExamined, _ = strconv.ParseInt(val, 10, 64)
					i++
				}
			}
		case strings.HasPrefix(trimmed, "SET timestamp="):
			if cur == nil {
				cur = &slowLogEntry{Time: lastTime}
			}
			num := strings.TrimPrefix(trimmed, "SET timestamp=")
			num = strings.TrimSuffix(num, ";")
			cur.Timestamp, _ = strconv.ParseInt(strings.TrimSpace(num), 10, 64)
		case trimmed == "":
			// keep blank lines inside multi-line SQL out
		case strings.HasPrefix(line, "#"):
			// ignore other comment lines
		default:
			if cur == nil {
				continue
			}
			sqlLines = append(sqlLines, line)
		}
	}
	flush()
	if len(entries) > limit {
		entries = entries[len(entries)-limit:]
	}
	// newest first
	for i, j := 0, len(entries)-1; i < j; i, j = i+1, j-1 {
		entries[i], entries[j] = entries[j], entries[i]
	}
	return entries, nil
}

func (s *Server) handleSlowLog(w http.ResponseWriter, r *http.Request) {
	resp := map[string]any{
		"enabled": s.cfg.SlowQueryLogPath != "",
		"path":    s.cfg.SlowQueryLogPath,
		"entries": []slowLogEntry{},
	}
	if s.cfg.SlowQueryLogPath == "" {
		writeJSON(w, http.StatusOK, resp)
		return
	}
	limit := 100
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	entries, err := parseSlowLogTail(s.cfg.SlowQueryLogPath, limit)
	if err != nil {
		resp["error"] = err.Error()
		writeJSON(w, http.StatusOK, resp)
		return
	}
	if entries == nil {
		entries = []slowLogEntry{}
	}
	resp["entries"] = entries
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) replicationQuery(ctx context.Context, sqlText string, maxRows int) (map[string]any, error) {
	res, err := s.cfg.Engine.Query(ctx, sqlText, nil, mkadmin.QueryOptions{MaxRows: maxRows, Timeout: 10 * time.Second})
	if err != nil {
		return nil, err
	}
	rows := res.Rows
	if rows == nil {
		rows = [][]any{}
	}
	cols := res.Columns
	if cols == nil {
		cols = []string{}
	}
	return map[string]any{"sql": sqlText, "columns": cols, "rows": rows}, nil
}

func (s *Server) handleReplication(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	resp := map[string]any{}
	add := func(key, sqlText string, maxRows int) bool {
		res, err := s.replicationQuery(ctx, sqlText, maxRows)
		if err != nil {
			resp[key] = map[string]any{"sql": sqlText, "error": errorPayload(err), "columns": []string{}, "rows": [][]any{}}
			return false
		}
		resp[key] = res
		return true
	}
	add("master_status", "SHOW MASTER STATUS", 10)
	add("binary_logs", "SHOW BINARY LOGS", 100)
	add("binlog_events", "SHOW BINLOG EVENTS LIMIT 100", 100)
	if !add("replica_status", "SHOW REPLICA STATUS", 10) {
		if !add("replica_status", "SHOW SLAVE STATUS", 10) {
			// leave the original error in place
		}
	}
	writeJSON(w, http.StatusOK, resp)
}
