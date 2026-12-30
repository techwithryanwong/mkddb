package adminhttp

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type auditWriter struct {
	http.ResponseWriter
	status int
	detail string
}

func newAuditWriter(w http.ResponseWriter) *auditWriter {
	return &auditWriter{ResponseWriter: w, status: http.StatusOK}
}

func (w *auditWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *auditWriter) Write(p []byte) (int, error) {
	return w.ResponseWriter.Write(p)
}

func (w *auditWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

const auditKey contextKey = 1

// setAuditDetail attaches a human-readable detail (e.g. SQL text or table name)
// to the audit log entry for the current request.
func setAuditDetail(r *http.Request, detail string) {
	if aw, ok := r.Context().Value(auditKey).(*auditWriter); ok && aw != nil {
		if len(detail) > 4000 {
			detail = detail[:4000] + "..."
		}
		aw.detail = detail
	}
}

var auditFileMu sync.Mutex

func rotateAuditLogLocked(path string) error {
	if path == "" {
		return nil
	}
	backup := path + ".1"
	_ = os.Remove(backup)
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return os.Rename(path, backup)
}

// rotateAuditLog moves the active audit log to <path>.1.
func rotateAuditLog(path string) error {
	auditFileMu.Lock()
	defer auditFileMu.Unlock()
	return rotateAuditLogLocked(path)
}

func (s *Server) logAudit(r *http.Request, aw *auditWriter, user string) {
	if s.cfg.AuditLogPath == "" || r == nil || aw == nil {
		return
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return
	}
	if !strings.HasPrefix(r.URL.Path, "/api/") || r.URL.Path == "/api/v1/logout" {
		return
	}
	entry := map[string]any{
		"time":   time.Now().UTC().Format(time.RFC3339Nano),
		"user":   user,
		"method": r.Method,
		"path":   r.URL.Path,
		"status": aw.status,
		"ok":     aw.status < 400,
		"remote": r.RemoteAddr,
	}
	if aw.detail != "" {
		entry["detail"] = aw.detail
	}
	line, err := json.Marshal(entry)
	if err != nil {
		return
	}
	payload := append(line, '\n')
	auditFileMu.Lock()
	defer auditFileMu.Unlock()
	if s.cfg.AuditLogMaxBytes > 0 {
		if st, err := os.Stat(s.cfg.AuditLogPath); err == nil && st.Size() > 0 &&
			st.Size()+int64(len(payload)) > s.cfg.AuditLogMaxBytes {
			_ = rotateAuditLogLocked(s.cfg.AuditLogPath)
		}
	}
	f, err := os.OpenFile(s.cfg.AuditLogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	_, _ = f.Write(payload)
	_ = f.Close()
}

// readAuditEntries reads up to limit JSON entries from the audit log, newest
// first, skipping the newest skip entries. It returns the file size and
// whether older entries remain beyond the returned page.
func readAuditEntries(path string, skip, limit int) ([]map[string]any, int64, bool, error) {
	entries := []map[string]any{}
	if path == "" {
		return entries, 0, false, nil
	}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return entries, 0, false, nil
		}
		return nil, 0, false, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, 0, false, err
	}
	size := st.Size()
	if size == 0 {
		return entries, 0, false, nil
	}
	if skip < 0 {
		skip = 0
	}
	if limit <= 0 {
		limit = 200
	}
	if limit > 2000 {
		limit = 2000
	}
	const block = 64 * 1024
	needLines := skip + limit + 1
	var buf []byte
	pos := size
	newlines := 0
	for pos > 0 && newlines < needLines {
		n := int64(block)
		if pos < n {
			n = pos
		}
		pos -= n
		chunk := make([]byte, n)
		if _, err := f.ReadAt(chunk, pos); err != nil && err != io.EOF {
			return nil, size, false, err
		}
		buf = append(chunk, buf...)
		newlines = bytes.Count(buf, []byte{'\n'})
	}
	text := strings.TrimRight(string(buf), "\n")
	var lines []string
	if text != "" {
		lines = strings.Split(text, "\n")
	}
	idx := len(lines) - 1 - skip
	for ; idx >= 0 && len(entries) < limit; idx-- {
		trimmed := strings.TrimSpace(lines[idx])
		if trimmed == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(trimmed), &m); err != nil {
			continue
		}
		entries = append(entries, m)
	}
	hasMore := idx >= 0
	return entries, size, hasMore, nil
}
