package adminhttp

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"world.local/playground/internal/mkadmin"
	"world.local/playground/internal/mkddb"
)

func withinRoot(root, p string) (string, error) {
	if p == "" {
		return "", &mkadmin.SQLAdminError{Message: "path is required"}
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	absP := p
	if !filepath.IsAbs(absP) {
		absP = filepath.Join(absRoot, p)
	}
	absP, err = filepath.Abs(absP)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(absRoot, absP)
	if err != nil {
		return "", err
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("path %q is outside allowed root %s", p, absRoot)}
	}
	return absP, nil
}

func dirStats(dir string) (int64, int, error) {
	var total int64
	var count int
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			total += info.Size()
			count++
		}
		return nil
	})
	return total, count, err
}

func decodeOptionalJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 4<<20)
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil && err != io.EOF {
		return &mkadmin.SQLAdminError{Message: "invalid JSON body: " + err.Error()}
	}
	return nil
}

func (s *Server) localEngine(w http.ResponseWriter) *mkadmin.LocalEngine {
	le, ok := s.cfg.Engine.(*mkadmin.LocalEngine)
	if !ok {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "this operation requires a local data-directory connection (not wire mode); use SQL export/import as a logical backup"})
		return nil
	}
	return le
}

func (s *Server) handleBackup(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	le := s.localEngine(w)
	if le == nil {
		return
	}
	var body struct {
		Path string `json:"path"`
	}
	if err := decodeOptionalJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	root := s.cfg.BackupRoot
	if root == "" {
		root = filepath.Join(filepath.Dir(le.Dir()), filepath.Base(le.Dir())+"-backups")
	}
	var target string
	if strings.TrimSpace(body.Path) == "" {
		base := "backup-" + time.Now().Format("20060102-150405")
		target = filepath.Join(root, base)
		for i := 1; ; i++ {
			if _, err := os.Stat(target); os.IsNotExist(err) {
				break
			}
			target = filepath.Join(root, fmt.Sprintf("%s-%d", base, i))
		}
		if err := os.MkdirAll(root, 0o755); err != nil {
			writeServerError(w, &mkadmin.SQLAdminError{Message: "create backup root: " + err.Error()})
			return
		}
	} else {
		var err error
		target, err = withinRoot(root, body.Path)
		if err != nil {
			writeServerError(w, err)
			return
		}
		if entries, err := os.ReadDir(target); err == nil && len(entries) > 0 {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "backup destination already exists and is not empty"})
			return
		}
	}
	setAuditDetail(r, "backup target="+target)
	if err := le.BackupTo(target); err != nil {
		writeServerError(w, &mkadmin.SQLAdminError{Message: "backup: " + err.Error()})
		return
	}
	total, count, _ := dirStats(target)
	writeJSON(w, http.StatusOK, map[string]any{
		"path":        target,
		"bytes":       total,
		"files_count": count,
	})
}

type backupEntry struct {
	Name      string   `json:"name"`
	Path      string   `json:"path"`
	CreatedAt string   `json:"created_at,omitempty"`
	DBVersion uint64   `json:"db_version,omitempty"`
	Tables    []string `json:"tables,omitempty"`
	Bytes     int64    `json:"bytes"`
	FormatVer int      `json:"format_version,omitempty"`
}

func (s *Server) handleListBackups(w http.ResponseWriter, r *http.Request) {
	le, ok := s.cfg.Engine.(*mkadmin.LocalEngine)
	if !ok {
		writeJSON(w, http.StatusOK, map[string]any{"backups": []backupEntry{}, "backup_root": ""})
		return
	}
	root := s.cfg.BackupRoot
	if root == "" {
		root = filepath.Join(filepath.Dir(le.Dir()), filepath.Base(le.Dir())+"-backups")
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"backups": []backupEntry{}, "backup_root": root})
		return
	}
	out := []backupEntry{}
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		dir := filepath.Join(root, ent.Name())
		manifestPath := filepath.Join(dir, "backup.json")
		data, err := os.ReadFile(manifestPath)
		if err != nil {
			continue
		}
		var manifest mkddb.BackupManifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			continue
		}
		bytes, _, _ := dirStats(dir)
		out = append(out, backupEntry{
			Name:      ent.Name(),
			Path:      dir,
			CreatedAt: manifest.CreatedAt,
			DBVersion: manifest.DBVersion,
			Tables:    manifest.Tables,
			Bytes:     bytes,
			FormatVer: manifest.FormatVersion,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt == out[j].CreatedAt {
			return out[i].Name > out[j].Name
		}
		return out[i].CreatedAt > out[j].CreatedAt
	})
	writeJSON(w, http.StatusOK, map[string]any{"backups": out, "backup_root": root})
}

func (s *Server) handleRestore(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) || s.writeForbidden(w, r) {
		return
	}
	le := s.localEngine(w)
	if le == nil {
		return
	}
	var body struct {
		From string `json:"from"`
		To   string `json:"to"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	root := s.cfg.BackupRoot
	if root == "" {
		root = filepath.Join(filepath.Dir(le.Dir()), filepath.Base(le.Dir())+"-backups")
	}
	from, err := withinRoot(root, body.From)
	if err != nil {
		writeServerError(w, err)
		return
	}
	dataRoot := s.cfg.DataRoot
	if dataRoot == "" {
		dataRoot = filepath.Dir(le.Dir())
	}
	to, err := withinRoot(dataRoot, body.To)
	if err != nil {
		writeServerError(w, err)
		return
	}
	leDir, _ := filepath.Abs(le.Dir())
	if filepath.Clean(to) == filepath.Clean(leDir) {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "restore target cannot be the active database directory; restore to a new directory"})
		return
	}
	if _, err := os.Stat(filepath.Join(from, "backup.json")); err != nil {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "backup directory not found or missing backup.json"})
		return
	}
	setAuditDetail(r, "restore from="+from+" to="+to)
	if err := mkddb.RestoreBackup(from, to); err != nil {
		writeServerError(w, &mkadmin.SQLAdminError{Message: "restore: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"restored": true, "path": to})
}

func (s *Server) handleCompact(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) || s.writeForbidden(w, r) {
		return
	}
	le := s.localEngine(w)
	if le == nil {
		return
	}
	var body struct {
		ResetBinlog bool `json:"reset_binlog"`
	}
	if err := decodeOptionalJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	_, before, _ := le.DiskFiles()
	setAuditDetail(r, fmt.Sprintf("compact reset_binlog=%v", body.ResetBinlog))
	if err := le.Compact(body.ResetBinlog); err != nil {
		writeServerError(w, &mkadmin.SQLAdminError{Message: "compact: " + err.Error()})
		return
	}
	_, after, _ := le.DiskFiles()
	writeJSON(w, http.StatusOK, map[string]any{
		"before_bytes": before,
		"after_bytes":  after,
		"freed_bytes":  before - after,
	})
}

func rowsToMap(res *mkadmin.QueryResult) map[string]string {
	out := map[string]string{}
	if res == nil {
		return out
	}
	for _, row := range res.Rows {
		if len(row) < 2 {
			continue
		}
		out[exportCellString(row[0])] = exportCellString(row[1])
	}
	return out
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	eng := s.cfg.Engine
	ctx := r.Context()
	if le, ok := eng.(*mkadmin.LocalEngine); ok {
		files, total, err := le.DiskFiles()
		if err != nil {
			writeServerError(w, err)
			return
		}
		tables, _ := mkadmin.ListTables(ctx, eng)
		if tables == nil {
			tables = []mkadmin.TableInfo{}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"kind":             "local",
			"dir":              le.Dir(),
			"server_version":   mkadmin.ServerVersion(ctx, eng),
			"history_disabled": le.HistoryDisabled(),
			"disk": map[string]any{
				"total_bytes": total,
				"files":       files,
			},
			"metrics": le.MetricsSnapshot(),
			"tables":  tables,
		})
		return
	}
	statusMap := map[string]string{}
	if res, err := eng.Query(ctx, "SHOW STATUS", nil, mkadmin.QueryOptions{MaxRows: 2000, Timeout: 15 * time.Second}); err == nil {
		statusMap = rowsToMap(res)
	}
	varsMap := map[string]string{}
	if res, err := eng.Query(ctx, "SHOW VARIABLES", nil, mkadmin.QueryOptions{MaxRows: 3000, Timeout: 15 * time.Second}); err == nil {
		varsMap = rowsToMap(res)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"kind":           "wire",
		"label":          eng.Label(),
		"server_version": mkadmin.ServerVersion(ctx, eng),
		"status":         statusMap,
		"variables":      varsMap,
	})
}

func (s *Server) handleProcesslist(w http.ResponseWriter, r *http.Request) {
	res, err := mkadmin.Processlist(r.Context(), s.cfg.Engine)
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"columns": res.Columns,
		"rows":    res.Rows,
	})
}

func (s *Server) handleUsers(w http.ResponseWriter, r *http.Request) {
	users, err := mkadmin.ListUsers(r.Context(), s.cfg.Engine)
	if err != nil {
		writeServerError(w, err)
		return
	}
	if users == nil {
		users = []mkadmin.UserInfo{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": users})
}

func (s *Server) handleUserGrants(w http.ResponseWriter, r *http.Request) {
	user := r.URL.Query().Get("user")
	host := r.URL.Query().Get("host")
	if user == "" {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "user query parameter is required"})
		return
	}
	grants, err := mkadmin.UserGrants(r.Context(), s.cfg.Engine, user, host)
	if err != nil {
		writeServerError(w, err)
		return
	}
	if grants == nil {
		grants = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": user, "host": host, "grants": grants})
}

func (s *Server) handleShutdown(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Shutdown == nil {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "shutdown is only available in desktop mode"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "shutting_down": true})
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		s.cfg.Shutdown()
	}()
}
