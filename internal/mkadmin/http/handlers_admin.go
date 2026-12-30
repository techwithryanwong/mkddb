package adminhttp

import (
	"net/http"
	"os"
	"strconv"
	"strings"

	"world.local/playground/internal/mkadmin"
)

func (s *Server) handleAdminAccountsList(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if s.cfg.Accounts == nil {
		accounts := []mkadmin.AccountInfo{}
		if s.cfg.AdminUser != "" {
			accounts = append(accounts, mkadmin.AccountInfo{Username: s.cfg.AdminUser, Role: mkadmin.RoleAdmin})
		}
		writeJSON(w, http.StatusOK, map[string]any{"accounts": accounts, "multi_user": false})
		return
	}
	accounts := s.cfg.Accounts.List()
	if accounts == nil {
		accounts = []mkadmin.AccountInfo{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"accounts": accounts, "multi_user": true})
}

func (s *Server) handleAdminAccountsCreate(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if s.cfg.Accounts == nil {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "multi-user accounts are not configured; start mkadmin with --users-file FILE"})
		return
	}
	var body struct {
		Username string `json:"username"`
		Password string `json:"password"`
		Role     string `json:"role"`
		Disabled bool   `json:"disabled"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	setAuditDetail(r, "create account "+strings.TrimSpace(body.Username)+" role="+body.Role)
	info, err := s.cfg.Accounts.Create(body.Username, body.Password, body.Role)
	if err != nil {
		if strings.Contains(err.Error(), "already exists") {
			writeError(w, http.StatusConflict, &mkadmin.SQLAdminError{Message: err.Error()})
			return
		}
		writeServerError(w, err)
		return
	}
	if body.Disabled {
		role := info.Role
		disabled := true
		if updated, uerr := s.cfg.Accounts.Update(info.Username, "", &role, &disabled); uerr == nil {
			info = updated
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"account": info})
}

func (s *Server) handleAdminAccountsUpdate(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if s.cfg.Accounts == nil {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "multi-user accounts are not configured; start mkadmin with --users-file FILE"})
		return
	}
	username := r.PathValue("username")
	var body struct {
		Password *string `json:"password"`
		Role     *string `json:"role"`
		Disabled *bool   `json:"disabled"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	password := ""
	if body.Password != nil {
		password = *body.Password
	}
	if password == "" && body.Role == nil && body.Disabled == nil {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "nothing to update"})
		return
	}
	detail := "update account " + username
	if body.Role != nil {
		detail += " role=" + *body.Role
	}
	if body.Disabled != nil {
		detail += " disabled=" + strconv.FormatBool(*body.Disabled)
	}
	if password != "" {
		detail += " password=changed"
	}
	setAuditDetail(r, detail)
	info, err := s.cfg.Accounts.Update(username, password, body.Role, body.Disabled)
	if err != nil {
		writeServerError(w, &mkadmin.SQLAdminError{Message: err.Error()})
		return
	}
	s.invalidateSessionsFor(username)
	writeJSON(w, http.StatusOK, map[string]any{"account": info})
}

func (s *Server) handleAdminAccountsDelete(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if s.cfg.Accounts == nil {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "multi-user accounts are not configured; start mkadmin with --users-file FILE"})
		return
	}
	username := r.PathValue("username")
	if sess := sessionFrom(r); sess != nil && strings.EqualFold(sess.User, username) {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "cannot delete the signed-in account"})
		return
	}
	setAuditDetail(r, "delete account "+username)
	if err := s.cfg.Accounts.Delete(username); err != nil {
		writeServerError(w, &mkadmin.SQLAdminError{Message: err.Error()})
		return
	}
	s.invalidateSessionsFor(username)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": username})
}

func (s *Server) handleAuditList(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	q := r.URL.Query()
	limit := 200
	if v := q.Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	offset := 0
	if v := q.Get("offset"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			offset = n
		}
	}
	entries, size, hasMore, err := readAuditEntries(s.cfg.AuditLogPath, offset, limit)
	if err != nil {
		writeServerError(w, &mkadmin.SQLAdminError{Message: "read audit log: " + err.Error()})
		return
	}
	if entries == nil {
		entries = []map[string]any{}
	}
	rotated := false
	if s.cfg.AuditLogPath != "" {
		if _, err := os.Stat(s.cfg.AuditLogPath + ".1"); err == nil {
			rotated = true
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"enabled":      s.cfg.AuditLogPath != "",
		"path":         s.cfg.AuditLogPath,
		"size_bytes":   size,
		"max_bytes":    s.cfg.AuditLogMaxBytes,
		"rotated_file": rotated,
		"entries":      entries,
		"has_more":     hasMore,
	})
}

func (s *Server) handleAuditRotate(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if s.cfg.AuditLogPath == "" {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "audit log is not configured (start mkadmin with --audit-log FILE)"})
		return
	}
	setAuditDetail(r, "rotate audit log "+s.cfg.AuditLogPath)
	if err := rotateAuditLog(s.cfg.AuditLogPath); err != nil {
		writeServerError(w, &mkadmin.SQLAdminError{Message: "rotate audit log: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "rotated_to": s.cfg.AuditLogPath + ".1"})
}
