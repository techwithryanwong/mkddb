package adminhttp

import (
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"world.local/playground/internal/mkadmin"
)

//go:embed assets
var assetsFS embed.FS

// Config configures the admin HTTP server.
type Config struct {
	Mode             string // "web" or "desktop"
	Engine           mkadmin.Engine
	AdminUser        string
	PasswordHash     string
	Accounts         *mkadmin.AccountStore // multi-user accounts (optional)
	NoAuth           bool
	DesktopToken     string
	ReadOnly         bool
	DataRoot         string
	BackupRoot       string
	MaxRows          int
	QueryTimeout     time.Duration
	MaxUploadBytes   int64
	Version          string
	TLS              bool
	AuditLogPath     string
	AuditLogMaxBytes int64 // 0 = no rotation
	SlowQueryLogPath string
	LoginMaxAttempts int
	LoginWindow      time.Duration
	LoginLockout     time.Duration
	Shutdown         func()
}

type session struct {
	Token   string
	CSRF    string
	User    string
	Role    string
	Expires time.Time
}

type contextKey int

const sessionKey contextKey = 0

// Server serves the admin JSON API and embedded UI.
type Server struct {
	cfg      Config
	mux      *http.ServeMux
	handler  http.Handler
	mu       sync.Mutex
	sessions map[string]*session
	limiter  *mkadmin.LoginLimiter
	stopCh   chan struct{}
	stopOnce sync.Once
}

// New creates an admin HTTP server for the given configuration.
func New(cfg Config) *Server {
	if cfg.Mode == "" {
		cfg.Mode = "web"
	}
	if cfg.AdminUser == "" {
		cfg.AdminUser = "admin"
	}
	if cfg.MaxRows <= 0 {
		cfg.MaxRows = 1000
	}
	if cfg.QueryTimeout <= 0 {
		cfg.QueryTimeout = 30 * time.Second
	}
	if cfg.MaxUploadBytes <= 0 {
		cfg.MaxUploadBytes = 64 << 20
	}
	if cfg.Version == "" {
		cfg.Version = "dev"
	}
	if cfg.LoginMaxAttempts <= 0 {
		cfg.LoginMaxAttempts = 5
	}
	if cfg.LoginWindow <= 0 {
		cfg.LoginWindow = 15 * time.Minute
	}
	if cfg.LoginLockout <= 0 {
		cfg.LoginLockout = 5 * time.Minute
	}
	s := &Server{
		cfg:      cfg,
		mux:      http.NewServeMux(),
		sessions: map[string]*session{},
		limiter:  mkadmin.NewLoginLimiter(cfg.LoginMaxAttempts, cfg.LoginWindow, cfg.LoginLockout),
		stopCh:   make(chan struct{}),
	}
	s.routes()
	s.handler = s.securityHeaders(s.authMiddleware(s.mux))
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// Close releases server-scoped resources (stops live SSE streams).
func (s *Server) Close() {
	s.stopOnce.Do(func() { close(s.stopCh) })
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /api/v1/health", s.handleHealth)
	s.mux.HandleFunc("POST /api/v1/login", s.handleLogin)
	s.mux.HandleFunc("POST /api/v1/logout", s.handleLogout)
	s.mux.HandleFunc("GET /api/v1/me", s.handleMe)

	s.mux.HandleFunc("GET /api/v1/overview", s.handleOverview)
	s.mux.HandleFunc("GET /api/v1/tables", s.handleListTables)
	s.mux.HandleFunc("GET /api/v1/tables/{name}/structure", s.handleStructure)
	s.mux.HandleFunc("GET /api/v1/tables/{name}/rows", s.handleRows)
	s.mux.HandleFunc("POST /api/v1/tables/{name}/rows", s.handleInsertRow)
	s.mux.HandleFunc("PATCH /api/v1/tables/{name}/row", s.handleUpdateRow)
	s.mux.HandleFunc("DELETE /api/v1/tables/{name}/row", s.handleDeleteRow)
	s.mux.HandleFunc("POST /api/v1/tables/{name}/alter", s.handleAlterTable)
	s.mux.HandleFunc("POST /api/v1/tables/{name}/truncaterow", s.handleTruncateRow)
	s.mux.HandleFunc("POST /api/v1/query", s.handleQuery)

	s.mux.HandleFunc("POST /api/v1/import/csv", s.handleImportCSV)
	s.mux.HandleFunc("POST /api/v1/import/sql", s.handleImportSQL)
	s.mux.HandleFunc("GET /api/v1/export", s.handleExport)
	s.mux.HandleFunc("GET /api/v1/objects", s.handleObjects)
	s.mux.HandleFunc("GET /api/v1/search", s.handleSearch)
	s.mux.HandleFunc("GET /api/v1/databases", s.handleDatabases)
	s.mux.HandleFunc("POST /api/v1/databases", s.handleDatabases)
	s.mux.HandleFunc("GET /api/v1/variables", s.handleVariables)
	s.mux.HandleFunc("POST /api/v1/variables", s.handleVariables)

	s.mux.HandleFunc("GET /api/v1/backups", s.handleListBackups)
	s.mux.HandleFunc("POST /api/v1/backup", s.handleBackup)
	s.mux.HandleFunc("POST /api/v1/restore", s.handleRestore)
	s.mux.HandleFunc("POST /api/v1/compact", s.handleCompact)

	s.mux.HandleFunc("GET /api/v1/settings", s.handleGetSettings)
	s.mux.HandleFunc("POST /api/v1/settings", s.handleSetSettings)
	s.mux.HandleFunc("GET /api/v1/status", s.handleStatus)
	s.mux.HandleFunc("GET /api/v1/status/stream", s.handleStatusStream)
	s.mux.HandleFunc("GET /api/v1/processlist", s.handleProcesslist)
	s.mux.HandleFunc("GET /api/v1/users", s.handleUsers)
	s.mux.HandleFunc("GET /api/v1/users/grants", s.handleUserGrants)
	s.mux.HandleFunc("GET /api/v1/slowlog", s.handleSlowLog)
	s.mux.HandleFunc("GET /api/v1/replication", s.handleReplication)

	s.mux.HandleFunc("GET /api/v1/admin/accounts", s.handleAdminAccountsList)
	s.mux.HandleFunc("POST /api/v1/admin/accounts", s.handleAdminAccountsCreate)
	s.mux.HandleFunc("PUT /api/v1/admin/accounts/{username}", s.handleAdminAccountsUpdate)
	s.mux.HandleFunc("DELETE /api/v1/admin/accounts/{username}", s.handleAdminAccountsDelete)
	s.mux.HandleFunc("GET /api/v1/audit", s.handleAuditList)
	s.mux.HandleFunc("POST /api/v1/audit/rotate", s.handleAuditRotate)
	s.mux.HandleFunc("POST /api/v1/shutdown", s.handleShutdown)

	sub, err := fs.Sub(assetsFS, "assets")
	if err != nil {
		panic(err)
	}
	fileServer := http.FileServer(http.FS(sub))
	s.mux.Handle("GET /static/", http.StripPrefix("/static/", fileServer))
	s.mux.HandleFunc("GET /", s.handleIndex)
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	data, err := assetsFS.ReadFile("assets/index.html")
	if err != nil {
		http.Error(w, "index missing", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(data)
}

func (s *Server) securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self'; img-src 'self' data:")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) isPublic(r *http.Request) bool {
	p := r.URL.Path
	switch p {
	case "/api/v1/health", "/api/v1/login", "/api/v1/me", "/api/v1/logout", "/":
		return true
	}
	return strings.HasPrefix(p, "/static/")
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aw := newAuditWriter(w)
		w = aw
		r = r.WithContext(context.WithValue(r.Context(), auditKey, aw))
		auditUser := ""
		defer func() { s.logAudit(r, aw, auditUser) }()
		sess := s.sessionFromRequest(r)
		tokenAuth := false
		if s.cfg.DesktopToken != "" && tokenMatches(r, s.cfg.DesktopToken) {
			tokenAuth = true
			sess = s.createSession(w, "desktop", mkadmin.RoleAdmin, r)
			if r.Method == http.MethodGet && r.URL.Path == "/" {
				http.Redirect(w, r, "/", http.StatusFound)
				return
			}
		}
		if sess == nil && s.cfg.NoAuth {
			sess = s.createSession(w, "local", mkadmin.RoleAdmin, r)
		}
		if sess != nil {
			auditUser = sess.User
			r = r.WithContext(context.WithValue(r.Context(), sessionKey, sess))
		}
		if sess == nil {
			if s.isPublic(r) {
				next.ServeHTTP(w, r)
				return
			}
			if strings.HasPrefix(r.URL.Path, "/api/") {
				writeError(w, http.StatusUnauthorized, &mkadmin.SQLAdminError{Message: "authentication required"})
				return
			}
			http.Redirect(w, r, "/", http.StatusFound)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead &&
			strings.HasPrefix(r.URL.Path, "/api/") &&
			r.URL.Path != "/api/v1/login" && r.URL.Path != "/api/v1/logout" && !tokenAuth {
			got := r.Header.Get("X-CSRF-Token")
			if subtle.ConstantTimeCompare([]byte(got), []byte(sess.CSRF)) != 1 {
				writeError(w, http.StatusForbidden, &mkadmin.SQLAdminError{Message: "invalid CSRF token"})
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func tokenMatches(r *http.Request, want string) bool {
	candidates := []string{r.Header.Get("X-Admin-Token"), r.URL.Query().Get("token")}
	for _, c := range candidates {
		if c != "" && subtle.ConstantTimeCompare([]byte(c), []byte(want)) == 1 {
			return true
		}
	}
	return false
}

func (s *Server) sessionFromRequest(r *http.Request) *session {
	c, err := r.Cookie("mkadmin_session")
	if err != nil || c.Value == "" {
		return nil
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	sess := s.sessions[c.Value]
	if sess == nil {
		return nil
	}
	if now.After(sess.Expires) {
		delete(s.sessions, c.Value)
		return nil
	}
	return sess
}

func (s *Server) createSession(w http.ResponseWriter, user, role string, r *http.Request) *session {
	tok, _ := mkadmin.RandomToken(32)
	csrf, _ := mkadmin.RandomToken(24)
	if role == "" {
		role = mkadmin.RoleAdmin
	}
	sess := &session{Token: tok, CSRF: csrf, User: user, Role: role, Expires: time.Now().Add(12 * time.Hour)}
	s.mu.Lock()
	now := time.Now()
	for k, v := range s.sessions {
		if now.After(v.Expires) {
			delete(s.sessions, k)
		}
	}
	s.sessions[tok] = sess
	s.mu.Unlock()
	http.SetCookie(w, &http.Cookie{
		Name:     "mkadmin_session",
		Value:    tok,
		Path:     "/",
		HttpOnly: true,
		Secure:   s.cfg.TLS || (r != nil && r.TLS != nil),
		SameSite: http.SameSiteStrictMode,
		MaxAge:   12 * 3600,
	})
	return sess
}

func sessionFrom(r *http.Request) *session {
	if v, ok := r.Context().Value(sessionKey).(*session); ok {
		return v
	}
	return nil
}

func sessionRole(r *http.Request) string {
	if sess := sessionFrom(r); sess != nil {
		return sess.Role
	}
	return ""
}

func roleAllowsWrite(role string) bool {
	return role != mkadmin.RoleReadOnly
}

// writeForbidden reports and rejects writes when the server is read-only or
// the authenticated account has the readonly role.
func (s *Server) writeForbidden(w http.ResponseWriter, r *http.Request) bool {
	if s.cfg.ReadOnly {
		writeError(w, http.StatusForbidden, &mkadmin.SQLAdminError{Message: "server is in read-only mode"})
		return true
	}
	if role := sessionRole(r); role != "" && !roleAllowsWrite(role) {
		writeError(w, http.StatusForbidden, &mkadmin.SQLAdminError{Message: "account role is read-only"})
		return true
	}
	return false
}

// requireAdmin rejects non-admin accounts with 403.
func (s *Server) requireAdmin(w http.ResponseWriter, r *http.Request) bool {
	if s.cfg.NoAuth || s.cfg.Mode == "desktop" {
		return true
	}
	if role := sessionRole(r); role != "" && role != mkadmin.RoleAdmin {
		writeError(w, http.StatusForbidden, &mkadmin.SQLAdminError{Message: "admin role required"})
		return false
	}
	return true
}

func (s *Server) invalidateSessionsFor(username string) {
	s.mu.Lock()
	for k, sess := range s.sessions {
		if sess.User == username {
			delete(s.sessions, k)
		}
	}
	s.mu.Unlock()
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

type apiError struct {
	Code    int    `json:"code,omitempty"`
	State   string `json:"state,omitempty"`
	Message string `json:"message"`
}

func errorPayload(err error) apiError {
	var ae *mkadmin.SQLAdminError
	if errors.As(err, &ae) {
		return apiError{Code: ae.Code, State: ae.State, Message: ae.Message}
	}
	return apiError{Message: err.Error()}
}

func statusForError(err error) int {
	var ae *mkadmin.SQLAdminError
	if errors.As(err, &ae) {
		switch ae.Code {
		case 1146:
			return http.StatusNotFound
		case 1045, 1142:
			return http.StatusForbidden
		}
	}
	return http.StatusBadRequest
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]any{"error": errorPayload(err)})
}

func writeServerError(w http.ResponseWriter, err error) {
	writeError(w, statusForError(err), err)
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 4<<20)
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return &mkadmin.SQLAdminError{Message: "invalid JSON body: " + err.Error()}
	}
	return nil
}

func (s *Server) authPayload(sess *session) map[string]any {
	role := sess.Role
	if role == "" {
		role = mkadmin.RoleAdmin
	}
	return map[string]any{
		"authenticated": true,
		"user":          sess.User,
		"role":          role,
		"can_write":     !s.cfg.ReadOnly && roleAllowsWrite(role),
		"can_admin":     role == mkadmin.RoleAdmin,
		"csrf":          sess.CSRF,
		"mode":          s.cfg.Mode,
		"version":       s.cfg.Version,
		"read_only":     s.cfg.ReadOnly,
		"engine":        s.cfg.Engine.Kind(),
		"label":         s.cfg.Engine.Label(),
		"capabilities":  s.cfg.Engine.Capabilities(),
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"mode":    s.cfg.Mode,
		"version": s.cfg.Version,
	})
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	setAuditDetail(r, "login user="+body.Username)
	user := strings.TrimSpace(body.Username)
	role := mkadmin.RoleAdmin
	if !s.cfg.NoAuth {
		limiterKey := strings.ToLower(user) + "|" + clientIP(r)
		if remaining := s.limiter.Locked(limiterKey); remaining > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int(remaining.Seconds())+1))
			writeError(w, http.StatusTooManyRequests, &mkadmin.SQLAdminError{
				Message: "too many failed login attempts; try again in " + remaining.Round(time.Second).String(),
			})
			return
		}
		ok := false
		if s.cfg.Accounts != nil {
			if acct, found := s.cfg.Accounts.Authenticate(user, body.Password); found {
				ok = true
				user = acct.Username
				role = acct.Role
			}
		} else if subtle.ConstantTimeCompare([]byte(user), []byte(s.cfg.AdminUser)) == 1 &&
			mkadmin.VerifyPassword(body.Password, s.cfg.PasswordHash) {
			ok = true
			user = s.cfg.AdminUser
			role = mkadmin.RoleAdmin
		}
		if !ok {
			s.limiter.Fail(limiterKey)
			time.Sleep(150 * time.Millisecond)
			writeError(w, http.StatusUnauthorized, &mkadmin.SQLAdminError{Message: "invalid username or password"})
			return
		}
		s.limiter.Reset(limiterKey)
	}
	if user == "" {
		user = s.cfg.AdminUser
	}
	if role == "" {
		role = mkadmin.RoleAdmin
	}
	sess := s.createSession(w, user, role, r)
	writeJSON(w, http.StatusOK, s.authPayload(sess))
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	if c, err := r.Cookie("mkadmin_session"); err == nil && c.Value != "" {
		s.mu.Lock()
		delete(s.sessions, c.Value)
		s.mu.Unlock()
	}
	http.SetCookie(w, &http.Cookie{
		Name:     "mkadmin_session",
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   s.cfg.TLS || r.TLS != nil,
		SameSite: http.SameSiteStrictMode,
		MaxAge:   -1,
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleMe(w http.ResponseWriter, r *http.Request) {
	sess := sessionFrom(r)
	if sess == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"authenticated": false,
			"mode":          s.cfg.Mode,
			"version":       s.cfg.Version,
			"read_only":     s.cfg.ReadOnly,
		})
		return
	}
	writeJSON(w, http.StatusOK, s.authPayload(sess))
}
