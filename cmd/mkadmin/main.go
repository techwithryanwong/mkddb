package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"

	"world.local/playground/internal/mkadmin"
	adminhttp "world.local/playground/internal/mkadmin/http"
)

const version = "0.2.0"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = runServe(os.Args[2:])
	case "desktop":
		err = runDesktop(os.Args[2:])
	case "hash-password":
		err = runHashPassword(os.Args[2:])
	case "account":
		err = runAccount(os.Args[2:])
	case "completion":
		err = runCompletion(os.Args[2:])
	case "version", "--version", "-v":
		fmt.Println("mkadmin v" + version)
	case "help", "-h", "--help":
		usage()
	default:
		err = fmt.Errorf("unknown command %q (try: mkadmin help)", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "mkadmin:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Println(`mkadmin — desktop & web management UI for mkddb (and MySQL-protocol servers)

usage:
  mkadmin serve   [--db DIR | --dsn DSN | --host H --port P --user U --password P]
                  --listen 127.0.0.1:8080 [--tls-cert FILE --tls-key FILE] [--config FILE]
                  --admin-user NAME (--admin-password PASS | --admin-password-file FILE | --admin-password-hash HASH | MKADMIN_PASSWORD env)
                  [--users-file FILE] [--no-auth] [--read-only] [--backup-dir DIR] [--data-dir DIR]
                  [--audit-log FILE] [--audit-log-max-mb 10] [--slow-query-log FILE]
                  [--login-max-attempts 5] [--login-window 15m] [--login-lockout 5m]
                  [--max-rows N] [--query-timeout 30s] [--max-upload-mb 64] [--history on|off]
  mkadmin desktop [--db DIR | --dsn DSN | --host H --port P --user U --password P] [--config FILE]
                  [--read-only] [--no-open] [--backup-dir DIR] [--data-dir DIR]
                  [--audit-log FILE] [--audit-log-max-mb 10] [--slow-query-log FILE]
                  [--users-file FILE] [--history on|off]
  mkadmin account add|list|remove|passwd|role|enable|disable
                  [--users-file mkadmin-users.json] [--username NAME] [--password PASS | --password-file FILE]
                  [--role admin|editor|readonly]
  mkadmin hash-password [--password PASS]     print a password hash for --admin-password-hash
  mkadmin completion bash|zsh|fish
  mkadmin version

notes:
  --db DIR opens a mkddb data directory directly (full backup/restore/metrics; single process).
  --dsn / --host flags connect over the MySQL wire protocol (works with mkddb serve, MySQL, MariaDB).
  --users-file enables multi-user admin accounts with roles admin/editor/readonly (JSON file, 0600).
  --config accepts a JSON config file; explicit CLI flags override config values (MKADMIN_CONFIG env).
  For local --db connections the admin UI disables persisted MVCC .hist by default (--history off);
  pass --history on to keep recording/loading history.
  Desktop mode prefers an installed Chrome/Chromium/Edge/Brave in --app window mode, else the default browser.
  Web mode binds 127.0.0.1 by default; use TLS and a reverse proxy or VPN for remote access.`)
}

type engineFlags struct {
	db       string
	dsn      string
	host     string
	port     string
	user     string
	password string
	database string
	history  string
}

func addEngineFlags(fs *flag.FlagSet, ef *engineFlags, defaultDB string) {
	fs.StringVar(&ef.db, "db", defaultDB, "local mkddb data directory")
	fs.StringVar(&ef.dsn, "dsn", "", "MySQL wire DSN (mutually exclusive with --db)")
	fs.StringVar(&ef.host, "host", "127.0.0.1", "wire server host when --dsn is empty")
	fs.StringVar(&ef.port, "port", "3306", "wire server port")
	fs.StringVar(&ef.user, "user", "root", "wire user")
	fs.StringVar(&ef.password, "password", "", "wire password")
	fs.StringVar(&ef.database, "database", "", "wire default database")
	fs.StringVar(&ef.history, "history", "off", "persisted MVCC history for local --db: on|off")
}

func (ef *engineFlags) open() (mkadmin.Engine, bool, error) {
	useLocal := ef.db != "" && ef.dsn == ""
	if ef.db != "" && ef.dsn != "" {
		return nil, false, errors.New("--db and --dsn are mutually exclusive")
	}
	if useLocal {
		disableHistory := true
		switch strings.ToLower(ef.history) {
		case "on", "true", "1":
			disableHistory = false
		case "off", "false", "0":
			disableHistory = true
		default:
			return nil, false, fmt.Errorf("--history must be on or off (got %q)", ef.history)
		}
		le, err := mkadmin.OpenLocal(ef.db, disableHistory)
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "locked by another process") {
				return nil, false, fmt.Errorf("%w (the data directory is in use by another process, e.g. mkddb serve; connect over the wire with --dsn instead)", err)
			}
			return nil, false, err
		}
		return le, true, nil
	}
	dsn := ef.dsn
	if dsn == "" {
		cfg := mysql.NewConfig()
		cfg.User = ef.user
		cfg.Passwd = ef.password
		cfg.Net = "tcp"
		cfg.Addr = net.JoinHostPort(ef.host, ef.port)
		cfg.DBName = ef.database
		cfg.AllowNativePasswords = true
		dsn = cfg.FormatDSN()
	}
	we, err := mkadmin.OpenWire(dsn)
	if err != nil {
		return nil, false, err
	}
	return we, false, nil
}

func localRoots(dbDir, dataDir, backupDir string) (string, string) {
	abs, _ := filepath.Abs(dbDir)
	if dataDir == "" {
		dataDir = filepath.Dir(abs)
	}
	if backupDir == "" {
		backupDir = filepath.Join(filepath.Dir(abs), filepath.Base(abs)+"-backups")
	}
	absData, _ := filepath.Abs(dataDir)
	absBackup, _ := filepath.Abs(backupDir)
	return absData, absBackup
}

func isLoopbackListen(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func readPasswordHash(user, password, passwordFile string) (string, error) {
	if passwordFile != "" {
		data, err := os.ReadFile(passwordFile)
		if err != nil {
			return "", fmt.Errorf("read password file: %w", err)
		}
		password = strings.TrimRight(string(data), "\r\n")
	}
	if password == "" {
		return "", nil
	}
	return mkadmin.HashPassword(password)
}

func prepareAccounts(usersFile, adminUser, hash string, noAuth bool) (*mkadmin.AccountStore, error) {
	if usersFile == "" {
		return nil, nil
	}
	abs, err := filepath.Abs(usersFile)
	if err != nil {
		return nil, err
	}
	if _, statErr := os.Stat(abs); statErr != nil {
		if !os.IsNotExist(statErr) {
			return nil, statErr
		}
		store := mkadmin.NewAccountStore(abs)
		if hash == "" {
			if noAuth {
				return store, nil
			}
			return nil, fmt.Errorf("users file %s does not exist; create an account first: mkadmin account add --users-file %s --username %s --role admin", abs, abs, adminUser)
		}
		if err := store.EnsureHash(adminUser, hash, mkadmin.RoleAdmin); err != nil {
			return nil, err
		}
		fmt.Printf("mkadmin: seeded account %q (admin) into %s\n", adminUser, abs)
		return store, nil
	}
	store, err := mkadmin.LoadAccountStore(abs)
	if err != nil {
		return nil, err
	}
	if store.Count() == 0 {
		if hash != "" {
			if err := store.EnsureHash(adminUser, hash, mkadmin.RoleAdmin); err != nil {
				return nil, err
			}
		} else if !noAuth {
			return nil, fmt.Errorf("users file %s has no accounts; add one with: mkadmin account add --users-file %s --username %s --role admin", abs, abs, adminUser)
		}
	}
	return store, nil
}

func auditMaxBytesFromMB(mb int64) int64 {
	if mb <= 0 {
		return 0
	}
	return mb << 20
}

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var ef engineFlags
	addEngineFlags(fs, &ef, "")
	listen := fs.String("listen", "127.0.0.1:8080", "HTTP listen address")
	tlsCert := fs.String("tls-cert", "", "TLS certificate file")
	tlsKey := fs.String("tls-key", "", "TLS key file")
	adminUser := fs.String("admin-user", "admin", "admin login username")
	adminPassword := fs.String("admin-password", "", "admin login password (hashed at startup; prefer --admin-password-file)")
	adminPasswordFile := fs.String("admin-password-file", "", "file containing the admin password")
	adminPasswordHash := fs.String("admin-password-hash", "", "stored password hash (from mkadmin hash-password)")
	usersFile := fs.String("users-file", "", "JSON account store for multi-user login (roles: admin, editor, readonly)")
	noAuth := fs.Bool("no-auth", false, "disable login (only allowed on loopback listen addresses)")
	readOnly := fs.Bool("read-only", false, "reject write statements and edits")
	backupDir := fs.String("backup-dir", "", "allowed root for backups/restores (default: sibling <db>-backups)")
	dataDir := fs.String("data-dir", "", "allowed root for restore targets (default: parent of --db)")
	maxRows := fs.Int("max-rows", 1000, "default max rows returned per query")
	queryTimeout := fs.Duration("query-timeout", 30*time.Second, "default query timeout")
	maxUploadMB := fs.Int64("max-upload-mb", 64, "maximum CSV upload size in MiB")
	auditLog := fs.String("audit-log", "", "append JSON-lines audit log of mutating API requests to this file")
	auditLogMaxMB := fs.Int64("audit-log-max-mb", 10, "rotate audit log at this size in MiB (0 disables)")
	slowQueryLog := fs.String("slow-query-log", "", "mkddb slow query log file to expose in the UI viewer")
	loginMaxAttempts := fs.Int("login-max-attempts", 5, "failed logins before temporary lockout")
	loginWindow := fs.Duration("login-window", 15*time.Minute, "window for counting failed logins")
	loginLockout := fs.Duration("login-lockout", 5*time.Minute, "lockout duration after too many failed logins")
	configPath := fs.String("config", "", "JSON config file (flags override config values; MKADMIN_CONFIG env)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	fc, err := loadConfigFile(*configPath)
	if err != nil {
		return err
	}
	if fc != nil {
		set := setFlags(fs)
		if !set["db"] && fc.DB != "" {
			ef.db = fc.DB
		}
		if !set["dsn"] && fc.DSN != "" {
			ef.dsn = fc.DSN
		}
		if !set["host"] && fc.Host != "" {
			ef.host = fc.Host
		}
		if !set["port"] && fc.Port != "" {
			ef.port = fc.Port
		}
		if !set["user"] && fc.User != "" {
			ef.user = fc.User
		}
		if !set["password"] && fc.Password != "" {
			ef.password = fc.Password
		}
		if !set["database"] && fc.Database != "" {
			ef.database = fc.Database
		}
		if !set["history"] && fc.History != "" {
			ef.history = fc.History
		}
		if !set["listen"] && fc.Listen != "" {
			*listen = fc.Listen
		}
		if !set["tls-cert"] && fc.TLSCert != "" {
			*tlsCert = fc.TLSCert
		}
		if !set["tls-key"] && fc.TLSKey != "" {
			*tlsKey = fc.TLSKey
		}
		if !set["admin-user"] && fc.AdminUser != "" {
			*adminUser = fc.AdminUser
		}
		if !set["admin-password"] && fc.AdminPassword != "" {
			*adminPassword = fc.AdminPassword
		}
		if !set["admin-password-file"] && fc.AdminPasswordFile != "" {
			*adminPasswordFile = fc.AdminPasswordFile
		}
		if !set["admin-password-hash"] && fc.AdminPasswordHash != "" {
			*adminPasswordHash = fc.AdminPasswordHash
		}
		if !set["users-file"] && fc.UsersFile != "" {
			*usersFile = fc.UsersFile
		}
		if !set["no-auth"] && fc.NoAuth != nil {
			*noAuth = *fc.NoAuth
		}
		if !set["read-only"] && fc.ReadOnly != nil {
			*readOnly = *fc.ReadOnly
		}
		if !set["backup-dir"] && fc.BackupDir != "" {
			*backupDir = fc.BackupDir
		}
		if !set["data-dir"] && fc.DataDir != "" {
			*dataDir = fc.DataDir
		}
		if !set["max-rows"] && fc.MaxRows != nil {
			*maxRows = *fc.MaxRows
		}
		if !set["query-timeout"] && fc.QueryTimeout != "" {
			d, err := parseDurationConfig("query_timeout", fc.QueryTimeout)
			if err != nil {
				return err
			}
			*queryTimeout = d
		}
		if !set["max-upload-mb"] && fc.MaxUploadMB != nil {
			*maxUploadMB = *fc.MaxUploadMB
		}
		if !set["audit-log"] && fc.AuditLog != "" {
			*auditLog = fc.AuditLog
		}
		if !set["audit-log-max-mb"] && fc.AuditLogMaxMB != nil {
			*auditLogMaxMB = *fc.AuditLogMaxMB
		}
		if !set["slow-query-log"] && fc.SlowQueryLog != "" {
			*slowQueryLog = fc.SlowQueryLog
		}
		if !set["login-max-attempts"] && fc.LoginMaxAttempts != nil {
			*loginMaxAttempts = *fc.LoginMaxAttempts
		}
		if !set["login-window"] && fc.LoginWindow != "" {
			d, err := parseDurationConfig("login_window", fc.LoginWindow)
			if err != nil {
				return err
			}
			*loginWindow = d
		}
		if !set["login-lockout"] && fc.LoginLockout != "" {
			d, err := parseDurationConfig("login_lockout", fc.LoginLockout)
			if err != nil {
				return err
			}
			*loginLockout = d
		}
	}
	if (*tlsCert == "") != (*tlsKey == "") {
		return errors.New("--tls-cert and --tls-key must both be provided")
	}
	if ef.db == "" && ef.dsn == "" && ef.host == "" {
		return errors.New("configure a target with --db DIR or --dsn DSN")
	}
	if *noAuth && !isLoopbackListen(*listen) {
		return errors.New("--no-auth is only allowed with a loopback --listen address")
	}
	if *adminPassword == "" && *adminPasswordFile == "" && *adminPasswordHash == "" {
		if v := os.Getenv("MKADMIN_PASSWORD"); v != "" {
			*adminPassword = v
		}
	}
	hash := *adminPasswordHash
	if hash == "" {
		hash, err = readPasswordHash(*adminUser, *adminPassword, *adminPasswordFile)
		if err != nil {
			return err
		}
	}
	store, err := prepareAccounts(*usersFile, *adminUser, hash, *noAuth)
	if err != nil {
		return err
	}
	if store == nil && hash == "" && !*noAuth {
		return errors.New("admin password required: use --admin-password, --admin-password-file, --admin-password-hash, --users-file, MKADMIN_PASSWORD, or --no-auth on loopback")
	}
	eng, isLocal, err := ef.open()
	if err != nil {
		return err
	}
	defer eng.Close()
	var dataRoot, backupRoot string
	if isLocal {
		dataRoot, backupRoot = localRoots(ef.db, *dataDir, *backupDir)
	}
	handler := adminhttp.New(adminhttp.Config{
		Mode:             "web",
		Engine:           eng,
		AdminUser:        *adminUser,
		PasswordHash:     hash,
		Accounts:         store,
		NoAuth:           *noAuth,
		ReadOnly:         *readOnly,
		DataRoot:         dataRoot,
		BackupRoot:       backupRoot,
		MaxRows:          *maxRows,
		QueryTimeout:     *queryTimeout,
		MaxUploadBytes:   *maxUploadMB << 20,
		Version:          "mkadmin v" + version,
		TLS:              *tlsCert != "",
		AuditLogPath:     *auditLog,
		AuditLogMaxBytes: auditMaxBytesFromMB(*auditLogMaxMB),
		SlowQueryLogPath: *slowQueryLog,
		LoginMaxAttempts: *loginMaxAttempts,
		LoginWindow:      *loginWindow,
		LoginLockout:     *loginLockout,
	})
	defer handler.Close()
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	httpSrv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	errCh := make(chan error, 1)
	go func() {
		if *tlsCert != "" {
			errCh <- httpSrv.ServeTLS(ln, *tlsCert, *tlsKey)
		} else {
			errCh <- httpSrv.Serve(ln)
		}
	}()
	scheme := "http"
	if *tlsCert != "" {
		scheme = "https"
	}
	fmt.Printf("mkadmin web UI listening on %s://%s (engine=%s, read_only=%v, multi_user=%v)\n",
		scheme, ln.Addr().String(), eng.Kind(), *readOnly, store != nil)
	if *noAuth {
		fmt.Println("warning: authentication disabled (--no-auth); loopback only")
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	select {
	case <-sigCh:
		handler.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return httpSrv.Shutdown(ctx)
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func runDesktop(args []string) error {
	fs := flag.NewFlagSet("desktop", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var ef engineFlags
	addEngineFlags(fs, &ef, "")
	readOnly := fs.Bool("read-only", false, "reject write statements and edits")
	noOpen := fs.Bool("no-open", false, "do not open the browser automatically")
	backupDir := fs.String("backup-dir", "", "allowed root for backups/restores")
	dataDir := fs.String("data-dir", "", "allowed root for restore targets")
	maxRows := fs.Int("max-rows", 1000, "default max rows returned per query")
	queryTimeout := fs.Duration("query-timeout", 30*time.Second, "default query timeout")
	maxUploadMB := fs.Int64("max-upload-mb", 64, "maximum CSV upload size in MiB")
	auditLog := fs.String("audit-log", "", "append JSON-lines audit log of mutating API requests to this file")
	auditLogMaxMB := fs.Int64("audit-log-max-mb", 10, "rotate audit log at this size in MiB (0 disables)")
	slowQueryLog := fs.String("slow-query-log", "", "mkddb slow query log file to expose in the UI viewer")
	usersFile := fs.String("users-file", "", "JSON account store (optional for desktop)")
	listen := fs.String("listen", "127.0.0.1:0", "HTTP listen address (default loopback ephemeral port)")
	configPath := fs.String("config", "", "JSON config file (flags override config values; MKADMIN_CONFIG env)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	fc, err := loadConfigFile(*configPath)
	if err != nil {
		return err
	}
	if fc != nil {
		set := setFlags(fs)
		if !set["db"] && fc.DB != "" {
			ef.db = fc.DB
		}
		if !set["dsn"] && fc.DSN != "" {
			ef.dsn = fc.DSN
		}
		if !set["host"] && fc.Host != "" {
			ef.host = fc.Host
		}
		if !set["port"] && fc.Port != "" {
			ef.port = fc.Port
		}
		if !set["user"] && fc.User != "" {
			ef.user = fc.User
		}
		if !set["password"] && fc.Password != "" {
			ef.password = fc.Password
		}
		if !set["database"] && fc.Database != "" {
			ef.database = fc.Database
		}
		if !set["history"] && fc.History != "" {
			ef.history = fc.History
		}
		if !set["read-only"] && fc.ReadOnly != nil {
			*readOnly = *fc.ReadOnly
		}
		if !set["no-open"] && fc.NoOpen != nil {
			*noOpen = *fc.NoOpen
		}
		if !set["backup-dir"] && fc.BackupDir != "" {
			*backupDir = fc.BackupDir
		}
		if !set["data-dir"] && fc.DataDir != "" {
			*dataDir = fc.DataDir
		}
		if !set["max-rows"] && fc.MaxRows != nil {
			*maxRows = *fc.MaxRows
		}
		if !set["query-timeout"] && fc.QueryTimeout != "" {
			d, err := parseDurationConfig("query_timeout", fc.QueryTimeout)
			if err != nil {
				return err
			}
			*queryTimeout = d
		}
		if !set["max-upload-mb"] && fc.MaxUploadMB != nil {
			*maxUploadMB = *fc.MaxUploadMB
		}
		if !set["audit-log"] && fc.AuditLog != "" {
			*auditLog = fc.AuditLog
		}
		if !set["audit-log-max-mb"] && fc.AuditLogMaxMB != nil {
			*auditLogMaxMB = *fc.AuditLogMaxMB
		}
		if !set["slow-query-log"] && fc.SlowQueryLog != "" {
			*slowQueryLog = fc.SlowQueryLog
		}
		if !set["users-file"] && fc.UsersFile != "" {
			*usersFile = fc.UsersFile
		}
		if !set["listen"] && fc.Listen != "" {
			*listen = fc.Listen
		}
	}
	if ef.db == "" && ef.dsn == "" {
		targetSet := false
		fs.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "db", "dsn", "host", "port", "user", "password", "database":
				targetSet = true
			}
		})
		if !targetSet {
			ef.db = "mkddb.db"
		}
	}
	eng, isLocal, err := ef.open()
	if err != nil {
		return err
	}
	defer eng.Close()
	lockKey := "local:" + ef.db
	if !isLocal {
		lockKey = "wire:" + eng.Label()
	}
	releaseLock, err := acquireDesktopLock(lockKey)
	if err != nil {
		return err
	}
	defer releaseLock()
	token, err := mkadmin.RandomToken(24)
	if err != nil {
		return err
	}
	var dataRoot, backupRoot string
	if isLocal {
		dataRoot, backupRoot = localRoots(ef.db, *dataDir, *backupDir)
	}
	var store *mkadmin.AccountStore
	if *usersFile != "" {
		store, err = prepareAccounts(*usersFile, "", "", true)
		if err != nil {
			return err
		}
	}
	shutdownCh := make(chan struct{}, 1)
	handler := adminhttp.New(adminhttp.Config{
		Mode:             "desktop",
		Engine:           eng,
		Accounts:         store,
		DesktopToken:     token,
		ReadOnly:         *readOnly,
		DataRoot:         dataRoot,
		BackupRoot:       backupRoot,
		MaxRows:          *maxRows,
		QueryTimeout:     *queryTimeout,
		MaxUploadBytes:   *maxUploadMB << 20,
		Version:          "mkadmin v" + version,
		AuditLogPath:     *auditLog,
		AuditLogMaxBytes: auditMaxBytesFromMB(*auditLogMaxMB),
		SlowQueryLogPath: *slowQueryLog,
		Shutdown: func() {
			select {
			case shutdownCh <- struct{}{}:
			default:
			}
		},
	})
	defer handler.Close()
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	httpSrv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- httpSrv.Serve(ln) }()
	url := fmt.Sprintf("http://%s/?token=%s", ln.Addr().String(), token)
	fmt.Printf("mkadmin desktop UI: %s\n", url)
	fmt.Println("press Ctrl-C or use Quit in the UI to stop")
	if !*noOpen {
		if err := openBrowser(url); err != nil {
			fmt.Fprintf(os.Stderr, "mkadmin: could not open browser automatically: %v\n", err)
		}
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	var serveErr error
	select {
	case <-sigCh:
	case <-shutdownCh:
	case serveErr = <-errCh:
		if errors.Is(serveErr, http.ErrServerClosed) {
			serveErr = nil
		}
	}
	handler.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(ctx); err != nil && serveErr == nil {
		serveErr = err
	}
	return serveErr
}

func acquireDesktopLock(key string) (func(), error) {
	sum := sha256.Sum256([]byte(key))
	lockPath := filepath.Join(os.TempDir(), "mkadmin-desktop-"+hex.EncodeToString(sum[:8])+".lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("another mkadmin desktop instance is already managing this target (%s)", key)
	}
	release := func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
		_ = os.Remove(lockPath)
	}
	return release, nil
}

func openChromiumAppWindow(url string) bool {
	var candidates []string
	switch runtime.GOOS {
	case "darwin":
		candidates = []string{
			"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
			"/Applications/Chromium.app/Contents/MacOS/Chromium",
			"/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
			"/Applications/Brave Browser.app/Contents/MacOS/Brave Browser",
		}
	case "windows":
		return false
	default:
		candidates = []string{"google-chrome", "chromium", "chromium-browser", "microsoft-edge", "brave-browser"}
	}
	for _, c := range candidates {
		path := c
		if !filepath.IsAbs(path) {
			found, err := exec.LookPath(path)
			if err != nil {
				continue
			}
			path = found
		} else if _, err := os.Stat(path); err != nil {
			continue
		}
		cmd := exec.Command(path, "--app="+url, "--new-window")
		if err := cmd.Start(); err == nil {
			go func(c *exec.Cmd) { _ = c.Wait() }(cmd)
			return true
		}
	}
	return false
}

func openBrowser(url string) error {
	if openChromiumAppWindow(url) {
		return nil
	}
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", url)
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	return cmd.Start()
}

func runCompletion(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: mkadmin completion bash|zsh|fish")
	}
	cmds := "serve desktop account hash-password completion version help"
	switch strings.ToLower(strings.TrimSpace(args[0])) {
	case "bash":
		fmt.Printf(`_mkadmin_complete() {
  local cur="${COMP_WORDS[COMP_CWORD]}"
  if [ "$COMP_CWORD" -eq 1 ]; then
    COMPREPLY=( $(compgen -W "%s" -- "$cur") )
  fi
}
complete -F _mkadmin_complete mkadmin
`, cmds)
	case "zsh":
		fmt.Printf(`#compdef mkadmin
_mkadmin() {
  local -a cmds
  cmds=(%s)
  if (( CURRENT == 2 )); then
    _describe 'command' cmds
  fi
}
compdef _mkadmin mkadmin
`, cmds)
	case "fish":
		for _, c := range strings.Fields(cmds) {
			fmt.Printf("complete -c mkadmin -f -n '__fish_use_subcommand' -a %s\n", c)
		}
	default:
		return fmt.Errorf("unsupported shell %q (use bash, zsh, or fish)", args[0])
	}
	return nil
}

func runHashPassword(args []string) error {
	fs := flag.NewFlagSet("hash-password", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	password := fs.String("password", "", "password to hash (reads stdin if empty)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	pw := *password
	if pw == "" {
		reader := bufio.NewReader(os.Stdin)
		line, err := reader.ReadString('\n')
		if err != nil && len(line) == 0 {
			return fmt.Errorf("read password from stdin: %w", err)
		}
		pw = strings.TrimRight(line, "\r\n")
	}
	if pw == "" {
		return errors.New("password is empty")
	}
	hash, err := mkadmin.HashPassword(pw)
	if err != nil {
		return err
	}
	fmt.Println(hash)
	return nil
}

func resolveCLIpassword(password, passwordFile string) (string, error) {
	if passwordFile != "" {
		data, err := os.ReadFile(passwordFile)
		if err != nil {
			return "", err
		}
		return strings.TrimRight(string(data), "\r\n"), nil
	}
	if password != "" {
		return password, nil
	}
	reader := bufio.NewReader(os.Stdin)
	line, err := reader.ReadString('\n')
	if err != nil && len(line) == 0 {
		return "", fmt.Errorf("read password from stdin: %w", err)
	}
	return strings.TrimRight(line, "\r\n"), nil
}

func loadStoreForCLI(path string, create bool) (*mkadmin.AccountStore, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(abs); err != nil {
		if os.IsNotExist(err) {
			if create {
				return mkadmin.NewAccountStore(abs), nil
			}
			return mkadmin.NewAccountStore(abs), nil
		}
		return nil, err
	}
	return mkadmin.LoadAccountStore(abs)
}

func runAccount(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: mkadmin account add|list|remove|passwd|role|enable|disable [flags]")
	}
	sub := args[0]
	fs := flag.NewFlagSet("account "+sub, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	usersFile := fs.String("users-file", "mkadmin-users.json", "accounts JSON file")
	username := fs.String("username", "", "account username")
	password := fs.String("password", "", "password (or --password-file / stdin)")
	passwordFile := fs.String("password-file", "", "file containing the password")
	role := fs.String("role", "editor", "role: admin, editor, readonly")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	store, err := loadStoreForCLI(*usersFile, sub == "add")
	if err != nil {
		return err
	}
	switch sub {
	case "list":
		accounts := store.List()
		if len(accounts) == 0 {
			fmt.Println("(no accounts)")
			return nil
		}
		fmt.Printf("%-24s %-10s %-9s %s\n", "USERNAME", "ROLE", "DISABLED", "UPDATED")
		for _, a := range accounts {
			fmt.Printf("%-24s %-10s %-9v %s\n", a.Username, a.Role, a.Disabled, a.UpdatedAt)
		}
		return nil
	case "add":
		if strings.TrimSpace(*username) == "" {
			return errors.New("--username is required")
		}
		pw, err := resolveCLIpassword(*password, *passwordFile)
		if err != nil {
			return err
		}
		info, err := store.Create(*username, pw, *role)
		if err != nil {
			return err
		}
		fmt.Printf("account %q added (role=%s) in %s\n", info.Username, info.Role, store.Path())
		return nil
	case "remove", "delete":
		if strings.TrimSpace(*username) == "" {
			return errors.New("--username is required")
		}
		if err := store.Delete(*username); err != nil {
			return err
		}
		fmt.Printf("account %q removed\n", *username)
		return nil
	case "passwd":
		if strings.TrimSpace(*username) == "" {
			return errors.New("--username is required")
		}
		pw, err := resolveCLIpassword(*password, *passwordFile)
		if err != nil {
			return err
		}
		if pw == "" {
			return errors.New("password is empty")
		}
		if _, err := store.Update(*username, pw, nil, nil); err != nil {
			return err
		}
		fmt.Printf("password updated for %q\n", *username)
		return nil
	case "role":
		if strings.TrimSpace(*username) == "" {
			return errors.New("--username is required")
		}
		r := *role
		info, err := store.Update(*username, "", &r, nil)
		if err != nil {
			return err
		}
		fmt.Printf("account %q role set to %s\n", info.Username, info.Role)
		return nil
	case "enable", "disable":
		if strings.TrimSpace(*username) == "" {
			return errors.New("--username is required")
		}
		disabled := sub == "disable"
		info, err := store.Update(*username, "", nil, &disabled)
		if err != nil {
			return err
		}
		fmt.Printf("account %q disabled=%v\n", info.Username, info.Disabled)
		return nil
	default:
		return fmt.Errorf("unknown account subcommand %q (use add, list, remove, passwd, role, enable, disable)", sub)
	}
}
