package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"
)

// fileConfig is the JSON config accepted by `mkadmin serve --config FILE`.
// Command-line flags take precedence over config values.
type fileConfig struct {
	DB                string `json:"db"`
	DSN               string `json:"dsn"`
	Host              string `json:"host"`
	Port              string `json:"port"`
	User              string `json:"user"`
	Password          string `json:"password"`
	Database          string `json:"database"`
	History           string `json:"history"`
	Listen            string `json:"listen"`
	TLSCert           string `json:"tls_cert"`
	TLSKey            string `json:"tls_key"`
	AdminUser         string `json:"admin_user"`
	AdminPassword     string `json:"admin_password"`
	AdminPasswordFile string `json:"admin_password_file"`
	AdminPasswordHash string `json:"admin_password_hash"`
	UsersFile         string `json:"users_file"`
	NoAuth            *bool  `json:"no_auth"`
	ReadOnly          *bool  `json:"read_only"`
	BackupDir         string `json:"backup_dir"`
	DataDir           string `json:"data_dir"`
	MaxRows           *int   `json:"max_rows"`
	QueryTimeout      string `json:"query_timeout"`
	MaxUploadMB       *int64 `json:"max_upload_mb"`
	AuditLog          string `json:"audit_log"`
	AuditLogMaxMB     *int64 `json:"audit_log_max_mb"`
	SlowQueryLog      string `json:"slow_query_log"`
	LoginMaxAttempts  *int   `json:"login_max_attempts"`
	LoginWindow       string `json:"login_window"`
	LoginLockout      string `json:"login_lockout"`
	NoOpen            *bool  `json:"no_open"`
}

func loadConfigFile(path string) (*fileConfig, error) {
	if path == "" {
		path = os.Getenv("MKADMIN_CONFIG")
	}
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var fc fileConfig
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&fc); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	return &fc, nil
}

func setFlags(fs *flag.FlagSet) map[string]bool {
	m := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { m[f.Name] = true })
	return m
}

func parseDurationConfig(field, value string) (time.Duration, error) {
	if value == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %s=%q: %w", field, value, err)
	}
	return d, nil
}
