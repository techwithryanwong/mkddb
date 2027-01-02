package server

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

// ErrHelp is returned by ParseArgs when --help is requested.
var ErrHelp = errors.New("help requested")

// AuthMode controls wire authentication enablement.
type AuthMode uint8

const (
	// AuthAuto requires auth when users exist or the listener is non-loopback.
	AuthAuto AuthMode = iota
	// AuthRequired always requires authentication.
	AuthRequired
	// AuthDisabled disables authentication (loopback only unless explicitly
	// allowed remote).
	AuthDisabled
)

func (m AuthMode) String() string {
	switch m {
	case AuthRequired:
		return "required"
	case AuthDisabled:
		return "disabled"
	default:
		return "auto"
	}
}

// ParseAuthMode parses auto|required|on|disabled|off.
func ParseAuthMode(s string) (AuthMode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "auto":
		return AuthAuto, nil
	case "required", "on", "true", "enable", "enabled":
		return AuthRequired, nil
	case "disabled", "off", "false", "disable", "none":
		return AuthDisabled, nil
	default:
		return AuthAuto, core.Newf(core.KindValidation, "invalid --auth %q (want auto|required|disabled)", s)
	}
}

// ParseNodeMode parses standalone|replset|shard|router.
func ParseNodeMode(s string) (NodeMode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "standalone", "":
		return ModeStandalone, nil
	case "replset", "replicaset", "rs":
		return ModeReplicaSet, nil
	case "shard":
		return ModeShard, nil
	case "router":
		return ModeRouter, nil
	default:
		return ModeStandalone, core.Newf(core.KindValidation, "invalid --mode %q (want standalone|replset|shard|router)", s)
	}
}

func (m NodeMode) String() string {
	switch m {
	case ModeReplicaSet:
		return "replset"
	case ModeShard:
		return "shard"
	case ModeRouter:
		return "router"
	default:
		return "standalone"
	}
}

// Options is the parsed, merged daemon configuration: core.Config (defaults ->
// config file -> MKDOCUMENT_* env -> CLI flags) plus server security/AI/runtime
// flags.
type Options struct {
	Config     core.Config
	Mode       NodeMode
	ConfigFile string

	// Authentication/TLS secure defaults (docs/SECURITY.md §1).
	AuthMode             AuthMode
	TLSCert              string
	TLSKey               string
	TLSCA                string
	TLSRequireClientCert bool
	InsecureAllowRemote  bool

	// Admin API token/session cookie flags (M12-14).
	AdminTokenFile      string
	AdminTokenHash      string
	AdminCookieName     string
	AdminCookieSecure   bool
	AdminCookieSameSite string
	AdminSessionTTL     time.Duration

	// AI features are off by default and require explicit config (M12-12).
	AIEnabled       bool
	AISemanticCache bool
	AIProvider      string
	AIAPIKeyFile    string

	// Runtime flags.
	Workers            int
	CommandPoolSize    int
	CommandPoolTimeout time.Duration
	PprofAddr          string

	// Replica-set mode (M8-08).
	ReplSet        string
	NodeID         uint64
	RaftBind       string
	RaftPeers      string
	ReplSetMembers string

	// Sharded-cluster modes (M9-06).
	ClusterID        string
	ShardID          uint32
	ShardHosts       string
	BootstrapCluster bool
	JoinAddr         string

	validated bool
}

// DefaultOptions returns defaults over core.DefaultConfig.
func DefaultOptions() Options {
	return Options{
		Config:              core.DefaultConfig(),
		Mode:                ModeStandalone,
		AuthMode:            AuthAuto,
		AdminCookieName:     "mkdocument_admin",
		AdminCookieSecure:   true,
		AdminCookieSameSite: "Strict",
		AdminSessionTTL:     15 * time.Minute,
		Workers:             1,
		CommandPoolTimeout:  5 * time.Second,
		NodeID:              1,
	}
}

// Enabled reports whether AI features are enabled.
func (o *Options) AIEnabledNow() bool { return o != nil && o.AIEnabled }

// AdminSessionCookie builds the admin session cookie with the configured
// HttpOnly/Secure/SameSite attributes.
func (o *Options) AdminSessionCookie(value string) http.Cookie {
	sameSite := http.SameSiteStrictMode
	switch strings.ToLower(o.AdminCookieSameSite) {
	case "lax":
		sameSite = http.SameSiteLaxMode
	case "none":
		sameSite = http.SameSiteNoneMode
	}
	name := o.AdminCookieName
	if name == "" {
		name = "mkdocument_admin"
	}
	return http.Cookie{
		Name:     name,
		Value:    value,
		Path:     "/",
		HttpOnly: true,
		Secure:   o.AdminCookieSecure,
		SameSite: sameSite,
	}
}

// IsNonLoopback reports whether any listener address is not loopback.
func (o *Options) IsNonLoopback() bool { return !AllLoopback(o.Config.Listen) }

// AllLoopback reports whether every listen address binds only loopback
// (localhost, 127.0.0.0/8, ::1, or a unix socket path).
func AllLoopback(listen []string) bool {
	if len(listen) == 0 {
		return false
	}
	for _, addr := range listen {
		if !isLoopbackAddr(addr) {
			return false
		}
	}
	return true
}

func isLoopbackAddr(addr string) bool {
	a := strings.TrimSpace(addr)
	if a == "" {
		return false
	}
	if strings.HasPrefix(a, "unix:") {
		return true
	}
	if strings.HasPrefix(a, "/") || strings.HasPrefix(a, "./") {
		return true
	}
	host, _, err := net.SplitHostPort(a)
	if err != nil {
		host = strings.Trim(a, "[]")
	}
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

func validationErr(format string, args ...any) error {
	return core.Newf(core.KindValidation, format, args...)
}

// Usage returns the mkdocumentd command-line help text.
func Usage() string {
	return `mkdocumentd — mkdocument server daemon

Usage:
  mkdocumentd [flags]

Configuration precedence: CLI flags > MKDOCUMENT_* environment > --config file > defaults.
The config file is JSON (mkdocument.json); see docs/OPERATIONS.md §1.

Core flags:
  --config PATH                 JSON config file
  --data-dir DIR                data directory (flock-locked; default ./mkdocument-data)
  --bind ADDR[,ADDR...]         Mongo wire listener(s) (default 127.0.0.1:27017)
  --mode MODE                   standalone | replset | shard | router (default standalone)
  --replset NAME                replica-set mode (implies --mode replset)
  --node-id N                   replica-set/raft member id (default 1)
  --raft-bind ADDR              raft transport listen address (default 127.0.0.1:0)
  --raft-peers LIST             raft peers as id=host:port,... (includes self allowed)
  --replset-members LIST        Mongo member hosts as id=host:port,... (default: peers)
  --shard                       start a shard node (alias for --mode shard)
  --router                      start a router / mongos entry (alias for --mode router)
  --cluster-id NAME             sharded cluster id (default mkdocument-sharded)
  --shard-id N                  shard id hosted by this node (default --node-id)
  --shard-hosts LIST            shard hosts as shardID=wirehost:port,... (bootstrap/router)
  --shard-peers LIST            alias for --raft-peers in shard mode
  --bootstrap                   bootstrap config-group metadata from --shard-hosts
  --join ADDR[,ADDR...]         router seed shard addresses for metadata/config
  --durability LEVEL            strict | balanced | fast | ephemeral
  --hot-max-bytes N             hot-tier payload limit (default 16384)
  --doc-max-bytes N             absolute document payload cap (default 16 MiB)
  --wal-segment-bytes N         WAL segment rotation size
  --reserved-disk-bytes N       disk headroom reserved for WAL/checkpoint
  --max-connections N           max concurrent wire connections (default 1024)
  --memory-budget-bytes N       engine memory budget (default 512 MiB)
  --query-timeout DURATION      default read maxTimeMS (default 30s; 0 disables)
  --snapshot-lease DURATION     MVCC snapshot lease (default 5m)
  --background-maintenance[=BOOL]  enable checkpoint/GC/vacuum/TTL/tiering workers
  --workers N                   accept/runtime worker count
  --command-pool-size N         active command admission slots (0 disables)
  --command-pool-timeout DURATION  queue wait before KindOverloaded

Security flags (secure defaults, docs/SECURITY.md):
  --auth auto|required|disabled authentication mode (default auto: required when
                                users exist or listener is non-loopback)
  --tls-cert PATH               TLS certificate (PEM)
  --tls-key PATH                TLS private key (PEM)
  --tls-ca PATH                 client CA for mTLS
  --tls-require-client-cert     require and verify client certificates
  --insecure-allow-remote       allow non-loopback without auth+TLS (logs a
                                warning and records an audit entry)
  --admin-token-file PATH       admin API bearer token file (mode 0600)
  --admin-cookie-name NAME      admin session cookie name (default mkdocument_admin)
  --admin-cookie-secure[=BOOL]  Secure cookie attribute (default true; must stay
                                true on non-loopback listeners)
  --admin-cookie-samesite MODE  admin cookie SameSite (must be Strict)
  --admin-session-ttl DURATION  admin session lifetime (default 15m)
  --pprof-addr ADDR             optional loopback Go pprof listener (e.g. 127.0.0.1:6060)

AI flags (off by default; require explicit opt-in + provider):
  --enable-ai                   enable AI features (requires --ai-provider)
  --ai-provider NAME            model provider (e.g. openai, ollama)
  --ai-api-key-file PATH        provider API key file (mode 0600)
  --ai-semantic-cache           enable semantic result cache (requires --enable-ai)

Other:
  -h, --help                    show this help

Environment variables: MKDOCUMENT_DATA_DIR, MKDOCUMENT_LISTEN, MKDOCUMENT_HOT_MAX_BYTES,
MKDOCUMENT_DOC_MAX_BYTES, MKDOCUMENT_DURABILITY, MKDOCUMENT_WAL_SEGMENT_BYTES,
MKDOCUMENT_MAX_CONNECTIONS, MKDOCUMENT_MEMORY_BUDGET_BYTES, MKDOCUMENT_QUERY_TIMEOUT,
MKDOCUMENT_SNAPSHOT_LEASE, MKDOCUMENT_BACKGROUND_MAINTENANCE, MKDOCUMENT_CONFIG,
MKDOCUMENT_SYNC_*.
`
}

type flagSet struct {
	values map[string]string
	seen   map[string]bool
}

var boolFlags = map[string]bool{
	"insecure-allow-remote":   true,
	"tls-require-client-cert": true,
	"background-maintenance":  true,
	"enable-ai":               true,
	"ai-semantic-cache":       true,
	"admin-cookie-secure":     true,
	"shard":                   true,
	"router":                  true,
	"bootstrap":               true,
}

var valueFlags = map[string]bool{
	"config":                true,
	"mode":                  true,
	"data-dir":              true,
	"bind":                  true,
	"durability":            true,
	"hot-max-bytes":         true,
	"doc-max-bytes":         true,
	"wal-segment-bytes":     true,
	"reserved-disk-bytes":   true,
	"max-connections":       true,
	"memory-budget-bytes":   true,
	"query-timeout":         true,
	"snapshot-lease":        true,
	"auth":                  true,
	"tls-cert":              true,
	"tls-key":               true,
	"tls-ca":                true,
	"admin-token-file":      true,
	"admin-cookie-name":     true,
	"admin-cookie-samesite": true,
	"admin-session-ttl":     true,
	"pprof-addr":            true,
	"ai-provider":           true,
	"ai-api-key-file":       true,
	"workers":               true,
	"command-pool-size":     true,
	"command-pool-timeout":  true,
	"replset":               true,
	"node-id":               true,
	"raft-bind":             true,
	"raft-peers":            true,
	"replset-members":       true,
	"cluster-id":            true,
	"shard-id":              true,
	"shard-hosts":           true,
	"shard-peers":           true,
	"join":                  true,
	"join-cluster":          true,
}

func parseFlagArgs(args []string) (*flagSet, error) {
	fs := &flagSet{values: map[string]string{}, seen: map[string]bool{}}
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "-h" || a == "--help" {
			return nil, ErrHelp
		}
		if !strings.HasPrefix(a, "--") {
			return nil, validationErr("unexpected argument %q", a)
		}
		name := a[2:]
		val := ""
		hasVal := false
		if idx := strings.IndexByte(name, '='); idx >= 0 {
			val = name[idx+1:]
			name = name[:idx]
			hasVal = true
		}
		if name == "help" {
			return nil, ErrHelp
		}
		if boolFlags[name] {
			if hasVal {
				b, err := strconv.ParseBool(val)
				if err != nil {
					return nil, validationErr("invalid boolean for --%s: %q", name, val)
				}
				val = strconv.FormatBool(b)
			} else {
				val = "true"
			}
			fs.values[name] = val
			fs.seen[name] = true
			continue
		}
		if valueFlags[name] {
			if !hasVal {
				if i+1 >= len(args) {
					return nil, validationErr("flag --%s requires a value", name)
				}
				i++
				val = args[i]
			}
			fs.values[name] = val
			fs.seen[name] = true
			continue
		}
		return nil, validationErr("unknown flag --%s", name)
	}
	return fs, nil
}

// ParseArgs parses CLI args, merges config file and MKDOCUMENT_* env, applies flag
// overrides, and validates the resulting Options. lookupEnv nil uses os.Getenv.
func ParseArgs(args []string, lookupEnv func(string) string) (*Options, error) {
	if lookupEnv == nil {
		lookupEnv = os.Getenv
	}
	fs, err := parseFlagArgs(args)
	if err != nil {
		return nil, err
	}
	opts := DefaultOptions()
	configPath := ""
	if fs.seen["config"] {
		configPath = strings.TrimSpace(fs.values["config"])
	} else if v := strings.TrimSpace(lookupEnv("MKDOCUMENT_CONFIG")); v != "" {
		configPath = v
	}
	opts.ConfigFile = configPath

	cfg := core.DefaultConfig()
	if configPath != "" {
		if err := core.ApplyConfigFile(&cfg, configPath); err != nil {
			return nil, err
		}
	}
	if err := core.ApplyConfigEnv(&cfg, lookupEnv); err != nil {
		return nil, err
	}
	// CLI flags override env and file.
	if fs.seen["data-dir"] {
		cfg.DataDir = strings.TrimSpace(fs.values["data-dir"])
	}
	if fs.seen["bind"] {
		list, derr := splitBindList(fs.values["bind"])
		if derr != nil {
			return nil, derr
		}
		cfg.Listen = list
	}
	if fs.seen["durability"] {
		d, derr := core.ParseDurability(fs.values["durability"])
		if derr != nil {
			return nil, core.Wrap(core.KindValidation, derr, "--durability: %v", derr)
		}
		cfg.Durability = d
	}
	intFlags := []struct {
		name string
		set  func(int)
	}{
		{"hot-max-bytes", func(v int) { cfg.HotMaxBytes = v }},
		{"doc-max-bytes", func(v int) { cfg.DocMaxBytes = v }},
		{"max-connections", func(v int) { cfg.MaxConnections = v }},
	}
	for _, f := range intFlags {
		if !fs.seen[f.name] {
			continue
		}
		n, perr := strconv.Atoi(strings.TrimSpace(fs.values[f.name]))
		if perr != nil {
			return nil, validationErr("--%s: invalid integer %q", f.name, fs.values[f.name])
		}
		f.set(n)
	}
	int64Flags := []struct {
		name string
		set  func(int64)
	}{
		{"wal-segment-bytes", func(v int64) { cfg.WALSegmentBytes = v }},
		{"reserved-disk-bytes", func(v int64) { cfg.ReservedDiskBytes = v }},
		{"memory-budget-bytes", func(v int64) { cfg.MemoryBudgetBytes = v }},
	}
	for _, f := range int64Flags {
		if !fs.seen[f.name] {
			continue
		}
		n, perr := strconv.ParseInt(strings.TrimSpace(fs.values[f.name]), 10, 64)
		if perr != nil {
			return nil, validationErr("--%s: invalid integer %q", f.name, fs.values[f.name])
		}
		f.set(n)
	}
	durationFlags := []struct {
		name string
		set  func(time.Duration)
	}{
		{"query-timeout", func(v time.Duration) { cfg.QueryTimeout = v }},
		{"snapshot-lease", func(v time.Duration) { cfg.SnapshotLease = v }},
	}
	for _, f := range durationFlags {
		if !fs.seen[f.name] {
			continue
		}
		d, derr := time.ParseDuration(strings.TrimSpace(fs.values[f.name]))
		if derr != nil {
			return nil, validationErr("--%s: invalid duration %q", f.name, fs.values[f.name])
		}
		f.set(d)
	}
	if fs.seen["background-maintenance"] {
		b, berr := strconv.ParseBool(fs.values["background-maintenance"])
		if berr != nil {
			return nil, validationErr("--background-maintenance: invalid bool %q", fs.values["background-maintenance"])
		}
		cfg.BackgroundMaintenance = b
	}
	opts.Config = cfg

	modeExplicit := fs.seen["mode"]
	if modeExplicit {
		m, merr := ParseNodeMode(fs.values["mode"])
		if merr != nil {
			return nil, merr
		}
		opts.Mode = m
	}
	shardFlag := fs.seen["shard"] && fs.values["shard"] == "true"
	routerFlag := fs.seen["router"] && fs.values["router"] == "true"
	if shardFlag && routerFlag {
		return nil, validationErr("--shard and --router are mutually exclusive")
	}
	if shardFlag {
		if modeExplicit && opts.Mode != ModeShard {
			return nil, validationErr("--shard conflicts with --mode %s", opts.Mode)
		}
		opts.Mode = ModeShard
	}
	if routerFlag {
		if modeExplicit && opts.Mode != ModeRouter {
			return nil, validationErr("--router conflicts with --mode %s", opts.Mode)
		}
		opts.Mode = ModeRouter
	}
	if fs.seen["replset"] {
		opts.ReplSet = strings.TrimSpace(fs.values["replset"])
		if !modeExplicit && !shardFlag && !routerFlag {
			opts.Mode = ModeReplicaSet
		}
	}
	if fs.seen["node-id"] {
		n, perr := strconv.ParseUint(strings.TrimSpace(fs.values["node-id"]), 10, 64)
		if perr != nil || n == 0 {
			return nil, validationErr("--node-id: invalid member id %q", fs.values["node-id"])
		}
		opts.NodeID = n
	}
	if fs.seen["raft-bind"] {
		opts.RaftBind = strings.TrimSpace(fs.values["raft-bind"])
	}
	if fs.seen["raft-peers"] {
		opts.RaftPeers = strings.TrimSpace(fs.values["raft-peers"])
	}
	if fs.seen["replset-members"] {
		opts.ReplSetMembers = strings.TrimSpace(fs.values["replset-members"])
	}
	if fs.seen["shard-peers"] {
		if fs.seen["raft-peers"] && strings.TrimSpace(fs.values["raft-peers"]) != strings.TrimSpace(fs.values["shard-peers"]) {
			return nil, validationErr("--shard-peers conflicts with --raft-peers")
		}
		opts.RaftPeers = strings.TrimSpace(fs.values["shard-peers"])
	}
	if fs.seen["cluster-id"] {
		opts.ClusterID = strings.TrimSpace(fs.values["cluster-id"])
	}
	if fs.seen["shard-id"] {
		n, perr := strconv.ParseUint(strings.TrimSpace(fs.values["shard-id"]), 10, 32)
		if perr != nil || n == 0 {
			return nil, validationErr("--shard-id: invalid shard id %q", fs.values["shard-id"])
		}
		opts.ShardID = uint32(n)
	}
	if fs.seen["shard-hosts"] {
		opts.ShardHosts = strings.TrimSpace(fs.values["shard-hosts"])
	}
	if fs.seen["bootstrap"] {
		opts.BootstrapCluster = fs.values["bootstrap"] == "true"
	}
	if fs.seen["join"] && fs.seen["join-cluster"] {
		return nil, validationErr("--join and --join-cluster are aliases; specify only one")
	}
	if fs.seen["join"] {
		opts.JoinAddr = strings.TrimSpace(fs.values["join"])
	} else if fs.seen["join-cluster"] {
		opts.JoinAddr = strings.TrimSpace(fs.values["join-cluster"])
	}
	if fs.seen["auth"] {
		am, aerr := ParseAuthMode(fs.values["auth"])
		if aerr != nil {
			return nil, aerr
		}
		opts.AuthMode = am
	}
	if fs.seen["tls-cert"] {
		opts.TLSCert = strings.TrimSpace(fs.values["tls-cert"])
	}
	if fs.seen["tls-key"] {
		opts.TLSKey = strings.TrimSpace(fs.values["tls-key"])
	}
	if fs.seen["tls-ca"] {
		opts.TLSCA = strings.TrimSpace(fs.values["tls-ca"])
	}
	if fs.seen["tls-require-client-cert"] {
		opts.TLSRequireClientCert = fs.values["tls-require-client-cert"] == "true"
	}
	if fs.seen["insecure-allow-remote"] {
		opts.InsecureAllowRemote = fs.values["insecure-allow-remote"] == "true"
	}
	if fs.seen["admin-token-file"] {
		opts.AdminTokenFile = strings.TrimSpace(fs.values["admin-token-file"])
	}
	if fs.seen["admin-cookie-name"] {
		opts.AdminCookieName = strings.TrimSpace(fs.values["admin-cookie-name"])
	}
	if fs.seen["admin-cookie-secure"] {
		opts.AdminCookieSecure = fs.values["admin-cookie-secure"] == "true"
	}
	if fs.seen["admin-cookie-samesite"] {
		opts.AdminCookieSameSite = strings.TrimSpace(fs.values["admin-cookie-samesite"])
	}
	if fs.seen["admin-session-ttl"] {
		d, derr := time.ParseDuration(strings.TrimSpace(fs.values["admin-session-ttl"]))
		if derr != nil {
			return nil, validationErr("--admin-session-ttl: invalid duration %q", fs.values["admin-session-ttl"])
		}
		opts.AdminSessionTTL = d
	}
	if fs.seen["enable-ai"] {
		opts.AIEnabled = fs.values["enable-ai"] == "true"
	}
	if fs.seen["ai-semantic-cache"] {
		opts.AISemanticCache = fs.values["ai-semantic-cache"] == "true"
	}
	if fs.seen["ai-provider"] {
		opts.AIProvider = strings.TrimSpace(fs.values["ai-provider"])
	}
	if fs.seen["ai-api-key-file"] {
		opts.AIAPIKeyFile = strings.TrimSpace(fs.values["ai-api-key-file"])
	}
	if fs.seen["workers"] {
		n, perr := strconv.Atoi(strings.TrimSpace(fs.values["workers"]))
		if perr != nil {
			return nil, validationErr("--workers: invalid integer %q", fs.values["workers"])
		}
		opts.Workers = n
	}
	if fs.seen["command-pool-size"] {
		n, perr := strconv.Atoi(strings.TrimSpace(fs.values["command-pool-size"]))
		if perr != nil {
			return nil, validationErr("--command-pool-size: invalid integer %q", fs.values["command-pool-size"])
		}
		opts.CommandPoolSize = n
	}
	if fs.seen["command-pool-timeout"] {
		d, derr := time.ParseDuration(strings.TrimSpace(fs.values["command-pool-timeout"]))
		if derr != nil {
			return nil, validationErr("--command-pool-timeout: invalid duration %q", fs.values["command-pool-timeout"])
		}
		opts.CommandPoolTimeout = d
	}
	if fs.seen["pprof-addr"] {
		opts.PprofAddr = strings.TrimSpace(fs.values["pprof-addr"])
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	opts.validated = true
	return &opts, nil
}

func splitBindList(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		out = append(out, p)
	}
	if len(out) == 0 {
		return nil, validationErr("--bind: listen list must not be empty")
	}
	return out, nil
}

// Validate validates Config and security/AI/runtime options.
func (o *Options) Validate() error {
	if o == nil {
		return validationErr("nil options")
	}
	if err := o.Config.Validate(); err != nil {
		return err
	}
	if len(o.Config.Listen) == 0 {
		return validationErr("listen list must not be empty")
	}
	for _, addr := range o.Config.Listen {
		if strings.TrimSpace(addr) == "" {
			return validationErr("listen address must not be empty")
		}
	}
	// TLS pair and client CA consistency.
	if (o.TLSCert == "") != (o.TLSKey == "") {
		return validationErr("TLS requires both --tls-cert and --tls-key")
	}
	tlsEnabled := o.TLSCert != "" && o.TLSKey != ""
	if o.TLSCA != "" && !tlsEnabled {
		return validationErr("--tls-ca requires --tls-cert and --tls-key")
	}
	if o.TLSRequireClientCert && o.TLSCA == "" {
		return validationErr("--tls-require-client-cert requires --tls-ca")
	}
	// Admin token/cookie flags.
	if strings.TrimSpace(o.AdminCookieName) == "" {
		return validationErr("--admin-cookie-name must not be empty")
	}
	if strings.ToLower(strings.TrimSpace(o.AdminCookieSameSite)) != "strict" {
		return validationErr("--admin-cookie-samesite must be Strict (got %q)", o.AdminCookieSameSite)
	}
	if o.AdminSessionTTL <= 0 {
		return validationErr("--admin-session-ttl must be > 0")
	}
	nonLoopback := !AllLoopback(o.Config.Listen)
	if nonLoopback && !o.AdminCookieSecure {
		return validationErr("admin session cookie Secure flag must remain enabled on non-loopback listeners")
	}
	if o.AdminTokenFile != "" {
		hash, err := loadAdminTokenHash(o.AdminTokenFile)
		if err != nil {
			return err
		}
		o.AdminTokenHash = hash
	}
	// AI features are off by default and require explicit provider config.
	if o.AISemanticCache && !o.AIEnabled {
		return validationErr("--ai-semantic-cache requires --enable-ai")
	}
	if o.AIEnabled && strings.TrimSpace(o.AIProvider) == "" {
		return validationErr("AI features require a configured provider (--ai-provider)")
	}
	if o.AIAPIKeyFile != "" {
		if err := validateSecretFile(o.AIAPIKeyFile, "AI API key"); err != nil {
			return err
		}
	}
	// Runtime flags.
	if o.Workers < 1 {
		return validationErr("--workers must be >= 1")
	}
	if o.CommandPoolSize < 0 {
		return validationErr("--command-pool-size must be >= 0")
	}
	if o.CommandPoolTimeout < 0 {
		return validationErr("--command-pool-timeout must be >= 0")
	}
	if o.PprofAddr != "" && !isLoopbackAddr(o.PprofAddr) {
		return validationErr("--pprof-addr must be a loopback address")
	}
	// Replica-set mode requires a set name and valid node mapping.
	if o.Mode == ModeReplicaSet {
		if strings.TrimSpace(o.ReplSet) == "" {
			return core.Newf(core.KindUnsupported, "mode %q requires --replset NAME", o.Mode)
		}
		if o.NodeID == 0 {
			o.NodeID = 1
		}
		if _, err := parseReplicaNodeMap(o.RaftPeers); err != nil {
			return validationErr("--raft-peers: %v", err)
		}
		if _, err := parseReplicaNodeMap(o.ReplSetMembers); err != nil {
			return validationErr("--replset-members: %v", err)
		}
	}
	if o.ReplSet != "" && o.Mode != ModeReplicaSet {
		return validationErr("--replset requires replica-set mode")
	}
	// Sharded-cluster modes (M9-06).
	if _, err := parseShardHostMap(o.ShardHosts); err != nil {
		return validationErr("--shard-hosts: %v", err)
	}
	switch o.Mode {
	case ModeShard:
		if o.NodeID == 0 {
			o.NodeID = 1
		}
		if o.ShardID == 0 {
			if o.NodeID > uint64(^uint32(0)) {
				return validationErr("--shard-id is required when --node-id exceeds uint32")
			}
			o.ShardID = uint32(o.NodeID)
		}
		if strings.TrimSpace(o.ClusterID) == "" {
			o.ClusterID = DefaultShardedClusterID
		}
		if _, err := parseReplicaNodeMap(o.RaftPeers); err != nil {
			return validationErr("--raft-peers: %v", err)
		}
		if strings.TrimSpace(o.RaftBind) == "" {
			o.RaftBind = "127.0.0.1:0"
		}
	case ModeRouter:
		hosts, _ := parseShardHostMap(o.ShardHosts)
		seeds, err := parseJoinAddrs(o.JoinAddr)
		if err != nil {
			return err
		}
		if len(hosts) == 0 && len(seeds) == 0 {
			return validationErr("router mode requires --shard-hosts or --join")
		}
		if strings.TrimSpace(o.ClusterID) == "" {
			o.ClusterID = DefaultShardedClusterID
		}
	}
	if o.BootstrapCluster && o.Mode != ModeShard {
		return validationErr("--bootstrap is only valid in shard mode")
	}
	// Secure defaults: a non-loopback bind refuses to start unless auth and TLS
	// are configured, unless the explicit --insecure-allow-remote override is set.
	if nonLoopback && !o.InsecureAllowRemote {
		if o.AuthMode == AuthDisabled {
			return validationErr("non-loopback listener requires authentication (--auth disabled is not allowed)")
		}
		if !tlsEnabled {
			return validationErr("non-loopback listener requires TLS and authentication (configure --tls-cert/--tls-key or pass --insecure-allow-remote)")
		}
	}
	return nil
}

func loadAdminTokenHash(path string) (string, error) {
	raw, err := readSecretFile(path, "admin token")
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(raw))
	if len(token) < 16 {
		return "", validationErr("admin token in %q must be at least 16 characters", path)
	}
	hash, herr := security.HashSecret([]byte(token))
	if herr != nil {
		return "", core.Wrap(core.KindValidation, herr, "hash admin token: %v", herr)
	}
	return hash, nil
}

func validateSecretFile(path, what string) error {
	_, err := readSecretFile(path, what)
	return err
}

func readSecretFile(path, what string) ([]byte, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "stat %s file %q: %v", what, path, err)
	}
	if !fi.Mode().IsRegular() {
		return nil, validationErr("%s file %q must be a regular file", what, path)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return nil, validationErr("%s file %q must not be group/world readable (chmod 0600)", what, path)
	}
	if fi.Size() > 64<<10 {
		return nil, validationErr("%s file %q is too large", what, path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "read %s file %q: %v", what, path, err)
	}
	if strings.TrimSpace(string(raw)) == "" {
		return nil, validationErr("%s file %q is empty", what, path)
	}
	return raw, nil
}

// ResolveConfigPath resolves the config file path for a dir (used by tests).
func ResolveConfigPath(dir, name string) string {
	if filepath.IsAbs(name) {
		return name
	}
	return filepath.Join(dir, name)
}

var _ = fmt.Sprintf
