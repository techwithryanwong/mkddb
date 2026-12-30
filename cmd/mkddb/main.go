package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"world.local/playground/internal/mkddb"
	"world.local/playground/internal/mkddb/kv"
	"world.local/playground/internal/mkddb/mysqlwire"
	"world.local/playground/internal/mkddb/query"
	"world.local/playground/internal/mkddb/rediswire"
)

func main() {
	args := os.Args[1:]
	dbPath := "mkddb.db"
	mode := "exec"
	execSQL := ""
	importTable := ""
	importFile := ""
	listenAddr := "127.0.0.1:3306"
	listenSet := false
	engine := "mysql"
	redisListen := "127.0.0.1:6379"
	redisListenSet := false
	kvKeyWidth := 0
	kvValueWidth := 0
	kvSaveInterval := time.Duration(0)
	kvActiveExpire := time.Second
	kvMaxMemory := int64(0)
	kvMaxMemoryPolicy := "lru"
	kvAOF := false
	kvAOFSync := "full"
	kvAOFRewriteBytes := int64(64 << 20)
	poolSize := 0 // 0 = auto (4 x GOMAXPROCS); negative = unlimited
	maxClients := 1024
	poolTimeout := 30 * time.Second
	queryCacheLimit := 256
	queryTimeout := 30 * time.Second
	walSync := "full"
	walSyncInterval := 100 * time.Millisecond
	walSyncIntervalSet := false
	tlsCertFile := ""
	tlsKeyFile := ""
	authUser := ""
	authPassword := ""
	authPlugin := ""
	backupOut := ""
	restoreFrom := ""
	walCompress := false
	ioUring := false
	maxResultRows := int64(0)
	tlsCAFile := ""
	requireSecureTransport := false
	localInfile := true
	reusePort := false
	allowInsecureRemote := false
	queryCacheBytes := int64(0)
	queryMemoryBudget := int64(0)
	checkpointInterval := time.Duration(0)
	checkpointIntervalSet := false
	walCheckpointBytes := int64(0)
	walCheckpointBytesSet := false
	autoAnalyzeThreshold := 32
	directIO := false
	slowQueryLog := ""
	longQueryTime := time.Duration(0)
	metricsAddr := ""
	historyMode := "on"
	historyModeSet := false
	binlogDisabled := false
	gcPercent := 0
	gcPercentSet := false
	memLimit := int64(0)
	memLimitSet := false
	pprofEnabled := false
	authPasswordFile := ""
	formatArg := ""
	exportTable := ""
	exportFile := "-"
	compactBinlog := false
	jsonOut := false
	historyMaxBytes := int64(0)
	exportQuery := ""
	archiveOut := ""
	keepBackups := 0
	verifyBackupFlag := false
	metricsTokenFile := ""
	completionShell := ""
	optimizeTable := ""
	optimizeApply := false
	optimizeSlack := 0
	truncateRowTable := ""
	vacuumTable := ""
	autoOptimize := false
	compactTruncaterow := false
	backfillRowSet := false
	backfillRowVal := true
	truncaterowOnCompactSet := false
	truncaterowOnCompactVal := true
	udfHelper := ""
	showHelp := false

	for i := 0; i < len(args); i++ {
		a := args[i]
		switch a {
		case "--db":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--db requires a value"))
			}
			i++
			dbPath = args[i]
		case "--exec":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--exec requires a SQL string"))
			}
			i++
			execSQL = args[i]
		case "import":
			mode = "import"
		case "serve":
			mode = "serve"
		case "backup":
			mode = "backup"
		case "restore":
			mode = "restore"
		case "export":
			mode = "export"
		case "status":
			mode = "status"
		case "doctor":
			mode = "doctor"
		case "compact":
			mode = "compact"
		case "optimize":
			mode = "optimize"
		case "truncaterow":
			mode = "truncaterow"
		case "vacuum":
			mode = "vacuum"
		case "--auto-optimize":
			autoOptimize = true
		case "--truncaterow":
			compactTruncaterow = true
		case "--backfill-row":
			backfillRowSet = true
			backfillRowVal = true
			if i+1 < len(args) {
				switch strings.ToLower(args[i+1]) {
				case "true", "1", "on", "yes":
					backfillRowVal = true
					i++
				case "false", "0", "off", "no":
					backfillRowVal = false
					i++
				}
			}
		case "--truncaterow-on-compact":
			truncaterowOnCompactSet = true
			truncaterowOnCompactVal = true
			if i+1 < len(args) {
				switch strings.ToLower(args[i+1]) {
				case "true", "1", "on", "yes":
					truncaterowOnCompactVal = true
					i++
				case "false", "0", "off", "no":
					truncaterowOnCompactVal = false
					i++
				}
			}
		case "--apply":
			optimizeApply = true
		case "--slack":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--slack requires a byte count"))
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil || n < 0 {
				fatal(fmt.Errorf("--slack must be a non-negative integer (got %q)", args[i]))
			}
			optimizeSlack = n
		case "verify-backup":
			mode = "verify-backup"
		case "completion":
			mode = "completion"
		case "--query":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--query requires a SQL string"))
			}
			i++
			exportQuery = args[i]
		case "--archive":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--archive requires a file path"))
			}
			i++
			archiveOut = args[i]
		case "--keep":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--keep requires a count"))
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil || n < 1 {
				fatal(fmt.Errorf("--keep must be a positive integer"))
			}
			keepBackups = n
		case "--verify":
			verifyBackupFlag = true
		case "--history-max-bytes":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--history-max-bytes requires a byte count"))
			}
			i++
			n, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || n < 0 {
				fatal(fmt.Errorf("--history-max-bytes: %w", err))
			}
			historyMaxBytes = n
		case "--metrics-token-file":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--metrics-token-file requires a file path"))
			}
			i++
			metricsTokenFile = args[i]
		case "--format":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--format requires a value"))
			}
			i++
			formatArg = strings.ToLower(args[i])
		case "--json":
			jsonOut = true
		case "--reset-binlog":
			compactBinlog = true
		case "--history":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--history requires on, auto, or off"))
			}
			i++
			switch strings.ToLower(args[i]) {
			case "on", "true", "1":
				historyMode = "on"
			case "auto":
				historyMode = "auto"
			case "off", "false", "0":
				historyMode = "off"
			default:
				fatal(fmt.Errorf("--history must be on, auto, or off (got %q)", args[i]))
			}
			historyModeSet = true
		case "--no-history":
			historyMode = "off"
			historyModeSet = true
		case "--gc-percent":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--gc-percent requires an integer"))
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil {
				fatal(fmt.Errorf("--gc-percent: %w", err))
			}
			gcPercent = n
			gcPercentSet = true
		case "--mem-limit":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--mem-limit requires a byte count"))
			}
			i++
			n, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || n < 0 {
				fatal(fmt.Errorf("--mem-limit: %w", err))
			}
			memLimit = n
			memLimitSet = true
		case "--disable-binlog", "--skip-log-bin":
			binlogDisabled = true
		case "--auth-password-file":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--auth-password-file requires a file path"))
			}
			i++
			authPasswordFile = args[i]
		case "--pprof":
			pprofEnabled = true
		case "--out":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--out requires a directory"))
			}
			i++
			backupOut = args[i]
		case "--from":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--from requires a directory"))
			}
			i++
			restoreFrom = args[i]
		case "--wal-compress":
			walCompress = true
		case "--io-uring":
			ioUring = true
		case "--listen", "--addr":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("%s requires a value", a))
			}
			i++
			listenAddr = args[i]
			listenSet = true
		case "--engine":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--engine requires mysql, redis, or both"))
			}
			i++
			switch strings.ToLower(args[i]) {
			case "mysql", "sql":
				engine = "mysql"
			case "redis", "kv", "keyvalue", "key-value":
				engine = "redis"
			case "both", "dual":
				engine = "both"
			default:
				fatal(fmt.Errorf("--engine must be mysql, redis, or both (got %q)", args[i]))
			}
		case "--redis-listen":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--redis-listen requires a value"))
			}
			i++
			redisListen = args[i]
			redisListenSet = true
		case "--kv-key-width":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kv-key-width requires a value"))
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil {
				fatal(fmt.Errorf("--kv-key-width: %w", err))
			}
			kvKeyWidth = n
		case "--kv-value-width":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kv-value-width requires a value"))
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil {
				fatal(fmt.Errorf("--kv-value-width: %w", err))
			}
			kvValueWidth = n
		case "--kv-active-expire":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kv-active-expire requires a duration value (0 disables)"))
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil {
				fatal(fmt.Errorf("--kv-active-expire: %w", err))
			}
			kvActiveExpire = d
		case "--kv-max-memory":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kv-max-memory requires a byte count (0 = unlimited)"))
			}
			i++
			n, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil {
				fatal(fmt.Errorf("--kv-max-memory: %w", err))
			}
			kvMaxMemory = n
		case "--kv-save-interval":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kv-save-interval requires a duration value"))
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil {
				fatal(fmt.Errorf("--kv-save-interval: %w", err))
			}
			kvSaveInterval = d
		case "--kv-max-memory-policy":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kv-max-memory-policy requires lru or lfu"))
			}
			i++
			switch strings.ToLower(args[i]) {
			case "lru", "lfu":
				kvMaxMemoryPolicy = strings.ToLower(args[i])
			default:
				fatal(fmt.Errorf("--kv-max-memory-policy must be lru or lfu (got %q)", args[i]))
			}
		case "--kv-aof":
			kvAOF = true
		case "--kv-aof-rewrite-bytes":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kv-aof-rewrite-bytes requires a byte count"))
			}
			i++
			n, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil {
				fatal(fmt.Errorf("--kv-aof-rewrite-bytes: %w", err))
			}
			kvAOFRewriteBytes = n
		case "--kv-aof-sync":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kv-aof-sync requires full, everysec, or no"))
			}
			i++
			switch strings.ToLower(args[i]) {
			case "full", "everysec", "no":
				kvAOFSync = strings.ToLower(args[i])
			default:
				fatal(fmt.Errorf("--kv-aof-sync must be full, everysec, or no (got %q)", args[i]))
			}
		case "--pool-size":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--pool-size requires a value"))
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil {
				fatal(fmt.Errorf("--pool-size: %w", err))
			}
			poolSize = n
		case "--max-clients":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--max-clients requires a value"))
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil {
				fatal(fmt.Errorf("--max-clients: %w", err))
			}
			maxClients = n
		case "--max-result-rows":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--max-result-rows requires a row count (0 disables)"))
			}
			i++
			n, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || n < 0 {
				fatal(fmt.Errorf("--max-result-rows: %w", err))
			}
			maxResultRows = n
		case "--tls-ca":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--tls-ca requires a PEM file path"))
			}
			i++
			tlsCAFile = args[i]
		case "--require-secure-transport":
			requireSecureTransport = true
		case "--local-infile":
			if i+1 < len(args) {
				switch strings.ToLower(args[i+1]) {
				case "true", "1", "on", "yes":
					localInfile = true
					i++
				case "false", "0", "off", "no":
					localInfile = false
					i++
				}
			}
		case "--no-local-infile":
			localInfile = false
		case "--udf-helper":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--udf-helper requires a command"))
			}
			i++
			udfHelper = args[i]
		case "--reuse-port":
			reusePort = true
		case "--allow-insecure-remote":
			allowInsecureRemote = true
		case "--query-cache-bytes":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--query-cache-bytes requires a byte count"))
			}
			i++
			n, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || n < 0 {
				fatal(fmt.Errorf("--query-cache-bytes: %w", err))
			}
			queryCacheBytes = n
		case "--query-memory-budget":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--query-memory-budget requires a byte count (0 disables)"))
			}
			i++
			n, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || n < 0 {
				fatal(fmt.Errorf("--query-memory-budget: %w", err))
			}
			queryMemoryBudget = n
		case "--checkpoint-interval":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--checkpoint-interval requires a duration value"))
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil {
				fatal(fmt.Errorf("--checkpoint-interval: %w", err))
			}
			checkpointInterval = d
			checkpointIntervalSet = true
		case "--wal-checkpoint-bytes":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--wal-checkpoint-bytes requires a byte count"))
			}
			i++
			n, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || n < 0 {
				fatal(fmt.Errorf("--wal-checkpoint-bytes: %w", err))
			}
			walCheckpointBytes = n
			walCheckpointBytesSet = true
		case "--auto-analyze-threshold":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--auto-analyze-threshold requires a statement count"))
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil || n < 0 {
				fatal(fmt.Errorf("--auto-analyze-threshold: %w", err))
			}
			autoAnalyzeThreshold = n
		case "--direct-io":
			directIO = true
		case "--slow-query-log":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--slow-query-log requires a file path"))
			}
			i++
			slowQueryLog = args[i]
		case "--long-query-time":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--long-query-time requires a duration value"))
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil || d < 0 {
				fatal(fmt.Errorf("--long-query-time: %w", err))
			}
			longQueryTime = d
		case "--metrics-addr":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--metrics-addr requires HOST:PORT"))
			}
			i++
			metricsAddr = args[i]
		case "--tls-cert":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--tls-cert requires a PEM file path"))
			}
			i++
			tlsCertFile = args[i]
		case "--tls-key":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--tls-key requires a PEM file path"))
			}
			i++
			tlsKeyFile = args[i]
		case "--auth-user":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--auth-user requires a username"))
			}
			i++
			authUser = args[i]
		case "--auth-password":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--auth-password requires a password"))
			}
			i++
			authPassword = args[i]
		case "--auth-plugin":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--auth-plugin requires a plugin name"))
			}
			i++
			authPlugin = args[i]
		case "--pam-service":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--pam-service requires a service name"))
			}
			i++
			cliExternalAuth.pamSet = true
			cliExternalAuth.pamService = args[i]
		case "--pam-accounts-file":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--pam-accounts-file requires a file path"))
			}
			i++
			cliExternalAuth.pamSet = true
			cliExternalAuth.pamAccountsFile = args[i]
		case "--ldap-url":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--ldap-url requires a URL (ldap:// or ldaps://)"))
			}
			i++
			cliExternalAuth.ldapSet = true
			cliExternalAuth.ldapURLs = append(cliExternalAuth.ldapURLs, splitCSVFlag(args[i])...)
		case "--ldap-user-dn-template":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--ldap-user-dn-template requires a DN template containing %%s"))
			}
			i++
			cliExternalAuth.ldapSet = true
			cliExternalAuth.ldapUserDNTemplate = args[i]
		case "--ldap-base-dn":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--ldap-base-dn requires a DN"))
			}
			i++
			cliExternalAuth.ldapSet = true
			cliExternalAuth.ldapBaseDN = args[i]
		case "--ldap-user-attribute":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--ldap-user-attribute requires an attribute name"))
			}
			i++
			cliExternalAuth.ldapSet = true
			cliExternalAuth.ldapUserAttribute = args[i]
		case "--ldap-user-filter":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--ldap-user-filter requires a filter of the form (attr=%%s)"))
			}
			i++
			cliExternalAuth.ldapSet = true
			cliExternalAuth.ldapUserFilter = args[i]
		case "--ldap-bind-dn":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--ldap-bind-dn requires a DN"))
			}
			i++
			cliExternalAuth.ldapSet = true
			cliExternalAuth.ldapBindDN = args[i]
		case "--ldap-bind-password":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--ldap-bind-password requires a password"))
			}
			i++
			cliExternalAuth.ldapSet = true
			cliExternalAuth.ldapBindPassword = args[i]
		case "--ldap-starttls":
			cliExternalAuth.ldapSet = true
			cliExternalAuth.ldapStartTLS = true
		case "--ldap-sasl-mechanism":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--ldap-sasl-mechanism requires a mechanism name"))
			}
			i++
			cliExternalAuth.ldapSet = true
			cliExternalAuth.ldapSASLMechanism = args[i]
		case "--ldap-ca-file":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--ldap-ca-file requires a PEM file path"))
			}
			i++
			cliExternalAuth.ldapSet = true
			cliExternalAuth.ldapCAFile = args[i]
		case "--kerberos-service-principal":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kerberos-service-principal requires a principal"))
			}
			i++
			cliExternalAuth.kerberosSet = true
			cliExternalAuth.kerberosServicePrincipal = args[i]
		case "--kerberos-realm":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kerberos-realm requires a realm"))
			}
			i++
			cliExternalAuth.kerberosSet = true
			cliExternalAuth.kerberosRealm = args[i]
		case "--kerberos-verify-command":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--kerberos-verify-command requires a helper executable path"))
			}
			i++
			cliExternalAuth.kerberosSet = true
			cliExternalAuth.kerberosVerifyCommand = args[i]
		case "--wal-sync":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--wal-sync requires full, strict, or background"))
			}
			i++
			switch strings.ToLower(args[i]) {
			case "full", "durable":
				walSync = "full"
			case "strict", "fullfsync":
				walSync = "strict"
			case "background", "async":
				walSync = "background"
			default:
				fatal(fmt.Errorf("--wal-sync must be full, strict, or background (got %q)", args[i]))
			}
		case "--wal-sync-interval":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--wal-sync-interval requires a duration value"))
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil {
				fatal(fmt.Errorf("--wal-sync-interval: %w", err))
			}
			walSyncInterval = d
			walSyncIntervalSet = true
		case "--query-timeout":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--query-timeout requires a duration value (0 disables)"))
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil {
				fatal(fmt.Errorf("--query-timeout: %w", err))
			}
			queryTimeout = d
		case "--query-cache":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--query-cache requires an entry count (0 disables)"))
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil {
				fatal(fmt.Errorf("--query-cache: %w", err))
			}
			queryCacheLimit = n
		case "--pool-timeout":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--pool-timeout requires a duration value"))
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil {
				fatal(fmt.Errorf("--pool-timeout: %w", err))
			}
			poolTimeout = d
		case "--table":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--table requires a value"))
			}
			i++
			importTable = args[i]
			exportTable = args[i]
			optimizeTable = args[i]
			truncateRowTable = args[i]
			vacuumTable = args[i]
		case "--file":
			if i+1 >= len(args) {
				fatal(fmt.Errorf("--file requires a value"))
			}
			i++
			importFile = args[i]
			exportFile = args[i]
		case "version":
			fmt.Println("mkddb v0.1.0 fixed-width Go SQL database")
			return
		case "help", "-h", "--help":
			showHelp = true
		default:
			// Allow bare SQL in --exec style: mkddb --db dir "SELECT ..."
			if mode == "completion" && completionShell == "" && !strings.HasPrefix(a, "-") {
				completionShell = a
			} else if mode == "optimize" && optimizeTable == "" && !strings.HasPrefix(a, "-") {
				optimizeTable = a
			} else if mode == "truncaterow" && truncateRowTable == "" && !strings.HasPrefix(a, "-") {
				truncateRowTable = a
			} else if mode == "vacuum" && vacuumTable == "" && !strings.HasPrefix(a, "-") {
				vacuumTable = a
			} else if mode == "exec" && execSQL == "" && !strings.HasPrefix(a, "-") && i == len(args)-1 {
				execSQL = a
			} else {
				fatal(fmt.Errorf("unknown argument %q", a))
			}
		}
	}
	if showHelp {
		printUsage()
		return
	}
	if udfHelper != "" {
		mkddb.SetUDFHelperCommand(udfHelper)
	}
	if mode == "completion" {
		if err := printCompletion(completionShell); err != nil {
			fatal(err)
		}
		return
	}
	if authPasswordFile != "" && authPassword == "" {
		data, err := os.ReadFile(authPasswordFile)
		if err != nil {
			fatal(fmt.Errorf("read --auth-password-file: %w", err))
		}
		authPassword = strings.TrimRight(string(data), "\r\n")
	}
	if authPassword == "" && authPasswordFile == "" {
		if v := os.Getenv("MKDDB_AUTH_PASSWORD"); v != "" {
			authPassword = v
		}
	}
	if formatArg == "" {
		formatArg = "csv"
	}
	metricsToken := os.Getenv("MKDDB_METRICS_TOKEN")
	if metricsTokenFile != "" {
		data, err := os.ReadFile(metricsTokenFile)
		if err != nil {
			fatal(fmt.Errorf("read --metrics-token-file: %w", err))
		}
		metricsToken = strings.TrimRight(string(data), "\r\n")
	}

	var backfillRowFlag *bool
	if backfillRowSet {
		v := backfillRowVal
		backfillRowFlag = &v
	}
	var truncaterowOnCompactFlag *bool
	if truncaterowOnCompactSet {
		v := truncaterowOnCompactVal
		truncaterowOnCompactFlag = &v
	}
	if mode == "compact" && compactTruncaterow && truncaterowOnCompactFlag == nil {
		v := true
		truncaterowOnCompactFlag = &v
	}
	checkpointInterval, walCheckpointBytes = applyServeCheckpointDefaults(mode, checkpointInterval, checkpointIntervalSet, walCheckpointBytes, walCheckpointBytesSet)
	historyMode = applyServeHistoryDefaults(mode, historyMode, historyModeSet)
	historyDisabled := historyMode == "off"
	if mode == "serve" {
		serveCfg := serveConfig{
			serveDefaults:          true,
			backfillRow:            backfillRowFlag,
			truncaterowOnCompact:   truncaterowOnCompactFlag,
			dbPath:                 dbPath,
			engine:                 engine,
			mysqlAddr:              listenAddr,
			mysqlAddrSet:           listenSet,
			redisAddr:              redisListen,
			redisAddrSet:           redisListenSet,
			poolSize:               poolSize,
			maxClients:             maxClients,
			poolTimeout:            poolTimeout,
			kvKeyWidth:             kvKeyWidth,
			kvValueWidth:           kvValueWidth,
			kvSaveInterval:         kvSaveInterval,
			kvActiveExpire:         kvActiveExpire,
			kvMaxMemory:            kvMaxMemory,
			kvMaxMemoryPolicy:      kvMaxMemoryPolicy,
			kvAOF:                  kvAOF,
			kvAOFSync:              kvAOFSync,
			kvAOFRewriteBytes:      kvAOFRewriteBytes,
			queryCacheLimit:        queryCacheLimit,
			queryTimeout:           queryTimeout,
			walSync:                walSync,
			walSyncInterval:        walSyncInterval,
			tlsCertFile:            tlsCertFile,
			tlsKeyFile:             tlsKeyFile,
			authUser:               authUser,
			authPassword:           authPassword,
			authPlugin:             authPlugin,
			walCompress:            walCompress,
			ioUring:                ioUring,
			maxResultRows:          maxResultRows,
			tlsCAFile:              tlsCAFile,
			requireSecureTransport: requireSecureTransport,
			localInfile:            localInfile,
			reusePort:              reusePort,
			allowInsecureRemote:    allowInsecureRemote,
			queryCacheBytes:        queryCacheBytes,
			queryMemoryBudget:      queryMemoryBudget,
			checkpointInterval:     checkpointInterval,
			walCheckpointBytes:     walCheckpointBytes,
			autoAnalyzeThreshold:   autoAnalyzeThreshold,
			directIO:               directIO,
			slowQueryLog:           slowQueryLog,
			longQueryTime:          longQueryTime,
			metricsAddr:            metricsAddr,
			historyDisabled:        historyDisabled,
			historyMode:            historyMode,
			binlogDisabled:         binlogDisabled,
			historyMaxBytes:        historyMaxBytes,
			gcPercent:              gcPercent,
			gcPercentSet:           gcPercentSet,
			memLimit:               memLimit,
			memLimitSet:            memLimitSet,
			pprofEnabled:           pprofEnabled,
			metricsToken:           metricsToken,
		}
		if err := runServe(serveCfg); err != nil {
			fatal(err)
		}
		return
	}

	effectiveHistoryMode := historyMode
	if mode == "backup" || mode == "export" || mode == "status" || mode == "doctor" || mode == "compact" || mode == "optimize" || mode == "truncaterow" || mode == "vacuum" {
		effectiveHistoryMode = "off"
	}
	if mode == "verify-backup" {
		if restoreFrom == "" {
			fatal(fmt.Errorf("verify-backup requires --from BACKUP_DIR"))
		}
		if err := mkddb.VerifyBackup(restoreFrom); err != nil {
			fatal(err)
		}
		fmt.Printf("backup OK: %s\n", restoreFrom)
		return
	}
	if mode == "backup" {
		if backupOut == "" {
			fatal(fmt.Errorf("backup requires --out DIR"))
		}
		db, err := mkddb.OpenWithOptions(dbPath, cliOpenOptions(effectiveHistoryMode, historyMaxBytes, binlogDisabled))
		if err != nil {
			fatal(err)
		}
		if err := db.BackupTo(backupOut); err != nil {
			_ = db.Close()
			fatal(err)
		}
		if err := db.Close(); err != nil {
			fatal(err)
		}
		if verifyBackupFlag {
			if err := mkddb.VerifyBackup(backupOut); err != nil {
				fatal(err)
			}
		}
		if archiveOut != "" {
			if err := mkddb.ArchiveBackup(backupOut, archiveOut); err != nil {
				fatal(err)
			}
			fmt.Printf("backup archive written to %s\n", archiveOut)
		}
		if keepBackups > 0 {
			pruned, err := pruneBackups(backupOut, keepBackups)
			if err != nil {
				fatal(err)
			}
			if pruned > 0 {
				fmt.Printf("pruned %d old backup(s), keeping newest %d\n", pruned, keepBackups)
			}
		}
		fmt.Printf("backup written to %s\n", backupOut)
		return
	}
	if mode == "restore" {
		if restoreFrom == "" {
			fatal(fmt.Errorf("restore requires --from DIR or archive.tar.gz"))
		}
		var err error
		lower := strings.ToLower(restoreFrom)
		if strings.HasSuffix(lower, ".tar.gz") || strings.HasSuffix(lower, ".tgz") {
			err = mkddb.RestoreBackupArchive(restoreFrom, dbPath)
		} else {
			err = mkddb.RestoreBackup(restoreFrom, dbPath)
		}
		if err != nil {
			fatal(err)
		}
		fmt.Printf("restored %s into %s\n", restoreFrom, dbPath)
		return
	}
	db, err := mkddb.OpenWithOptions(dbPath, cliOpenOptions(effectiveHistoryMode, historyMaxBytes, binlogDisabled))
	if err != nil {
		fatal(err)
	}
	db.SetQueryResultCacheLimit(queryCacheLimit)
	applyDBOptions(db, serveConfig{
		backfillRow:          backfillRowFlag,
		truncaterowOnCompact: truncaterowOnCompactFlag,
		queryCacheLimit:      queryCacheLimit,
		queryCacheBytes:      queryCacheBytes,
		queryMemoryBudget:    queryMemoryBudget,
		checkpointInterval:   checkpointInterval,
		walCheckpointBytes:   walCheckpointBytes,
		autoAnalyzeThreshold: autoAnalyzeThreshold,
		walCompress:          walCompress,
		ioUring:              ioUring,
		directIO:             directIO,
		walSync:              walSync,
		walSyncInterval:      walSyncInterval,
		walSyncIntervalSet:   walSyncIntervalSet,
		slowQueryLog:         slowQueryLog,
		longQueryTime:        longQueryTime,
	})
	defer func() {
		if err := db.Close(); err != nil {
			fmt.Fprintln(os.Stderr, "mkddb: close:", err)
		}
	}()

	switch mode {
	case "import":
		if importFile == "" {
			fatal(fmt.Errorf("import requires --file FILE [--table TABLE] [--format csv|sql]"))
		}
		if formatArg == "sql" {
			if err := runImportSQLWithOptions(db, importFile, sqlImportOptions{autoOptimize: autoOptimize, out: os.Stdout}); err != nil {
				fatal(err)
			}
			break
		}
		if formatArg != "csv" {
			fatal(fmt.Errorf("unsupported import format %q (use csv or sql)", formatArg))
		}
		if importTable == "" {
			fatal(fmt.Errorf("CSV import requires --table TABLE --file CSV"))
		}
		var f *os.File
		var err error
		if importFile == "-" {
			f = os.Stdin
		} else {
			f, err = os.Open(importFile)
			if err != nil {
				fatal(err)
			}
			defer f.Close()
		}
		res, err := db.ImportCSV(importTable, f)
		if err != nil {
			fatal(err)
		}
		fmt.Printf("%s\n", res.Message)
		if autoOptimize {
			if err := autoOptimizeAfterBulkLoad(db, importTable, os.Stdout); err != nil {
				fatal(err)
			}
		}
	case "export":
		if err := runExport(db, exportTable, exportQuery, formatArg, exportFile); err != nil {
			fatal(err)
		}
	case "status":
		if err := runStatus(db, dbPath, historyDisabled, jsonOut); err != nil {
			fatal(err)
		}
	case "doctor":
		if err := runDoctor(db, dbPath, jsonOut); err != nil {
			fatal(err)
		}
	case "compact":
		if err := runCompact(db, dbPath, compactBinlog); err != nil {
			fatal(err)
		}
	case "optimize":
		if err := runOptimize(db, dbPath, optimizeTable, optimizeApply, optimizeSlack, jsonOut, os.Stdin, os.Stdout, stdinIsTerminal()); err != nil {
			fatal(err)
		}
	case "truncaterow":
		if err := runTruncateRow(db, dbPath, truncateRowTable, jsonOut, os.Stdin, os.Stdout, stdinIsTerminal()); err != nil {
			fatal(err)
		}
	case "vacuum":
		if err := runVacuum(db, dbPath, vacuumTable, jsonOut, os.Stdout); err != nil {
			fatal(err)
		}
	case "exec":
		if execSQL != "" {
			if err := runSQL(db, execSQL, autoOptimize); err != nil {
				fatal(err)
			}
			return
		}
		// Interactive REPL.
		scanner := bufio.NewScanner(os.Stdin)
		scanner.Buffer(make([]byte, 0, 1<<20), 16<<20)
		for {
			fmt.Fprint(os.Stdout, "mkddb> ")
			if !scanner.Scan() {
				fmt.Fprintln(os.Stdout)
				return
			}
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			if strings.EqualFold(line, "quit") || strings.EqualFold(line, "exit") {
				return
			}
			if err := runSQL(db, line, autoOptimize); err != nil {
				fmt.Fprintln(os.Stderr, "error:", err)
			}
		}
	}
}

type serveConfig struct {
	serveDefaults          bool
	backfillRow            *bool
	truncaterowOnCompact   *bool
	dbPath                 string
	engine                 string
	mysqlAddr              string
	mysqlAddrSet           bool
	redisAddr              string
	redisAddrSet           bool
	poolSize               int
	maxClients             int
	poolTimeout            time.Duration
	kvKeyWidth             int
	kvValueWidth           int
	kvSaveInterval         time.Duration
	kvActiveExpire         time.Duration
	kvMaxMemory            int64
	kvMaxMemoryPolicy      string
	kvAOF                  bool
	kvAOFSync              string
	kvAOFRewriteBytes      int64
	queryCacheLimit        int
	queryTimeout           time.Duration
	walSync                string
	walSyncInterval        time.Duration
	walSyncIntervalSet     bool
	tlsCertFile            string
	tlsKeyFile             string
	authUser               string
	authPassword           string
	authPlugin             string
	walCompress            bool
	ioUring                bool
	maxResultRows          int64
	tlsCAFile              string
	requireSecureTransport bool
	localInfile            bool
	reusePort              bool
	queryCacheBytes        int64
	queryMemoryBudget      int64
	checkpointInterval     time.Duration
	walCheckpointBytes     int64
	autoAnalyzeThreshold   int
	directIO               bool
	allowInsecureRemote    bool
	slowQueryLog           string
	longQueryTime          time.Duration
	metricsAddr            string
	historyDisabled        bool
	historyMode            string
	binlogDisabled         bool
	historyMaxBytes        int64
	pprofEnabled           bool
	metricsToken           string
	gcPercent              int
	gcPercentSet           bool
	memLimit               int64
	memLimitSet            bool
}

func applyDBOptions(db *mkddb.DB, cfg serveConfig) {
	if db != nil {
		db.WarmCollationTables()
	}
	if cfg.backfillRow != nil {
		v := "OFF"
		if *cfg.backfillRow {
			v = "ON"
		}
		_, _ = db.ExecParams("SET GLOBAL backfill_row = " + v)
	} else if cfg.serveDefaults {
		// Keep serve default OFF to preserve MySQL-compatible slot/rowid
		// allocation across delete+insert churn; --backfill-row opts in.
		db.SetDefaultBackfillRow(false)
	}
	if cfg.truncaterowOnCompact != nil {
		v := "OFF"
		if *cfg.truncaterowOnCompact {
			v = "ON"
		}
		_, _ = db.ExecParams("SET GLOBAL truncaterow_on_compact = " + v)
	}
	db.SetQueryResultCacheLimit(cfg.queryCacheLimit)
	if cfg.queryCacheBytes > 0 {
		db.SetQueryResultCacheBytes(cfg.queryCacheBytes)
	}
	if cfg.queryMemoryBudget > 0 {
		db.SetQueryMemoryBudget(cfg.queryMemoryBudget)
	}
	if cfg.checkpointInterval > 0 || cfg.walCheckpointBytes > 0 {
		db.ConfigureBackgroundCheckpoint(cfg.checkpointInterval, cfg.walCheckpointBytes)
	}
	db.SetAutoAnalyzeThreshold(cfg.autoAnalyzeThreshold)
	if cfg.walCompress {
		db.SetWALCompression(true)
	}
	if cfg.ioUring {
		db.SetIOUring(true)
	}
	if cfg.directIO {
		db.SetDirectIO(true)
	}
	if cfg.slowQueryLog != "" {
		db.SetSlowQueryLog(cfg.slowQueryLog, cfg.longQueryTime)
	}
	if cfg.walSync == "strict" {
		db.SetStrictWALSync(true)
	}
	if cfg.walSync == "background" {
		db.SetAsyncWAL(cfg.walSyncInterval)
	} else if cfg.walSyncIntervalSet && cfg.walSyncInterval > 0 {
		db.SetDurabilityFlushInterval(cfg.walSyncInterval)
	}
}

func runServe(cfg serveConfig) error {
	applyServeGCKnobs(cfg)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch cfg.engine {
	case "mysql":
		db, err := mkddb.OpenWithOptions(cfg.dbPath, cliOpenOptions(cfg.historyMode, cfg.historyMaxBytes, cfg.binlogDisabled))
		if err != nil {
			return err
		}
		db.SetQueryResultCacheLimit(cfg.queryCacheLimit)
		applyDBOptions(db, cfg)
		defer func() {
			if err := db.Close(); err != nil {
				fmt.Fprintln(os.Stderr, "mkddb: close:", err)
			}
		}()
		srv, err := startMySQLServer(db, cfg.mysqlAddr, cfg.poolSize, cfg.maxClients, cfg.poolTimeout, cfg.queryTimeout, cfg.tlsCertFile, cfg.tlsKeyFile, cfg.tlsCAFile, cfg.authUser, cfg.authPassword, cfg.authPlugin, cfg.maxResultRows, cfg.requireSecureTransport, cfg.localInfile, cfg.reusePort, cfg.allowInsecureRemote)
		if err != nil {
			return err
		}
		if cfg.metricsAddr != "" {
			stopMetrics, err := startMetricsServerWithExtra(ctx, cfg.metricsAddr, db, nil, cfg.pprofEnabled, cfg.metricsToken)
			if err != nil {
				_ = srv.Close()
				return err
			}
			defer stopMetrics()
		}
		return srv.Serve(ctx)
	case "redis":
		addr := cfg.redisAddr
		if cfg.mysqlAddrSet && !cfg.redisAddrSet {
			addr = cfg.mysqlAddr
		}
		store, err := kv.Open(kv.Options{Dir: cfg.dbPath, KeyWidth: cfg.kvKeyWidth, ValueWidth: cfg.kvValueWidth, SaveInterval: cfg.kvSaveInterval, ActiveExpireInterval: cfg.kvActiveExpire, MaxMemoryBytes: cfg.kvMaxMemory, MaxMemoryPolicy: cfg.kvMaxMemoryPolicy, AppendOnly: cfg.kvAOF, AOFSync: cfg.kvAOFSync, AOFRewriteBytes: cfg.kvAOFRewriteBytes})
		if err != nil {
			return err
		}
		defer func() {
			if err := store.Close(); err != nil {
				fmt.Fprintln(os.Stderr, "mkddb: close kv:", err)
			}
		}()
		srv := rediswire.NewServer(store, addr)
		if err := srv.Listen(); err != nil {
			return err
		}
		fmt.Printf("mkddb Redis-compatible KV server listening on %s (engine=redis, dir %s, key_width=%d, value_width=%d, save_interval=%s)\n",
			srv.Addr(), store.Dir(), store.KeyWidth(), store.ValueWidth(), cfg.kvSaveInterval)
		if cfg.metricsAddr != "" {
			stopMetrics, err := startMetricsServerWithExtra(ctx, cfg.metricsAddr, nil, srv.MetricsText, cfg.pprofEnabled, cfg.metricsToken)
			if err != nil {
				_ = srv.Close()
				return err
			}
			defer stopMetrics()
		}
		return srv.Serve(ctx)
	case "both":
		db, err := mkddb.OpenWithOptions(cfg.dbPath, cliOpenOptions(cfg.historyMode, cfg.historyMaxBytes, cfg.binlogDisabled))
		if err != nil {
			return err
		}
		db.SetQueryResultCacheLimit(cfg.queryCacheLimit)
		applyDBOptions(db, cfg)
		defer func() {
			if err := db.Close(); err != nil {
				fmt.Fprintln(os.Stderr, "mkddb: close:", err)
			}
		}()
		store, err := kv.Open(kv.Options{Dir: cfg.dbPath, KeyWidth: cfg.kvKeyWidth, ValueWidth: cfg.kvValueWidth, SaveInterval: cfg.kvSaveInterval, ActiveExpireInterval: cfg.kvActiveExpire, MaxMemoryBytes: cfg.kvMaxMemory, MaxMemoryPolicy: cfg.kvMaxMemoryPolicy, AppendOnly: cfg.kvAOF, AOFSync: cfg.kvAOFSync, AOFRewriteBytes: cfg.kvAOFRewriteBytes})
		if err != nil {
			return err
		}
		defer func() {
			if err := store.Close(); err != nil {
				fmt.Fprintln(os.Stderr, "mkddb: close kv:", err)
			}
		}()
		mysqlSrv, err := startMySQLServer(db, cfg.mysqlAddr, cfg.poolSize, cfg.maxClients, cfg.poolTimeout, cfg.queryTimeout, cfg.tlsCertFile, cfg.tlsKeyFile, cfg.tlsCAFile, cfg.authUser, cfg.authPassword, cfg.authPlugin, cfg.maxResultRows, cfg.requireSecureTransport, cfg.localInfile, cfg.reusePort, cfg.allowInsecureRemote)
		if err != nil {
			return err
		}
		redisSrv := rediswire.NewServer(store, cfg.redisAddr)
		if err := redisSrv.Listen(); err != nil {
			_ = mysqlSrv.Close()
			return err
		}
		fmt.Printf("mkddb dual-engine server: MySQL wire on %s (engine=mysql, db %s, worker_pool=%d, max_clients=%d)\n",
			mysqlSrv.Addr(), db.Dir(), effectivePoolSize(cfg.poolSize), cfg.maxClients)
		fmt.Printf("mkddb dual-engine server: Redis KV on %s (engine=redis, dir %s, key_width=%d, value_width=%d, save_interval=%s)\n",
			redisSrv.Addr(), store.Dir(), store.KeyWidth(), store.ValueWidth(), cfg.kvSaveInterval)
		if cfg.metricsAddr != "" {
			stopMetrics, err := startMetricsServerWithExtra(ctx, cfg.metricsAddr, db, redisSrv.MetricsText, cfg.pprofEnabled, cfg.metricsToken)
			if err != nil {
				_ = mysqlSrv.Close()
				_ = redisSrv.Close()
				return err
			}
			defer stopMetrics()
		}
		errCh := make(chan error, 2)
		go func() { errCh <- mysqlSrv.Serve(ctx) }()
		go func() { errCh <- redisSrv.Serve(ctx) }()
		var firstErr error
		select {
		case <-ctx.Done():
		case firstErr = <-errCh:
		}
		_ = mysqlSrv.Close()
		_ = redisSrv.Close()
		if firstErr == nil {
			<-errCh
			firstErr = <-errCh
		} else {
			<-errCh
		}
		if firstErr != nil {
			return firstErr
		}
		return nil
	default:
		return fmt.Errorf("unknown engine %q", cfg.engine)
	}
}

func effectivePoolSize(poolSize int) int {
	if poolSize == 0 {
		n := runtime.GOMAXPROCS(0) * 4
		if n < 16 {
			// A single-CPU container still has concurrent clients whose WAL
			// fsync windows should overlap; 4 slots forced them through the
			// queued-timeout timer path and serialized commits.
			n = 16
		}
		return n
	}
	if poolSize < 0 {
		return 0
	}
	return poolSize
}

func startMySQLServer(db *mkddb.DB, addr string, poolSize, maxClients int, poolTimeout, queryTimeout time.Duration, tlsCert, tlsKey, tlsCA, authUser, authPassword, authPlugin string, maxResultRows int64, requireSecure, localInfile, reusePort, allowInsecureRemote bool) (*mysqlwire.Server, error) {
	srv := mysqlwire.NewServer(db, addr)
	srv.ConfigurePool(effectivePoolSize(poolSize), maxClients, poolTimeout)
	srv.ConfigureQueryTimeout(queryTimeout)
	srv.ConfigureMaxResultRows(maxResultRows)
	if (tlsCert == "") != (tlsKey == "") {
		return nil, fmt.Errorf("--tls-cert and --tls-key must both be provided")
	}
	if tlsCA != "" {
		if tlsCert == "" || tlsKey == "" {
			return nil, fmt.Errorf("--tls-ca requires --tls-cert and --tls-key")
		}
		if err := srv.ConfigureTLSWithCA(tlsCert, tlsKey, tlsCA, false); err != nil {
			return nil, err
		}
	} else if tlsCert != "" {
		if err := srv.ConfigureTLS(tlsCert, tlsKey); err != nil {
			return nil, err
		}
	}
	srv.ConfigureRequireSecureTransport(requireSecure)
	srv.ConfigureLocalInfile(localInfile)
	srv.ConfigureReusePort(reusePort)
	srv.ConfigureAllowInsecureRemote(allowInsecureRemote)
	if authUser != "" || authPassword != "" {
		srv.ConfigureAuth(authUser, authPassword)
	}
	if authPlugin != "" {
		if err := srv.ConfigureAuthPlugin(authPlugin); err != nil {
			return nil, err
		}
	}
	if err := applyCLIExternalAuth(srv, cliExternalAuth); err != nil {
		return nil, err
	}
	if err := srv.Listen(); err != nil {
		return nil, err
	}
	fmt.Printf("mkddb MySQL wire server listening on %s (engine=mysql, db %s, worker_pool=%d, max_clients=%d, pool_timeout=%s)\n",
		srv.Addr(), db.Dir(), effectivePoolSize(poolSize), maxClients, poolTimeout)
	return srv, nil
}

func runSQL(db *mkddb.DB, sql string, autoOptimize bool) error {
	if handled, msg, err := vacuumTombstonesSQL(db, sql); handled {
		if err != nil {
			return err
		}
		if msg != "" {
			fmt.Println(msg)
		}
		return nil
	}
	st, err := query.Parse(sql)
	if err != nil {
		return err
	}
	switch st.Kind {
	case "select", "with_select", "values", "explain", "explain_other", "show", "describe", "desc", "vexplain":
		rs, err := db.QueryParams(sql)
		if err != nil {
			return err
		}
		printResultSet(rs)
		return nil
	}
	res, err := db.ExecParams(sql)
	if err != nil {
		return err
	}
	if res.Message != "" {
		fmt.Println(res.Message)
	} else {
		fmt.Printf("rows_affected: %d\n", res.RowsAffected)
	}
	if autoOptimize && st.Kind == "load" {
		if table := extractLoadDataTable(sql); table != "" {
			if err := autoOptimizeAfterBulkLoad(db, table, os.Stdout); err != nil {
				return err
			}
		}
	}
	return nil
}

func printResultSet(rs *mkddb.ResultSet) {
	fmt.Println(strings.Join(rs.Columns, "\t"))
	for _, row := range rs.Rows {
		parts := make([]string, len(row))
		for i, v := range row {
			var meta *mkddb.ColumnMeta
			if i < len(rs.ColMeta) && rs.ColMeta[i].HasType {
				meta = &rs.ColMeta[i]
			}
			parts[i] = formatResultValue(v, meta)
		}
		fmt.Println(strings.Join(parts, "\t"))
	}
	fmt.Printf("(%d rows)\n", len(rs.Rows))
}

func formatResultValue(v any, meta *mkddb.ColumnMeta) string {
	if v == nil {
		return "NULL"
	}
	if meta != nil && meta.HasType {
		switch meta.Type.Kind {
		case mkddb.TypeDate:
			if d, ok := intValue(v); ok {
				if d == 0 {
					return "0000-00-00"
				}
				return time.Unix(d*86400, 0).UTC().Format("2006-01-02")
			}
		case mkddb.TypeDateTime:
			if us, ok := intValue(v); ok {
				if us == 0 {
					return "0000-00-00 00:00:00"
				}
				return time.UnixMicro(us).UTC().Format("2006-01-02 15:04:05")
			}
		case mkddb.TypeTime:
			if us, ok := intValue(v); ok {
				if us < 0 {
					us = -us
				}
				s := us / 1000000
				return fmt.Sprintf("%02d:%02d:%02d", s/3600, (s/60)%60, s%60)
			}
		case mkddb.TypeDecimal:
			switch x := v.(type) {
			case mkddb.Decimal:
				return x.String()
			case float64:
				return strconv.FormatFloat(x, 'f', int(meta.Type.Scale), 64)
			case float32:
				return strconv.FormatFloat(float64(x), 'f', int(meta.Type.Scale), 64)
			}
		}
	}
	return formatValue(v)
}

func intValue(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case uint64:
		return int64(x), true
	}
	return 0, false
}

func formatValue(v any) string {
	if v == nil {
		return "NULL"
	}
	switch x := v.(type) {
	case []byte:
		return "0x" + hex.EncodeToString(x)
	case string:
		return x
	default:
		return fmt.Sprint(x)
	}
}

func startMetricsServerWithExtra(ctx context.Context, addr string, db *mkddb.DB, extra func() string, enablePprof bool, token string) (func(), error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		if db != nil {
			_, _ = w.Write([]byte(db.MetricsText()))
		}
		if extra != nil {
			_, _ = w.Write([]byte(extra()))
		}
	})
	if enablePprof {
		mux.Handle("/debug/pprof/", http.DefaultServeMux)
	}
	var handler http.Handler = mux
	if token != "" {
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+token {
				w.Header().Set("WWW-Authenticate", `Bearer realm="mkddb metrics"`)
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			mux.ServeHTTP(w, r)
		})
	} else if !isLoopbackMetricsAddr(addr) {
		fmt.Printf("warning: metrics endpoint on %s is not loopback and has no auth token (use --metrics-token-file or MKDDB_METRICS_TOKEN)\n", addr)
	}
	srv := &http.Server{Handler: handler}
	go func() { _ = srv.Serve(ln) }()
	if enablePprof {
		fmt.Printf("mkddb metrics/pprof listening on %s\n", ln.Addr().String())
	} else {
		fmt.Printf("mkddb metrics listening on %s (pprof disabled; enable with --pprof)\n", ln.Addr().String())
	}
	stop := func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		_ = ln.Close()
	}
	go func() {
		<-ctx.Done()
		stop()
	}()
	return stop, nil
}

func isLoopbackMetricsAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func printUsage() {
	os.Stdout.WriteString(`mkddb — fixed-width SQL database (v0)

usage:
  mkddb --db DIR --exec "SQL"
  mkddb --db DIR                      # interactive REPL
  mkddb --db DIR serve [--engine mysql|redis|both] [--listen HOST:PORT] [--redis-listen HOST:PORT]
                       [--tls-cert FILE --tls-key FILE --tls-ca FILE] [--require-secure-transport] [--local-infile true|false] [--reuse-port] [--allow-insecure-remote]
                       [--auth-user NAME --auth-password PASS] [--auth-plugin NAME] [--max-result-rows 0]
                       [--pam-service NAME] [--pam-accounts-file FILE]
                       [--ldap-url URL[,URL...]] [--ldap-user-dn-template TPL] [--ldap-base-dn DN] [--ldap-user-attribute ATTR]
                       [--ldap-user-filter "(attr=%s)"] [--ldap-bind-dn DN] [--ldap-bind-password PASS] [--ldap-starttls]
                       [--ldap-sasl-mechanism PLAIN] [--ldap-ca-file FILE]
                       [--kerberos-service-principal PRINCIPAL] [--kerberos-realm REALM] [--kerberos-verify-command PATH]
                       [--pool-size N] [--max-clients N] [--pool-timeout 30s]
                       [--query-cache 256] [--query-cache-bytes N] [--query-memory-budget N] [--query-timeout 30s]
                       [--checkpoint-interval 60s] [--wal-checkpoint-bytes 67108864] [--auto-analyze-threshold 32]
                       [--slow-query-log FILE] [--long-query-time 0s] [--metrics-addr HOST:PORT] [--pprof] [--metrics-token-file FILE]
                       [--auth-password-file FILE]
                       [--wal-sync full|strict|background] [--wal-sync-interval 100ms] [--wal-compress] [--io-uring] [--direct-io]
                       [--history on|auto|off] [--no-history] [--history-max-bytes N]
                       [--gc-percent N] [--mem-limit N]
                       [--backfill-row [on|off]] [--truncaterow-on-compact [on|off]]
                       [--kv-key-width 128] [--kv-value-width 1024] [--kv-save-interval 0s]
                       [--kv-active-expire 1s] [--kv-max-memory 0] [--kv-max-memory-policy lru|lfu] [--kv-aof] [--kv-aof-sync full|everysec|no] [--kv-aof-rewrite-bytes 67108864]
  mkddb --db DIR import --table TABLE --file CSV [--format csv|sql] [--auto-optimize]
  mkddb --db DIR export --table TABLE --file OUT --format csv|tsv|json|sql
  mkddb --db DIR export --query "SELECT ..." --file OUT --format csv|tsv|json
  mkddb --db DIR status [--json]
  mkddb --db DIR doctor [--json]
  mkddb --db DIR compact [--reset-binlog] [--truncaterow]
  mkddb --db DIR optimize [--table TABLE] [--apply] [--slack N] [--json]
  mkddb --db DIR truncaterow [--table TABLE] [--json]
  mkddb --db DIR vacuum [--table TABLE] [--json]
  mkddb --db DIR backup --out BACKUP_DIR [--verify] [--archive FILE.tar.gz] [--keep N]
  mkddb --db DIR restore --from BACKUP_DIR|BACKUP.tar.gz
  mkddb verify-backup --from BACKUP_DIR
  mkddb completion bash|zsh|fish
  mkddb version

servers:
  MySQL wire:  mkddb --db ./data/demo serve --listen 127.0.0.1:3306
               mysql -h 127.0.0.1 -P 3306 -u root -p '' demo
  Redis KV:    mkddb --db ./data/demo serve --engine redis --listen 127.0.0.1:6379
               redis-cli -h 127.0.0.1 -p 6379 SET hello world
  Both:        mkddb --db ./data/demo serve --engine both (MySQL :3306, Redis :6379)
  (all SQL columns use fixed inline widths: TEXT/BLOB/JSON/geometry accept TYPE(n) or fixed defaults
   255/65535; ENUM/SET widths derive from members; KV keys/values over slot widths are rejected)
  optimize analyzes the chosen table and shrinks fixed-width columns to the data actually used;
  it is a dry run unless --apply is given. --slack N reserves extra bytes for future values.
  Without --table it lists tables (and prompts on a terminal).
  truncaterow compacts live rows into contiguous slots, renumbers rowid primary keys 1..N
  (remapping referencing foreign keys), and truncates .fdb to 4096 + rows*row_width.
  vacuum rewrites deleted (tombstoned) slots to empty in place without renumbering rowid
  primary keys and without changing .fdb size; SQL: VACUUM TOMBSTONES [TABLE t].
  --auto-optimize runs OptimizeTableWidths dry-run after CSV import or SQL LOAD DATA and
  applies a rebuild only when the row width shrinks (opt-in, off by default; the 65,535-byte
  inline TEXT/BLOB default is unchanged unless optimization is explicitly applied).
  --backfill-row enables reusing deleted/empty slots on INSERT (or SET GLOBAL backfill_row=1);
  backfill_row defaults OFF (--backfill-row enables reusing deleted/empty slots); per-table
  BACKFILL_ROW=1|0 overrides it. --truncaterow-on-compact makes compact run truncaterow on every table, as does
  SET GLOBAL truncaterow_on_compact=1.
  serve mode defaults --history auto (record pre-images only while snapshots or explicit
  transactions are active; --history on|off overrides); Go API Open() keeps the "on" default.

examples:
  mkddb --db .world/mkddb-demo --exec "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32), age INT)"
  mkddb --db .world/mkddb-demo --exec "SELECT name, age FROM users WHERE id = 42"
  mkddb --db .world/mkddb-demo --exec "EXPLAIN SELECT name FROM users WHERE id = 42"` + "\n")
}

const (
	serveDefaultCheckpointInterval = 60 * time.Second
	serveDefaultWALCheckpointBytes = int64(64 << 20)
)

func applyServeHistoryDefaults(mode, historyMode string, set bool) string {
	if mode == "serve" && !set {
		return "auto"
	}
	return historyMode
}

func applyServeCheckpointDefaults(mode string, interval time.Duration, intervalSet bool, walBytes int64, walSet bool) (time.Duration, int64) {
	if mode != "serve" {
		return interval, walBytes
	}
	if !intervalSet {
		interval = serveDefaultCheckpointInterval
	}
	if !walSet {
		walBytes = serveDefaultWALCheckpointBytes
	}
	return interval, walBytes
}

func cliOpenOptions(historyMode string, historyMaxBytes int64, binlogDisabled bool) mkddb.OpenOptions {
	mode := strings.ToLower(strings.TrimSpace(historyMode))
	if mode == "" {
		mode = "on"
	}
	return mkddb.OpenOptions{
		DisableHistory:  mode == "off",
		HistoryMode:     mode,
		HistoryMaxBytes: historyMaxBytes,
		DisableBinlog:   binlogDisabled,
	}
}

func applyServeGCKnobs(cfg serveConfig) {
	if cfg.gcPercentSet {
		debug.SetGCPercent(cfg.gcPercent)
	}
	if cfg.memLimitSet {
		debug.SetMemoryLimit(cfg.memLimit)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "mkddb:", err)
	os.Exit(1)
}
