package mkddb

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type replChannelConfig struct {
	Host           string `json:"host"`
	Port           int    `json:"port"`
	User           string `json:"user,omitempty"`
	Password       string `json:"password,omitempty"`
	DisplayName    string `json:"display_name,omitempty"`
	SourceServerID uint32 `json:"source_server_id,omitempty"`
	SourceLogFile  string `json:"source_log_file,omitempty"`
	SourceLogPos   uint64 `json:"source_log_pos,omitempty"`
	AutoPosition   bool   `json:"auto_position,omitempty"`
	ConnectRetry   int    `json:"connect_retry,omitempty"`
	Heartbeat      int    `json:"heartbeat,omitempty"`
	SemiSync       bool   `json:"semi_sync,omitempty"`
	SSL            bool   `json:"ssl,omitempty"`
	GetPublicKey   bool   `json:"get_public_key,omitempty"`
}

type replChannel struct {
	mu            sync.Mutex
	name          string
	cfg           replChannelConfig
	running       bool
	stopCh        chan struct{}
	connected     bool
	ioErr         string
	sqlErr        string
	sourceUUID    string
	sourceLogFile string
	sourceLogPos  uint64
	gtidApplied   map[string]bool
	lastEventTime time.Time
	unsafe        string
}

func replicationConfigPath(dir string) string { return filepath.Join(dir, "replication.json") }
func replicaAppliedPath(dir string) string    { return filepath.Join(dir, "replica_applied_gtids") }

func (c *dbCore) loadReplication(dir string) {
	c.replMu.Lock()
	defer c.replMu.Unlock()
	if c.replChannels == nil {
		c.replChannels = map[string]*replChannel{}
	}
	b, err := os.ReadFile(replicationConfigPath(dir))
	if err == nil {
		var cfgs map[string]replChannelConfig
		if json.Unmarshal(b, &cfgs) == nil {
			for name, cfg := range cfgs {
				disp := cfg.DisplayName
				if disp == "" {
					disp = name
				}
				ch := &replChannel{name: disp, cfg: cfg, sourceLogFile: cfg.SourceLogFile, sourceLogPos: cfg.SourceLogPos, gtidApplied: map[string]bool{}}
				c.replChannels[name] = ch
			}
		}
	}
	if ab, err := os.ReadFile(replicaAppliedPath(dir)); err == nil {
		for _, line := range strings.Split(string(ab), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			parts := strings.SplitN(line, "|", 2)
			if len(parts) != 2 {
				continue
			}
			ch := c.replChannels[parts[0]]
			if ch == nil {
				ch = &replChannel{name: parts[0], gtidApplied: map[string]bool{}}
				c.replChannels[parts[0]] = ch
			}
			ch.gtidApplied[parts[1]] = true
		}
	}
}

func (c *dbCore) persistReplicationLocked(dir string) {
	cfgs := map[string]replChannelConfig{}
	for name, ch := range c.replChannels {
		ch.mu.Lock()
		cfg := ch.cfg
		if ch.name != "" {
			cfg.DisplayName = ch.name
		}
		if ch.sourceLogFile != "" {
			cfg.SourceLogFile = ch.sourceLogFile
		}
		if ch.sourceLogPos != 0 {
			cfg.SourceLogPos = ch.sourceLogPos
		}
		ch.mu.Unlock()
		cfgs[name] = cfg
	}
	b, err := json.MarshalIndent(cfgs, "", "  ")
	if err != nil {
		return
	}
	_ = atomicWriteFile(replicationConfigPath(dir), b)
}

func (c *dbCore) channelLocked(name string) *replChannel {
	orig := strings.TrimSpace(name)
	if orig == "" {
		orig = "default"
	}
	key := strings.ToLower(orig)
	if c.replChannels == nil {
		c.replChannels = map[string]*replChannel{}
	}
	ch := c.replChannels[key]
	if ch == nil {
		ch = &replChannel{name: orig, gtidApplied: map[string]bool{}}
		c.replChannels[key] = ch
	} else if ch.name == "" {
		ch.name = orig
	}
	if ch.gtidApplied == nil {
		ch.gtidApplied = map[string]bool{}
	}
	return ch
}

var (
	reReplStartStop = regexp.MustCompile(`(?is)^\s*(start|stop)\s+(replica|slave)\b(.*)$`)
	reReplChange    = regexp.MustCompile(`(?is)^\s*change\s+(?:replication\s+source|master)\b(.*)$`)
	reReplReset     = regexp.MustCompile(`(?is)^\s*reset\s+(replica|slave)\b(.*)$`)
	reReplChannel   = regexp.MustCompile(`(?is)\bfor\s+channel\s+(?:'([^']*)'|"([^"]*)"|([A-Za-z0-9_.-]+))`)
	reReplAssign    = regexp.MustCompile(`(?is)\b([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(?:'((?:[^'\\]|\\.)*)'|"((?:[^"\\]|\\.)*)"|([0-9A-Za-z_.+-]+))`)
	rePurgeTo       = regexp.MustCompile(`(?is)^\s*purge\s+(?:binary\s+logs?|master\s+logs?)\s+to\s+(?:'([^']*)'|"([^"]*)"|([A-Za-z0-9_.]+))`)
	rePurgeBefore   = regexp.MustCompile(`(?is)^\s*purge\s+(?:binary\s+logs?|master\s+logs?)\s+before\s+(?:'([^']*)'|"([^"]*)"|(\d+))`)
)

func parseReplChannel(rest string) string {
	if m := reReplChannel.FindStringSubmatch(rest); m != nil {
		for _, s := range m[1:] {
			if s != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func cleanReplRest(rest string) string {
	if loc := reReplChannel.FindStringIndex(rest); loc != nil {
		rest = rest[:loc[0]] + rest[loc[1]:]
	}
	return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), ";"))
}

func (db *DB) execReplicationSQL(sql string) (Result, bool, error) {
	trimmed := strings.TrimSpace(stripSQLComments(sql))
	up := strings.ToUpper(trimmed)
	if strings.HasPrefix(up, "SHOW ") {
		return Result{}, false, nil
	}
	if strings.HasPrefix(up, "INSTALL PLUGIN GROUP_REPLICATION") || strings.HasPrefix(up, "INSTALL PLUGIN `GROUP_REPLICATION`") {
		db.InstallGroupReplication(true)
		return Result{Message: "group_replication plugin installed"}, true, nil
	}
	if strings.HasPrefix(up, "UNINSTALL PLUGIN GROUP_REPLICATION") || strings.HasPrefix(up, "UNINSTALL PLUGIN `GROUP_REPLICATION`") {
		db.InstallGroupReplication(false)
		return Result{Message: "group_replication plugin uninstalled"}, true, nil
	}
	if strings.HasPrefix(up, "START GROUP_REPLICATION") {
		if err := db.StartGroupReplication(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "group replication started"}, true, nil
	}
	if strings.HasPrefix(up, "STOP GROUP_REPLICATION") {
		if err := db.StopGroupReplication(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "group replication stopped"}, true, nil
	}
	// Binlog administrative statements.
	if strings.HasPrefix(up, "FLUSH BINARY LOGS") || strings.HasPrefix(up, "FLUSH MASTER") ||
		strings.HasPrefix(up, "FLUSH LOGS") || strings.HasPrefix(up, "FLUSH BINARY LOG") {
		if db.core != nil {
			db.core.binlogMu.Lock()
			err := db.core.rotateBinlogLocked(db.dir)
			db.core.binlogMu.Unlock()
			if err != nil {
				return Result{}, true, err
			}
		}
		return Result{Message: "binary logs flushed"}, true, nil
	}
	if strings.HasPrefix(up, "PURGE BINARY LOGS") || strings.HasPrefix(up, "PURGE MASTER LOGS") || strings.HasPrefix(up, "PURGE LOGS") {
		if db.core == nil {
			return Result{Message: "binary logs purged"}, true, nil
		}
		var keepFile string
		var before int64
		if m := rePurgeTo.FindStringSubmatch(trimmed); m != nil {
			for _, s := range m[1:] {
				if s != "" {
					keepFile = s
					break
				}
			}
		} else if m := rePurgeBefore.FindStringSubmatch(trimmed); m != nil {
			val := ""
			for _, s := range m[1:] {
				if s != "" {
					val = s
					break
				}
			}
			if n, err := strconv.ParseInt(val, 10, 64); err == nil {
				before = n
			} else if t, err := time.Parse("2006-01-02 15:04:05", strings.TrimSpace(val)); err == nil {
				before = t.Unix()
			} else {
				return Result{}, true, &mysqlDiagnosticError{code: 1064, state: "42000", message: "syntax error in PURGE BINARY LOGS BEFORE value"}
			}
		} else {
			return Result{}, true, &mysqlDiagnosticError{code: 1064, state: "42000", message: "PURGE BINARY LOGS requires TO or BEFORE"}
		}
		c := db.core
		c.binlogMu.Lock()
		cur := c.currentBinlogNameLocked()
		if keepFile != "" {
			ks := parseBinlogFileSeq(keepFile)
			if ks == 0 {
				c.binlogMu.Unlock()
				return Result{}, true, &mysqlDiagnosticError{code: 1373, state: "HY000", message: fmt.Sprintf("Failed to purge the binary logs: unknown file %s", keepFile)}
			}
			if ks > parseBinlogFileSeq(cur) {
				c.binlogMu.Unlock()
				return Result{}, true, &mysqlDiagnosticError{code: 1373, state: "HY000", message: "Failed to purge the binary logs"}
			}
		}
		// Record GTIDs of files that will be removed into gtid_purged.
		if c.gtidPurged == nil {
			c.gtidPurged = newGTIDSet()
		}
		for _, f := range c.binlogFiles {
			seq := parseBinlogFileSeq(f)
			drop := false
			if keepFile != "" && seq < parseBinlogFileSeq(keepFile) && f != cur {
				drop = true
			}
			if before > 0 {
				if st, err := os.Stat(filepath.Join(db.dir, f)); err == nil && st.ModTime().Unix() < before && f != cur {
					drop = true
				}
			}
			if drop {
				ents, _ := readBinlogEntriesFromFile(db.dir, f)
				for _, e := range ents {
					if e.GTID != "" {
						_ = c.gtidPurged.addGTID(e.GTID)
					}
				}
			}
		}
		removed, perr := c.purgeBinlogLocked(db.dir, keepFile, before)
		if perr == nil && removed > 0 {
			persistGTIDSet(db.dir, gtidPurgedPath(db.dir), c.gtidPurged)
		}
		c.binlogMu.Unlock()
		if perr != nil {
			return Result{}, true, perr
		}
		return Result{Message: "binary logs purged"}, true, nil
	}
	if strings.HasPrefix(up, "RESET MASTER") || strings.HasPrefix(up, "RESET BINARY LOGS AND GTIDS") {
		if db.core != nil {
			db.core.binlogMu.Lock()
			err := db.core.resetBinlogLocked(db.dir)
			db.core.binlogMu.Unlock()
			if err != nil {
				return Result{}, true, err
			}
		}
		return Result{Message: "binary logs reset"}, true, nil
	}
	if m := reReplStartStop.FindStringSubmatch(trimmed); m != nil {
		action := strings.ToLower(m[1])
		rest := strings.TrimSpace(m[3])
		channel := parseReplChannel(rest)
		if channel == "" {
			channel = "default"
		}
		if db.core == nil {
			return Result{Message: "replication configuration accepted"}, true, nil
		}
		db.core.replMu.Lock()
		ch := db.core.channelLocked(channel)
		ch.mu.Lock()
		if ch.name == "" {
			ch.name = channel
		}
		if action == "start" {
			cfg := ch.cfg
			already := ch.running
			if !already {
				if cfg.Host == "" {
					ch.mu.Unlock()
					db.core.replMu.Unlock()
					return Result{}, true, &mysqlDiagnosticError{code: 1236, message: "Replica is not configured"}
				}
				ch.running = true
				ch.stopCh = make(chan struct{})
				ch.ioErr = ""
				ch.sqlErr = ""
				stop := ch.stopCh
				ch.mu.Unlock()
				root := db.root
				if root == nil {
					root = db
				}
				go root.runReplicaChannel(ch, stop)
			} else {
				ch.mu.Unlock()
			}
			db.core.replMu.Unlock()
			return Result{Message: "replica started"}, true, nil
		}
		// STOP (ch.mu is already held from the lookup above)
		if ch.running && ch.stopCh != nil {
			close(ch.stopCh)
		}
		ch.running = false
		ch.connected = false
		ch.stopCh = nil
		ch.mu.Unlock()
		db.core.persistReplicationLocked(db.dir)
		db.core.replMu.Unlock()
		return Result{Message: "replica stopped"}, true, nil
	}
	if m := reReplChange.FindStringSubmatch(trimmed); m != nil {
		rest := m[1]
		channel := parseReplChannel(rest)
		if channel == "" {
			channel = "default"
		}
		assigns := reReplAssign.FindAllStringSubmatch(cleanReplRest(rest), -1)
		if db.core == nil {
			return Result{Message: "replication configuration accepted"}, true, nil
		}
		db.core.replMu.Lock()
		ch := db.core.channelLocked(channel)
		ch.mu.Lock()
		for _, a := range assigns {
			key := strings.ToUpper(a[1])
			val := a[2]
			if val == "" {
				val = a[3]
			}
			if val == "" {
				val = a[4]
			}
			val = strings.ReplaceAll(val, `\'`, `'`)
			switch key {
			case "SOURCE_HOST", "MASTER_HOST":
				ch.cfg.Host = val
			case "SOURCE_PORT", "MASTER_PORT":
				p, _ := strconv.Atoi(val)
				ch.cfg.Port = p
			case "SOURCE_USER", "MASTER_USER":
				ch.cfg.User = val
			case "SOURCE_PASSWORD", "MASTER_PASSWORD":
				ch.cfg.Password = val
			case "SOURCE_LOG_FILE", "MASTER_LOG_FILE":
				ch.cfg.SourceLogFile = val
				ch.sourceLogFile = val
				ch.sourceLogPos = 0
			case "SOURCE_LOG_POS", "MASTER_LOG_POS":
				n, _ := strconv.ParseUint(val, 10, 64)
				ch.cfg.SourceLogPos = n
				ch.sourceLogPos = n
			case "SOURCE_AUTO_POSITION", "MASTER_AUTO_POSITION":
				ch.cfg.AutoPosition = val == "1" || strings.EqualFold(val, "ON") || strings.EqualFold(val, "TRUE")
			case "SOURCE_CONNECT_RETRY", "MASTER_CONNECT_RETRY":
				n, _ := strconv.Atoi(val)
				ch.cfg.ConnectRetry = n
			case "SOURCE_HEARTBEAT_PERIOD", "MASTER_HEARTBEAT_PERIOD":
				n, _ := strconv.Atoi(val)
				ch.cfg.Heartbeat = n
			case "SOURCE_SSL", "MASTER_SSL":
				ch.cfg.SSL = val == "1" || strings.EqualFold(val, "ON") || strings.EqualFold(val, "TRUE")
			case "SOURCE_GET_SOURCE_PUBLIC_KEY", "MASTER_GET_MASTER_PUBLIC_KEY":
				ch.cfg.GetPublicKey = val == "1" || strings.EqualFold(val, "ON") || strings.EqualFold(val, "TRUE")
			case "SOURCE_SERVER_ID", "SERVER_ID":
				n, _ := strconv.ParseUint(val, 10, 32)
				ch.cfg.SourceServerID = uint32(n)
			case "SOURCE_SSL_CA", "SOURCE_SSL_CERT", "SOURCE_SSL_KEY", "SOURCE_SSL_VERIFY_SERVER_CERT",
				"SOURCE_SSL_CIPHER", "IGNORE_SERVER_IDS", "SOURCE_DELAY", "MASTER_DELAY",
				"SOURCE_CONNECTION_AUTO_FAILOVER", "SOURCE_COMPRESSION_ALGORITHMS", "SOURCE_ZSTD_COMPRESSION_LEVEL",
				"PRIVILEGE_CHECKS_USER", "REQUIRE_ROW_FORMAT", "REQUIRE_TABLE_PRIMARY_KEY_CHECK", "SOURCE_CHANNEL_BINDING":
				// Accepted compatibility options.
			}
		}
		if ch.cfg.Port == 0 {
			ch.cfg.Port = 3306
		}
		ch.ioErr = ""
		ch.sqlErr = ""
		ch.mu.Unlock()
		db.core.persistReplicationLocked(db.dir)
		db.core.replMu.Unlock()
		return Result{Message: "replication configuration accepted"}, true, nil
	}
	if m := reReplReset.FindStringSubmatch(trimmed); m != nil {
		channel := parseReplChannel(m[2])
		if channel == "" {
			channel = "default"
		}
		if db.core != nil {
			db.core.replMu.Lock()
			ch := db.core.channelLocked(channel)
			ch.mu.Lock()
			if ch.running && ch.stopCh != nil {
				close(ch.stopCh)
			}
			ch.running = false
			ch.cfg = replChannelConfig{}
			ch.sourceLogFile = ""
			ch.sourceLogPos = 0
			ch.gtidApplied = map[string]bool{}
			ch.ioErr = ""
			ch.sqlErr = ""
			ch.mu.Unlock()
			db.core.persistReplicationLocked(db.dir)
			db.core.replMu.Unlock()
		}
		return Result{Message: "replica reset"}, true, nil
	}
	return Result{}, false, nil
}

func (db *DB) showReplicaStatusForSQL(sql string) *ResultSet {
	channelFilter := strings.ToLower(parseReplChannel(sql))
	if db.core == nil {
		return emptyReplicaStatusResult()
	}
	db.core.replMu.Lock()
	names := make([]string, 0, len(db.core.replChannels))
	for n := range db.core.replChannels {
		if channelFilter != "" && n != channelFilter {
			continue
		}
		if n == "default" && len(db.core.replChannels) == 1 && db.core.replChannels[n].cfg.Host == "" {
			names = append(names, n)
			continue
		}
		names = append(names, n)
	}
	sort.Strings(names)
	var rows [][]any
	if len(names) == 0 && channelFilter == "" {
		db.core.replMu.Unlock()
		return emptyReplicaStatusResult()
	}
	cols := replicaStatusColumns()
	for _, n := range names {
		ch := db.core.replChannels[n]
		ch.mu.Lock()
		ioRunning := "No"
		if ch.running {
			if ch.connected {
				ioRunning = "Yes"
			} else {
				ioRunning = "Connecting"
			}
		}
		sqlRunning := "No"
		if ch.running {
			sqlRunning = "Yes"
		}
		applied := make([]string, 0, len(ch.gtidApplied))
		for g := range ch.gtidApplied {
			applied = append(applied, g)
		}
		sort.Strings(applied)
		ch.mu.Unlock()
		row := replicaStatusRow(ch, ioRunning, sqlRunning, strings.Join(applied, ","))
		rows = append(rows, row)
	}
	db.core.replMu.Unlock()
	return &ResultSet{Columns: cols, Rows: rows}
}

func replicaStatusColumns() []string {
	return []string{
		"Replica_IO_State", "Source_Host", "Source_User", "Source_Port", "Source_Log_File",
		"Read_Source_Log_Pos", "Relay_Log_File", "Relay_Log_Pos", "Replica_IO_Running",
		"Replica_SQL_Running", "Last_Errno", "Last_Error", "Seconds_Behind_Source",
		"Last_IO_Errno", "Last_IO_Error", "Last_SQL_Errno", "Last_SQL_Error",
		"Executed_Gtid_Set", "Auto_Position", "Channel_Name",
		"Master_Host", "Master_User", "Master_Port", "Master_Log_File", "Read_Master_Log_Pos",
		"Slave_IO_Running", "Slave_SQL_Running", "Seconds_Behind_Master",
		"Last_IO_Error", "Last_SQL_Error", "Source_Server_Id",
	}
}

func replicaStatusRow(ch *replChannel, ioR, sqlR, executed string) []any {
	ch.mu.Lock()
	cfg := ch.cfg
	file := ch.sourceLogFile
	if file == "" {
		file = cfg.SourceLogFile
	}
	pos := ch.sourceLogPos
	if pos == 0 {
		pos = cfg.SourceLogPos
	}
	ioErr := ch.ioErr
	sqlErr := ch.sqlErr
	disp := ch.name
	ch.mu.Unlock()
	state := "Waiting for source to send event"
	if ioR == "Connecting" {
		state = "Connecting to source"
	} else if ioR == "No" {
		state = ""
	}
	autoPos := int64(0)
	if cfg.AutoPosition {
		autoPos = 1
	}
	var behind any
	if ch.running && ioR == "Yes" {
		behind = int64(0)
	}
	return []any{
		state, cfg.Host, cfg.User, int64(cfg.Port), file, int64(pos),
		"", int64(0), ioR, sqlR, int64(0), sqlErr, behind,
		int64(0), ioErr, int64(0), sqlErr, executed, autoPos, disp,
		cfg.Host, cfg.User, int64(cfg.Port), file, int64(pos), ioR, sqlR, behind, ioErr, sqlErr,
		int64(cfg.SourceServerID),
	}
}

func emptyReplicaStatusResult() *ResultSet {
	cols := replicaStatusColumns()
	ch := &replChannel{name: "", gtidApplied: map[string]bool{}}
	row := replicaStatusRow(ch, "No", "No", "")
	return &ResultSet{Columns: cols, Rows: [][]any{row}}
}

// ReplicaStatusResult keeps the historical API for standalone projections.
func (db *DB) ReplicaStatusResult() *ResultSet {
	return db.showReplicaStatusForSQL("")
}

func (db *DB) showReplicationChannelsResult() *ResultSet {
	cols := []string{
		"Channel_name", "Source_host", "Source_user", "Source_port", "Source_log_file",
		"Read_source_log_pos", "Auto_position", "Replica_IO_running", "Replica_SQL_running",
		"Replica_IO_Error", "Replica_SQL_Error",
	}
	if db.core == nil {
		return &ResultSet{Columns: cols, Rows: [][]any{}}
	}
	db.core.replMu.Lock()
	names := make([]string, 0, len(db.core.replChannels))
	for n, ch := range db.core.replChannels {
		ch.mu.Lock()
		host := ch.cfg.Host
		disp := ch.name
		ch.mu.Unlock()
		if n == "default" && host == "" && disp == "" {
			continue
		}
		names = append(names, n)
	}
	sort.Strings(names)
	rows := make([][]any, 0, len(names))
	for _, n := range names {
		ch := db.core.replChannels[n]
		ch.mu.Lock()
		disp := ch.name
		if disp == "" {
			disp = n
		}
		ioRunning := "No"
		if ch.running {
			if ch.connected {
				ioRunning = "Yes"
			} else {
				ioRunning = "Connecting"
			}
		}
		sqlRunning := "No"
		if ch.running {
			sqlRunning = "Yes"
		}
		autoPos := int64(0)
		if ch.cfg.AutoPosition {
			autoPos = 1
		}
		rows = append(rows, []any{
			disp, ch.cfg.Host, ch.cfg.User, int64(ch.cfg.Port), ch.sourceLogFile,
			int64(ch.sourceLogPos), autoPos, ioRunning, sqlRunning, ch.ioErr, ch.sqlErr,
		})
		ch.mu.Unlock()
	}
	db.core.replMu.Unlock()
	return &ResultSet{Columns: cols, Rows: rows}
}

func (db *DB) currentBinlogPositionLocked() int64 {
	file := db.currentBinlogFile()
	rows, err := db.binlogFileEventRows(file)
	if err == nil && len(rows) > 0 {
		return int64(rows[len(rows)-1].endPos)
	}
	return 4
}

func (db *DB) showMasterStatusResult() *ResultSet {
	cols := []string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}
	if db.core == nil {
		return &ResultSet{Columns: cols, Rows: [][]any{{binlogDefaultFile, int64(4), "", "", ""}}}
	}
	file := db.currentBinlogFile()
	db.core.binlogMu.Lock()
	executed := ""
	if db.core.gtidExecuted != nil {
		executed = db.core.gtidExecuted.String()
	}
	db.core.binlogMu.Unlock()
	pos := db.currentBinlogPositionLocked()
	return &ResultSet{Columns: cols, Rows: [][]any{{file, pos, "", "", executed}}}
}

func (db *DB) showBinaryLogsResult() *ResultSet {
	cols := []string{"Log_name", "File_size", "Encrypted"}
	var rows [][]any
	files, _ := db.binlogFileListSnapshot()
	for _, f := range files {
		rows = append(rows, []any{f, db.binlogFileSizeOf(f), "No"})
	}
	if len(rows) == 0 {
		rows = append(rows, []any{binlogDefaultFile, db.binlogFileSize(), "No"})
	}
	return &ResultSet{Columns: cols, Rows: rows}
}

func (db *DB) showBinlogEventsResult(sql string) (*ResultSet, error) {
	file := ""
	if m := regexp.MustCompile(`(?is)\bin\s+'([^']*)'`).FindStringSubmatch(sql); m != nil {
		file = m[1]
	}
	var fromPos uint64
	if m := regexp.MustCompile(`(?is)\bfrom\s+(\d+)`).FindStringSubmatch(sql); m != nil {
		fromPos, _ = strconv.ParseUint(m[1], 10, 64)
	}
	rows, err := db.binlogEventsFrom(file, fromPos)
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = [][]any{}
	}
	limit := -1
	if m := regexp.MustCompile(`(?is)\blimit\s+(\d+)`).FindStringSubmatch(sql); m != nil {
		n, _ := strconv.Atoi(m[1])
		limit = n
	}
	if limit >= 0 && limit < len(rows) {
		rows = rows[:limit]
	}
	return &ResultSet{Columns: []string{"Log_name", "Pos", "Event_type", "Server_id", "End_log_pos", "Info"}, Rows: rows}, nil
}

// runReplicaChannel is the replica IO/SQL worker: it connects to the source,
// requests a COM_BINLOG_DUMP or COM_BINLOG_DUMP_GTID stream, decodes events,
// applies transactions to the local database, and ACKs semi-sync deliveries.
func (db *DB) runReplicaChannel(ch *replChannel, stop chan struct{}) {
	replDB := db.NewSession()
	replDB.replicaApplying = true
	const replServerID = uint32(1001)
	for {
		select {
		case <-stop:
			return
		default:
		}
		ch.mu.Lock()
		cfg := ch.cfg
		ch.mu.Unlock()
		client, err := dialReplicaSource(cfg)
		if err != nil {
			ch.mu.Lock()
			ch.connected = false
			ch.ioErr = err.Error()
			ch.mu.Unlock()
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
				continue
			}
		}
		ch.mu.Lock()
		ch.connected = true
		ch.ioErr = ""
		semiSync := cfg.SemiSync || db.SemiSyncReplicaEnabled()
		ch.mu.Unlock()
		// Configure binlog checksum session var (MySQL requires it before dump).
		checksumAlg := byte(1) // default CRC32
		if vrows, qerr := client.Query("SHOW VARIABLES LIKE 'binlog_checksum'"); qerr == nil && len(vrows) > 0 && len(vrows[0]) >= 2 {
			val := strings.ToUpper(strings.TrimSpace(fmt.Sprint(vrows[0][1])))
			if val == "NONE" {
				checksumAlg = 0
			}
		}
		chkName := "CRC32"
		if checksumAlg == 0 {
			chkName = "NONE"
		}
		if err := client.ExecSimple(fmt.Sprintf("SET @master_binlog_checksum='%s'", chkName)); err != nil {
			ch.mu.Lock()
			ch.ioErr = err.Error()
			ch.connected = false
			ch.mu.Unlock()
			_ = client.Close()
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
				continue
			}
		}
		if semiSync {
			if err := client.ExecSimple("SET @rpl_semi_sync_slave=1"); err == nil {
				client.semiSync = true
			}
		}
		if err := client.RegisterSlave(replServerID); err != nil {
			ch.mu.Lock()
			ch.ioErr = err.Error()
			ch.mu.Unlock()
			_ = client.Close()
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
				continue
			}
		}
		curFile := ""
		if cfg.AutoPosition {
			ch.mu.Lock()
			applied := newGTIDSet()
			for g := range ch.gtidApplied {
				_ = applied.addGTID(g)
			}
			ch.mu.Unlock()
			if err := client.BinlogDumpGTID(replServerID, applied, "", 4, 0); err != nil {
				ch.mu.Lock()
				ch.ioErr = err.Error()
				ch.connected = false
				ch.mu.Unlock()
				_ = client.Close()
				select {
				case <-stop:
					return
				case <-time.After(300 * time.Millisecond):
					continue
				}
			}
		} else {
			ch.mu.Lock()
			file := ch.sourceLogFile
			pos := ch.sourceLogPos
			ch.mu.Unlock()
			if file == "" {
				rows, qerr := client.Query("SHOW MASTER STATUS")
				if qerr == nil && len(rows) > 0 && len(rows[0]) >= 2 {
					file = fmt.Sprint(rows[0][0])
				}
				if pos == 0 {
					pos = 4
				}
				if file == "" {
					file = binlogDefaultFile
				}
				ch.mu.Lock()
				ch.sourceLogFile = file
				ch.sourceLogPos = pos
				ch.mu.Unlock()
			}
			if pos == 0 {
				pos = 4
			}
			curFile = file
			if err := client.BinlogDump(replServerID, file, pos, 0); err != nil {
				ch.mu.Lock()
				ch.ioErr = err.Error()
				ch.connected = false
				ch.mu.Unlock()
				_ = client.Close()
				select {
				case <-stop:
					return
				case <-time.After(300 * time.Millisecond):
					continue
				}
			}
		}

		dec := newBinlogStreamDecoder()
		dec.checksumAlg = checksumAlg
		for {
			select {
			case <-stop:
				_ = client.Close()
				if replDB.txActive {
					_ = replDB.withTxnStateLock(func() error { return replDB.RollbackTransaction() })
				}
				return
			default:
			}
			raw, trailingMagic, rerr := client.ReadBinlogEvent()
			if rerr != nil {
				ch.mu.Lock()
				ch.ioErr = rerr.Error()
				ch.connected = false
				ch.mu.Unlock()
				break
			}
			ev, changes, derr := dec.DecodeForReplica(raw)
			if derr != nil {
				ch.mu.Lock()
				ch.sqlErr = derr.Error()
				ch.mu.Unlock()
				break
			}
			if trailingMagic {
				if aerr := client.SendSemiSyncAck(uint64(ev.LogPos)); aerr != nil {
					ch.mu.Lock()
					ch.ioErr = aerr.Error()
					ch.mu.Unlock()
					break
				}
			}
			recordApplied := func(gtid string, logPos uint32) {
				ch.mu.Lock()
				ch.sourceLogFile = curFile
				if logPos > 0 {
					ch.sourceLogPos = uint64(logPos)
				}
				ch.lastEventTime = time.Now()
				ch.sqlErr = ""
				if gtid != "" && !ch.gtidApplied[gtid] {
					ch.gtidApplied[gtid] = true
					_ = appendReplicaApplied(db.dir, ch.name, gtid)
					if idx := strings.IndexByte(gtid, ':'); idx > 0 {
						ch.sourceUUID = gtid[:idx]
					}
				}
				ch.mu.Unlock()
				if db.core != nil {
					db.core.replMu.Lock()
					db.core.persistReplicationLocked(db.dir)
					db.core.replMu.Unlock()
				}
			}
			var applyErr error
			switch ev.Typ {
			case evRotate:
				if name, pos, ok := parseRotateEventPayload(ev.Payload); ok {
					curFile = name
					ch.mu.Lock()
					ch.sourceLogFile = name
					ch.sourceLogPos = pos
					ch.mu.Unlock()
				}
			case evQuery:
				_, sql, _ := parseQueryEventPayload(ev.Payload)
				upSQL := strings.ToUpper(strings.TrimSpace(sql))
				if upSQL == "BEGIN" {
					if !replDB.txActive {
						applyErr = replDB.withTxnStateLock(func() error { return replDB.BeginTransaction() })
					}
				} else if sql != "" {
					applyErr = replDB.replicaExecSQL(sql)
					if applyErr == nil && !replDB.txActive && dec.curGTID != "" {
						gtid := dec.curGTID
						dec.curGTID = ""
						recordApplied(gtid, ev.LogPos)
					}
				}
			case evWriteRows, evUpdateRows, evDeleteRows:
				if !replDB.txActive {
					if e := replDB.withTxnStateLock(func() error { return replDB.BeginTransaction() }); e != nil {
						applyErr = e
					}
				}
				if applyErr == nil {
					applyErr = applyRowChangesToDB(replDB, changes)
				}
			case evXID:
				if replDB.txActive {
					applyErr = replDB.withTxnStateLock(func() error { return replDB.CommitTransaction() })
				}
				if applyErr == nil {
					gtid := dec.curGTID
					dec.curGTID = ""
					recordApplied(gtid, ev.LogPos)
				}
			}
			if applyErr != nil {
				ch.mu.Lock()
				ch.sqlErr = applyErr.Error()
				ch.mu.Unlock()
				if replDB.txActive {
					_ = replDB.withTxnStateLock(func() error { return replDB.RollbackTransaction() })
				}
				break
			}
			// Advance IO-thread position for non-XID events too.
			if ev.Typ != evXID && ev.Typ != evRotate && ev.LogPos > 0 {
				ch.mu.Lock()
				if curFile != "" {
					ch.sourceLogFile = curFile
				}
				ch.sourceLogPos = uint64(ev.LogPos)
				ch.lastEventTime = time.Now()
				ch.mu.Unlock()
			}
		}
		_ = client.Close()
		if replDB.txActive {
			_ = replDB.withTxnStateLock(func() error { return replDB.RollbackTransaction() })
		}
		select {
		case <-stop:
			return
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func appendReplicaApplied(dir, channel, gtid string) error {
	f, err := os.OpenFile(replicaAppliedPath(dir), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(channel + "|" + gtid + "\n")
	return err
}

func (db *DB) execReplicaSQL(sql string) error {
	return db.replicaExecSQL(sql)
}

func (db *DB) replicaExecSQL(sql string) error {
	st, err := db.ParseCached(sql)
	if err != nil {
		return err
	}
	_, err = db.execStmt(st, sql, nil)
	return err
}

// ---- row-event applier ----

func sqlIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func sqlQuoteStringValue(s string) string {
	var b strings.Builder
	b.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '\\':
			b.WriteString(`\\`)
		case '\'':
			b.WriteString(`\'`)
		case 0:
			b.WriteString(`\0`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('\'')
	return b.String()
}

func binlogValToSQL(v any, col *mysqlBinlogCol) string {
	if v == nil {
		return "NULL"
	}
	isBinary := col.Kind == TypeBinary || col.Kind == TypeVarBinary || (col.IsString && col.CharsetID == 63)
	switch x := v.(type) {
	case []byte:
		if isBinary {
			return "X'" + strings.ToUpper(hex.EncodeToString(x)) + "'"
		}
		return sqlQuoteStringValue(string(x))
	case string:
		if isBinary {
			return "X'" + strings.ToUpper(hex.EncodeToString([]byte(x))) + "'"
		}
		return sqlQuoteStringValue(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	default:
		return sqlQuoteStringValue(fmt.Sprint(x))
	}
}

func applyRowChangesToDB(db *DB, changes []binlogRowChangeDecoded) error {
	for _, ch := range changes {
		if ch.Table == nil {
			continue
		}
		table := ch.Table.Table
		schema, err := db.TableSchema(table)
		if err != nil {
			return fmt.Errorf("replication apply %s: %w", table, err)
		}
		// Build column names for decoded order: prefer optional metadata names,
		// otherwise map by ordinal to the local table schema.
		n := len(ch.Table.Cols)
		colNames := make([]string, n)
		for i := 0; i < n; i++ {
			name := ch.Table.Cols[i].Name
			if name == "" && i < len(schema.Columns) {
				name = schema.Columns[i].Name
			}
			colNames[i] = name
		}
		// Determine predicate columns for UPDATE/DELETE.
		predCols := []int{}
		if len(ch.Table.PrimaryCols) > 0 {
			predCols = ch.Table.PrimaryCols
		} else if schema.PrimaryKey != "" {
			if idx := schema.ColumnIndex(schema.PrimaryKey); idx >= 0 {
				for i := 0; i < n; i++ {
					if colNames[i] == schema.Columns[idx].Name {
						predCols = []int{i}
						break
					}
				}
			}
		} else if len(schema.PrimaryColumns) > 0 {
			for _, pk := range schema.PrimaryColumns {
				for i := 0; i < n; i++ {
					if colNames[i] == pk {
						predCols = append(predCols, i)
					}
				}
			}
		}
		if len(predCols) == 0 {
			predCols = make([]int, n)
			for i := range predCols {
				predCols[i] = i
			}
		}
		switch ch.Op {
		case "insert":
			if ch.After == nil {
				continue
			}
			var cols, vals []string
			for i := 0; i < n; i++ {
				cols = append(cols, sqlIdent(colNames[i]))
				vals = append(vals, binlogValToSQL(ch.After.Vals[i], &ch.Table.Cols[i]))
			}
			stmt := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", sqlIdent(table), strings.Join(cols, ", "), strings.Join(vals, ", "))
			if _, err := db.Exec(stmt); err != nil {
				return err
			}
		case "update":
			if ch.Before == nil || ch.After == nil {
				continue
			}
			isPred := map[int]bool{}
			for _, i := range predCols {
				isPred[i] = true
			}
			var sets []string
			for i := 0; i < n; i++ {
				if isPred[i] {
					// Primary key / predicate columns are left untouched.
					continue
				}
				beforeStr := binlogValToSQL(ch.Before.Vals[i], &ch.Table.Cols[i])
				afterStr := binlogValToSQL(ch.After.Vals[i], &ch.Table.Cols[i])
				if beforeStr == afterStr {
					continue
				}
				sets = append(sets, fmt.Sprintf("%s = %s", sqlIdent(colNames[i]), afterStr))
			}
			if len(sets) == 0 {
				continue
			}
			var conds []string
			for _, i := range predCols {
				if ch.Before.Vals[i] == nil {
					conds = append(conds, sqlIdent(colNames[i])+" IS NULL")
				} else {
					conds = append(conds, fmt.Sprintf("%s = %s", sqlIdent(colNames[i]), binlogValToSQL(ch.Before.Vals[i], &ch.Table.Cols[i])))
				}
			}
			stmt := fmt.Sprintf("UPDATE %s SET %s WHERE %s", sqlIdent(table), strings.Join(sets, ", "), strings.Join(conds, " AND "))
			if _, err := db.Exec(stmt); err != nil {
				return err
			}
		case "delete":
			if ch.Before == nil {
				continue
			}
			var conds []string
			for _, i := range predCols {
				if ch.Before.Vals[i] == nil {
					conds = append(conds, sqlIdent(colNames[i])+" IS NULL")
				} else {
					conds = append(conds, fmt.Sprintf("%s = %s", sqlIdent(colNames[i]), binlogValToSQL(ch.Before.Vals[i], &ch.Table.Cols[i])))
				}
			}
			stmt := fmt.Sprintf("DELETE FROM %s WHERE %s", sqlIdent(table), strings.Join(conds, " AND "))
			if _, err := db.Exec(stmt); err != nil {
				return err
			}
		}
	}
	return nil
}
