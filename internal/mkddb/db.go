package mkddb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"world.local/playground/internal/mkddb/query"
)

// dbCore contains state shared by the root DB and session/snapshot views.
type dbCore struct {
	dir                    string
	rowBufPool             sync.Pool
	commitBufPool          sync.Pool
	decodeSlicePool        sync.Pool
	version                uint64
	versionMu              sync.Mutex
	genMu                  sync.RWMutex
	schemaGen              uint64
	nextOwnerID            atomic.Uint64
	nextPendingHistID      uint64
	versionFile            *os.File
	joinIndexLoops         atomic.Int64
	joinHashJoins          atomic.Int64
	vectorScans            atomic.Int64
	parallelWindows        atomic.Int64
	routineDepth           atomic.Int32
	xaMu                   sync.Mutex
	xaPrepared             map[string]*DB
	xaRecovered            map[string]bool
	openedAt               int64
	statPoolWaitNS         atomic.Int64
	statQuestions          atomic.Int64
	statSelects            atomic.Int64
	statInserts            atomic.Int64
	statUpdates            atomic.Int64
	statDeletes            atomic.Int64
	statCommits            atomic.Int64
	statRollbacks          atomic.Int64
	statBytesReceived      atomic.Int64
	statBytesSent          atomic.Int64
	statConnections        atomic.Int64
	statThreadsConnected   atomic.Int64
	statAbortedConnects    atomic.Int64
	bufReadRequests        atomic.Int64
	bufReads               atomic.Int64
	bufWriteRequests       atomic.Int64
	bufPagesFlushed        atomic.Int64
	bufPagesDirty          atomic.Int64
	perfSockets            map[uint64]*perfSocketStat
	activeTx               atomic.Int32
	activeWriters          atomic.Int32
	compactSem             chan struct{}
	binlogMu               sync.Mutex
	binlogSeq              uint64
	serverUUID             string
	serverID               uint32
	gtidSeq                uint64
	gtidExecuted           *gtidSet
	gtidPurged             *gtidSet
	gtidJournal            *os.File
	gtidJournalBytes       int64
	gtidMode               string
	binlogCurFile          string
	binlogFileSeq          int64
	binlogChecksum         string
	binlogRowMetadata      string
	binlogMaxSize          int64
	binlogFiles            []string
	semiSyncEnabled        bool
	semiSyncTimeoutMs      int64
	semiSyncClients        int64
	semiSyncYesTx          int64
	semiSyncNoTx           int64
	semiSyncAcks           int64
	semiSyncWaitTimeMs     int64
	semiSyncTimeouts       int64
	varsMu                 sync.Mutex
	globalVars             map[string]string
	persistVars            map[string]string
	replMu                 sync.Mutex
	replChannels           map[string]*replChannel
	statsMu                sync.Mutex
	autoStatsPending       map[string]int
	autoStatsThreshold     int
	autoStatsKnown         sync.Map // table name -> struct{}{} when db.stats has an entry
	checkpointRunning      atomic.Bool
	querySpills            atomic.Int64
	querySpilledBytes      atomic.Int64
	spillSeq               atomic.Uint64
	perfMu                 sync.Mutex
	perfStmtSeq            uint64
	perfStmts              []perfStmtEvent
	perfStmtsHead          int
	perfDigests            map[string]*perfDigestStat
	perfDigestCache        map[string]perfDigestPair
	perfTxSeq              uint64
	perfTxs                []perfTxEvent
	perfTxsHead            int
	perfStageSeq           uint64
	perfStages             []perfStageEvent
	perfStagesHead         int
	perfWaitSeq            uint64
	perfWaits              []perfWaitEvent
	perfWaitsHead          int
	perfTableIO            map[string]*perfTableIOStat
	compIdxMu              sync.Mutex
	compIdx                map[string]map[string]*CompositeHashIndex
	readDepth              atomic.Int32
	rowsScanned            atomic.Int64
	rowsRawFiltered        atomic.Int64
	joinIndexNestedLoop    atomic.Int64
	joinHashJoin           atomic.Int64
	joinNestedLoop         atomic.Int64
	joinRowsProduced       atomic.Int64
	explainExecNS          atomic.Int64
	explainExecCalls       atomic.Int64
	explainTotalNS         atomic.Int64
	sortRows               atomic.Int64
	groupRows              atomic.Int64
	cteRows                atomic.Int64
	relationRowsMat        atomic.Int64
	streamedDMLScans       atomic.Int64
	streamedDMLMatched     atomic.Int64
	indexCandidateSlots    atomic.Int64
	indexBaseBuilds        atomic.Int64
	indexDeltaEntries      atomic.Int64
	indexCompactions       atomic.Int64
	subqueryCacheBuilds    atomic.Int64
	correlatedAggBuilds    atomic.Int64
	correlatedAggInnerRows atomic.Int64
	correlatedAggProbes    atomic.Int64
	rowsDecoded            atomic.Int64
	joinCandidates         atomic.Int64
	topKStreamed           atomic.Int64
	streamGroupsBuilt      atomic.Int64
	planCacheHits          atomic.Int64
	planCacheMisses        atomic.Int64
	walAppendNS            atomic.Int64
	walAppendBytes         atomic.Int64
	walApplyNS             atomic.Int64
	walReadbackBytes       atomic.Int64
	fdbWriteCalls          atomic.Int64
	histWriteCalls         atomic.Int64
	dbMuHoldNS             atomic.Int64
	walSyncNS              atomic.Int64
	walSyncCalls           atomic.Int64
	walSyncMaxNS           atomic.Int64
	walSyncBytes           atomic.Int64
	walWriteCalls          atomic.Int64
	walGraceWaits          atomic.Int64
	walGroup               *walGroup
	flushGroup             *tableFlushGroup
	stmtCacheMu            sync.Mutex
	stmtCache              map[string]*query.Statement
	stmtCacheOrder         []string
	gtidAppendNS           atomic.Int64
	gtidAppendBytes        atomic.Int64
	gtidSyncNS             atomic.Int64
	gtidSyncCalls          atomic.Int64
	orderedWALSync         atomic.Bool
	versionFileSeq         atomic.Uint64
	durabilityStop         chan struct{}
	durabilityWG           sync.WaitGroup
	durabilityMu           sync.Mutex
	durabilityVersionSeq   uint64
	durabilityGTIDBytes    int64
	durabilityBinlogBytes  int64
	commitNS               atomic.Int64
	commitCount            atomic.Int64
	commitTables           atomic.Int64
	lockWaitNS             atomic.Int64
	indexNS                atomic.Int64
	fkNS                   atomic.Int64
	statsGen               atomic.Uint64
	perfConsumers          map[string]bool
	perfInstruments        map[string]map[string]string
	groupMu                sync.Mutex
	groupInited            bool
	groupInstalled         bool
	groupRunning           bool
	groupSinglePrimary     bool
	groupName              string
	groupPrimary           string
	groupViewID            int64
	groupVars              map[string]string
	groupNode              *groupNode
	groupApplyDB           *DB
	historyDisabled        bool
	historyAuto            bool
	historyMaxBytes        int64
	binlogDisabled         bool
	snapState              *snapshotState
	eventStop              chan struct{}
	eventWG                sync.WaitGroup
	eventLoopStarted       bool
	localInfileAllowed     bool
	rgMu                   sync.Mutex
	resourceGroups         map[string]*ResourceGroupDef
	threadResourceGroups   map[uint64]string
}

// ServerVersion is the MySQL compatibility version reported by VERSION(),
// @@version and migration metadata.
const ServerVersion = "8.4.13-mkddb"

// DB is an open fixed-width SQL database directory. Session views created by
// NewSession share dbCore, tables, mutexes and the lock manager but keep their
// own transaction state, so multiple connections can run transactions
// concurrently.
type DB struct {
	dir             string
	mu              *sync.RWMutex
	catMu           *sync.RWMutex
	core            *dbCore
	root            *DB
	locks           *lockManager
	ownerID         uint64
	cat             *catalogFile
	tables          map[string]*Table
	indexes         map[string]map[string]*HashIndex
	views           map[string]*ViewDef
	routines        map[string]*RoutineDef
	triggers        map[string]*TriggerDef
	events          map[string]*EventDef
	pendingTriggers []triggerEvent
	triggerDepth    int
	prepared        map[string]string
	userVars        map[string]any
	queryAttrs      map[string]string

	txActive        bool
	txSnapVersion   uint64
	autocommitLocks bool
	writeEval       bool
	txUndo          []txUndoEntry
	txSavepoints    map[string]txSavepoint
	txPendingSync   map[*Table]bool
	txVersion       uint64
	txID            string
	txHist          []txHistRef
	txStarted       bool
	txIsolation     string

	stmtSync       []walSyncReq
	stmtSyncGrace  bool
	sessionMu      sync.Mutex
	applyHeld      map[*Table]bool
	catReadHeld    bool
	catWriteHeld   bool
	deferGroupSync bool
	compressWAL    bool
	useIOUring     bool
	readOnly       bool
	snapshotID     uint64
	snapState      *snapshotState
	snapshotPinned bool
	pinnedVersion  uint64
	pinMu          *sync.Mutex
	pinTables      map[string]*Table
	pinSecCache    map[string]*secondaryIndexCache

	stmtCacheMu    *sync.Mutex
	stmtCache      map[string]*query.Statement
	stmtCacheOrder []string
	planCacheMu    *sync.Mutex
	planCache      map[planCacheKey]*cachedPlanEntry
	astSelects     map[*query.Select]bool

	queryCacheMu              *sync.Mutex
	queryCache                map[string]*queryCacheEntry
	queryCacheOrder           []string
	queryCacheLimit           int
	queryCacheHits            atomic.Int64
	queryCacheMiss            atomic.Int64
	tableGen                  map[string]uint64
	secIdxMu                  *sync.Mutex
	secIdx                    map[string]map[string]*secondaryIndexCache
	ftIdxMu                   *sync.Mutex
	ftIdx                     map[string]map[string]*fulltextIndexCache
	spIdxMu                   *sync.Mutex
	spIdx                     map[string]map[string]*spatialIndexCache
	stats                     map[string]*TableStats
	authz                     *authzState
	pluginState               map[string]bool
	sqlMode                   string
	sqlModeBits               uint64
	sqlModeSet                bool
	collationConn             string
	sessionUser               string
	sessionRole               string
	sessionResourceGroup      string
	currentDatabase           string
	securityStack             []securityFrame
	warnMu                    sync.Mutex
	warnings                  []Warning
	diagCurrent               diagArea
	diagStack                 []diagArea
	slowLogPath               string
	slowLogThreshold          time.Duration
	slowLogMu                 *sync.Mutex
	connectAttrs              map[string]string
	sessionVars               map[string]string
	optimizerTrace            *optimizerTraceState
	optionalMetadataSupported bool
	lastInsertID              int64
	lastAffected              int64
	foundRows                 int64
	lastSQL                   string
	lastCommand               string
	preparedResult            *ResultSet
	replicaApplying           bool
	suppressFKCheck           bool
	onlineBuildHook           func(table string)
	txBinlog                  []txBinlogItem
	stmtRowChanges            []rawRowChange
	gtidNext                  string
	autoAnalyze               bool
	queryCacheBytesLimit      int64
	queryCacheBytes           int64
	queryMemoryBudget         int64
	checkpointInterval        time.Duration
	walCheckpointBytes        int64
	bgCheckpointStop          chan struct{}
	bgCheckpointWG            sync.WaitGroup
	bgCheckpointStarted       bool
	directIO                  bool
	directIOActive            bool
	xaXID                     string
	xaState                   string // ACTIVE, IDLE, PREPARED
	xaParsed                  xaParsedXID
	tempTables                map[string]*Table
	tempSchemas               map[string]*Schema
	tempIndexes               map[string]map[string]*HashIndex

	asyncWALEnabled bool
	asyncStop       chan struct{}
	asyncWG         sync.WaitGroup
	walSyncWG       sync.WaitGroup
}

type txHistRef struct {
	table     string
	slot      uint64
	pendingID uint64
}

type walSyncReq struct {
	table *Table
	bytes int64
	grace bool
}

type snapshotState struct {
	mu     sync.Mutex
	next   uint64
	latest uint64
	active map[uint64]uint64
}

// Result summarizes a non-query statement.
type Result struct {
	RowsAffected int64  `json:"rows_affected"`
	RowsMatched  int64  `json:"-"`
	LastInsertID int64  `json:"last_insert_id,omitempty"`
	Message      string `json:"message,omitempty"`
}

// ColumnMeta describes a result column's SQL type metadata for wire encoding.
type ColumnMeta struct {
	Table     string
	OrgTable  string
	Name      string
	OrgName   string
	Type      ColumnType
	HasType   bool
	Unsigned  bool
	Collation string
	Nullable  bool
	Primary   bool
	Unique    bool
}

// ResultSet is the result of a SELECT or EXPLAIN.
type ResultSet struct {
	Columns []string     `json:"columns"`
	Rows    [][]any      `json:"rows"`
	ColMeta []ColumnMeta `json:"-"`
}

// OpenOptions configures database opening.
type OpenOptions struct {
	// DisableHistory skips loading and recording the persisted MVCC pre-image
	// history (.hist), which avoids the memory/disk overhead for workloads that
	// do not need historical snapshot reads. It is the legacy alias for
	// HistoryMode == "off".
	DisableHistory bool
	// HistoryMode selects MVCC pre-image recording: "on" (default), "auto", or
	// "off". Empty means "on" unless DisableHistory is set. "off" is equivalent
	// to DisableHistory. "auto" is accepted here so the CLI can pass it through;
	// lazy/bounded recording is implemented by the storage engine.
	HistoryMode string
	// HistoryMaxBytes bounds the persisted .hist file size. When exceeded,
	// history entries no longer needed by active snapshots are pruned (0 = no cap).
	HistoryMaxBytes int64
	// DisableBinlog skips binlog/GTID capture (equivalent to mysqld
	// --disable-log-bin) to avoid writing full SQL and row images for every
	// statement in benchmarks and bulk loads that do not use replication.
	DisableBinlog bool
}

// Open opens (or creates the directory for) a mkddb database.
func Open(dir string) (*DB, error) {
	return OpenWithOptions(dir, OpenOptions{})
}

// OpenWithOptions opens a mkddb database with explicit options.
func OpenWithOptions(dir string, opts OpenOptions) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	st, err := os.Stat(dir)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("database path %s is not a directory", dir)
	}
	historyDisabled := opts.DisableHistory
	historyAuto := false
	switch strings.ToLower(strings.TrimSpace(opts.HistoryMode)) {
	case "", "on":
	case "auto":
		historyAuto = true
	case "off":
		historyDisabled = true
	default:
		return nil, fmt.Errorf("HistoryMode must be on, auto, or off (got %q)", opts.HistoryMode)
	}
	cat, err := readCatalog(dir)
	if err != nil {
		return nil, err
	}
	if walPreallocationSupported {
		known := make(map[string]bool, len(cat.Tables))
		for name := range cat.Tables {
			known[strings.ToLower(name)] = true
		}
		if err := repairWALGroup(dir, known); err != nil {
			return nil, err
		}
	}
	verFile, _ := os.OpenFile(filepath.Join(dir, "version"), os.O_CREATE|os.O_RDWR, 0o644)
	var persistedVersion uint64
	if verFile != nil {
		var buf [8]byte
		if _, err := verFile.ReadAt(buf[:], 0); err == nil {
			persistedVersion = binaryLittleEndianUint64(buf[:])
		}
	}
	db := &DB{
		dir:                       dir,
		mu:                        &sync.RWMutex{},
		catMu:                     &sync.RWMutex{},
		core:                      &dbCore{version: persistedVersion, versionFile: verFile, historyDisabled: historyDisabled, historyAuto: historyAuto, historyMaxBytes: opts.HistoryMaxBytes, binlogDisabled: opts.DisableBinlog},
		locks:                     newLockManager(),
		ownerID:                   1,
		cat:                       cat,
		tables:                    map[string]*Table{},
		indexes:                   map[string]map[string]*HashIndex{},
		views:                     map[string]*ViewDef{},
		routines:                  map[string]*RoutineDef{},
		triggers:                  map[string]*TriggerDef{},
		events:                    map[string]*EventDef{},
		prepared:                  map[string]string{},
		userVars:                  map[string]any{},
		stmtCacheMu:               &sync.Mutex{},
		stmtCache:                 map[string]*query.Statement{},
		planCacheMu:               &sync.Mutex{},
		planCache:                 map[planCacheKey]*cachedPlanEntry{},
		astSelects:                map[*query.Select]bool{},
		queryCacheMu:              &sync.Mutex{},
		queryCache:                map[string]*queryCacheEntry{},
		queryCacheLimit:           defaultQueryCacheLimit,
		tableGen:                  map[string]uint64{},
		secIdxMu:                  &sync.Mutex{},
		secIdx:                    map[string]map[string]*secondaryIndexCache{},
		ftIdxMu:                   &sync.Mutex{},
		ftIdx:                     map[string]map[string]*fulltextIndexCache{},
		spIdxMu:                   &sync.Mutex{},
		spIdx:                     map[string]map[string]*spatialIndexCache{},
		stats:                     map[string]*TableStats{},
		optimizerTrace:            newOptimizerTraceState(),
		snapState:                 &snapshotState{active: map[uint64]uint64{}},
		optionalMetadataSupported: true,
	}
	db.root = db
	db.core.dir = dir
	db.core.compactSem = make(chan struct{}, 2)
	db.core.flushGroup = newTableFlushGroup()
	db.initRuntimeStats()
	db.core.snapState = db.snapState
	db.core.openedAt = time.Now().Unix()
	db.core.xaPrepared = map[string]*DB{}
	db.core.xaRecovered = map[string]bool{}
	db.core.autoStatsThreshold = 32
	db.core.autoStatsPending = map[string]int{}
	// On macOS, os.File.Sync() issues F_FULLFSYNC (draining the whole device
	// write cache, ~20 ms on APFS). Use an ordered WAL barrier per commit plus
	// a periodic full flush by default instead; Linux keeps full fsync because
	// it is already ~2-3 ms there.
	db.core.orderedWALSync.Store(defaultOrderedWALSyncOnHost)
	db.autoAnalyze = true
	db.queryCacheBytesLimit = 16 << 20
	for _, rec := range loadXARecords(dir) {
		db.core.xaRecovered[rec.XID] = true
	}
	db.core.initBinlog(dir)
	db.initServerVars(dir)
	db.core.loadReplication(dir)
	az, err := loadAuthz(dir)
	if err != nil {
		db.Close()
		return nil, err
	}
	db.authz = az
	db.initPluginState()
	db.initResourceGroups()
	db.ensureTablespaceFiles()
	for name, v := range cat.Views {
		db.views[name] = v
	}
	for name, r := range cat.Routines {
		db.routines[name] = r
		if r != nil && r.Kind == "udf" && r.Aggregate {
			registerAggregateUDFName(name, true)
		}
	}
	for name, tr := range cat.Triggers {
		db.triggers[name] = tr
	}
	for name, ev := range cat.Events {
		db.events[name] = ev
	}
	names := make([]string, 0, len(cat.Tables))
	for name := range cat.Tables {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err := cat.Tables[name].Validate(); err != nil {
			db.Close()
			return nil, err
		}
	}
	// Open and recover table WALs in parallel (each table has independent files
	// and locks), then install results deterministically in name order.
	type openTableResult struct {
		t   *Table
		idx map[string]*HashIndex
		err error
	}
	openResults := make([]openTableResult, len(names))
	if len(names) > 0 {
		workers := runtime.GOMAXPROCS(0)
		if workers > 8 {
			workers = 8
		}
		if workers > len(names) {
			workers = len(names)
		}
		jobs := make(chan int)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range jobs {
					name := names[i]
					s := cat.Tables[name]
					t, err := openTableWithOptionsFull(dir, s, db.core.historyDisabled, db.core.historyAuto, persistedVersion)
					if err != nil {
						openResults[i].err = err
						continue
					}
					t.compressWAL.Store(db.compressWAL)
					t.useIOUring.Store(db.useIOUring)
					idxMap := map[string]*HashIndex{}
					for _, col := range indexedColumns(s) {
						idx, ierr := buildIndexFromTable(t, s, col)
						if ierr != nil {
							_ = t.Close()
							openResults[i].err = ierr
							idxMap = nil
							break
						}
						idxMap[col.Name] = idx
					}
					if openResults[i].err == nil {
						openResults[i].t = t
						openResults[i].idx = idxMap
					}
				}
			}()
		}
		for i := range names {
			jobs <- i
		}
		close(jobs)
		wg.Wait()
	}
	for i, name := range names {
		if openResults[i].err != nil {
			for j := 0; j < i; j++ {
				if openResults[j].t != nil {
					_ = openResults[j].t.Close()
				}
			}
			return nil, openResults[i].err
		}
		t := openResults[i].t
		db.configureTableHistory(t)
		if t.histMaxVersion > db.core.version {
			db.core.version = t.histMaxVersion
		}
		db.tables[name] = t
		t.perfCore = db.core
		t.startFlusher()
		db.indexes[name] = openResults[i].idx
	}
	if db.snapState != nil {
		db.snapState.latest = db.core.version
	}
	// Load ANALYZE TABLE stats sidecars whose schema hash and data version still
	// match this database state (rebuildable; stale files are ignored).
	db.loadPersistedStats()
	// Eagerly mmap valid persisted secondary-index sidecars so the first DML/FK
	// statement after a restart does not observe cold caches and fall back to
	// full-table scans.
	db.preloadPersistedSecondaryIndexes()
	// All WALs have been recovered and their tampered tails truncated; the
	// commit-decision log is only needed during recovery.
	clearCommitLog(dir)
	if len(db.events) > 0 {
		now := time.Now().UnixMilli()
		for _, ev := range db.events {
			if ev.Enabled && ev.NextRunMs == 0 {
				if ev.EveryMs > 0 {
					ev.NextRunMs = now + ev.EveryMs
				} else if ev.AtMs > 0 {
					ev.NextRunMs = ev.AtMs
				}
			}
		}
		db.ensureEventLoopLocked()
	}
	if walPreallocationSupported {
		db.core.walGroup = openWALGroup(dir, db.core)
	}
	db.startDurabilityFlusher(defaultDurabilityFlushInterval)
	return db, nil
}

// LastCommand returns the most recent command tag for this session.
func (db *DB) LastCommand() string {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.lastCommand
}

// LastSQL returns the most recent SQL text for this session.
func (db *DB) LastSQL() string {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.lastSQL
}

// ResetSession clears per-session state (COM_RESET_CONNECTION).
func (db *DB) ResetSession() error {
	if db.txActive {
		_ = db.RollbackTransaction()
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	db.sqlMode = ""
	db.sqlModeBits = 0
	db.collationConn = defaultCollationForCharset("utf8mb4")
	db.sessionVars = map[string]string{}
	db.optimizerTrace = newOptimizerTraceState()
	db.clearWarnings()
	db.lastInsertID = 0
	db.lastAffected = 0
	db.lastSQL = ""
	db.lastCommand = ""
	db.tempTables = map[string]*Table{}
	return nil
}

// SetCurrentDatabase records the session's current schema for unqualified
// virtual-schema resolution after USE.
func (db *DB) SetCurrentDatabase(name string) {
	if db == nil {
		return
	}
	db.currentDatabase = strings.ToLower(cleanTableToken(name))
}

func (db *DB) currentSchemaIsVirtual() bool {
	switch db.currentDatabase {
	case "information_schema", "performance_schema", "mysql", "sys", "mysql_innodb_cluster_metadata":
		return true
	}
	return false
}

// NewSession returns a lightweight DB view with independent transaction state
// that shares tables, catalog, locks, caches generation state and the MVCC
// clock with the root DB. The MySQL wire server uses one per client connection
// so multiple connections can hold transactions concurrently.
func (db *DB) NewSession() *DB {
	db.catMu.RLock()
	defer db.catMu.RUnlock()
	return db.newSessionLocked()
}

// newSessionLocked constructs a session view without taking db.mu; callers
// that already hold db.mu (or are lock-free background workers) use this.
func (db *DB) newSessionLocked() *DB {
	owner := db.core.nextOwnerID.Add(1) + 1
	root := db
	if db.root != nil {
		root = db.root
	}
	return &DB{
		dir:                       db.dir,
		mu:                        db.mu,
		catMu:                     db.catMu,
		core:                      db.core,
		root:                      root,
		locks:                     db.locks,
		ownerID:                   owner,
		cat:                       db.cat,
		tables:                    db.tables,
		indexes:                   db.indexes,
		views:                     db.views,
		routines:                  db.routines,
		triggers:                  db.triggers,
		events:                    db.events,
		prepared:                  map[string]string{},
		userVars:                  map[string]any{},
		stmtCacheMu:               &sync.Mutex{},
		stmtCache:                 map[string]*query.Statement{},
		planCacheMu:               &sync.Mutex{},
		planCache:                 map[planCacheKey]*cachedPlanEntry{},
		astSelects:                map[*query.Select]bool{},
		queryCacheMu:              &sync.Mutex{},
		queryCache:                map[string]*queryCacheEntry{},
		queryCacheLimit:           db.queryCacheLimit,
		tableGen:                  db.tableGen,
		secIdxMu:                  db.secIdxMu,
		secIdx:                    db.secIdx,
		ftIdxMu:                   db.ftIdxMu,
		ftIdx:                     db.ftIdx,
		spIdxMu:                   db.spIdxMu,
		spIdx:                     db.spIdx,
		stats:                     db.stats,
		authz:                     db.authz,
		pluginState:               db.pluginState,
		sqlMode:                   db.sqlMode,
		sqlModeBits:               db.sqlModeBits,
		collationConn:             db.collationConn,
		snapState:                 db.snapState,
		compressWAL:               db.compressWAL,
		useIOUring:                db.useIOUring,
		autoAnalyze:               db.autoAnalyze,
		queryCacheBytesLimit:      db.queryCacheBytesLimit,
		queryMemoryBudget:         db.queryMemoryBudget,
		slowLogPath:               db.slowLogPath,
		slowLogThreshold:          db.slowLogThreshold,
		slowLogMu:                 db.slowLogMu,
		connectAttrs:              nil,
		optimizerTrace:            newOptimizerTraceState(),
		optionalMetadataSupported: true,
	}
}

// SetOptionalResultsetMetadataSupported records whether the connected client
// negotiated CLIENT_OPTIONAL_RESULTSET_METADATA. Servers call this after the
// handshake so SET SESSION resultset_metadata=NONE can be rejected for clients
// that cannot handle omitted result-set metadata (MySQL error 3640).
func (db *DB) SetOptionalResultsetMetadataSupported(v bool) {
	if db == nil {
		return
	}
	db.mu.Lock()
	db.optionalMetadataSupported = v
	db.mu.Unlock()
}

// binaryLittleEndianUint64 decodes an 8-byte little-endian version counter.
func binaryLittleEndianUint64(b []byte) uint64 {
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
}

func indexedColumns(s *Schema) []*Column {
	var out []*Column
	for i := range s.Columns {
		c := &s.Columns[i]
		if (c.Primary && s.PKMode == "index") || c.Unique {
			out = append(out, c)
		}
	}
	return out
}

func buildIndexFromTable(t *Table, s *Schema, col *Column) (*HashIndex, error) {
	idx := newHashIndex(t.dir, s, col)
	colIdx := s.ColumnIndex(col.Name)
	err := t.Scan(func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		v, err := DecodeColumn(s, colIdx, raw)
		if err != nil {
			return err
		}
		if v == nil {
			return nil
		}
		key, err := keyBytesForColumn(col, v)
		if err != nil {
			return err
		}
		return idx.Insert(key, slot)
	})
	if err != nil {
		return nil, fmt.Errorf("build index %s.%s: %w", s.Name, col.Name, err)
	}
	return idx, nil
}

// SetIOUring enables or disables the Linux io_uring WAL fsync path. On
// platforms or kernels without io_uring support, WAL sync falls back to
// os.File.Sync transparently.
func (db *DB) SetIOUring(enabled bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.useIOUring = enabled
	for _, t := range db.tables {
		t.useIOUring.Store(enabled)
	}
}

// SetWALCompression enables or disables zlib compression of WAL row frames.
// Compressed frames are decoded transparently by recovery and apply paths.
func (db *DB) SetWALCompression(enabled bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.compressWAL = enabled
	for _, t := range db.tables {
		t.compressWAL.Store(enabled)
	}
}

// Close saves indexes and closes all table files (checkpointing WALs).
// SetAsyncWAL enables or disables background WAL fsync. When enabled with a
// positive interval, autocommit commits flush WAL frames and apply to .fdb
// immediately while a background ticker fsyncs each table WAL; up to interval
// of writes may be lost on power/OS failure (similar to MySQL
// innodb_flush_log_at_trx_commit=2 / Redis appendfsync everysec). Zero/negative
// interval restores per-commit fsync durability.
func (db *DB) SetAsyncWAL(interval time.Duration) {
	db.stopAsyncWAL()
	db.mu.Lock()
	if interval <= 0 {
		db.asyncWALEnabled = false
		for _, t := range db.tables {
			t.asyncWAL.Store(false)
		}
		db.mu.Unlock()
		return
	}
	db.asyncWALEnabled = true
	stop := make(chan struct{})
	db.asyncStop = stop
	for _, t := range db.tables {
		t.asyncWAL.Store(true)
	}
	db.asyncWG.Add(1)
	db.mu.Unlock()
	go func() {
		defer db.asyncWG.Done()
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				db.mu.RLock()
				tabs := make([]*Table, 0, len(db.tables))
				for _, t := range db.tables {
					tabs = append(tabs, t)
				}
				db.mu.RUnlock()
				for _, t := range tabs {
					_ = t.SyncWAL()
				}
			}
		}
	}()
}

func (db *DB) stopAsyncWAL() {
	db.mu.Lock()
	stop := db.asyncStop
	db.asyncStop = nil
	db.asyncWALEnabled = false
	db.mu.Unlock()
	if stop != nil {
		close(stop)
		db.asyncWG.Wait()
	}
}

const defaultDurabilityFlushInterval = 1 * time.Second

// SetStrictWALSync opts into a full F_FULLFSYNC (macOS) / fsync (Linux) on
// every commit instead of the default ordered-barrier mode on macOS.
func (db *DB) SetStrictWALSync(strict bool) {
	if db == nil || db.core == nil {
		return
	}
	db.core.orderedWALSync.Store(!strict && runtime.GOOS == "darwin")
	if strict {
		db.stopDurabilityFlusher()
	} else if runtime.GOOS == "darwin" {
		db.startDurabilityFlusher(defaultDurabilityFlushInterval)
	}
}

// startDurabilityFlusher periodically issues a full F_FULLFSYNC for all WALs,
// the GTID journal and the current binlog while commits use the cheap ordered
// barrier. This bounds power-loss exposure to one interval while keeping
// process-crash durability (the OS page cache survives a process crash).
func (db *DB) startDurabilityFlusher(interval time.Duration) {
	if db == nil || db.root != db || db.core == nil || interval <= 0 {
		return
	}
	if !db.core.orderedWALSync.Load() {
		return
	}
	db.mu.Lock()
	if db.core.durabilityStop != nil {
		db.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	db.core.durabilityStop = stop
	db.core.durabilityWG.Add(1)
	db.mu.Unlock()
	go func() {
		defer db.core.durabilityWG.Done()
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				db.flushDurability()
			}
		}
	}()
}

// SetDurabilityFlushInterval changes how often a full device sync backs the
// per-commit ordered WAL barrier (0 disables periodic full syncs).
func (db *DB) SetDurabilityFlushInterval(interval time.Duration) {
	db.stopDurabilityFlusher()
	if interval > 0 {
		db.startDurabilityFlusher(interval)
	}
}

func (db *DB) stopDurabilityFlusher() {
	if db == nil || db.core == nil {
		return
	}
	db.mu.Lock()
	stop := db.core.durabilityStop
	db.core.durabilityStop = nil
	db.mu.Unlock()
	if stop != nil {
		close(stop)
		db.core.durabilityWG.Wait()
	}
}

// durabilityFullSync performs the periodic device-cache-draining full sync.
// It is a variable so tests can verify the flusher coalesces many dirty files
// into a single full sync.
var durabilityFullSync = func(f *os.File) error { return f.Sync() }

// flushDurability backs the cheap per-commit ordered WAL barrier with a single
// full device sync. Previously every dirty table WAL plus the GTID journal and
// binlog were each F_FULLFSYNC'd serially (~20ms each on APFS), creating
// 40-100ms tail stalls every interval during write workloads. Instead, order
// each file in the device cache first, then issue one full sync that drains the
// device cache for all of them.
func (db *DB) flushDurability() {
	if db == nil || db.core == nil {
		return
	}
	db.core.durabilityMu.Lock()
	defer db.core.durabilityMu.Unlock()

	verSeq := db.core.versionFileSeq.Load()
	var binlogSize int64
	db.core.binlogMu.Lock()
	gtidBytes := db.core.gtidJournalBytes
	if db.core.binlogCurFile != "" {
		if st, err := os.Stat(filepath.Join(db.core.dir, db.core.binlogCurFile)); err == nil {
			binlogSize = st.Size()
		}
	}
	gtidDirty := gtidBytes != db.core.durabilityGTIDBytes
	binlogDirty := binlogSize != db.core.durabilityBinlogBytes
	db.core.binlogMu.Unlock()
	verDirty := verSeq != db.core.durabilityVersionSeq

	type durabilityWAL struct {
		t   *Table
		end int64
	}
	db.mu.RLock()
	tabs := make([]*Table, 0, len(db.tables))
	for _, t := range db.tables {
		tabs = append(tabs, t)
	}
	db.mu.RUnlock()
	pending := make([]durabilityWAL, 0, len(tabs))
	for _, t := range tabs {
		end := t.CurrentWALSize()
		if end <= 0 || !t.needsFullSync(end) {
			continue
		}
		if err := t.waitSyncedBytes(end, false); err != nil {
			continue
		}
		pending = append(pending, durabilityWAL{t: t, end: end})
	}
	if len(pending) == 0 && !gtidDirty && !binlogDirty && !verDirty {
		// Idle server: skip the periodic full device sync entirely.
		return
	}

	var fullCandidate *os.File
	var openedBinlog *os.File
	db.core.binlogMu.Lock()
	if gtidDirty && db.core.gtidJournal != nil {
		_ = syncOrdered(db.core.gtidJournal)
		fullCandidate = db.core.gtidJournal
	}
	if binlogDirty && db.core.binlogCurFile != "" {
		if f, err := os.OpenFile(filepath.Join(db.core.dir, db.core.binlogCurFile), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
			_ = syncOrdered(f)
			if fullCandidate == nil {
				fullCandidate = f
				openedBinlog = f
			} else {
				_ = f.Close()
			}
		}
	}
	db.core.binlogMu.Unlock()
	if verDirty {
		if vf := db.core.versionFile; vf != nil {
			_ = syncOrdered(vf)
		}
	}
	if fullCandidate == nil && (gtidDirty || binlogDirty || verDirty) {
		// No journal candidate to anchor the device sync; fall back to the
		// version file, then any WAL file.
		if vf := db.core.versionFile; vf != nil {
			fullCandidate = vf
		}
	}
	if fullCandidate == nil {
		for _, p := range pending {
			if p.t.walFile != nil {
				fullCandidate = p.t.walFile
				break
			}
		}
	}
	fullOK := false
	if fullCandidate != nil {
		fullOK = durabilityFullSync(fullCandidate) == nil
	}
	if openedBinlog != nil {
		_ = openedBinlog.Close()
	}
	if fullOK {
		for _, p := range pending {
			p.t.markFullSynced(p.end)
		}
		db.core.durabilityVersionSeq = verSeq
		db.core.binlogMu.Lock()
		db.core.durabilityGTIDBytes = gtidBytes
		db.core.durabilityBinlogBytes = binlogSize
		db.core.binlogMu.Unlock()
	}
}

func (db *DB) Close() error {
	if db.core != nil && (db.root == db || db.root == nil) {
		if db.groupRunningFlag() || db.core.currentGroupNode() != nil {
			_ = db.StopGroupReplication()
		}
	}
	db.stopDurabilityFlusher()
	db.stopAsyncWAL()
	db.stopBackgroundCheckpoint()
	if db.root == db {
		db.stopEventLoop()
		db.walSyncWG.Wait()
	}
	db.catMu.Lock()
	defer db.catMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.root == db && db.core != nil {
		db.core.binlogMu.Lock()
		db.core.closeGTIDJournalLocked(db.dir)
		db.core.binlogMu.Unlock()
	}
	var firstErr error
	if db.core != nil {
		if vf := db.core.versionFile; vf != nil {
			var buf [8]byte
			binaryLittleEndianPutUint64(buf[:], db.core.version)
			_, _ = vf.WriteAt(buf[:], 0)
			_ = vf.Sync()
			if db.root == db {
				_ = vf.Close()
				db.core.versionFile = nil
			}
		}
	}
	db.compactAllSecondaryIndexesLocked()
	db.secIdxMu.Lock()
	db.secIdx = map[string]map[string]*secondaryIndexCache{}
	db.secIdxMu.Unlock()
	db.closeAllCompositeIndexesLocked()
	for _, t := range db.tables {
		idxMap := db.indexes[t.Schema.Name]
		for _, idx := range idxMap {
			if err := idx.Save(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if err := t.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if db.core != nil && db.root == db && db.core.walGroup != nil {
		if err := db.core.walGroup.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		db.core.walGroup = nil
	}
	if db.root == db && db.core.flushGroup != nil {
		db.core.flushGroup.stopAll()
	}
	db.tables = map[string]*Table{}
	db.indexes = map[string]map[string]*HashIndex{}
	return firstErr
}

func binaryLittleEndianPutUint64(b []byte, v uint64) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
	b[4] = byte(v >> 32)
	b[5] = byte(v >> 40)
	b[6] = byte(v >> 48)
	b[7] = byte(v >> 56)
}

// Dir returns the database directory.
func (db *DB) Dir() string { return db.dir }

// versionSnapshot atomically reads the committed MVCC version.
func (db *DB) cacheStateVersion() uint64 {
	if db != nil && db.snapshotPinned {
		return db.pinnedVersion
	}
	return db.versionSnapshot()
}

func (db *DB) versionSnapshot() uint64 {
	db.core.versionMu.Lock()
	defer db.core.versionMu.Unlock()
	return db.core.version
}

// tableGenValue reads a table's query-cache generation under genMu.
func (db *DB) tableGenValue(table string) uint64 {
	db.core.genMu.RLock()
	defer db.core.genMu.RUnlock()
	return db.tableGen[table]
}

// TableNames returns the sorted list of table names in the catalog.
func (db *DB) TableNames() []string {
	db.mu.RLock()
	defer db.mu.RUnlock()
	names := make([]string, 0, len(db.cat.Tables)+len(db.tempTables))
	seen := map[string]bool{}
	for _, n := range db.tempTableNames() {
		names = append(names, n)
		seen[n] = true
	}
	for name := range db.cat.Tables {
		if !seen[name] {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// TableSchema returns a copy of the schema for a table.
func (db *DB) TableSchema(name string) (*Schema, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.tableSchemaLocked(name)
}

func (db *DB) tableSchemaLocked(name string) (*Schema, error) {
	s, ok := db.lookupSchemaLocked(name)
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", name)
	}
	cp := *s
	cp.Columns = append([]Column(nil), s.Columns...)
	cp.PrimaryColumns = append([]string(nil), s.PrimaryColumns...)
	cp.CheckSQL = append([]string(nil), s.CheckSQL...)
	if s.UniqueGroups != nil {
		cp.UniqueGroups = make([][]string, len(s.UniqueGroups))
		for i, g := range s.UniqueGroups {
			cp.UniqueGroups[i] = append([]string(nil), g...)
		}
	}
	cp.ForeignKeys = append([]ForeignKey(nil), s.ForeignKeys...)
	cp.BackfillRow = cloneBoolPtr(s.BackfillRow)
	cp.Indexes = append([]IndexMeta(nil), s.Indexes...)
	if s.Indexes != nil {
		for i := range cp.Indexes {
			cp.Indexes[i].Columns = append([]string(nil), s.Indexes[i].Columns...)
		}
	}
	return &cp, nil
}

func (db *DB) table(name string) (*Table, error) {
	t := db.tableOrNil(name)
	if t == nil {
		return nil, fmt.Errorf("table %q does not exist", name)
	}
	return t, nil
}

func (db *DB) createTableLocked(schema *Schema) error {
	if _, exists := db.cat.Tables[schema.Name]; exists {
		return fmt.Errorf("table %q already exists", schema.Name)
	}
	if err := CreateTableFile(db.dir, schema); err != nil {
		return err
	}
	t, err := openTableWithOptionsFull(db.dir, schema, db.core.historyDisabled, db.core.historyAuto, db.core.version)
	if err != nil {
		_ = os.Remove(filepath.Join(db.dir, schema.Name+".fdb"))
		return err
	}
	db.configureTableHistory(t)
	db.cat.Tables[schema.Name] = schema
	if err := writeCatalog(db.dir, db.cat); err != nil {
		delete(db.cat.Tables, schema.Name)
		_ = t.Close()
		_ = os.Remove(filepath.Join(db.dir, fileBase(schema.Name)+".fdb"))
		_ = os.Remove(filepath.Join(db.dir, fileBase(schema.Name)+".wal"))
		_ = os.Remove(filepath.Join(db.dir, fileBase(schema.Name)+".lock"))
		_ = os.Remove(filepath.Join(db.dir, fileBase(schema.Name)+".used"))
		_ = os.Remove(tableStatsPath(db.dir, schema.Name))
		return err
	}
	t.asyncWAL.Store(db.asyncWALEnabled)
	t.compressWAL.Store(db.compressWAL)
	t.useIOUring.Store(db.useIOUring)
	t.perfCore = db.core
	t.startFlusher()
	db.tables[schema.Name] = t
	idxMap := map[string]*HashIndex{}
	for _, col := range indexedColumns(schema) {
		idxMap[col.Name] = newHashIndex(db.dir, schema, col)
	}
	db.indexes[schema.Name] = idxMap
	return nil
}

func (db *DB) dropTableLocked(name string, ifExists bool) error {
	n := strings.ToLower(name)
	if _, ok := db.cat.Tables[n]; !ok {
		if ifExists {
			return nil
		}
		return fmt.Errorf("table %q does not exist", name)
	}
	if t, ok := db.tables[n]; ok {
		for _, idx := range db.indexes[n] {
			_ = os.Remove(idx.path)
		}
		db.dropCompositeIndexesLocked(n)
		if err := t.Close(); err != nil {
			return err
		}
		delete(db.tables, n)
		delete(db.indexes, n)
	}
	for _, ext := range []string{".fdb", ".wal", ".lock", ".hist", ".used", ".stats"} {
		if err := os.Remove(filepath.Join(db.dir, fileBase(n)+ext)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	delete(db.stats, n)
	db.forgetStatsKnown(n)
	if db.core != nil {
		db.core.statsGen.Add(1)
	}
	delete(db.cat.Tables, n)
	return writeCatalog(db.dir, db.cat)
}

const stmtCacheLimit = 2048

// ParseCached parses SQL and caches the immutable AST in a bounded cache.
func (db *DB) ParseCached(sql string) (*query.Statement, error) {
	ansi := db.ansiQuotes()
	noBackslash := db.noBackslashEscapes()
	pipes := db.pipesAsConcat()
	highNot := db.highNotPrecedence()
	ignoreSpace := db.sqlModeHas("IGNORE_SPACE")
	cacheKey := sql
	if ansi || noBackslash || pipes || highNot || ignoreSpace {
		modeTag := ""
		if ansi {
			modeTag += "ansi,"
		}
		if noBackslash {
			modeTag += "nobs,"
		}
		if pipes {
			modeTag += "pipes,"
		}
		if highNot {
			modeTag += "highnot,"
		}
		if ignoreSpace {
			modeTag += "ignspace,"
		}
		cacheKey = "\x00mode\x00" + modeTag + "\x00" + sql
	}
	db.core.stmtCacheMu.Lock()
	if st, ok := db.core.stmtCache[cacheKey]; ok {
		db.core.stmtCacheMu.Unlock()
		if st != nil && (st.Select != nil || (st.Explain != nil && st.Explain.Select != nil)) {
			db.markPlanCacheableStatement(st)
		}
		return st, nil
	}
	// Fast path for plain "EXPLAIN SELECT/WITH/VALUES ...": reuse the already
	// parsed inner query AST from the statement cache (heavywrite/benchmarks
	// execute the query first, then EXPLAIN the same SQL text).
	explainPrefix := -1
	if len(sql) > 7 && strings.EqualFold(sql[:7], "explain") && (sql[7] == ' ' || sql[7] == '\t' || sql[7] == '\n' || sql[7] == '\r') {
		explainPrefix = 7
	}
	if explainPrefix >= 0 {
		rest := strings.TrimSpace(sql[explainPrefix:])
		upper := strings.ToUpper(rest)
		if strings.HasPrefix(upper, "SELECT") || strings.HasPrefix(upper, "WITH") || strings.HasPrefix(upper, "VALUES") || strings.HasPrefix(rest, "(") {
			restKey := rest
			if ansi || noBackslash || pipes || highNot || ignoreSpace {
				modeTag := ""
				if ansi {
					modeTag += "ansi,"
				}
				if noBackslash {
					modeTag += "nobs,"
				}
				if pipes {
					modeTag += "pipes,"
				}
				if highNot {
					modeTag += "highnot,"
				}
				if ignoreSpace {
					modeTag += "ignspace,"
				}
				restKey = "\x00mode\x00" + modeTag + "\x00" + rest
			}
			if inner, ok := db.core.stmtCache[restKey]; ok && inner != nil && inner.Select != nil &&
				(inner.Kind == "select" || inner.Kind == "with_select" || inner.Kind == "values") {
				st := &query.Statement{Kind: "explain", Explain: &query.Explain{Select: inner.Select}}
				if len(db.core.stmtCacheOrder) >= stmtCacheLimit {
					old := db.core.stmtCacheOrder[0]
					delete(db.core.stmtCache, old)
					db.core.stmtCacheOrder = db.core.stmtCacheOrder[1:]
				}
				db.core.stmtCache[cacheKey] = st
				db.core.stmtCacheOrder = append(db.core.stmtCacheOrder, cacheKey)
				db.core.stmtCacheMu.Unlock()
				return st, nil
			}
		}
	}
	// Parse while holding the cache lock so concurrent sessions executing the
	// same SQL wait for the single parse instead of duplicating AST work.
	parseSQL := preprocessSQLForMode(sql, ansi, noBackslash)
	parseStart := time.Now()
	st, err := query.ParseWithOptions(parseSQL, query.ParseOptions{HighNotPrecedence: highNot, PipesAsConcat: pipes, IgnoreSpace: ignoreSpace})
	parseDur := time.Since(parseStart)
	if err != nil {
		db.core.stmtCacheMu.Unlock()
		db.recordPerfStage("stage/sql/parsing", parseDur, parseStart)
		return nil, err
	}
	foldStatementConstants(st)
	db.markPlanCacheableStatement(st)
	if db.core.stmtCache == nil {
		db.core.stmtCache = map[string]*query.Statement{}
	}
	if _, exists := db.core.stmtCache[cacheKey]; !exists {
		if len(db.core.stmtCacheOrder) >= stmtCacheLimit {
			old := db.core.stmtCacheOrder[0]
			delete(db.core.stmtCache, old)
			db.core.stmtCacheOrder = db.core.stmtCacheOrder[1:]
		}
		db.core.stmtCache[cacheKey] = st
		db.core.stmtCacheOrder = append(db.core.stmtCacheOrder, cacheKey)
	}
	db.core.stmtCacheMu.Unlock()
	db.recordPerfStage("stage/sql/parsing", parseDur, parseStart)
	return st, nil
}

// ExecStatement executes an already-parsed statement without reparsing.
func (db *DB) ExecStatement(st *query.Statement, sql string, params ...any) (Result, error) {
	start := time.Now()
	var dur time.Duration
	res, err := db.execStmtAt(st, sql, params, start, &dur)
	db.recordPerfStatement(st, sql, 0, res.RowsAffected, err, dur, start)
	return res, err
}

// QueryStatement executes an already-parsed query/admin statement without reparsing.
func (db *DB) QueryStatement(st *query.Statement, sql string, params ...any) (*ResultSet, error) {
	start := time.Now()
	rs, err := db.queryStmt(st, sql, params)
	rows := int64(0)
	if rs != nil {
		rows = int64(len(rs.Rows))
	}
	db.recordPerfStatement(st, sql, rows, 0, err, time.Since(start), start)
	return rs, err
}

// QueryStatementContext is QueryStatement with cancellation/deadline support.
func (db *DB) QueryStatementContext(ctx context.Context, st *query.Statement, sql string, params ...any) (*ResultSet, error) {
	start := time.Now()
	if ctx == nil {
		ctx = context.Background()
	}
	rs, err := db.queryStmtCtx(ctx, st, sql, params)
	rows := int64(0)
	if rs != nil {
		rows = int64(len(rs.Rows))
	}
	db.recordPerfStatement(st, sql, rows, 0, err, time.Since(start), start)
	return rs, err
}

// ---- WP-1 pooled buffer helpers (T07/T15a) ----

type byteBuf struct {
	b []byte
}

type anySliceBuf struct {
	s []any
}

var (
	fallbackRowBufPool      sync.Pool
	fallbackCommitBufPool   sync.Pool
	fallbackDecodeSlicePool sync.Pool
)

func poolGetBuf(p *sync.Pool, n int) *byteBuf {
	if v := p.Get(); v != nil {
		bb := v.(*byteBuf)
		if cap(bb.b) < n {
			bb.b = make([]byte, n)
		} else {
			bb.b = bb.b[:n]
		}
		return bb
	}
	return &byteBuf{b: make([]byte, n)}
}

func poolPutBuf(p *sync.Pool, bb *byteBuf) {
	if bb == nil {
		return
	}
	if cap(bb.b) > 1<<20 {
		bb.b = nil
	}
	bb.b = bb.b[:0]
	p.Put(bb)
}

func (t *Table) rowBufPool() *sync.Pool {
	if t != nil && t.perfCore != nil {
		return &t.perfCore.rowBufPool
	}
	return &fallbackRowBufPool
}

func (t *Table) commitBufPool() *sync.Pool {
	if t != nil && t.perfCore != nil {
		return &t.perfCore.commitBufPool
	}
	return &fallbackCommitBufPool
}

func (t *Table) getRowBuf(n int) *byteBuf {
	return poolGetBuf(t.rowBufPool(), n)
}

func (t *Table) putRowBuf(bb *byteBuf) {
	poolPutBuf(t.rowBufPool(), bb)
}

func (t *Table) getCommitBuf(n int) *byteBuf {
	return poolGetBuf(t.commitBufPool(), n)
}

func (t *Table) putCommitBuf(bb *byteBuf) {
	poolPutBuf(t.commitBufPool(), bb)
}

func getDecodeSlice(p *sync.Pool, n int) *anySliceBuf {
	if v := p.Get(); v != nil {
		ab := v.(*anySliceBuf)
		if cap(ab.s) < n {
			ab.s = make([]any, n)
		} else {
			ab.s = ab.s[:n]
			for i := range ab.s {
				ab.s[i] = nil
			}
		}
		return ab
	}
	return &anySliceBuf{s: make([]any, n)}
}

func putDecodeSlice(p *sync.Pool, ab *anySliceBuf) {
	if ab == nil {
		return
	}
	if cap(ab.s) > 1024 {
		ab.s = nil
	}
	for i := range ab.s {
		ab.s[i] = nil
	}
	ab.s = ab.s[:0]
	p.Put(ab)
}

func (t *Table) decodeSlicePool() *sync.Pool {
	if t != nil && t.perfCore != nil {
		return &t.perfCore.decodeSlicePool
	}
	return &fallbackDecodeSlicePool
}
