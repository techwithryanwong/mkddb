package protocol

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Request is the typed result of strictly parsing one command document.
type Request struct {
	Command  string
	DB       string
	Envelope CommandEnvelope
	// Args is the validated command document forwarded to the Engine with the
	// protocol-level $db field removed. Document sequences are merged into it.
	Args core.Document

	Find             *FindRequest
	Insert           *InsertRequest
	Update           *UpdateRequest
	Delete           *DeleteRequest
	FindAndModify    *FindAndModifyRequest
	GetMore          *GetMoreRequest
	KillCursors      *KillCursorsRequest
	Count            *CountRequest
	Distinct         *DistinctRequest
	Aggregate        *AggregateRequest
	CreateIndexes    *CreateIndexesRequest
	DropIndexes      *DropIndexesRequest
	ListIndexes      *ListIndexesRequest
	ListCollections  *ListCollectionsRequest
	ListDatabases    *ListDatabasesRequest
	Drop             *DropRequest
	Create           *CreateRequest
	CollMod          *CollModRequest
	RenameCollection *RenameCollectionRequest
	BulkWrite        *BulkWriteRequest
	Hello            *HelloRequest
	Ping             *PingRequest
	BuildInfo        *BuildInfoRequest
	ServerStatus     *ServerStatusRequest
	GetParameter     *GetParameterRequest
	EndSessions      *EndSessionsRequest
	RefreshSessions  *RefreshSessionsRequest
	SaslStart        *SaslStartRequest
	SaslContinue     *SaslContinueRequest
	SaslMechs        *SaslSupportedMechsRequest
	Transaction      *TransactionRequest

	CreateUser *CreateUserRequest
	UpdateUser *UpdateUserRequest
	DropUser   *DropUserRequest
	UsersInfo  *UsersInfoRequest
	GrantRoles *GrantRolesRequest

	// Causal consistency token supplied on the request envelope.
	ClusterTime    uint64
	HasClusterTime bool
}

// Dispatcher owns command routing over an Engine and local protocol services.
type Dispatcher struct {
	Engine   Engine
	Cursors  *CursorRegistry
	Sessions *SessionManager
	Hello    *HelloConfig
	// LookupSCRAM supplies credentials for SCRAM-SHA-256 SASL commands.
	LookupSCRAM SCRAMLookup
	// ServerStatusExtra can add deployment-specific serverStatus fields.
	ServerStatusExtra map[string]core.Value
	// Security configures user administration, RBAC/ABAC and audit hooks.
	Security *SecurityConfig

	causalMu    sync.Mutex
	clusterTime uint64
	causalWait  func(ctx context.Context, target uint64) error

	authMu sync.Mutex
	auth   map[*Session]*saslConversation

	topoMu   sync.Mutex
	topoDoc  core.Document
	topoWait chan struct{}

	started time.Time
}

type saslConversation struct {
	server       *ScramServer
	mechanism    Mechanism
	conversation int64
}

// NewDispatcher creates a Dispatcher. Optional arguments configure cursors and
// sessions; nil registries are created lazily for cursor commands.
func NewDispatcher(engine Engine, opts ...DispatcherOption) *Dispatcher {
	d := &Dispatcher{Engine: engine, auth: make(map[*Session]*saslConversation), started: time.Now()}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	return d
}

// DispatcherOption configures a Dispatcher.
type DispatcherOption func(*Dispatcher)

func WithCursors(r *CursorRegistry) DispatcherOption  { return func(d *Dispatcher) { d.Cursors = r } }
func WithSessions(s *SessionManager) DispatcherOption { return func(d *Dispatcher) { d.Sessions = s } }
func WithHello(cfg *HelloConfig) DispatcherOption     { return func(d *Dispatcher) { d.Hello = cfg } }
func WithSCRAMLookup(lookup SCRAMLookup) DispatcherOption {
	return func(d *Dispatcher) { d.LookupSCRAM = lookup }
}

// WithSecurity wires protocol authentication/user administration, RBAC/ABAC
// and audit hooks.
func WithSecurity(cfg SecurityConfig) DispatcherOption {
	return func(d *Dispatcher) {
		c := cfg
		d.Security = &c
	}
}

// WithCausalWait supplies a hook that blocks until the node's cluster time
// reaches target (for readConcern.afterClusterTime).
func WithCausalWait(fn func(ctx context.Context, target uint64) error) DispatcherOption {
	return func(d *Dispatcher) { d.causalWait = fn }
}

// Command table. Keys are lower-case wire names; values are canonical names.
var commandTable = map[string]string{
	"hello": "hello", "ismaster": "isMaster", "ping": "ping",
	"buildinfo": "buildInfo", "getparameter": "getParameter", "serverstatus": "serverStatus",
	"saslstart": "saslStart", "saslcontinue": "saslContinue", "saslsupportedmechs": "saslSupportedMechs",
	"find": "find", "insert": "insert", "update": "update", "delete": "delete",
	"findandmodify": "findAndModify", "getmore": "getMore", "killcursors": "killCursors",
	"count": "count", "distinct": "distinct", "aggregate": "aggregate",
	"createindexes": "createIndexes", "dropindexes": "dropIndexes", "listindexes": "listIndexes",
	"listcollections": "listCollections", "listdatabases": "listDatabases",
	"drop": "drop", "create": "create", "collmod": "collMod", "dropdatabase": "dropDatabase",
	"collstats": "collStats", "dbstats": "dbStats",
	"renamecollection": "renameCollection", "bulkwrite": "bulkWrite",
	"endsessions": "endSessions", "refreshsessions": "refreshSessions",
	"committransaction": "commitTransaction", "aborttransaction": "abortTransaction",
	"starttransaction": "startTransaction",
	// User/role administration commands (M12-16).
	"createuser": "createUser", "updateuser": "updateUser", "dropuser": "dropUser",
	"usersinfo":  "usersInfo",
	"grantroles": "grantRoles", "grantrolestouser": "grantRoles",
	"revokeroles": "revokeRoles", "revokerolesfromuser": "revokeRoles",
	// Replica-set administration commands are routed to the server Engine
	// (M8-08) which delegates them to the replica-set runtime.
	"replsetinitiate": "replSetInitiate", "replsetreconfig": "replSetReconfig",
	"replsetgetstatus": "replSetGetStatus", "replsetstepdown": "replSetStepDown",
	"replsetsyncfrom": "replSetSyncFrom", "replsetgetconfig": "replSetGetConfig",
	// Sharded-cluster administration and router/config-group commands (M9-06)
	// are free-form admin commands routed to the server Engine.
	"shardcollection": "shardCollection", "addshard": "addShard", "listshards": "listShards",
	"clustergetconfig": "clusterGetConfig", "clusterapplyconfig": "clusterApplyConfig",
}

func isReplicaAdminCommand(canonical string) bool {
	switch canonical {
	case "replSetInitiate", "replSetReconfig", "replSetGetStatus",
		"replSetStepDown", "replSetSyncFrom", "replSetGetConfig",
		"shardCollection", "addShard", "listShards",
		"clusterGetConfig", "clusterApplyConfig":
		return true
	}
	return false
}

var envelopeKeys = map[string]bool{
	"$db": true, "lsid": true, "txnNumber": true, "autocommit": true,
	"startTransaction": true, "readConcern": true, "writeConcern": true,
	"maxTimeMS": true, "comment": true, "$readPreference": true,
	"apiVersion": true, "apiStrict": true, "apiDeprecationErrors": true,
	"clusterTime": true, "$clusterTime": true, "$audit": true,
	"databaseVersion": true, "shardVersion": true, "$configServerState": true,
	"$oplogQueryData": true, "$replData": true, "$queryOptions": true,
	"mayBypassWriteBlocking": true, "signature": true, "txnRetryCounter": true,
}

func isEnvelopeKey(k string) bool { return envelopeKeys[k] }

func decodeSessionIDValue(v core.Value) (SessionID, error) {
	if v.Kind != core.KindBinary {
		return SessionID{}, typeErr("lsid.id", "binData", v)
	}
	if v.Subtype != 4 {
		return SessionID{}, badValuef("lsid.id must be a UUID binary subtype 4")
	}
	if len(v.Bytes) != 16 {
		return SessionID{}, badValuef("lsid.id must be 16 bytes, got %d", len(v.Bytes))
	}
	var id SessionID
	copy(id[:], v.Bytes)
	if err := ValidateSessionID(id); err != nil {
		return SessionID{}, badValuef("invalid lsid.id: %v", err)
	}
	return id, nil
}

func parseEnvelopeReadConcern(v core.Value) (*ReadConcern, error) {
	d, err := wantDoc("readConcern", v)
	if err != nil {
		return nil, err
	}
	rc := &ReadConcern{}
	for _, f := range d {
		switch f.Key {
		case "level":
			s, err := wantString("readConcern.level", f.Value)
			if err != nil {
				return nil, err
			}
			switch s {
			case "local", "majority", "snapshot", "linearizable", "available":
			default:
				return nil, badValuef("readConcern level %q is not supported", s)
			}
			rc.Level = s
		case "afterClusterTime":
			var n int64
			var err error
			if f.Value.Kind == core.KindTimestamp {
				n = int64(f.Value.Timestamp)
			} else {
				n, err = wantNonNegativeInt64("readConcern.afterClusterTime", f.Value)
			}
			if err != nil || n < 0 {
				if err == nil {
					err = badValuef("BSON field 'readConcern.afterClusterTime' must be non-negative")
				}
				return nil, err
			}
			u := uint64(n)
			rc.AfterClusterTime = &u
		case "provenance":
			s, err := wantString("readConcern.provenance", f.Value)
			if err != nil {
				return nil, err
			}
			rc.Provenance = s
		default:
			return nil, badValuef("BSON field 'readConcern.%s' is an unknown field", f.Key)
		}
	}
	if len(d) == 0 {
		return nil, badValuef("readConcern must not be empty")
	}
	return rc, nil
}

func parseEnvelopeWriteConcern(v core.Value) (*WriteConcern, error) {
	d, err := wantDoc("writeConcern", v)
	if err != nil {
		return nil, err
	}
	if len(d) == 0 {
		return nil, badValuef("writeConcern must not be empty")
	}
	wc := &WriteConcern{}
	seen := map[string]bool{}
	for _, f := range d {
		if seen[f.Key] {
			return nil, badValuef("duplicate field 'writeConcern.%s'", f.Key)
		}
		seen[f.Key] = true
		switch f.Key {
		case "w":
			switch f.Value.Kind {
			case core.KindString:
				if f.Value.Str == "" {
					return nil, badValuef("writeConcern.w must not be empty")
				}
				if f.Value.Str == "majority" {
					wc.WMajority = true
				} else {
					wc.WTag = f.Value.Str
				}
			case core.KindInt32, core.KindInt64, core.KindDouble:
				n, err := wantInt64("writeConcern.w", f.Value)
				if err != nil {
					return nil, err
				}
				if n < 0 {
					return nil, badValuef("writeConcern.w must be non-negative")
				}
				w := int(n)
				wc.W = &w
			default:
				return nil, typeErr("writeConcern.w", "number or string", f.Value)
			}
		case "j":
			b, err := wantBool("writeConcern.j", f.Value)
			if err != nil {
				return nil, err
			}
			wc.J = &b
		case "fsync":
			b, err := wantBool("writeConcern.fsync", f.Value)
			if err != nil {
				return nil, err
			}
			wc.FSync = &b
		case "wtimeout":
			n, err := wantNonNegativeInt64("writeConcern.wtimeout", f.Value)
			if err != nil {
				return nil, err
			}
			wc.WTimeout = &n
		default:
			return nil, badValuef("BSON field 'writeConcern.%s' is an unknown field", f.Key)
		}
	}
	if wc.J != nil && wc.FSync != nil && *wc.J && *wc.FSync {
		return nil, badValuef("writeConcern cannot specify both j:true and fsync:true")
	}
	if wc.WTag != "" && wc.WMajority {
		return nil, badValuef("writeConcern.w cannot be both majority and a tag")
	}
	return wc, nil
}

func parseReadPreference(v core.Value) (*ReadPreference, error) {
	d, err := wantDoc("$readPreference", v)
	if err != nil {
		return nil, err
	}
	rp := &ReadPreference{}
	for _, f := range d {
		switch f.Key {
		case "mode":
			s, err := wantString("$readPreference.mode", f.Value)
			if err != nil {
				return nil, err
			}
			switch s {
			case "primary", "primaryPreferred", "secondary", "secondaryPreferred", "nearest":
			default:
				return nil, badValuef("$readPreference mode %q is not supported", s)
			}
			rp.Mode = s
		case "tags":
			tags, err := parseDocList("$readPreference.tags", f.Value, 100)
			if err != nil {
				return nil, err
			}
			rp.Tags = tags
		case "maxStalenessSeconds":
			if n, err := wantInt64("$readPreference.maxStalenessSeconds", f.Value); err != nil {
				return nil, err
			} else if n < -1 {
				return nil, badValuef("$readPreference.maxStalenessSeconds must be >= -1")
			}
		case "hedged":
			if _, err := wantDoc("$readPreference.hedged", f.Value); err != nil {
				return nil, err
			}
		default:
			return nil, badValuef("BSON field '$readPreference.%s' is an unknown field", f.Key)
		}
	}
	if rp.Mode == "" {
		return nil, badValuef("$readPreference requires mode")
	}
	return rp, nil
}

func parseEnvelope(doc core.Document, dbArg string) (CommandEnvelope, error) {
	env := CommandEnvelope{DB: dbArg}
	seen := map[string]bool{}
	for i, f := range doc {
		if i == 0 {
			continue // command name field
		}
		if !isEnvelopeKey(f.Key) {
			continue
		}
		if seen[f.Key] {
			return env, badValuef("duplicate envelope field %q", f.Key)
		}
		seen[f.Key] = true
		switch f.Key {
		case "$db":
			s, err := wantNonEmptyString("$db", f.Value)
			if err != nil {
				return env, err
			}
			if err := core.ValidateDatabaseName(s); err != nil {
				return env, badValuef("invalid $db: %v", err)
			}
			env.DB = s
		case "lsid":
			d, err := wantDoc("lsid", f.Value)
			if err != nil {
				return env, err
			}
			if len(d) != 1 || d[0].Key != "id" {
				return env, badValuef("lsid must contain only an 'id' field")
			}
			id, err := decodeSessionIDValue(d[0].Value)
			if err != nil {
				return env, err
			}
			env.SessionID, env.HasSession = id, true
		case "txnNumber":
			n, err := wantNonNegativeInt64("txnNumber", f.Value)
			if err != nil {
				return env, err
			}
			env.TxnNumber, env.HasTxnNumber = uint64(n), true
		case "autocommit":
			b, err := wantBool("autocommit", f.Value)
			if err != nil {
				return env, err
			}
			env.Autocommit = &b
		case "startTransaction":
			b, err := wantBool("startTransaction", f.Value)
			if err != nil {
				return env, err
			}
			env.StartTransaction = &b
		case "readConcern":
			rc, err := parseEnvelopeReadConcern(f.Value)
			if err != nil {
				return env, err
			}
			env.ReadConcern = rc
		case "writeConcern":
			wc, err := parseEnvelopeWriteConcern(f.Value)
			if err != nil {
				return env, err
			}
			env.WriteConcern = wc
		case "maxTimeMS":
			n, err := wantNonNegativeInt64("maxTimeMS", f.Value)
			if err != nil {
				return env, err
			}
			env.MaxTimeMS = &n
		case "comment":
			env.Comment, env.HasComment = f.Value, true
		case "$readPreference":
			rp, err := parseReadPreference(f.Value)
			if err != nil {
				return env, err
			}
			env.ReadPreference = rp
		case "apiVersion":
			s, err := wantNonEmptyString("apiVersion", f.Value)
			if err != nil {
				return env, err
			}
			env.APIVersion = s
		case "apiStrict":
			b, err := wantBool("apiStrict", f.Value)
			if err != nil {
				return env, err
			}
			env.APIStrict = b
		case "apiDeprecationErrors":
			b, err := wantBool("apiDeprecationErrors", f.Value)
			if err != nil {
				return env, err
			}
			env.APIDeprecation = b
		case "clusterTime":
			if f.Value.Kind != core.KindTimestamp && f.Value.Kind != core.KindDateTime && f.Value.Kind != core.KindInt64 {
				return env, typeErr("clusterTime", "timestamp", f.Value)
			}
		case "$clusterTime":
			cv, err := wantDoc("$clusterTime", f.Value)
			if err != nil {
				return env, err
			}
			for _, cf := range cv {
				switch cf.Key {
				case "clusterTime":
					if cf.Value.Kind != core.KindTimestamp && cf.Value.Kind != core.KindDateTime && cf.Value.Kind != core.KindInt64 {
						return env, typeErr("$clusterTime.clusterTime", "timestamp", cf.Value)
					}
				case "signature":
					if _, err := wantDoc("$clusterTime.signature", cf.Value); err != nil {
						return env, err
					}
				default:
					return env, badValuef("BSON field '$clusterTime.%s' is an unknown field", cf.Key)
				}
			}
		default:
			// Remaining envelope fields are accepted transport/session hints;
			// they do not affect command parsing in M5.
		}
	}
	if env.HasTxnNumber && !env.HasSession {
		return env, badValuef("txnNumber requires lsid")
	}
	if env.StartTransaction != nil && *env.StartTransaction {
		if !env.HasTxnNumber || !env.HasSession {
			return env, badValuef("startTransaction requires lsid and txnNumber")
		}
		if env.Autocommit == nil || *env.Autocommit {
			return env, badValuef("startTransaction requires autocommit:false")
		}
	}
	if env.APIStrict && env.APIVersion == "" {
		return env, badValuef("apiStrict requires apiVersion")
	}
	if env.APIDeprecation && env.APIVersion == "" {
		return env, badValuef("apiDeprecationErrors requires apiVersion")
	}
	if env.APIVersion != "" && env.APIVersion != "1" {
		return env, badValuef("unsupported apiVersion %q", env.APIVersion)
	}
	return env, nil
}

// Parse validates a command document and returns the typed Request.
func (d *Dispatcher) Parse(dbArg string, doc core.Document) (*Request, error) {
	if len(doc) == 0 {
		return nil, parseErr("command document must not be empty")
	}
	rawName := doc[0].Key
	if rawName == "" || strings.ContainsRune(rawName, '\x00') {
		return nil, parseErr("invalid command name")
	}
	canonical, ok := commandTable[strings.ToLower(rawName)]
	if !ok {
		return nil, NewCodeError(CodeCommandNotFound, fmt.Sprintf("no such command: '%s'", rawName))
	}
	env, err := parseEnvelope(doc, dbArg)
	if err != nil {
		return nil, err
	}
	clusterTime, hasClusterTime := extractClusterTime(doc)
	if isReplicaAdminCommand(canonical) {
		// Replica admin commands carry free-form configuration documents; they
		// are validated by the replica-set Engine rather than the wire parser.
		req := &Request{Command: canonical, DB: env.DB, Envelope: env, ClusterTime: clusterTime, HasClusterTime: hasClusterTime}
		for _, f := range doc {
			if f.Key == "$db" {
				continue
			}
			req.Args = append(req.Args, f)
		}
		return req, nil
	}
	r, err := newArgReader(canonical, doc)
	if err != nil {
		return nil, err
	}
	req := &Request{Command: canonical, DB: env.DB, Envelope: env, ClusterTime: clusterTime, HasClusterTime: hasClusterTime}
	// The reader's command key uses canonical name; aliases (isMaster/isismaster)
	// are accepted by normalizing the first field into the reader.
	if canonical != rawName {
		if v, ok := r.values[rawName]; ok {
			delete(r.values, rawName)
			if _, exists := r.values[canonical]; !exists {
				r.values[canonical] = v
			}
		}
	}
	if canonical == "hello" || canonical == "isMaster" {
		for _, k := range []string{"hello", "isMaster", "ismaster"} {
			delete(r.values, k)
		}
		r.values["hello"] = doc[0].Value
	}
	switch canonical {
	case "hello", "isMaster":
		hr, err := parseHelloRequest(r, "hello")
		if err != nil {
			return nil, err
		}
		if canonical == "isMaster" {
			hr.Legacy = true
		}
		req.Hello = hr
	case "ping":
		v, err := parsePingRequest(r)
		if err != nil {
			return nil, err
		}
		req.Ping = v
	case "buildInfo":
		v, err := parseBuildInfoRequest(r)
		if err != nil {
			return nil, err
		}
		req.BuildInfo = v
	case "serverStatus":
		v, err := parseServerStatusRequest(r)
		if err != nil {
			return nil, err
		}
		req.ServerStatus = v
	case "getParameter":
		v, err := parseGetParameterRequest(r)
		if err != nil {
			return nil, err
		}
		req.GetParameter = v
	case "endSessions":
		v, err := parseEndSessionsRequest(r, "endSessions")
		if err != nil {
			return nil, err
		}
		req.EndSessions = v
	case "refreshSessions":
		v, err := parseRefreshSessionsRequest(r)
		if err != nil {
			return nil, err
		}
		req.RefreshSessions = v
	case "saslStart":
		v, err := parseSaslStartRequest(r)
		if err != nil {
			return nil, err
		}
		req.SaslStart = v
	case "saslContinue":
		v, err := parseSaslContinueRequest(r)
		if err != nil {
			return nil, err
		}
		req.SaslContinue = v
	case "saslSupportedMechs":
		v, err := parseSaslSupportedMechsRequest(r)
		if err != nil {
			return nil, err
		}
		req.SaslMechs = v
	case "find":
		v, err := parseFindRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.Find = v
	case "insert":
		v, err := parseInsertRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.Insert = v
	case "update":
		v, err := parseUpdateRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.Update = v
	case "delete":
		v, err := parseDeleteRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.Delete = v
	case "findAndModify":
		v, err := parseFindAndModifyRequest(r, "findAndModify", &env)
		if err != nil {
			return nil, err
		}
		req.FindAndModify = v
	case "getMore":
		v, err := parseGetMoreRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.GetMore = v
	case "killCursors":
		v, err := parseKillCursorsRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.KillCursors = v
	case "count":
		v, err := parseCountRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.Count = v
	case "distinct":
		v, err := parseDistinctRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.Distinct = v
	case "aggregate":
		v, err := parseAggregateRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.Aggregate = v
	case "createIndexes":
		v, err := parseCreateIndexesRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.CreateIndexes = v
	case "dropIndexes":
		v, err := parseDropIndexesRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.DropIndexes = v
	case "listIndexes":
		v, err := parseListIndexesRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.ListIndexes = v
	case "listCollections":
		v, err := parseListCollectionsRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.ListCollections = v
	case "listDatabases":
		v, err := parseListDatabasesRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.ListDatabases = v
	case "drop":
		v, err := parseDropRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.Drop = v
	case "collStats", "dbStats":
		if _, err := parseCollStatsRequest(r, canonical); err != nil {
			return nil, err
		}
	case "create":
		v, err := parseCreateRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.Create = v
	case "collMod":
		v, err := parseCollModRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.CollMod = v
	case "renameCollection":
		v, err := parseRenameCollectionRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.RenameCollection = v
	case "bulkWrite":
		v, err := parseBulkWriteRequest(r, &env)
		if err != nil {
			return nil, err
		}
		req.BulkWrite = v
	case "commitTransaction", "abortTransaction", "startTransaction":
		v, err := parseTransactionRequest(r, canonical, &env)
		if err != nil {
			return nil, err
		}
		req.Transaction = v
	case "createUser":
		v, err := parseCreateUserRequest(r, canonical, &env)
		if err != nil {
			return nil, err
		}
		req.CreateUser = v
	case "updateUser":
		v, err := parseUpdateUserRequest(r, canonical, &env)
		if err != nil {
			return nil, err
		}
		req.UpdateUser = v
	case "dropUser":
		v, err := parseDropUserRequest(r, canonical, &env)
		if err != nil {
			return nil, err
		}
		req.DropUser = v
	case "usersInfo":
		v, err := parseUsersInfoRequest(r, canonical, &env)
		if err != nil {
			return nil, err
		}
		req.UsersInfo = v
	case "grantRoles":
		v, err := parseGrantRolesRequest(r, canonical, &env, false)
		if err != nil {
			return nil, err
		}
		req.GrantRoles = v
	case "revokeRoles":
		v, err := parseGrantRolesRequest(r, canonical, &env, true)
		if err != nil {
			return nil, err
		}
		req.GrantRoles = v
	default:
		return nil, NewCodeError(CodeCommandNotFound, fmt.Sprintf("no such command: '%s'", rawName))
	}
	// Forwarded args: preserve the original command field name/value and all
	// validated fields, stripping only $db (passed separately to the Engine).
	for _, f := range doc {
		if f.Key == "$db" {
			continue
		}
		req.Args = append(req.Args, f)
	}
	return req, nil
}

func (d *Dispatcher) ensureCursors() *CursorRegistry {
	if d.Cursors == nil {
		d.Cursors = NewCursorRegistry(DefaultCursorConfig())
	}
	return d.Cursors
}

func (d *Dispatcher) ensureSessions() *SessionManager {
	if d.Sessions == nil {
		d.Sessions = NewSessionManager(30 * time.Minute)
	}
	return d.Sessions
}

func isWriteCommand(cmd string) bool {
	switch cmd {
	case "insert", "update", "delete", "findAndModify", "bulkWrite":
		return true
	}
	return false
}

func isLocalCommand(cmd string) bool {
	switch cmd {
	case "hello", "isMaster", "ping", "buildInfo", "getParameter", "serverStatus",
		"saslStart", "saslContinue", "saslSupportedMechs", "endSessions", "refreshSessions",
		"getMore", "killCursors",
		"createUser", "updateUser", "dropUser", "usersInfo", "grantRoles", "revokeRoles":
		return true
	}
	return false
}

// HandleCommand parses and executes one command document. Local protocol
// commands are handled without touching the Engine; data-plane/admin commands
// are strictly validated then forwarded to Engine.RunCommand.
func (d *Dispatcher) HandleCommand(ctx context.Context, sess *Session, db, cmd string, doc core.Document) (core.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if d == nil {
		return nil, core.Newf(core.KindInternal, "nil dispatcher")
	}
	req, err := d.Parse(db, doc)
	if err != nil {
		return nil, err
	}
	explicitAudit := false
	if v, ok := codec.Get(doc, "$audit"); ok && v.Kind == core.KindBool && v.Bool {
		explicitAudit = true
	}
	if req.DB == "" && isLocalCommand(req.Command) == false {
		return nil, badValuef("$db is required")
	}
	// Resolve logical session and retryable-write dedup.
	engineSess := sess
	var managed *LogicalSession
	var retryTxn uint64
	var cachedReply []byte
	hasCachedReply := false
	if req.Envelope.HasSession {
		if engineSess == nil {
			engineSess = &Session{ID: req.Envelope.SessionID}
		}
		if d.Sessions != nil || isWriteCommand(req.Command) {
			sm := d.ensureSessions()
			managed, err = sm.GetOrCreate(req.Envelope.SessionID)
			if err != nil {
				return nil, err
			}
			if engineSess.ID.IsZero() {
				engineSess.ID = req.Envelope.SessionID
			}
			if isWriteCommand(req.Command) && req.Envelope.HasTxnNumber && req.Envelope.TxnNumber > 0 {
				isRetry, err := sm.CheckTxnNumber(managed, req.Envelope.TxnNumber)
				if err != nil {
					return nil, err
				}
				if isRetry {
					if cached, ok := sm.GetCachedReply(managed, req.Envelope.TxnNumber); ok {
						cachedReply = cached
						hasCachedReply = true
					}
				}
				retryTxn = req.Envelope.TxnNumber
			}
		}
	}
	// Causal consistency and concern propagation into the session state.
	if req.HasClusterTime {
		d.observeClusterTime(req.ClusterTime)
		if managed != nil {
			managed.AdvanceClusterTime(req.ClusterTime)
		}
		if engineSess != nil {
			SetSessionClusterTimes(engineSess, req.ClusterTime, 0)
		}
	}
	if req.Envelope.ReadConcern != nil || req.Envelope.WriteConcern != nil {
		SetSessionConcerns(engineSess, req.Envelope.ReadConcern, req.Envelope.WriteConcern)
		if managed != nil {
			managed.SetConcerns(req.Envelope.ReadConcern, req.Envelope.WriteConcern)
		}
	}
	if rc := req.Envelope.ReadConcern; rc != nil && rc.AfterClusterTime != nil {
		if err := d.waitAfterClusterTime(ctx, *rc.AfterClusterTime, managed); err != nil {
			d.auditCommand(engineSess, req, nil, err, explicitAudit)
			return nil, err
		}
	}
	if err := d.authorizeCommand(engineSess, req); err != nil {
		d.auditCommand(engineSess, req, nil, err, explicitAudit)
		return nil, err
	}
	if hasCachedReply {
		reply, derr := codec.DecodeBSON(cachedReply)
		if derr != nil {
			return nil, core.Wrap(core.KindCorrupt, derr, "cached retryable reply is corrupt")
		}
		return reply, nil
	}
	if isLocalCommand(req.Command) {
		reply, err := d.handleLocal(ctx, engineSess, req)
		if err != nil {
			d.auditCommand(engineSess, req, nil, err, explicitAudit)
			return nil, err
		}
		reply = d.finishCausalReply(engineSess, managed, req, reply)
		d.auditCommand(engineSess, req, reply, nil, explicitAudit)
		return reply, nil
	}
	if d.Engine == nil {
		err := core.Newf(core.KindInternal, "command engine is not configured")
		d.auditCommand(engineSess, req, nil, err, explicitAudit)
		return nil, err
	}
	wireArgs, err := encodeWireDoc(req.Args)
	if err != nil {
		return nil, err
	}
	replyBytes, err := d.Engine.RunCommand(ctx, engineSess, req.DB, req.Command, wireArgs)
	if err != nil {
		d.auditCommand(engineSess, req, nil, err, explicitAudit)
		return nil, err
	}
	reply, err := codec.DecodeBSON(replyBytes)
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "engine returned malformed BSON reply")
	}
	if _, ok := codec.Get(reply, "ok"); !ok {
		reply = append(core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, reply...)
	}
	reply = d.finishCausalReply(engineSess, managed, req, reply)
	d.auditCommand(engineSess, req, reply, nil, explicitAudit)
	if managed != nil && retryTxn > 0 {
		if encoded, err := codec.EncodeBSON(reply); err == nil {
			d.ensureSessions().CacheReply(managed, retryTxn, encoded)
		}
	}
	return reply, nil
}

// extractClusterTime pulls the request's causal clusterTime token (either the
// legacy top-level clusterTime field or $clusterTime.clusterTime).
func extractClusterTime(doc core.Document) (uint64, bool) {
	toTS := func(v core.Value) (uint64, bool) {
		switch v.Kind {
		case core.KindTimestamp:
			return v.Timestamp, true
		case core.KindDateTime:
			if v.TimeMs < 0 {
				return 0, false
			}
			return uint64(v.TimeMs/1000) << 32, true
		case core.KindInt64:
			if v.Int64 < 0 {
				return 0, false
			}
			return uint64(v.Int64), true
		default:
			return 0, false
		}
	}
	for _, f := range doc {
		switch f.Key {
		case "clusterTime":
			if ts, ok := toTS(f.Value); ok {
				return ts, true
			}
		case "$clusterTime":
			if f.Value.Kind == core.KindDocument {
				if cv, ok := codec.Get(f.Value.Doc, "clusterTime"); ok {
					if ts, ok := toTS(cv); ok {
						return ts, true
					}
				}
			}
		}
	}
	return 0, false
}

// observeClusterTime advances the dispatcher's causal clock to at least ts.
func (d *Dispatcher) observeClusterTime(ts uint64) uint64 {
	d.causalMu.Lock()
	defer d.causalMu.Unlock()
	if ts > d.clusterTime {
		d.clusterTime = ts
	}
	return d.clusterTime
}

// tickClusterTime returns a strictly increasing BSON timestamp.
func (d *Dispatcher) tickClusterTime() uint64 {
	now := uint64(time.Now().Unix()) << 32
	d.causalMu.Lock()
	defer d.causalMu.Unlock()
	if d.clusterTime == 0 || now > d.clusterTime {
		if d.clusterTime != 0 && now>>32 == d.clusterTime>>32 {
			d.clusterTime++
		} else if now > d.clusterTime {
			d.clusterTime = now
		}
	} else {
		d.clusterTime++
	}
	if d.clusterTime&0xffffffff == 0xffffffff {
		d.clusterTime = ((d.clusterTime >> 32) + 1) << 32
	}
	return d.clusterTime
}

// currentClusterTime returns the currently observed causal timestamp.
func (d *Dispatcher) currentClusterTime() uint64 {
	d.causalMu.Lock()
	defer d.causalMu.Unlock()
	return d.clusterTime
}

func (d *Dispatcher) waitAfterClusterTime(ctx context.Context, target uint64, managed *LogicalSession) error {
	current := d.currentClusterTime()
	if managed != nil {
		if tok := managed.CausalToken(); tok.HasClusterTime && tok.ClusterTime > current {
			current = tok.ClusterTime
		}
	}
	if target <= current {
		return nil
	}
	if d.causalWait == nil {
		return core.Newf(core.KindTimeout, "readConcern.afterClusterTime %d is ahead of clusterTime %d", target, current)
	}
	if err := d.causalWait(ctx, target); err != nil {
		return err
	}
	d.observeClusterTime(target)
	if managed != nil {
		managed.AdvanceClusterTime(target)
	}
	return nil
}

func bsonTimestampValue(ts uint64) core.Value {
	return core.Value{Kind: core.KindTimestamp, Timestamp: ts}
}

func clusterTimeDoc(ts uint64) core.Document {
	signature := core.Document{
		{Key: "hash", Value: core.Value{Kind: core.KindBinary, Bytes: make([]byte, 32), Subtype: 0}},
		{Key: "keyId", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
	}
	return core.Document{
		{Key: "clusterTime", Value: bsonTimestampValue(ts)},
		{Key: "signature", Value: core.Value{Kind: core.KindDocument, Doc: signature}},
	}
}

// finishCausalReply appends operationTime/$clusterTime to a successful reply
// and updates the logical/protocol session causal state.
func (d *Dispatcher) finishCausalReply(sess *Session, managed *LogicalSession, req *Request, reply core.Document) core.Document {
	if reply == nil {
		return reply
	}
	opTime := d.tickClusterTime()
	clusterTime := opTime
	if req != nil && req.HasClusterTime && req.ClusterTime > clusterTime {
		clusterTime = req.ClusterTime
	}
	d.observeClusterTime(clusterTime)
	if managed != nil {
		managed.AdvanceClusterTime(clusterTime)
		managed.ObserveOperationTime(opTime)
	}
	if sess != nil {
		SetSessionClusterTimes(sess, clusterTime, opTime)
	}
	if _, exists := codec.Get(reply, "operationTime"); !exists {
		reply = append(reply, core.Field{Key: "operationTime", Value: bsonTimestampValue(opTime)})
	}
	if _, exists := codec.Get(reply, "$clusterTime"); !exists {
		reply = append(reply, core.Field{Key: "$clusterTime", Value: core.Value{
			Kind: core.KindDocument, Doc: clusterTimeDoc(clusterTime),
		}})
	}
	return reply
}

func encodeWireDoc(doc core.Document) (WireDoc, error) {
	b, err := codec.EncodeBSON(doc)
	if err != nil {
		return nil, err
	}
	return WireDoc(b), nil
}

// Dispatch processes an incoming OP_MSG request and returns an encoded BSON
// response document. Command errors are encoded as Mongo error replies; only
// malformed wire/BSON requests return a Go error (no reply can be formed).
func (d *Dispatcher) Dispatch(ctx context.Context, sess *Session, msg *WireMsg) (WireDoc, error) {
	if d == nil {
		return nil, core.Newf(core.KindInternal, "nil dispatcher")
	}
	if msg == nil || msg.Body == nil {
		return nil, wireInvalid("OP_MSG body is required")
	}
	doc, err := codec.DecodeBSON(msg.Body)
	if err != nil {
		return nil, err
	}
	// Merge document sequences into array fields; reject duplicates/conflicts.
	seenSeq := make(map[string]bool)
	for _, seq := range msg.Sequences {
		if seq.Identifier == "" || strings.HasPrefix(seq.Identifier, "$") {
			return nil, badValuef("invalid document sequence identifier %q", seq.Identifier)
		}
		if seenSeq[seq.Identifier] {
			return nil, badValuef("duplicate document sequence %q", seq.Identifier)
		}
		seenSeq[seq.Identifier] = true
		if _, exists := codec.Get(doc, seq.Identifier); exists {
			return nil, badValuef("document sequence %q conflicts with body field", seq.Identifier)
		}
		vals := make([]core.Value, 0, len(seq.Documents))
		for i, raw := range seq.Documents {
			sub, err := codec.DecodeBSON(raw)
			if err != nil {
				return nil, core.Wrap(core.KindCorrupt, err, "sequence %s document %d is malformed", seq.Identifier, i)
			}
			vals = append(vals, core.Value{Kind: core.KindDocument, Doc: sub})
		}
		doc = append(doc, core.Field{Key: seq.Identifier, Value: core.Value{Kind: core.KindArray, Array: vals}})
	}
	if len(doc) == 0 {
		return nil, parseErr("command document must not be empty")
	}
	db := ""
	if v, ok := codec.Get(doc, "$db"); ok {
		if v.Kind != core.KindString {
			err := typeErr("$db", "string", v)
			return d.encodeError(err), nil
		}
		db = v.Str
	}
	reply, err := d.HandleCommand(ctx, sess, db, doc[0].Key, doc)
	if err != nil {
		return d.encodeError(err), nil
	}
	b, err := codec.EncodeBSON(reply)
	if err != nil {
		return nil, err
	}
	return WireDoc(b), nil
}

func (d *Dispatcher) encodeError(err error) WireDoc {
	if err == nil {
		err = core.Newf(core.KindInternal, "unknown command error")
	}
	reply := NewErrorReply(err)
	b, encErr := codec.EncodeBSON(reply.Document())
	if encErr != nil {
		// Last-resort reply: a fixed well-formed BSON error document.
		fallback := core.Document{
			{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 0}},
			{Key: "errmsg", Value: core.Value{Kind: core.KindString, Str: "error encoding reply"}},
			{Key: "code", Value: core.Value{Kind: core.KindInt32, Int32: CodeLocation1105}},
			{Key: "codeName", Value: core.Value{Kind: core.KindString, Str: "Location1105"}},
		}
		b, _ = codec.EncodeBSON(fallback)
	}
	return WireDoc(b)
}

func (d *Dispatcher) handleLocal(ctx context.Context, sess *Session, req *Request) (core.Document, error) {
	switch req.Command {
	case "hello", "isMaster":
		return d.handleHello(ctx, sess, req)
	case "ping":
		return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, nil
	case "buildInfo":
		return d.buildInfoDoc(), nil
	case "getParameter":
		return buildGetParameterDoc(req.GetParameter, d), nil
	case "serverStatus":
		return d.serverStatusDoc(), nil
	case "endSessions":
		if d.Sessions != nil {
			d.Sessions.EndSessions(req.EndSessions.Sessions)
		}
		return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, nil
	case "refreshSessions":
		if d.Sessions != nil {
			d.Sessions.RefreshSessions(req.RefreshSessions.Sessions)
		}
		return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, nil
	case "saslSupportedMechs":
		mechs, err := SASLSupportedMechs(req.SaslMechs.UserSpec)
		if err != nil {
			return nil, err
		}
		return core.Document{
			{Key: "saslSupportedMechs", Value: stringArrayValue(mechs)},
			{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
		}, nil
	case "saslStart":
		return d.handleSaslStart(sess, req.SaslStart)
	case "saslContinue":
		return d.handleSaslContinue(sess, req.SaslContinue)
	case "getMore":
		return d.handleGetMore(ctx, req)
	case "killCursors":
		return d.handleKillCursors(req.KillCursors)
	case "createUser", "updateUser", "dropUser", "usersInfo", "grantRoles", "revokeRoles":
		return d.handleSecurityCommand(ctx, sess, req)
	}
	return nil, core.Newf(core.KindUnsupported, "command %q is not implemented locally", req.Command)
}

func (d *Dispatcher) handleGetMore(ctx context.Context, req *Request) (core.Document, error) {
	cursors := d.ensureCursors()
	var batchSize uint32
	if req.GetMore.BatchSize != nil {
		batchSize = uint32(*req.GetMore.BatchSize)
	}
	docs, err := cursors.GetMoreContext(ctx, CursorID(req.GetMore.CursorID), batchSize)
	if err != nil {
		if core.IsKind(err, core.KindNotFound) || core.IsKind(err, core.KindTimeout) {
			return nil, NewCodeError(CodeCursorNotFound, fmt.Sprintf("cursor id %d not found", req.GetMore.CursorID))
		}
		return nil, err
	}
	next := make([]core.Value, 0, len(docs))
	for i, raw := range docs {
		sub, derr := codec.DecodeBSON(raw)
		if derr != nil {
			return nil, core.Wrap(core.KindCorrupt, derr, "cursor batch document %d is malformed", i)
		}
		next = append(next, core.Value{Kind: core.KindDocument, Doc: sub})
	}
	// Cursor exhaustion removes the entry from the registry; report id 0 then.
	var reportID int64
	if cursors.Contains(CursorID(req.GetMore.CursorID)) {
		reportID = req.GetMore.CursorID
	}
	cursorDoc := core.Document{
		{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: reportID}},
		{Key: "ns", Value: core.Value{Kind: core.KindString, Str: req.DB + "." + req.GetMore.Collection}},
		{Key: "nextBatch", Value: core.Value{Kind: core.KindArray, Array: next}},
	}
	return core.Document{
		{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: cursorDoc}},
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
	}, nil
}

func (d *Dispatcher) handleKillCursors(req *KillCursorsRequest) (core.Document, error) {
	killed := make([]core.Value, 0, len(req.Cursors))
	notFound := make([]core.Value, 0)
	if d.Cursors != nil {
		for _, id := range req.Cursors {
			if err := d.Cursors.Kill(CursorID(id)); err != nil {
				if core.IsKind(err, core.KindNotFound) {
					notFound = append(notFound, core.Value{Kind: core.KindInt64, Int64: id})
					continue
				}
				return nil, err
			}
			killed = append(killed, core.Value{Kind: core.KindInt64, Int64: id})
		}
	} else {
		for _, id := range req.Cursors {
			notFound = append(notFound, core.Value{Kind: core.KindInt64, Int64: id})
		}
	}
	empty := core.Value{Kind: core.KindArray, Array: []core.Value{}}
	return core.Document{
		{Key: "cursorsKilled", Value: core.Value{Kind: core.KindArray, Array: killed}},
		{Key: "cursorsNotFound", Value: core.Value{Kind: core.KindArray, Array: notFound}},
		{Key: "cursorsAlive", Value: empty},
		{Key: "cursorsUnknown", Value: empty},
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
	}, nil
}

func (d *Dispatcher) handleSaslStart(sess *Session, req *SaslStartRequest) (core.Document, error) {
	mech, err := ParseMechanism(req.Mechanism)
	if err != nil {
		return nil, err
	}
	if mech != MechScramSHA256 {
		return nil, core.Newf(core.KindUnsupported, "SASL mechanism %s is not supported by saslStart", req.Mechanism)
	}
	lookup := d.defaultSCRAMLookup()
	if lookup == nil {
		d.auditAuth(sess, "", "scram", "failure", map[string]any{"reason": "auth_not_configured"})
		return nil, NewCodeError(CodeUnauthorized, "Authentication failed")
	}
	server := NewScramServerForSource(lookup, "admin")
	payload, err := server.Start(mech, req.Payload)
	if err != nil {
		d.auditAuth(sess, "", "scram", "failure", map[string]any{"reason": "start_failed"})
		return nil, NewCodeError(CodeUnauthorized, "Authentication failed")
	}
	d.authMu.Lock()
	d.auth[sess] = &saslConversation{server: server, mechanism: mech, conversation: 1}
	d.authMu.Unlock()
	return saslReply(payload, server.Done()), nil
}

func (d *Dispatcher) handleSaslContinue(sess *Session, req *SaslContinueRequest) (core.Document, error) {
	d.authMu.Lock()
	conv := d.auth[sess]
	d.authMu.Unlock()
	if conv == nil {
		d.auditAuth(sess, "", "scram", "failure", map[string]any{"reason": "no_conversation"})
		return nil, NewCodeError(CodeNoSuchSession, "no ongoing SASL conversation")
	}
	if req.ConversationID != conv.conversation {
		return nil, badValuef("invalid SASL conversationId %d", req.ConversationID)
	}
	payload, err := conv.server.ContinueSASL(req.Payload)
	if err != nil {
		d.authMu.Lock()
		delete(d.auth, sess)
		d.authMu.Unlock()
		d.auditAuth(sess, conv.server.Username(), "scram", "failure", map[string]any{"reason": "invalid_proof"})
		return nil, NewCodeError(CodeUnauthorized, "Authentication failed")
	}
	done := conv.server.Done()
	if done {
		username := conv.server.Username()
		source := conv.server.SourceDB()
		d.authMu.Lock()
		delete(d.auth, sess)
		d.authMu.Unlock()
		d.onAuthSuccess(sess, username, source)
	}
	return saslReply(payload, done), nil
}

func saslReply(payload []byte, done bool) core.Document {
	if payload == nil {
		payload = []byte{}
	}
	return core.Document{
		{Key: "conversationId", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "done", Value: core.Value{Kind: core.KindBool, Bool: done}},
		{Key: "payload", Value: core.Value{Kind: core.KindBinary, Bytes: payload, Subtype: 0}},
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
	}
}

func (d *Dispatcher) helloConfig() HelloConfig {
	cfg := HelloConfig{
		Version: "8.0.0-mkdocument", GitVersion: "mkdocument",
		MaxBsonObjectSize: core.MaxDocumentBytes, MaxMessageSizeBytes: core.MaxMessageSizeBytes,
		MaxWriteBatchSize: core.MaxWriteBatchSize,
	}
	thirty := 30
	cfg.LogicalSessionTimeoutMinutes = &thirty
	if d.Hello != nil {
		over := *d.Hello
		if over.Dynamic != nil {
			over = mergeHelloConfig(over, over.Dynamic())
		}
		if over.Version != "" {
			cfg.Version = over.Version
		}
		if over.GitVersion != "" {
			cfg.GitVersion = over.GitVersion
		}
		if over.SetName != "" {
			cfg.SetName = over.SetName
		}
		if over.Me != "" {
			cfg.Me = over.Me
		}
		if over.Primary != "" {
			cfg.Primary = over.Primary
		}
		cfg.Hosts = over.Hosts
		cfg.Passives = over.Passives
		cfg.Secondaries = over.Secondaries
		cfg.Arbiters = over.Arbiters
		cfg.Msg = over.Msg
		if over.IsWritablePrimary != nil {
			cfg.IsWritablePrimary = over.IsWritablePrimary
		}
		if over.Secondary != nil {
			cfg.Secondary = over.Secondary
		}
		if over.Hidden != nil {
			cfg.Hidden = over.Hidden
		}
		if over.ArbiterOnly != nil {
			cfg.ArbiterOnly = over.ArbiterOnly
		}
		if over.MaxBsonObjectSize > 0 {
			cfg.MaxBsonObjectSize = over.MaxBsonObjectSize
		}
		if over.MaxMessageSizeBytes > 0 {
			cfg.MaxMessageSizeBytes = over.MaxMessageSizeBytes
		}
		if over.MaxWriteBatchSize > 0 {
			cfg.MaxWriteBatchSize = over.MaxWriteBatchSize
		}
		if over.LogicalSessionTimeoutMinutes != nil {
			cfg.LogicalSessionTimeoutMinutes = over.LogicalSessionTimeoutMinutes
		}
		if len(over.TopologyVersion) > 0 {
			cfg.TopologyVersion = over.TopologyVersion
		}
		if len(over.Compression) > 0 {
			cfg.Compression = over.Compression
		}
	}
	return cfg
}

func mergeHelloConfig(base, upd HelloConfig) HelloConfig {
	if upd.Version != "" {
		base.Version = upd.Version
	}
	if upd.GitVersion != "" {
		base.GitVersion = upd.GitVersion
	}
	if upd.SetName != "" {
		base.SetName = upd.SetName
	}
	if upd.Me != "" {
		base.Me = upd.Me
	}
	if upd.Primary != "" {
		base.Primary = upd.Primary
	}
	if upd.Hosts != nil {
		base.Hosts = upd.Hosts
	}
	if upd.Passives != nil {
		base.Passives = upd.Passives
	}
	if upd.Secondaries != nil {
		base.Secondaries = upd.Secondaries
	}
	if upd.Arbiters != nil {
		base.Arbiters = upd.Arbiters
	}
	if upd.Msg != "" {
		base.Msg = upd.Msg
	}
	if upd.IsWritablePrimary != nil {
		base.IsWritablePrimary = upd.IsWritablePrimary
	}
	if upd.Secondary != nil {
		base.Secondary = upd.Secondary
	}
	if upd.Hidden != nil {
		base.Hidden = upd.Hidden
	}
	if upd.ArbiterOnly != nil {
		base.ArbiterOnly = upd.ArbiterOnly
	}
	if upd.MaxBsonObjectSize > 0 {
		base.MaxBsonObjectSize = upd.MaxBsonObjectSize
	}
	if upd.MaxMessageSizeBytes > 0 {
		base.MaxMessageSizeBytes = upd.MaxMessageSizeBytes
	}
	if upd.MaxWriteBatchSize > 0 {
		base.MaxWriteBatchSize = upd.MaxWriteBatchSize
	}
	if upd.LogicalSessionTimeoutMinutes != nil {
		base.LogicalSessionTimeoutMinutes = upd.LogicalSessionTimeoutMinutes
	}
	if len(upd.TopologyVersion) > 0 {
		base.TopologyVersion = upd.TopologyVersion
	}
	if len(upd.Compression) > 0 {
		base.Compression = upd.Compression
	}
	return base
}

func (d *Dispatcher) handleHello(ctx context.Context, sess *Session, req *Request) (core.Document, error) {
	cfg := d.helloConfig()
	hr := req.Hello
	// Awaitable hello: when a driver polls with our current topologyVersion and a
	// positive maxAwaitTimeMS, hold the reply until the topology changes or the
	// bounded wait expires (audit G15).
	if hr.TopologyVersion != nil && hr.MaxAwaitTimeMS != nil && *hr.MaxAwaitTimeMS > 0 {
		d.awaitTopologyChange(ctx, *hr.TopologyVersion, time.Duration(*hr.MaxAwaitTimeMS)*time.Millisecond)
	}
	topo := d.TopologyVersion()
	doc := core.Document{}
	writable := true
	if cfg.IsWritablePrimary != nil {
		writable = *cfg.IsWritablePrimary
	}
	doc = append(doc,
		core.Field{Key: "isWritablePrimary", Value: core.Value{Kind: core.KindBool, Bool: writable}},
		core.Field{Key: "ismaster", Value: core.Value{Kind: core.KindBool, Bool: writable}},
		core.Field{Key: "helloOk", Value: core.Value{Kind: core.KindBool, Bool: true}},
		core.Field{Key: "maxBsonObjectSize", Value: core.Value{Kind: core.KindInt32, Int32: int32(cfg.MaxBsonObjectSize)}},
		core.Field{Key: "maxMessageSizeBytes", Value: core.Value{Kind: core.KindInt32, Int32: int32(cfg.MaxMessageSizeBytes)}},
		core.Field{Key: "maxWriteBatchSize", Value: core.Value{Kind: core.KindInt32, Int32: int32(cfg.MaxWriteBatchSize)}},
	)
	if cfg.LogicalSessionTimeoutMinutes != nil {
		doc = append(doc, core.Field{Key: "logicalSessionTimeoutMinutes", Value: core.Value{Kind: core.KindInt32, Int32: int32(*cfg.LogicalSessionTimeoutMinutes)}})
	}
	doc = append(doc,
		core.Field{Key: "minWireVersion", Value: core.Value{Kind: core.KindInt32, Int32: MinWireVersion}},
		core.Field{Key: "maxWireVersion", Value: core.Value{Kind: core.KindInt32, Int32: MaxWireVersion}},
	)
	if hr.HasSaslSpec {
		mechs, err := SASLSupportedMechs(hr.SaslSupportedMechs)
		if err != nil {
			return nil, badValuef("invalid saslSupportedMechs value: %v", err)
		}
		doc = append(doc, core.Field{Key: "saslSupportedMechs", Value: stringArrayValue(mechs)})
	}
	if len(hr.Compression) > 0 {
		supported := cfg.Compression
		if len(supported) == 0 {
			supported = []string{"zstd", "snappy", "zlib"}
		}
		var common []string
		for _, want := range hr.Compression {
			for _, have := range supported {
				if want == have {
					common = append(common, want)
					break
				}
			}
		}
		if len(common) > 0 {
			doc = append(doc, core.Field{Key: "compression", Value: stringArrayValue(common)})
		}
	}
	if cfg.SetName != "" {
		doc = append(doc, core.Field{Key: "setName", Value: core.Value{Kind: core.KindString, Str: cfg.SetName}})
		if cfg.Me != "" {
			doc = append(doc, core.Field{Key: "me", Value: core.Value{Kind: core.KindString, Str: cfg.Me}})
		}
		if cfg.Primary != "" {
			doc = append(doc, core.Field{Key: "primary", Value: core.Value{Kind: core.KindString, Str: cfg.Primary}})
		}
		if len(cfg.Hosts) > 0 {
			doc = append(doc, core.Field{Key: "hosts", Value: stringArrayValue(cfg.Hosts)})
		}
		if len(cfg.Passives) > 0 {
			doc = append(doc, core.Field{Key: "passives", Value: stringArrayValue(cfg.Passives)})
		}
		if cfg.Secondary != nil {
			doc = append(doc, core.Field{Key: "secondary", Value: core.Value{Kind: core.KindBool, Bool: *cfg.Secondary}})
		} else if len(cfg.Secondaries) > 0 {
			doc = append(doc, core.Field{Key: "secondary", Value: stringArrayValue(cfg.Secondaries)})
		}
		if cfg.Hidden != nil && *cfg.Hidden {
			doc = append(doc, core.Field{Key: "hidden", Value: core.Value{Kind: core.KindBool, Bool: true}})
		}
		if cfg.ArbiterOnly != nil && *cfg.ArbiterOnly {
			doc = append(doc, core.Field{Key: "arbiterOnly", Value: core.Value{Kind: core.KindBool, Bool: true}})
		}
		if len(cfg.Arbiters) > 0 {
			doc = append(doc, core.Field{Key: "arbiters", Value: stringArrayValue(cfg.Arbiters)})
		}
		if cfg.Msg != "" {
			doc = append(doc, core.Field{Key: "msg", Value: core.Value{Kind: core.KindString, Str: cfg.Msg}})
		}
	}
	if len(topo) > 0 {
		doc = append(doc, core.Field{Key: "topologyVersion", Value: core.Value{Kind: core.KindDocument, Doc: topo}})
	}
	// Speculative SASL authentication embedded in hello: start the SCRAM
	// conversation and return the saslStart reply so the driver can continue
	// without a separate round trip.
	if hr.SpeculativeAuth != nil && d.defaultSCRAMLookup() != nil {
		if spec, err := d.speculativeSaslStart(sess, *hr.SpeculativeAuth); err == nil && spec != nil {
			doc = append(doc, core.Field{Key: "speculativeAuthenticate", Value: core.Value{Kind: core.KindDocument, Doc: spec}})
		}
	}
	doc = append(doc, core.Field{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}})
	return doc, nil
}

// speculativeSaslStart executes the saslStart portion of a hello command's
// speculativeAuthenticate document.
func (d *Dispatcher) speculativeSaslStart(sess *Session, spec core.Document) (core.Document, error) {
	val, ok := codec.Get(spec, "saslStart")
	if !ok {
		return nil, badValuef("speculativeAuthenticate requires saslStart")
	}
	switch val.Kind {
	case core.KindInt32:
		if val.Int32 != 1 {
			return nil, badValuef("speculativeAuthenticate.saslStart must be 1")
		}
	case core.KindInt64:
		if val.Int64 != 1 {
			return nil, badValuef("speculativeAuthenticate.saslStart must be 1")
		}
	case core.KindDouble:
		if val.Double != 1 {
			return nil, badValuef("speculativeAuthenticate.saslStart must be 1")
		}
	case core.KindBool:
		if !val.Bool {
			return nil, badValuef("speculativeAuthenticate.saslStart must be 1")
		}
	default:
		return nil, badValuef("speculativeAuthenticate.saslStart has invalid type")
	}
	mech := "SCRAM-SHA-256"
	if v, ok := codec.Get(spec, "mechanism"); ok {
		if v.Kind != core.KindString || v.Str == "" {
			return nil, badValuef("speculativeAuthenticate.mechanism must be a non-empty string")
		}
		mech = v.Str
	}
	var payload []byte
	if v, ok := codec.Get(spec, "payload"); ok {
		switch v.Kind {
		case core.KindBinary:
			payload = append([]byte(nil), v.Bytes...)
		case core.KindString:
			payload = []byte(v.Str)
		default:
			return nil, badValuef("speculativeAuthenticate.payload must be binary")
		}
	}
	for _, f := range spec {
		switch f.Key {
		case "saslStart", "mechanism", "payload", "db", "options":
		default:
			return nil, badValuef("speculativeAuthenticate has unknown field %q", f.Key)
		}
	}
	return d.handleSaslStart(sess, &SaslStartRequest{Mechanism: mech, Payload: payload})
}

const maxAwaitHelloDuration = 10 * time.Second

func topologyCounter(doc core.Document) (int64, bool) {
	v, ok := codec.Get(doc, "counter")
	if !ok {
		return 0, false
	}
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	case core.KindDouble:
		return int64(v.Double), true
	default:
		return 0, false
	}
}

func sameTopologyVersion(a, b core.Document) bool {
	apid, aok := codec.Get(a, "processId")
	bpid, bok := codec.Get(b, "processId")
	if !aok || !bok || !core.EqualBSON(apid, bpid) {
		return false
	}
	ac, acok := topologyCounter(a)
	bc, bcok := topologyCounter(b)
	return acok && bcok && ac == bc
}

// ensureTopologyDocLocked materializes topologyVersion for this dispatcher and
// refreshes it from HelloConfig.Dynamic when the runtime supplies a newer one.
// Caller holds d.topoMu.
func (d *Dispatcher) ensureTopologyDocLocked() {
	if d.topoWait == nil {
		d.topoWait = make(chan struct{})
	}
	var dynTV core.Document
	if d.Hello != nil && d.Hello.Dynamic != nil {
		if dyn := d.Hello.Dynamic(); len(dyn.TopologyVersion) > 0 {
			dynTV = dyn.TopologyVersion.Clone()
		}
	}
	if dynTV != nil {
		if d.topoDoc == nil {
			d.topoDoc = dynTV
		} else {
			curPID, _ := codec.Get(d.topoDoc, "processId")
			newPID, newHasPID := codec.Get(dynTV, "processId")
			curC, curOK := topologyCounter(d.topoDoc)
			newC, newOK := topologyCounter(dynTV)
			if newHasPID && (!core.EqualBSON(curPID, newPID) || !curOK || (newOK && newC > curC)) {
				d.topoDoc = dynTV
			}
		}
	}
	if d.topoDoc == nil {
		var doc core.Document
		if d.Hello != nil && len(d.Hello.TopologyVersion) > 0 {
			doc = d.Hello.TopologyVersion.Clone()
		}
		if doc == nil {
			doc = core.Document{}
		}
		d.topoDoc = doc
	}
	if _, ok := codec.Get(d.topoDoc, "processId"); !ok {
		d.topoDoc = append(d.topoDoc, core.Field{Key: "processId", Value: core.Value{Kind: core.KindObjectIDValue, OID: core.NewObjectID()}})
	}
	if _, ok := codec.Get(d.topoDoc, "counter"); !ok {
		d.topoDoc = append(d.topoDoc, core.Field{Key: "counter", Value: core.Value{Kind: core.KindInt64, Int64: 0}})
	}
}

// TopologyVersion returns a copy of the dispatcher's current topologyVersion.
func (d *Dispatcher) TopologyVersion() core.Document {
	if d == nil {
		return nil
	}
	d.topoMu.Lock()
	defer d.topoMu.Unlock()
	d.ensureTopologyDocLocked()
	return d.topoDoc.Clone()
}

// SetTopologyVersion replaces the topologyVersion (preserving processId and
// monotonic counters) and wakes any awaitable hello waiters.
func (d *Dispatcher) SetTopologyVersion(doc core.Document) {
	if d == nil {
		return
	}
	d.topoMu.Lock()
	defer d.topoMu.Unlock()
	d.ensureTopologyDocLocked()
	prev := d.topoDoc
	next := doc.Clone()
	if next == nil {
		next = core.Document{}
	}
	curProc, _ := codec.Get(prev, "processId")
	nextProc, hasProc := codec.Get(next, "processId")
	if !hasProc {
		next = append(next, core.Field{Key: "processId", Value: curProc.Clone()})
	} else if !core.EqualBSON(curProc, nextProc) {
		// A different processId is allowed (e.g. failover); keep as provided.
	}
	curCounter, _ := topologyCounter(prev)
	newCounter, ok := topologyCounter(next)
	if !ok {
		newCounter = curCounter + 1
		next = append(next, core.Field{Key: "counter", Value: core.Value{Kind: core.KindInt64, Int64: newCounter}})
	} else if newCounter <= curCounter {
		next = replaceTopologyCounter(next, curCounter+1)
	}
	d.topoDoc = next
	close(d.topoWait)
	d.topoWait = make(chan struct{})
}

// NotifyTopologyChanged bumps topologyVersion.counter and wakes awaitable hello
// requests (leader change, member health change, stepdown, etc.).
func (d *Dispatcher) NotifyTopologyChanged() {
	if d == nil {
		return
	}
	d.topoMu.Lock()
	defer d.topoMu.Unlock()
	d.ensureTopologyDocLocked()
	cur, _ := topologyCounter(d.topoDoc)
	d.topoDoc = replaceTopologyCounter(d.topoDoc, cur+1)
	close(d.topoWait)
	d.topoWait = make(chan struct{})
}

func replaceTopologyCounter(doc core.Document, counter int64) core.Document {
	out := doc.Clone()
	val := core.Value{Kind: core.KindInt64, Int64: counter}
	for i := range out {
		if out[i].Key == "counter" {
			out[i].Value = val
			return out
		}
	}
	return append(out, core.Field{Key: "counter", Value: val})
}

func (d *Dispatcher) awaitTopologyChange(ctx context.Context, want core.Document, maxWait time.Duration) {
	if ctx == nil {
		ctx = context.Background()
	}
	if maxWait <= 0 {
		return
	}
	if maxWait > maxAwaitHelloDuration {
		maxWait = maxAwaitHelloDuration
	}
	deadline := time.Now().Add(maxWait)
	for {
		d.topoMu.Lock()
		d.ensureTopologyDocLocked()
		cur := d.topoDoc.Clone()
		wait := d.topoWait
		d.topoMu.Unlock()
		if !sameTopologyVersion(want, cur) {
			return
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return
		}
		timer := time.NewTimer(remaining)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			return
		case <-wait:
			timer.Stop()
		}
	}
}

func (d *Dispatcher) buildInfoDoc() core.Document {
	cfg := d.helloConfig()
	versionArray := core.Value{Kind: core.KindArray, Array: []core.Value{
		{Kind: core.KindInt32, Int32: 8}, {Kind: core.KindInt32, Int32: 0},
		{Kind: core.KindInt32, Int32: 0}, {Kind: core.KindInt32, Int32: 0},
	}}
	return core.Document{
		{Key: "version", Value: core.Value{Kind: core.KindString, Str: cfg.Version}},
		{Key: "gitVersion", Value: core.Value{Kind: core.KindString, Str: cfg.GitVersion}},
		{Key: "versionArray", Value: versionArray},
		{Key: "bits", Value: core.Value{Kind: core.KindInt32, Int32: 64}},
		{Key: "debug", Value: core.Value{Kind: core.KindBool, Bool: false}},
		{Key: "maxBsonObjectSize", Value: core.Value{Kind: core.KindInt32, Int32: int32(cfg.MaxBsonObjectSize)}},
		{Key: "storageEngines", Value: stringArrayValue([]string{"mkdocument"})},
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
	}
}

func buildGetParameterDoc(req *GetParameterRequest, d *Dispatcher) core.Document {
	all := core.Document{
		{Key: "featureCompatibilityVersion", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "version", Value: core.Value{Kind: core.KindString, Str: "8.0"}},
		}}},
		{Key: "authenticationMechanisms", Value: stringArrayValue([]string{"SCRAM-SHA-256"})},
		{Key: "maxTransactionLockRequestTimeoutMillis", Value: core.Value{Kind: core.KindInt64, Int64: 5}},
		{Key: "logicalSessionRefreshMillis", Value: core.Value{Kind: core.KindInt64, Int64: 300000}},
		{Key: "maxSessions", Value: core.Value{Kind: core.KindInt64, Int64: 1000000}},
		{Key: "localLogicalSessionTimeoutMinutes", Value: core.Value{Kind: core.KindInt32, Int32: 30}},
		{Key: "readConcernMajorityJournalDefault", Value: core.Value{Kind: core.KindBool, Bool: true}},
		{Key: "enableTestCommands", Value: core.Value{Kind: core.KindBool, Bool: false}},
		{Key: "disableLogicalSessionCacheRefresh", Value: core.Value{Kind: core.KindBool, Bool: false}},
		{Key: "transactionLifetimeLimitSeconds", Value: core.Value{Kind: core.KindInt64, Int64: 60}},
		{Key: "cursorTimeoutMillis", Value: core.Value{Kind: core.KindInt64, Int64: 600000}},
		{Key: "maxCursors", Value: core.Value{Kind: core.KindInt64, Int64: 10000}},
		{Key: "quiet", Value: core.Value{Kind: core.KindBool, Bool: false}},
		{Key: "clusterAuthMode", Value: core.Value{Kind: core.KindString, Str: "keyFile"}},
		{Key: "journalCommitInterval", Value: core.Value{Kind: core.KindInt32, Int32: 100}},
		{Key: "enableFlowControl", Value: core.Value{Kind: core.KindBool, Bool: false}},
		{Key: "flowControlTargetLagSeconds", Value: core.Value{Kind: core.KindInt32, Int32: 10}},
		{Key: "flowControlWarnThresholdSeconds", Value: core.Value{Kind: core.KindInt32, Int32: 2}},
		{Key: "oplogSize", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
		{Key: "wireObjectCheck", Value: core.Value{Kind: core.KindBool, Bool: true}},
		{Key: "maxWireVersion", Value: core.Value{Kind: core.KindInt32, Int32: MaxWireVersion}},
	}
	if d != nil {
		if d.Hello != nil && d.Hello.SetName != "" {
			all = append(all, core.Field{Key: "replSetName", Value: core.Value{Kind: core.KindString, Str: d.Hello.SetName}})
		} else {
			all = append(all, core.Field{Key: "replSetName", Value: core.Value{Kind: core.KindString, Str: ""}})
		}
	}
	doc := core.Document{}
	if req.Wildcard {
		doc = append(doc, all...)
	} else {
		for _, want := range req.Params {
			for _, f := range all {
				if f.Key == want {
					doc = append(doc, f)
					break
				}
			}
		}
	}
	doc = append(doc, core.Field{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}})
	return doc
}

func (d *Dispatcher) serverStatusDoc() core.Document {
	cfg := d.helloConfig()
	uptime := int64(time.Since(d.started).Seconds())
	if uptime < 0 {
		uptime = 0
	}
	conns := core.Document{
		{Key: "current", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "available", Value: core.Value{Kind: core.KindInt32, Int32: 1000}},
		{Key: "totalCreated", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
	}
	doc := core.Document{
		{Key: "host", Value: core.Value{Kind: core.KindString, Str: "localhost"}},
		{Key: "version", Value: core.Value{Kind: core.KindString, Str: cfg.Version}},
		{Key: "process", Value: core.Value{Kind: core.KindString, Str: "mkdocumentd"}},
		{Key: "pid", Value: core.Value{Kind: core.KindInt64, Int64: int64(os.Getpid())}},
		{Key: "uptime", Value: core.Value{Kind: core.KindInt64, Int64: uptime}},
		{Key: "uptimeMillis", Value: core.Value{Kind: core.KindInt64, Int64: uptime * 1000}},
		{Key: "localTime", Value: core.Value{Kind: core.KindDateTime, TimeMs: time.Now().UnixMilli()}},
		{Key: "connections", Value: core.Value{Kind: core.KindDocument, Doc: conns}},
		{Key: "storageEngine", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "name", Value: core.Value{Kind: core.KindString, Str: "mkdocument"}},
		}}},
	}
	for k, v := range d.ServerStatusExtra {
		doc = append(doc, core.Field{Key: k, Value: v})
	}
	doc = append(doc, core.Field{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}})
	return doc
}

var _ = errors.Is
var _ = sync.Mutex{}
