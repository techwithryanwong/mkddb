package protocol

import (
	"strconv"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Admin / handshake request types and local command replies (M5-07).

type HelloRequest struct {
	Legacy             bool
	HelloOk            bool
	Client             *core.Document
	Compression        []string
	SaslSupportedMechs string
	HasSaslSpec        bool
	SpeculativeAuth    *core.Document
	TopologyVersion    *core.Document
	MaxAwaitTimeMS     *int64
	LoadBalanced       bool
	Backpressure       string
}

// HelloConfig hooks deployment topology and build information into handshake
// replies. Zero values produce a standalone server.
type HelloConfig struct {
	Version                      string
	GitVersion                   string
	SetName                      string
	Me                           string
	Primary                      string
	Hosts                        []string
	Passives                     []string
	Secondaries                  []string
	Arbiters                     []string
	Msg                          string
	IsWritablePrimary            *bool
	MaxBsonObjectSize            int
	MaxMessageSizeBytes          int
	MaxWriteBatchSize            int
	LogicalSessionTimeoutMinutes *int
	TopologyVersion              core.Document
	Compression                  []string
	Secondary                    *bool
	Hidden                       *bool
	ArbiterOnly                  *bool
	// Dynamic, when set, supplies live topology fields (replica-set leader,
	// primary host, isWritablePrimary, topologyVersion counter). Non-zero fields
	// returned by Dynamic override the static configuration.
	Dynamic func() HelloConfig
}

type PingRequest struct{}
type BuildInfoRequest struct{}
type ServerStatusRequest struct{}

type GetParameterRequest struct {
	Wildcard bool
	Params   []string
}

type EndSessionsRequest struct {
	Sessions []SessionID
}

type RefreshSessionsRequest struct {
	Sessions []SessionID
}

type SaslStartRequest struct {
	Mechanism     string
	Payload       []byte
	AutoAuthorize int
	Options       *core.Document
}

type SaslContinueRequest struct {
	ConversationID int64
	Payload        []byte
}

type SaslSupportedMechsRequest struct {
	UserSpec string
}

func parseHelloRequest(r *argReader, cmd string) (*HelloRequest, error) {
	v, err := r.require(cmd)
	if err != nil {
		return nil, err
	}
	switch v.Kind {
	case core.KindInt32:
		if v.Int32 != 1 {
			return nil, badValuef("BSON field '%s' must be 1", cmd)
		}
	case core.KindInt64:
		if v.Int64 != 1 {
			return nil, badValuef("BSON field '%s' must be 1", cmd)
		}
	case core.KindDouble:
		if v.Double != 1 {
			return nil, badValuef("BSON field '%s' must be 1", cmd)
		}
	case core.KindBool:
		if !v.Bool {
			return nil, badValuef("BSON field '%s' must be true or 1", cmd)
		}
	default:
		return nil, typeErr(cmd, "number", v)
	}
	req := &HelloRequest{}
	if cmd == "isMaster" || cmd == "ismaster" {
		req.Legacy = true
	}
	if v, ok := r.get("helloOk"); ok {
		b, err := wantBool("helloOk", v)
		if err != nil {
			return nil, err
		}
		req.HelloOk = b
	}
	if v, ok := r.get("client"); ok {
		d, err := wantDoc("client", v)
		if err != nil {
			return nil, err
		}
		for _, f := range d {
			switch f.Key {
			case "driver", "os", "platform", "application", "env":
			default:
				return nil, badValuef("BSON field 'client.%s' is an unknown field", f.Key)
			}
		}
		req.Client = &d
	}
	if v, ok := r.get("compression"); ok {
		arr, err := wantArray("compression", v)
		if err != nil {
			return nil, err
		}
		for i, e := range arr {
			s, err := wantString("compression", e)
			if err != nil {
				return nil, typeErr("compression["+string(rune('0'+i%10))+"]", "string", e)
			}
			if s == "" {
				return nil, badValuef("BSON field 'compression[%d]' must not be empty", i)
			}
			req.Compression = append(req.Compression, s)
		}
	}
	if v, ok := r.get("saslSupportedMechs"); ok {
		s, err := wantNonEmptyString("saslSupportedMechs", v)
		if err != nil {
			return nil, err
		}
		req.SaslSupportedMechs, req.HasSaslSpec = s, true
	}
	if v, ok := r.get("speculativeAuthenticate"); ok {
		d, err := wantDoc("speculativeAuthenticate", v)
		if err != nil {
			return nil, err
		}
		req.SpeculativeAuth = &d
	}
	if v, ok := r.get("topologyVersion"); ok {
		d, err := wantDoc("topologyVersion", v)
		if err != nil {
			return nil, err
		}
		if len(d) != 2 {
			return nil, badValuef("topologyVersion requires processId and counter")
		}
		pv, ok1 := codec.Get(d, "processId")
		cv, ok2 := codec.Get(d, "counter")
		if !ok1 || pv.Kind != core.KindObjectIDValue || !ok2 {
			return nil, badValuef("topologyVersion requires processId ObjectId and counter")
		}
		if _, err := wantNonNegativeInt64("topologyVersion.counter", cv); err != nil {
			return nil, err
		}
		req.TopologyVersion = &d
	}
	if v, ok := r.get("maxAwaitTimeMS"); ok {
		n, err := wantNonNegativeInt64("maxAwaitTimeMS", v)
		if err != nil {
			return nil, err
		}
		req.MaxAwaitTimeMS = &n
	}
	if v, ok := r.get("loadBalanced"); ok {
		b, err := wantBool("loadBalanced", v)
		if err != nil {
			return nil, err
		}
		req.LoadBalanced = b
	}
	if v, ok := r.get("backpressure"); ok {
		// Drivers send backpressure either as a numeric level ("2") or as a
		// boolean capability flag (mongosh); accept both forms.
		switch v.Kind {
		case core.KindString:
			req.Backpressure = v.Str
		case core.KindInt32, core.KindInt64, core.KindDouble:
			if n, ok := numericInt64(v); ok {
				req.Backpressure = strconv.FormatInt(n, 10)
			}
		case core.KindBool:
			req.Backpressure = strconv.FormatBool(v.Bool)
		default:
			return nil, typeErr("backpressure", "string", v)
		}
	}
	if v, ok := r.get("apiVersion"); ok {
		if _, err := wantString("apiVersion", v); err != nil {
			return nil, err
		}
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parsePingRequest(r *argReader) (*PingRequest, error) {
	v, err := r.require("ping")
	if err != nil {
		return nil, err
	}
	if err := wantOne("ping", v); err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &PingRequest{}, nil
}

func parseBuildInfoRequest(r *argReader) (*BuildInfoRequest, error) {
	v, err := r.require("buildInfo")
	if err != nil {
		return nil, err
	}
	if err := wantOne("buildInfo", v); err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &BuildInfoRequest{}, nil
}

func parseServerStatusRequest(r *argReader) (*ServerStatusRequest, error) {
	v, err := r.require("serverStatus")
	if err != nil {
		return nil, err
	}
	if err := wantOne("serverStatus", v); err != nil {
		return nil, err
	}
	// Mongo serverStatus takes optional section flags; accept the common ones
	// and reject unknown options.
	allowed := map[string]bool{"repl": true, "metrics": true, "locks": true, "storageEngine": true, "tcmalloc": true, "recordStats": true, "showDetails": true, "hedging": true, "flowControl": true, "queues": true, "electionMetrics": true, "oplogTruncation": true, "connections": true, "network": true, "security": true, "extraInfo": true}
	for k := range r.values {
		if k == "serverStatus" {
			continue
		}
		if !allowed[k] {
			return nil, badValuef("BSON field 'serverStatus.%s' is an unknown field", k)
		}
		if _, err := wantBool("serverStatus."+k, r.values[k]); err != nil {
			// Some options accept numeric flags; accept numbers too.
			if _, nerr := wantInt64("serverStatus."+k, r.values[k]); nerr != nil {
				return nil, err
			}
		}
		r.used[k] = true
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &ServerStatusRequest{}, nil
}

var knownGetParameters = map[string]bool{
	"featureCompatibilityVersion": true, "authenticationMechanisms": true,
	"maxTransactionLockRequestTimeoutMillis": true, "logicalSessionRefreshMillis": true,
	"maxSessions": true, "localLogicalSessionTimeoutMinutes": true,
	"readConcernMajorityJournalDefault": true, "enableTestCommands": true,
	"disableLogicalSessionCacheRefresh": true, "transactionLifetimeLimitSeconds": true,
	// Additional parameters requested by current drivers and monitoring agents.
	"cursorTimeoutMillis": true, "maxCursors": true, "quiet": true,
	"replSetName": true, "clusterAuthMode": true, "journalCommitInterval": true,
	"enableFlowControl": true, "flowControlTargetLagSeconds": true,
	"flowControlWarnThresholdSeconds": true, "oplogSize": true,
	"wireObjectCheck": true, "maxWireVersion": true,
}

func parseGetParameterRequest(r *argReader) (*GetParameterRequest, error) {
	v, err := r.require("getParameter")
	if err != nil {
		return nil, err
	}
	req := &GetParameterRequest{}
	switch v.Kind {
	case core.KindString:
		if v.Str != "*" {
			return nil, badValuef("BSON field 'getParameter' string value must be '*'")
		}
		req.Wildcard = true
	case core.KindInt32:
		if v.Int32 != 1 {
			return nil, badValuef("BSON field 'getParameter' must be 1 or '*'")
		}
	case core.KindInt64:
		if v.Int64 != 1 {
			return nil, badValuef("BSON field 'getParameter' must be 1 or '*'")
		}
	case core.KindDouble:
		if v.Double != 1 {
			return nil, badValuef("BSON field 'getParameter' must be 1 or '*'")
		}
	case core.KindBool:
		if !v.Bool {
			return nil, badValuef("BSON field 'getParameter' must be 1 or '*'")
		}
	default:
		return nil, typeErr("getParameter", "number or string", v)
	}
	if !req.Wildcard {
		for k := range r.values {
			if k == "getParameter" {
				continue
			}
			if !knownGetParameters[k] {
				return nil, badValuef("BSON field 'getParameter.%s' is an unknown parameter", k)
			}
			r.used[k] = true
			switch r.values[k].Kind {
			case core.KindInt32, core.KindInt64, core.KindDouble, core.KindBool:
			default:
				return nil, typeErr("getParameter."+k, "number or bool", r.values[k])
			}
			req.Params = append(req.Params, k)
		}
		if len(req.Params) == 0 {
			return nil, badValuef("getParameter requires at least one parameter name or '*'")
		}
	} else {
		for k := range r.values {
			if k != "getParameter" {
				return nil, badValuef("BSON field 'getParameter.%s' cannot be combined with '*'", k)
			}
		}
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseSessionList(field string, v core.Value) ([]SessionID, error) {
	arr, err := wantArray(field, v)
	if err != nil {
		return nil, err
	}
	if len(arr) > 10000 {
		return nil, badValuef("BSON field '%s' exceeds maximum 10000 sessions", field)
	}
	out := make([]SessionID, 0, len(arr))
	for i, e := range arr {
		d, err := wantDoc(field+"["+itoa(i)+"]", e)
		if err != nil {
			return nil, err
		}
		if len(d) != 1 || d[0].Key != "id" {
			return nil, badValuef("BSON field '%s[%d]' must contain only 'id'", field, i)
		}
		id, err := decodeSessionIDValue(d[0].Value)
		if err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, nil
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func parseEndSessionsRequest(r *argReader, cmd string) (*EndSessionsRequest, error) {
	v, err := r.require(cmd)
	if err != nil {
		return nil, err
	}
	ids, err := parseSessionList(cmd, v)
	if err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &EndSessionsRequest{Sessions: ids}, nil
}

func parseRefreshSessionsRequest(r *argReader) (*RefreshSessionsRequest, error) {
	v, err := r.require("refreshSessions")
	if err != nil {
		return nil, err
	}
	ids, err := parseSessionList("refreshSessions", v)
	if err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &RefreshSessionsRequest{Sessions: ids}, nil
}

func saslPayloadBytes(field string, v core.Value) ([]byte, error) {
	if v.Kind != core.KindBinary {
		return nil, typeErr(field, "binData", v)
	}
	if v.Subtype != 0 {
		// Mongo SASL payloads use generic binary subtype 0.
		return nil, badValuef("BSON field '%s' must use binary subtype 0", field)
	}
	if len(v.Bytes) > 16*1024 {
		return nil, badValuef("BSON field '%s' SASL payload too large", field)
	}
	return append([]byte(nil), v.Bytes...), nil
}

func parseSaslStartRequest(r *argReader) (*SaslStartRequest, error) {
	v, err := r.require("saslStart")
	if err != nil {
		return nil, err
	}
	if err := wantOne("saslStart", v); err != nil {
		return nil, err
	}
	mv, err := r.require("mechanism")
	if err != nil {
		return nil, err
	}
	mech, err := wantNonEmptyString("mechanism", mv)
	if err != nil {
		return nil, err
	}
	pv, err := r.require("payload")
	if err != nil {
		return nil, err
	}
	payload, err := saslPayloadBytes("payload", pv)
	if err != nil {
		return nil, err
	}
	req := &SaslStartRequest{Mechanism: mech, Payload: payload, AutoAuthorize: 1}
	if v, ok := r.get("autoAuthorize"); ok {
		n, err := wantNonNegativeInt64("autoAuthorize", v)
		if err != nil {
			return nil, err
		}
		req.AutoAuthorize = int(n)
	}
	if v, ok := r.get("options"); ok {
		d, err := wantDoc("options", v)
		if err != nil {
			return nil, err
		}
		for _, f := range d {
			if f.Key != "skipEmptyExchange" {
				return nil, badValuef("BSON field 'options.%s' is an unknown field", f.Key)
			}
			if _, err := wantBool("options.skipEmptyExchange", f.Value); err != nil {
				return nil, err
			}
		}
		req.Options = &d
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseSaslContinueRequest(r *argReader) (*SaslContinueRequest, error) {
	v, err := r.require("saslContinue")
	if err != nil {
		return nil, err
	}
	if err := wantOne("saslContinue", v); err != nil {
		return nil, err
	}
	cv, err := r.require("conversationId")
	if err != nil {
		return nil, err
	}
	cid, err := wantInt64("conversationId", cv)
	if err != nil {
		return nil, err
	}
	pv, err := r.require("payload")
	if err != nil {
		return nil, err
	}
	payload, err := saslPayloadBytes("payload", pv)
	if err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &SaslContinueRequest{ConversationID: cid, Payload: payload}, nil
}

func parseSaslSupportedMechsRequest(r *argReader) (*SaslSupportedMechsRequest, error) {
	v, err := r.require("saslSupportedMechs")
	if err != nil {
		return nil, err
	}
	s, err := wantNonEmptyString("saslSupportedMechs", v)
	if err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &SaslSupportedMechsRequest{UserSpec: s}, nil
}

func parseTransactionRequest(r *argReader, cmd string, env *CommandEnvelope) (*TransactionRequest, error) {
	v, err := r.require(cmd)
	if err != nil {
		return nil, err
	}
	if err := wantOne(cmd, v); err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	if !env.HasTxnNumber {
		return nil, badValuef("Transaction command '%s' requires txnNumber", cmd)
	}
	if !env.HasSession {
		return nil, badValuef("Transaction command '%s' requires lsid", cmd)
	}
	if env.Autocommit != nil && *env.Autocommit {
		return nil, badValuef("Transaction command '%s' requires autocommit:false", cmd)
	}
	return &TransactionRequest{Operation: cmd, WriteConcern: env.WriteConcern, ReadConcern: env.ReadConcern}, nil
}
