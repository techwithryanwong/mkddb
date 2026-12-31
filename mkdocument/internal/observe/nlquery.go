package observe

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
)

// --- NL provider seam ---

// NLProviderRequest is one completion request to an LLM provider.
type NLProviderRequest struct {
	Model        string
	SystemPrompt string
	Prompt       string
	Temperature  float64
	MaxTokens    int
}

// NLProviderResponse is one completion result.
type NLProviderResponse struct {
	Text     string
	Model    string
	Provider string
	Usage    map[string]int64
}

// NLProvider is the LLM provider seam; tests inject mocks, deployments select
// HTTPProvider (OpenAI-compatible or Ollama).
type NLProvider interface {
	Name() string
	Complete(ctx context.Context, req NLProviderRequest) (NLProviderResponse, error)
}

// HTTPProviderConfig configures an OpenAI-compatible or Ollama HTTP provider.
type HTTPProviderConfig struct {
	Kind         string // "openai" (default) or "ollama"
	BaseURL      string
	APIKey       string
	Model        string
	MaxTokens    int
	Temperature  float64
	Timeout      time.Duration
	HTTPClient   *http.Client
	ExtraHeaders map[string]string
}

// HTTPProvider calls an OpenAI-compatible /v1/chat/completions endpoint or a
// local Ollama /api/chat endpoint.
type HTTPProvider struct {
	cfg    HTTPProviderConfig
	kind   string
	client *http.Client
	url    string
}

// NewHTTPProvider validates and constructs an HTTP provider adapter.
func NewHTTPProvider(cfg HTTPProviderConfig) (*HTTPProvider, error) {
	kind := strings.ToLower(strings.TrimSpace(cfg.Kind))
	if kind == "" {
		kind = "openai"
	}
	if kind != "openai" && kind != "ollama" {
		return nil, core.Newf(core.KindValidation, "unknown NL provider kind %q (want openai or ollama)", cfg.Kind)
	}
	if strings.TrimSpace(cfg.Model) == "" {
		return nil, core.Newf(core.KindValidation, "NL provider model is required")
	}
	base := strings.TrimSpace(cfg.BaseURL)
	if base == "" {
		if kind == "ollama" {
			base = "http://127.0.0.1:11434"
		} else {
			base = "https://api.openai.com/v1"
		}
	}
	if err := validateProviderURL(base); err != nil {
		return nil, err
	}
	if cfg.Temperature < 0 || cfg.Temperature > 2 {
		return nil, core.Newf(core.KindValidation, "NL provider temperature must be in [0,2]")
	}
	if cfg.MaxTokens < 0 {
		return nil, core.Newf(core.KindValidation, "NL provider max tokens must not be negative")
	}
	client := cfg.HTTPClient
	if client == nil {
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = 30 * time.Second
		}
		client = &http.Client{Timeout: timeout}
	}
	endpoint := buildProviderEndpoint(kind, base)
	return &HTTPProvider{cfg: cfg, kind: kind, client: client, url: endpoint}, nil
}

func validateProviderURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return core.Newf(core.KindValidation, "invalid NL provider base URL")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return core.Newf(core.KindValidation, "NL provider base URL must use http or https")
	}
	if u.Scheme == "http" && !isLoopbackHost(u.Hostname()) {
		return core.Newf(core.KindValidation, "NL provider over non-loopback host requires TLS (https)")
	}
	if u.User != nil {
		return core.Newf(core.KindValidation, "NL provider base URL must not embed credentials")
	}
	return nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func buildProviderEndpoint(kind, base string) string {
	trimmed := strings.TrimRight(base, "/")
	u, err := url.Parse(trimmed)
	if err != nil {
		return trimmed
	}
	path := strings.TrimRight(u.Path, "/")
	if kind == "ollama" {
		if strings.HasSuffix(path, "/api/chat") {
			return trimmed
		}
		u.Path = path + "/api/chat"
		return u.String()
	}
	if strings.HasSuffix(path, "/chat/completions") {
		return trimmed
	}
	if strings.HasSuffix(path, "/v1") {
		u.Path = path + "/chat/completions"
		return u.String()
	}
	u.Path = path + "/v1/chat/completions"
	return u.String()
}

// Name implements NLProvider.
func (p *HTTPProvider) Name() string { return "http-" + p.kind }

type openAIChatRequest struct {
	Model       string              `json:"model"`
	Messages    []openAIChatMessage `json:"messages"`
	Temperature *float64            `json:"temperature,omitempty"`
	MaxTokens   int                 `json:"max_tokens,omitempty"`
	Stream      bool                `json:"stream"`
}

type openAIChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type openAIChatResponse struct {
	Model   string `json:"model"`
	Choices []struct {
		Message openAIChatMessage `json:"message"`
	} `json:"choices"`
	Message openAIChatMessage `json:"message"` // Ollama shape
	Error   *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// Complete implements NLProvider for both OpenAI-compatible and Ollama APIs.
func (p *HTTPProvider) Complete(ctx context.Context, req NLProviderRequest) (NLProviderResponse, error) {
	if p == nil {
		return NLProviderResponse{}, core.Newf(core.KindValidation, "nil NL provider")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	model := req.Model
	if model == "" {
		model = p.cfg.Model
	}
	temp := req.Temperature
	if temp == 0 {
		temp = p.cfg.Temperature
	}
	maxTokens := req.MaxTokens
	if maxTokens == 0 {
		maxTokens = p.cfg.MaxTokens
	}
	payload := openAIChatRequest{
		Model: model,
		Messages: []openAIChatMessage{
			{Role: "system", Content: req.SystemPrompt},
			{Role: "user", Content: req.Prompt},
		},
		MaxTokens: maxTokens,
	}
	if p.kind == "openai" {
		payload.Temperature = &temp
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return NLProviderResponse{}, core.Wrap(core.KindInternal, err, "encode NL provider request")
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(body))
	if err != nil {
		return NLProviderResponse{}, core.Wrap(core.KindValidation, err, "build NL provider request")
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	if p.cfg.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)
	}
	for k, v := range p.cfg.ExtraHeaders {
		httpReq.Header.Set(k, v)
	}
	resp, err := p.client.Do(httpReq)
	if err != nil {
		if ctx.Err() != nil {
			return NLProviderResponse{}, core.Wrap(core.KindTimeout, err, "NL provider request canceled")
		}
		return NLProviderResponse{}, core.Wrap(core.KindIO, err, "NL provider request failed")
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return NLProviderResponse{}, core.Wrap(core.KindIO, err, "read NL provider response")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var parsed openAIChatResponse
		_ = json.Unmarshal(data, &parsed)
		msg := ""
		if parsed.Error != nil {
			msg = parsed.Error.Message
		}
		if msg == "" {
			msg = http.StatusText(resp.StatusCode)
		}
		kind := core.KindInternal
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			kind = core.KindOverloaded
		} else if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			kind = core.KindUnsupported
		} else if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			kind = core.KindValidation
		}
		return NLProviderResponse{}, core.Newf(kind, "NL provider HTTP %d: %s", resp.StatusCode, msg)
	}
	var parsed openAIChatResponse
	if err := json.Unmarshal(data, &parsed); err != nil {
		return NLProviderResponse{}, core.Wrap(core.KindCorrupt, err, "decode NL provider response")
	}
	text := ""
	if len(parsed.Choices) > 0 {
		text = parsed.Choices[0].Message.Content
	}
	if strings.TrimSpace(text) == "" {
		text = parsed.Message.Content
	}
	if strings.TrimSpace(text) == "" {
		if parsed.Error != nil {
			return NLProviderResponse{}, core.Newf(core.KindInternal, "NL provider error: %s", parsed.Error.Message)
		}
		return NLProviderResponse{}, core.Newf(core.KindCorrupt, "NL provider response contained no message content")
	}
	return NLProviderResponse{Text: text, Model: firstNonEmpty(parsed.Model, model), Provider: p.Name()}, nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// --- schema sampling ---

// SchemaSource supplies the schema sampler with collection names, sample
// documents and index definitions.
type SchemaSource interface {
	ListCollections(ctx context.Context, namespace string) ([]string, error)
	SampleDocs(ctx context.Context, namespace, collection string, limit int) ([]core.Document, error)
	ListIndexes(ctx context.Context, namespace, collection string) ([]index.IndexSpec, error)
}

// EncryptedFieldsProvider optionally reports fields marked encrypted in the
// collection schema (in addition to encrypted BSON binary subtype 6 detection).
type EncryptedFieldsProvider interface {
	EncryptedFields(namespace, collection string) map[string]bool
}

// SchemaField describes one sampled field path.
type SchemaField struct {
	Path      string   `json:"path"`
	Types     []string `json:"types"`
	Samples   []string `json:"samples,omitempty"`
	Encrypted bool     `json:"encrypted,omitempty"`
	Redacted  bool     `json:"redacted,omitempty"`
}

// CollectionSchemaInfo is the sampled schema of one collection.
type CollectionSchemaInfo struct {
	Collection string        `json:"collection"`
	Sampled    int           `json:"sampled_docs"`
	Fields     []SchemaField `json:"fields"`
	Indexes    []string      `json:"indexes,omitempty"`
}

// SchemaContext is the redacted, sampled schema description sent to a provider.
type SchemaContext struct {
	Namespace   string                 `json:"namespace"`
	Epoch       uint64                 `json:"epoch"`
	Collections []CollectionSchemaInfo `json:"collections"`
	Text        string                 `json:"-"`
}

// SchemaSamplerConfig configures SchemaSampler. Chat only gets sampled,
// redacted schema context: encrypted and sensitive fields are excluded.
type SchemaSamplerConfig struct {
	Source               SchemaSource
	MaxCollections       int
	SampleDocs           int
	MaxFields            int
	MaxSamplesPerField   int
	MaxSampleValueLen    int
	MaxDepth             int
	OmitSampleValues     bool
	ExtraSensitiveFields []string
	MaxContextBytes      int
}

// DefaultSchemaSamplerConfig returns sampling defaults.
func DefaultSchemaSamplerConfig(source SchemaSource) SchemaSamplerConfig {
	return SchemaSamplerConfig{
		Source:             source,
		MaxCollections:     16,
		SampleDocs:         50,
		MaxFields:          64,
		MaxSamplesPerField: 3,
		MaxSampleValueLen:  48,
		MaxDepth:           4,
		MaxContextBytes:    32 << 10,
	}
}

// SchemaSampler builds redacted schema context for NL -> query translation.
type SchemaSampler struct {
	cfg SchemaSamplerConfig
}

// NewSchemaSampler validates cfg and builds a sampler.
func NewSchemaSampler(cfg SchemaSamplerConfig) (*SchemaSampler, error) {
	def := DefaultSchemaSamplerConfig(cfg.Source)
	if cfg.MaxCollections <= 0 {
		cfg.MaxCollections = def.MaxCollections
	}
	if cfg.SampleDocs <= 0 {
		cfg.SampleDocs = def.SampleDocs
	}
	if cfg.MaxFields <= 0 {
		cfg.MaxFields = def.MaxFields
	}
	if cfg.MaxSamplesPerField <= 0 {
		cfg.MaxSamplesPerField = def.MaxSamplesPerField
	}
	if cfg.MaxSampleValueLen <= 0 {
		cfg.MaxSampleValueLen = def.MaxSampleValueLen
	}
	if cfg.MaxDepth <= 0 {
		cfg.MaxDepth = def.MaxDepth
	}
	if cfg.MaxContextBytes <= 0 {
		cfg.MaxContextBytes = def.MaxContextBytes
	}
	if cfg.Source == nil {
		return nil, core.Newf(core.KindValidation, "schema sampler requires a schema source")
	}
	if cfg.MaxCollections > 256 || cfg.SampleDocs > 1000 || cfg.MaxFields > 1024 || cfg.MaxContextBytes > 1<<20 {
		return nil, core.Newf(core.KindValidation, "schema sampler bounds exceed limits")
	}
	return &SchemaSampler{cfg: cfg}, nil
}

func isReservedCollection(name string) bool {
	n := strings.ToLower(name)
	return strings.HasPrefix(n, "system.") || strings.HasPrefix(n, "_sync") ||
		strings.HasPrefix(n, "encryption.") || strings.HasPrefix(n, "config.") ||
		strings.HasPrefix(n, "local.") || strings.Contains(n, "__keyvault") ||
		n == "system.profile"
}

func isSensitiveField(path string) bool {
	for _, seg := range strings.Split(strings.ToLower(path), ".") {
		seg = strings.TrimSpace(seg)
		if seg == "" {
			continue
		}
		switch seg {
		case "pin", "pwd", "auth", "ssn":
			return true
		}
		for _, needle := range []string{
			"password", "passwd", "secret", "token", "apikey", "api_key", "accesskey",
			"access_key", "credential", "privatekey", "private_key", "creditcard",
			"credit_card", "cardnumber", "card_number", "cvv", "cvc", "social_security",
			"session_id", "sessionid", "sessiontoken", "session_token", "authorization",
			"cookie", "salt", "verifier", "refresh_token", "private",
		} {
			if strings.Contains(seg, needle) {
				return true
			}
		}
	}
	return false
}

func fieldExcluded(path string, extra []string, encrypted map[string]bool) bool {
	for enc := range encrypted {
		if path == enc || strings.HasPrefix(path, enc+".") {
			return true
		}
	}
	for _, ex := range extra {
		ex = strings.TrimSpace(strings.ToLower(ex))
		if ex == "" {
			continue
		}
		lp := strings.ToLower(path)
		if lp == ex || strings.HasPrefix(lp, ex+".") {
			return true
		}
	}
	return isSensitiveField(path)
}

type fieldAccumulator struct {
	types     map[string]bool
	samples   []string
	encrypted bool
}

// Build samples all collections in namespace and renders redacted schema text.
func (s *SchemaSampler) Build(ctx context.Context, namespace string) (SchemaContext, error) {
	if s == nil || s.cfg.Source == nil {
		return SchemaContext{}, core.Newf(core.KindValidation, "schema sampler is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(namespace) == "" {
		namespace = "default"
	}
	names, err := s.cfg.Source.ListCollections(ctx, namespace)
	if err != nil {
		return SchemaContext{}, err
	}
	sort.Strings(names)
	ctxOut := SchemaContext{Namespace: namespace}
	var b strings.Builder
	fmt.Fprintf(&b, "namespace: %s\n", namespace)
	count := 0
	for _, collection := range names {
		if count >= s.cfg.MaxCollections {
			break
		}
		if isReservedCollection(collection) {
			continue
		}
		count++
		info, err := s.sampleCollection(ctx, namespace, collection)
		if err != nil {
			return SchemaContext{}, err
		}
		ctxOut.Collections = append(ctxOut.Collections, info)
		fmt.Fprintf(&b, "collection: %s (sampled %d docs)\n", info.Collection, info.Sampled)
		for _, f := range info.Fields {
			fmt.Fprintf(&b, "  %s: %s", f.Path, strings.Join(f.Types, "|"))
			if len(f.Samples) > 0 {
				fmt.Fprintf(&b, " samples=%s", strings.Join(f.Samples, ","))
			}
			b.WriteByte('\n')
		}
		if len(info.Indexes) > 0 {
			fmt.Fprintf(&b, "  indexes: %s\n", strings.Join(info.Indexes, "; "))
		}
	}
	text := b.String()
	if len(text) > s.cfg.MaxContextBytes {
		text = truncateUTF8(text, s.cfg.MaxContextBytes)
	}
	ctxOut.Text = text
	ctxOut.Epoch = schemaEpoch(namespace, text)
	return ctxOut, nil
}

func (s *SchemaSampler) sampleCollection(ctx context.Context, namespace, collection string) (CollectionSchemaInfo, error) {
	info := CollectionSchemaInfo{Collection: collection}
	docs, err := s.cfg.Source.SampleDocs(ctx, namespace, collection, s.cfg.SampleDocs)
	if err != nil {
		return CollectionSchemaInfo{}, err
	}
	if len(docs) > s.cfg.SampleDocs {
		docs = docs[:s.cfg.SampleDocs]
	}
	info.Sampled = len(docs)
	encrypted := map[string]bool{}
	if provider, ok := s.cfg.Source.(EncryptedFieldsProvider); ok {
		for k, v := range provider.EncryptedFields(namespace, collection) {
			if v && k != "" {
				encrypted[strings.ToLower(k)] = true
			}
		}
	}
	fields := map[string]*fieldAccumulator{}
	for _, doc := range docs {
		s.walkDoc(doc, "", 0, fields, encrypted, s.cfg.ExtraSensitiveFields)
	}
	paths := make([]string, 0, len(fields))
	for p, acc := range fields {
		if acc.encrypted || fieldExcluded(p, s.cfg.ExtraSensitiveFields, encrypted) {
			delete(fields, p)
			continue
		}
		paths = append(paths, p)
	}
	sort.Strings(paths)
	if len(paths) > s.cfg.MaxFields {
		paths = paths[:s.cfg.MaxFields]
	}
	for _, p := range paths {
		acc := fields[p]
		types := make([]string, 0, len(acc.types))
		for t := range acc.types {
			types = append(types, t)
		}
		sort.Strings(types)
		info.Fields = append(info.Fields, SchemaField{Path: p, Types: types, Samples: acc.samples})
	}
	if s.cfg.Source != nil {
		specs, err := s.cfg.Source.ListIndexes(ctx, namespace, collection)
		if err != nil {
			return CollectionSchemaInfo{}, err
		}
		var indexDescs []string
		for _, spec := range specs {
			if spec.Name == "" || spec.Hidden {
				continue
			}
			blocked := false
			parts := make([]string, 0, len(spec.Keys))
			for _, k := range spec.Keys {
				if fieldExcluded(k.Path, s.cfg.ExtraSensitiveFields, encrypted) {
					blocked = true
					break
				}
				dir := "1"
				if k.Dir == index.Desc {
					dir = "-1"
				}
				parts = append(parts, k.Path+":"+dir)
			}
			if blocked || len(parts) == 0 {
				continue
			}
			desc := spec.Name + "(" + strings.Join(parts, ",") + ")"
			if spec.Unique {
				desc += " unique"
			}
			indexDescs = append(indexDescs, desc)
		}
		sort.Strings(indexDescs)
		info.Indexes = indexDescs
	}
	return info, nil
}

func (s *SchemaSampler) walkDoc(doc core.Document, prefix string, depth int, fields map[string]*fieldAccumulator, encrypted map[string]bool, extra []string) {
	if depth > s.cfg.MaxDepth {
		return
	}
	for _, f := range doc {
		if f.Key == "" || strings.HasPrefix(f.Key, "$") {
			continue
		}
		path := f.Key
		if prefix != "" {
			path = prefix + "." + f.Key
		}
		if fieldExcluded(path, extra, encrypted) {
			continue
		}
		if valueHasEncryptedBinary(f.Value) {
			encrypted[strings.ToLower(path)] = true
			continue
		}
		if len(fields) >= s.cfg.MaxFields*4 && fields[path] == nil {
			continue
		}
		acc, ok := fields[path]
		if !ok {
			acc = &fieldAccumulator{types: map[string]bool{}}
			fields[path] = acc
		}
		acc.types[f.Value.TypeName()] = true
		if !s.cfg.OmitSampleValues && f.Value.Kind != core.KindDocument && f.Value.Kind != core.KindArray {
			s.addSample(acc, f.Value)
		}
		switch f.Value.Kind {
		case core.KindDocument:
			s.walkDoc(f.Value.Doc, path, depth+1, fields, encrypted, extra)
		case core.KindArray:
			for _, item := range f.Value.Array {
				if item.Kind == core.KindDocument {
					s.walkDoc(item.Doc, path, depth+1, fields, encrypted, extra)
					break
				}
				if item.Kind != core.KindArray && item.Kind != core.KindDocument {
					acc.types[item.TypeName()] = true
					if !s.cfg.OmitSampleValues {
						s.addSample(acc, item)
					}
					break
				}
			}
		}
	}
}

func valueHasEncryptedBinary(v core.Value) bool {
	const encryptedBSONSubtype = 6
	switch v.Kind {
	case core.KindBinary:
		return v.Subtype == encryptedBSONSubtype
	case core.KindArray:
		for _, e := range v.Array {
			if valueHasEncryptedBinary(e) {
				return true
			}
		}
	}
	return false
}

func (s *SchemaSampler) addSample(acc *fieldAccumulator, v core.Value) {
	if len(acc.samples) >= s.cfg.MaxSamplesPerField {
		return
	}
	sample := formatSampleValue(v, s.cfg.MaxSampleValueLen)
	if sample == "" {
		return
	}
	for _, existing := range acc.samples {
		if existing == sample {
			return
		}
	}
	acc.samples = append(acc.samples, sample)
}

func formatSampleValue(v core.Value, maxLen int) string {
	var raw string
	switch v.Kind {
	case core.KindString:
		raw = v.Str
		if looksLikeSecret(raw) {
			return `"<redacted>"`
		}
		raw = strings.ReplaceAll(raw, "\n", " ")
		raw = strings.ReplaceAll(raw, "\r", " ")
		if utf8.RuneCountInString(raw) > maxLen {
			raw = string([]rune(raw)[:maxLen])
		}
		return fmt.Sprintf("%q", raw)
	case core.KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	case core.KindInt32:
		return fmt.Sprintf("%d", v.Int32)
	case core.KindInt64:
		return fmt.Sprintf("%d", v.Int64)
	case core.KindDouble:
		return fmt.Sprintf("%g", v.Double)
	case core.KindDateTime:
		return fmt.Sprintf("%d", v.TimeMs)
	case core.KindObjectIDValue:
		return v.OID.Hex()
	case core.KindNull:
		return "null"
	default:
		return ""
	}
}

func looksLikeSecret(s string) bool {
	low := strings.ToLower(s)
	for _, marker := range []string{"bearer ", "password=", "secret=", "token=", "apikey=", "api_key="} {
		if strings.Contains(low, marker) {
			return true
		}
	}
	if strings.HasPrefix(s, "eyJ") && len(s) > 20 {
		return true
	}
	for _, prefix := range []string{"sk-", "ghp_", "gho_", "AKIA", "xoxb-", "xoxp-"} {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	if len(s) >= 32 && isHexString(s) {
		return true
	}
	return false
}

func isHexString(s string) bool {
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return false
		}
	}
	return len(s) > 0
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func schemaEpoch(namespace, text string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(namespace))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(text))
	epoch := h.Sum64()
	if epoch == 0 {
		epoch = 1
	}
	return epoch
}

// --- query validation ---

// CostGuard bounds the estimated cost of a generated query before execution.
type CostGuard struct {
	MaxEstimatedRows float64
	MaxEstimatedCost float64
}

// QueryValidation is the validation result for a proposed query.
type QueryValidation struct {
	Language      string
	ReadOnly      bool
	Writes        bool
	PlanHash      string
	PlanSummary   string
	EstimatedRows float64
	EstimatedCost float64
	Plan          query.LogicalPlan
}

func detectWrites(plan *query.LogicalPlan) bool {
	if plan == nil {
		return false
	}
	switch plan.Kind {
	case query.PlanCommand, query.PlanOut, query.PlanMerge:
		return true
	}
	if plan.Input != nil && detectWrites(plan.Input) {
		return true
	}
	for i := range plan.Inputs {
		if detectWrites(&plan.Inputs[i]) {
			return true
		}
	}
	return false
}

// ValidateNLQuery parses a proposed MQL or SQL query, rejects $where / JS and
// write plans unless allowed, and applies the EXPLAIN cost guard. It never
// executes the query.
func ValidateNLQuery(language, queryText string, stats query.StatsCatalog, guard CostGuard, allowWrites bool) (QueryValidation, error) {
	language = strings.ToLower(strings.TrimSpace(language))
	queryText = strings.TrimSpace(queryText)
	if queryText == "" {
		return QueryValidation{}, core.Newf(core.KindValidation, "proposed query is empty")
	}
	lower := strings.ToLower(queryText)
	for _, banned := range []string{"$where", "$function", "$accumulator"} {
		if strings.Contains(lower, banned) {
			return QueryValidation{}, &core.Error{
				Kind:    core.KindUnsupported,
				Msg:     fmt.Sprintf("%s is not allowed in AI-generated queries", banned),
				Details: map[string]string{"reason": "unsafe_query", "operator": banned},
			}
		}
	}
	if language == "" {
		if strings.HasPrefix(lower, "select") || strings.HasPrefix(lower, "with") || strings.HasPrefix(lower, "insert") ||
			strings.HasPrefix(lower, "update") || strings.HasPrefix(lower, "delete") {
			language = "sql"
		} else {
			language = "mql"
		}
	}
	var plan query.LogicalPlan
	var err error
	switch language {
	case "mql":
		plan, err = query.ParseFind(queryText)
		if err != nil {
			plan, err = query.ParseAggregate(queryText)
			if err != nil {
				return QueryValidation{}, core.Wrap(core.KindValidation, err, "invalid MQL query")
			}
		}
	case "sql":
		plan, err = query.ParseSQL(queryText)
		if err != nil {
			return QueryValidation{}, core.Wrap(core.KindValidation, err, "invalid SQL query")
		}
	default:
		return QueryValidation{}, core.Newf(core.KindValidation, "unsupported query language %q (want mql or sql)", language)
	}
	if err := query.ValidatePlan(&plan); err != nil {
		return QueryValidation{}, core.Wrap(core.KindValidation, err, "invalid query plan")
	}
	writes := detectWrites(&plan)
	if writes && !allowWrites {
		return QueryValidation{}, &core.Error{
			Kind:    core.KindValidation,
			Msg:     "write queries require explicit AI write opt-in and confirmation",
			Details: map[string]string{"reason": "write_not_allowed"},
		}
	}
	optimizer := query.NewOptimizer(query.OptimizerConfig{})
	res, err := optimizer.OptimizeDetailed(plan, stats, query.OptimizerConfig{})
	if err != nil {
		return QueryValidation{}, core.Wrap(core.KindValidation, err, "optimize proposed query")
	}
	summary := query.RenderLogicalPlan(&res.Plan)
	if ex, eerr := query.BuildExplain(&res.Plan, stats, nil, nil); eerr == nil && ex != nil && ex.Root != nil {
		summary = query.RenderText(ex.Root)
	}
	if guard.MaxEstimatedRows > 0 && res.Rows > guard.MaxEstimatedRows {
		return QueryValidation{}, &core.Error{
			Kind: core.KindValidation,
			Msg:  fmt.Sprintf("query estimated rows %.0f exceeds guard %.0f", res.Rows, guard.MaxEstimatedRows),
			Details: map[string]string{
				"reason": "cost_guard_rows",
				"rows":   fmt.Sprintf("%.0f", res.Rows),
				"limit":  fmt.Sprintf("%.0f", guard.MaxEstimatedRows),
			},
		}
	}
	if guard.MaxEstimatedCost > 0 && res.Cost.Total > guard.MaxEstimatedCost {
		return QueryValidation{}, &core.Error{
			Kind: core.KindValidation,
			Msg:  fmt.Sprintf("query estimated cost %.1f exceeds guard %.1f", res.Cost.Total, guard.MaxEstimatedCost),
			Details: map[string]string{
				"reason": "cost_guard_cost",
				"cost":   fmt.Sprintf("%.1f", res.Cost.Total),
				"limit":  fmt.Sprintf("%.1f", guard.MaxEstimatedCost),
			},
		}
	}
	return QueryValidation{
		Language:      language,
		ReadOnly:      !writes,
		Writes:        writes,
		PlanHash:      res.PlanHash,
		PlanSummary:   strings.TrimSpace(summary),
		EstimatedRows: res.Rows,
		EstimatedCost: res.Cost.Total,
		Plan:          res.Plan,
	}, nil
}

// --- NL query service ---

// NlQueryConfig configures the NL -> MQL/SQL translation service. The zero
// value is disabled.
type NlQueryConfig struct {
	AI           AIConfig
	Provider     NLProvider
	Sampler      *SchemaSampler
	Stats        query.StatsCatalog
	Executor     func(ctx context.Context, plan query.LogicalPlan) (any, error)
	Audit        AuditHook
	CacheSize    int
	CostGuard    CostGuard
	Model        string
	SystemPrompt string
	Now          func() time.Time
}

// DefaultNlQueryConfig returns off-by-default NL query config.
func DefaultNlQueryConfig() NlQueryConfig {
	return NlQueryConfig{CacheSize: 256}
}

// Validate checks NL query configuration and opt-in dependencies.
func (c NlQueryConfig) Validate() error {
	if err := c.AI.Validate(); err != nil {
		return err
	}
	if c.CostGuard.MaxEstimatedRows < 0 || c.CostGuard.MaxEstimatedCost < 0 {
		return core.Newf(core.KindValidation, "cost guard limits must not be negative")
	}
	if c.CacheSize < 0 || c.CacheSize > 100000 {
		return core.Newf(core.KindValidation, "nl query cache size out of range")
	}
	if c.AI.FeatureEnabled(FeatureNLQuery) {
		if c.Provider == nil {
			return core.Newf(core.KindValidation, "nl query feature requires an LLM provider")
		}
		if c.Sampler == nil {
			return core.Newf(core.KindValidation, "nl query feature requires a schema sampler")
		}
	}
	if len(c.SystemPrompt) > 64<<10 {
		return core.Newf(core.KindValidation, "nl query system prompt too large")
	}
	return nil
}

// QueryProposal is a validated, cached, not-yet-executed query proposal.
type QueryProposal struct {
	ID                   string  `json:"id"`
	Language             string  `json:"language"`
	Query                string  `json:"query"`
	Explanation          string  `json:"explanation,omitempty"`
	NormalizedNL         string  `json:"normalized_nl"`
	Namespace            string  `json:"namespace"`
	ReadOnly             bool    `json:"read_only"`
	Writes               bool    `json:"writes"`
	PlanHash             string  `json:"plan_hash,omitempty"`
	PlanSummary          string  `json:"plan_summary,omitempty"`
	EstimatedRows        float64 `json:"estimated_rows"`
	EstimatedCost        float64 `json:"estimated_cost"`
	RequiresConfirmation bool    `json:"requires_confirmation"`
	Executed             bool    `json:"executed"`
	Cached               bool    `json:"cached"`
	CreatedAtMS          int64   `json:"created_at_ms"`
	SchemaEpoch          uint64  `json:"schema_epoch"`
	Provider             string  `json:"provider,omitempty"`
	Model                string  `json:"model,omitempty"`
	DataResidency        string  `json:"data_residency,omitempty"`
}

type nlModelResponse struct {
	Language    string `json:"language"`
	Query       string `json:"query"`
	Explanation string `json:"explanation"`
}

const defaultNLSystemPrompt = `You translate natural language database requests into ONE read-only query for mkdocument.
Return ONLY a JSON object with fields:
  {"language":"mql"|"sql","query":"<query>","explanation":"<short reason>"}
MQL queries are JSON command documents:
  find: {"find":"collection","filter":{...},"projection":{...},"sort":{...},"limit":N}
  aggregate: {"aggregate":"collection","pipeline":[...]}
SQL queries must be a single SELECT statement (or a write only if explicitly permitted by the user policy).
Never use $where, $function, $accumulator, JavaScript, or write stages ($out/$merge) unless the system explicitly allows writes.
Only reference collections, fields and indexes present in the schema context. Keep queries bounded (filter/limit).
The schema context contains sampled/redacted values; never invent fields that are not listed.`

// NlQueryService translates natural language to validated MQL/SQL. It never
// executes queries until confirmation (or explicit read-only auto-run opt-in)
// and caches proposals by normalized NL + namespace + schema epoch.
type NlQueryService struct {
	mu         sync.Mutex
	cfg        NlQueryConfig
	enabled    bool
	now        func() time.Time
	cache      map[string]QueryProposal
	cacheOrder []string
	proposals  map[string]QueryProposal
	seq        uint64
}

// NewNlQueryService constructs the service.
func NewNlQueryService(cfg NlQueryConfig) (*NlQueryService, error) {
	if cfg.CacheSize == 0 {
		cfg.CacheSize = DefaultNlQueryConfig().CacheSize
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &NlQueryService{
		cfg:       cfg,
		enabled:   cfg.AI.FeatureEnabled(FeatureNLQuery),
		now:       now,
		cache:     make(map[string]QueryProposal),
		proposals: make(map[string]QueryProposal),
	}, nil
}

// Enabled reports whether NL query translation is enabled.
func (s *NlQueryService) Enabled() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enabled
}

// SetEnabled toggles the feature flag at runtime (provider/sampler still
// required to serve requests).
func (s *NlQueryService) SetEnabled(enabled bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.cfg.AI.Enabled = enabled
	s.cfg.AI.NLQuery = enabled
	s.enabled = enabled
	s.mu.Unlock()
}

// Translate translates natural language to a validated query (no execution).
func (s *NlQueryService) Translate(nl, namespace string) (string, error) {
	return s.TranslateContext(context.Background(), nl, namespace)
}

// TranslateContext is Translate with context cancellation.
func (s *NlQueryService) TranslateContext(ctx context.Context, nl, namespace string) (string, error) {
	proposal, err := s.Propose(ctx, nl, namespace)
	if err != nil {
		return "", err
	}
	return proposal.Query, nil
}

// Propose runs the full translation pipeline: schema context, provider call,
// parsing/validation, EXPLAIN cost guard, audit and cache. The result is never
// executed; callers must confirm via Execute.
func (s *NlQueryService) Propose(ctx context.Context, nl, namespace string) (QueryProposal, error) {
	if s == nil {
		return QueryProposal{}, core.Newf(core.KindUnsupported, "nl query feature is disabled; opt in with AI.NLQuery and configure a provider")
	}
	s.mu.Lock()
	enabled := s.enabled
	cfg := s.cfg
	s.mu.Unlock()
	if !enabled {
		return QueryProposal{}, &core.Error{
			Kind:    core.KindUnsupported,
			Msg:     "nl query feature is disabled; opt in with AI.NLQuery and configure a provider",
			Details: map[string]string{"reason": "ai_disabled", "feature": string(FeatureNLQuery)},
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	normalizedNL := normalizeNL(nl)
	if normalizedNL == "" {
		return QueryProposal{}, core.Newf(core.KindValidation, "natural language query must not be empty")
	}
	if strings.TrimSpace(namespace) == "" {
		namespace = "default"
	}
	if cfg.Provider == nil || cfg.Sampler == nil {
		return QueryProposal{}, core.Newf(core.KindValidation, "nl query requires a provider and schema sampler")
	}
	schema, err := cfg.Sampler.Build(ctx, namespace)
	if err != nil {
		return QueryProposal{}, err
	}
	cacheKey := fmt.Sprintf("%s\x00%s\x00%d", normalizedNL, namespace, schema.Epoch)
	s.mu.Lock()
	if cached, ok := s.cache[cacheKey]; ok {
		cp := cloneProposal(cached)
		cp.Cached = true
		cp.RequiresConfirmation = true
		cp.Executed = false
		s.mu.Unlock()
		_ = s.audit("ai.nl.query.cache_hit", map[string]any{
			"namespace": namespace, "normalized_nl": normalizedNL, "schema_epoch": schema.Epoch,
			"query_hash": queryHash(cp.Query),
		})
		return cp, nil
	}
	s.mu.Unlock()

	residency := cfg.AI.DataResidency
	if residency == "" {
		residency = "unspecified"
	}
	prompt := buildNLPrompt(schema.Text, nl)
	systemPrompt := cfg.SystemPrompt
	if strings.TrimSpace(systemPrompt) == "" {
		systemPrompt = defaultNLSystemPrompt
	}
	_ = s.audit("ai.nl.query.request", map[string]any{
		"namespace": namespace, "provider": cfg.Provider.Name(), "model": cfg.Model,
		"data_residency": residency, "normalized_nl": normalizedNL,
		"prompt_hash": queryHash(prompt), "schema_epoch": schema.Epoch,
	})
	resp, err := cfg.Provider.Complete(ctx, NLProviderRequest{
		Model: cfg.Model, SystemPrompt: systemPrompt, Prompt: prompt,
	})
	if err != nil {
		_ = s.audit("ai.nl.query.provider_error", map[string]any{
			"namespace": namespace, "provider": cfg.Provider.Name(), "model": cfg.Model,
			"error": err.Error(), "data_residency": residency,
		})
		return QueryProposal{}, err
	}
	parsed, err := parseNLResponse(resp.Text)
	if err != nil {
		_ = s.audit("ai.nl.query.rejected", map[string]any{
			"namespace": namespace, "provider": firstNonEmpty(resp.Provider, cfg.Provider.Name()),
			"model": firstNonEmpty(resp.Model, cfg.Model), "reason": err.Error(),
		})
		return QueryProposal{}, err
	}
	validation, err := ValidateNLQuery(parsed.Language, parsed.Query, cfg.Stats, cfg.CostGuard, cfg.AI.AllowWrites)
	if err != nil {
		_ = s.audit("ai.nl.query.rejected", map[string]any{
			"namespace": namespace, "query": parsed.Query, "language": parsed.Language,
			"reason": err.Error(), "provider": firstNonEmpty(resp.Provider, cfg.Provider.Name()),
			"model": firstNonEmpty(resp.Model, cfg.Model),
		})
		return QueryProposal{}, err
	}
	// Model output cannot override capability checks.
	if validation.Writes && !cfg.AI.AllowWrites {
		return QueryProposal{}, core.Newf(core.KindValidation, "write queries are not permitted")
	}
	providerName := firstNonEmpty(resp.Provider, cfg.Provider.Name())
	modelName := firstNonEmpty(resp.Model, cfg.Model)

	s.mu.Lock()
	s.seq++
	proposal := QueryProposal{
		ID:                   fmt.Sprintf("nlq-%d", s.seq),
		Language:             validation.Language,
		Query:                parsed.Query,
		Explanation:          parsed.Explanation,
		NormalizedNL:         normalizedNL,
		Namespace:            namespace,
		ReadOnly:             validation.ReadOnly,
		Writes:               validation.Writes,
		PlanHash:             validation.PlanHash,
		PlanSummary:          validation.PlanSummary,
		EstimatedRows:        validation.EstimatedRows,
		EstimatedCost:        validation.EstimatedCost,
		RequiresConfirmation: true,
		Executed:             false,
		Cached:               false,
		CreatedAtMS:          s.now().UnixMilli(),
		SchemaEpoch:          schema.Epoch,
		Provider:             providerName,
		Model:                modelName,
		DataResidency:        residency,
	}
	s.proposals[proposal.ID] = proposal
	s.cachePutLocked(cacheKey, proposal)
	s.mu.Unlock()

	_ = s.audit("ai.nl.query.translated", map[string]any{
		"proposal_id": proposal.ID, "namespace": namespace, "language": proposal.Language,
		"query": proposal.Query, "read_only": proposal.ReadOnly, "plan_hash": proposal.PlanHash,
		"estimated_rows": proposal.EstimatedRows, "estimated_cost": proposal.EstimatedCost,
		"provider": providerName, "model": modelName, "data_residency": residency,
		"schema_epoch": schema.Epoch,
	})
	return proposal, nil
}

func (s *NlQueryService) cachePutLocked(key string, proposal QueryProposal) {
	if s.cfg.CacheSize <= 0 {
		return
	}
	if _, exists := s.cache[key]; !exists {
		for len(s.cacheOrder) >= s.cfg.CacheSize {
			oldest := s.cacheOrder[0]
			s.cacheOrder = s.cacheOrder[1:]
			delete(s.cache, oldest)
		}
		s.cacheOrder = append(s.cacheOrder, key)
	}
	s.cache[key] = cloneProposal(proposal)
}

// Proposal returns a previously created proposal by ID.
func (s *NlQueryService) Proposal(id string) (QueryProposal, bool) {
	if s == nil {
		return QueryProposal{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.proposals[id]
	if !ok {
		return QueryProposal{}, false
	}
	return cloneProposal(p), true
}

// Execute runs a proposal's query through the configured executor only after
// confirmation (or read-only auto-run opt-in). Writes always require explicit
// confirmation and AI.AllowWrites. The query is re-validated before execution.
func (s *NlQueryService) Execute(ctx context.Context, proposalID string, confirmed bool) (any, error) {
	if s == nil {
		return nil, core.Newf(core.KindUnsupported, "nl query feature is disabled")
	}
	s.mu.Lock()
	enabled := s.enabled
	cfg := s.cfg
	proposal, ok := s.proposals[proposalID]
	s.mu.Unlock()
	if !enabled {
		return nil, core.Newf(core.KindUnsupported, "nl query feature is disabled")
	}
	if !ok {
		return nil, core.Newf(core.KindNotFound, "nl query proposal %q not found", proposalID)
	}
	if cfg.Executor == nil {
		return nil, core.Newf(core.KindUnsupported, "nl query has no executor configured")
	}
	if proposal.Writes {
		if !cfg.AI.AllowWrites {
			return nil, &core.Error{
				Kind: core.KindValidation, Msg: "write queries are not permitted by AI policy",
				Details: map[string]string{"reason": "write_not_allowed"},
			}
		}
		if !confirmed {
			return nil, &core.Error{
				Kind: core.KindValidation, Msg: "write query execution requires explicit confirmation",
				Details: map[string]string{"reason": "confirmation_required"},
			}
		}
	} else if !confirmed && !cfg.AI.AutoRunReadOnly {
		return nil, &core.Error{
			Kind: core.KindValidation, Msg: "query execution requires confirmation",
			Details: map[string]string{"reason": "confirmation_required"},
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	validation, err := ValidateNLQuery(proposal.Language, proposal.Query, cfg.Stats, cfg.CostGuard, cfg.AI.AllowWrites)
	if err != nil {
		_ = s.audit("ai.nl.query.execution_rejected", map[string]any{
			"proposal_id": proposal.ID, "reason": err.Error(),
		})
		return nil, err
	}
	if validation.Writes != proposal.Writes {
		return nil, core.Newf(core.KindValidation, "query classification changed since proposal")
	}
	result, err := cfg.Executor(ctx, validation.Plan)
	if err != nil {
		_ = s.audit("ai.nl.query.execution_failed", map[string]any{
			"proposal_id": proposal.ID, "query": proposal.Query, "error": err.Error(),
		})
		return nil, err
	}
	s.mu.Lock()
	proposal.Executed = true
	s.proposals[proposalID] = proposal
	s.mu.Unlock()
	_ = s.audit("ai.nl.query.executed", map[string]any{
		"proposal_id": proposal.ID, "namespace": proposal.Namespace, "query": proposal.Query,
		"language": proposal.Language, "read_only": proposal.ReadOnly, "plan_hash": proposal.PlanHash,
		"provider": proposal.Provider, "model": proposal.Model,
		"data_residency": proposal.DataResidency,
	})
	return result, nil
}

func (s *NlQueryService) audit(event string, details map[string]any) error {
	s.mu.Lock()
	hook := s.cfg.Audit
	s.mu.Unlock()
	if hook == nil {
		return nil
	}
	return hook(event, details)
}

func cloneProposal(p QueryProposal) QueryProposal {
	return p
}

func normalizeNL(nl string) string {
	fields := strings.Fields(strings.ToLower(strings.TrimSpace(nl)))
	return strings.Join(fields, " ")
}

func queryHash(q string) string {
	sum := sha256.Sum256([]byte(q))
	return fmt.Sprintf("%x", sum[:8])
}

func buildNLPrompt(schemaText, nl string) string {
	var b strings.Builder
	b.WriteString("Schema context (sampled and redacted):\n")
	b.WriteString(schemaText)
	b.WriteString("\nUser request:\n")
	b.WriteString(nl)
	b.WriteString("\nReturn the JSON object now.")
	return b.String()
}

func parseNLResponse(text string) (nlModelResponse, error) {
	trimmed := strings.TrimSpace(text)
	if strings.HasPrefix(trimmed, "```") {
		trimmed = strings.TrimPrefix(trimmed, "```")
		if idx := strings.IndexByte(trimmed, '\n'); idx >= 0 {
			trimmed = trimmed[idx+1:]
		}
		if end := strings.LastIndex(trimmed, "```"); end >= 0 {
			trimmed = trimmed[:end]
		}
		trimmed = strings.TrimSpace(trimmed)
	}
	if !strings.HasPrefix(trimmed, "{") {
		return nlModelResponse{}, core.Newf(core.KindValidation, "provider response must be a structured JSON object")
	}
	var out nlModelResponse
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil {
		return nlModelResponse{}, core.Wrap(core.KindValidation, err, "provider response JSON is invalid")
	}
	if strings.TrimSpace(out.Query) == "" {
		return nlModelResponse{}, core.Newf(core.KindValidation, "provider response is missing query")
	}
	out.Language = strings.ToLower(strings.TrimSpace(out.Language))
	if out.Language != "" && out.Language != "mql" && out.Language != "sql" {
		return nlModelResponse{}, core.Newf(core.KindValidation, "provider returned unsupported language %q", out.Language)
	}
	return out, nil
}
