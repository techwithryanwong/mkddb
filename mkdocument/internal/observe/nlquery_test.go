package observe

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
)

type fakeSchemaSource struct {
	mu          sync.Mutex
	collections []string
	docs        map[string][]core.Document
	indexes     map[string][]index.IndexSpec
	encrypted   map[string]map[string]bool
}

func (f *fakeSchemaSource) ListCollections(_ context.Context, namespace string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.collections))
	copy(out, f.collections)
	return out, nil
}

func (f *fakeSchemaSource) SampleDocs(_ context.Context, namespace, collection string, limit int) ([]core.Document, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	docs := f.docs[namespace+"|"+collection]
	if limit > 0 && len(docs) > limit {
		docs = docs[:limit]
	}
	out := make([]core.Document, len(docs))
	for i := range docs {
		out[i] = docs[i].Clone()
	}
	return out, nil
}

func (f *fakeSchemaSource) ListIndexes(_ context.Context, namespace, collection string) ([]index.IndexSpec, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]index.IndexSpec(nil), f.indexes[namespace+"|"+collection]...), nil
}

func (f *fakeSchemaSource) EncryptedFields(namespace, collection string) map[string]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	src := f.encrypted[namespace+"|"+collection]
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]bool, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func mustJSONDoc(t *testing.T, s string) core.Document {
	t.Helper()
	d, err := codec.FromJSON(s)
	if err != nil {
		t.Fatalf("parse doc: %v", err)
	}
	return d
}

func newFakeSchemaSource(t *testing.T) *fakeSchemaSource {
	t.Helper()
	return &fakeSchemaSource{
		collections: []string{"orders", "system.profile", "_sync_scopes"},
		docs: map[string][]core.Document{
			"shop|orders": {
				mustJSONDoc(t, `{"_id":"o1","status":"paid","total":42,"password":"hunter2","apiKey":"sk-live-secret-token","ssn":"123-45-6789","vaultToken":"vault-secret","creditCard":{"$binary":{"base64":"ZW5jcnlwdGVkLWNhcmQ=","subType":"06"}},"blob":"blob-encrypted-value","note":"eyJhbGciOiJIUzI1NiJ9.payload.sig"}`),
				mustJSONDoc(t, `{"_id":"o2","status":"new","total":7,"note":"hello"}`),
			},
		},
		indexes: map[string][]index.IndexSpec{
			"shop|orders": {
				{Name: "status_1", Kind: index.KindBTree, Keys: []index.IndexField{{Path: "status", Dir: index.Asc}}},
				{Name: "password_idx", Kind: index.KindBTree, Keys: []index.IndexField{{Path: "password", Dir: index.Asc}}},
			},
		},
		encrypted: map[string]map[string]bool{
			"shop|orders": {"blob": true},
		},
	}
}

type fakeProvider struct {
	mu       sync.Mutex
	name     string
	model    string
	calls    int
	requests []NLProviderRequest
	response string
	err      error
}

func (f *fakeProvider) Name() string {
	if f.name != "" {
		return f.name
	}
	return "mock"
}

func (f *fakeProvider) Complete(_ context.Context, req NLProviderRequest) (NLProviderResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.requests = append(f.requests, req)
	if f.err != nil {
		return NLProviderResponse{}, f.err
	}
	return NLProviderResponse{Text: f.response, Model: f.model, Provider: f.Name()}, nil
}

func (f *fakeProvider) setResponse(resp string) {
	f.mu.Lock()
	f.response = resp
	f.mu.Unlock()
}

func (f *fakeProvider) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeProvider) lastRequest() NLProviderRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		return NLProviderRequest{}
	}
	return f.requests[len(f.requests)-1]
}

type fakeStatsCatalog struct {
	stats map[string]query.CollectionStats
}

func (f fakeStatsCatalog) CollectionStats(collection string) (query.CollectionStats, bool) {
	st, ok := f.stats[collection]
	return st, ok
}

func nlTestStats(docCount uint64) fakeStatsCatalog {
	return fakeStatsCatalog{stats: map[string]query.CollectionStats{
		"orders": {
			DocCount:   docCount,
			AvgDocSize: 500,
			Fields: map[string]query.FieldStats{
				"status": {NDV: 5},
				"total":  {NDV: 1000},
			},
		},
	}}
}

func newTestNLService(t *testing.T, provider *fakeProvider, source *fakeSchemaSource, mutate func(*NlQueryConfig)) (*NlQueryService, *[]string) {
	t.Helper()
	sampler, err := NewSchemaSampler(DefaultSchemaSamplerConfig(source))
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultNlQueryConfig()
	cfg.AI = AIConfig{Enabled: true, NLQuery: true, DataResidency: "local-test"}
	cfg.Provider = provider
	cfg.Model = "m1"
	cfg.Sampler = sampler
	cfg.Stats = nlTestStats(100000)
	cfg.CostGuard = CostGuard{MaxEstimatedRows: 1e9, MaxEstimatedCost: 1e12}
	audits := new([]string)
	cfg.Audit = func(event string, details map[string]any) error {
		*audits = append(*audits, event)
		return nil
	}
	if mutate != nil {
		mutate(&cfg)
	}
	svc, err := NewNlQueryService(cfg)
	if err != nil {
		t.Fatalf("NewNlQueryService: %v", err)
	}
	return svc, audits
}

func TestNLQueryDisabledByDefaultAndConfigValidation(t *testing.T) {
	svc, err := NewNlQueryService(DefaultNlQueryConfig())
	if err != nil {
		t.Fatalf("zero config service: %v", err)
	}
	if svc.Enabled() {
		t.Fatal("NL query enabled by default")
	}
	if _, err := svc.Translate("show paid orders", "shop"); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("disabled Translate error = %v", err)
	}
	var zero NlQueryService
	if _, err := zero.Translate("x", "shop"); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("zero service Translate error = %v", err)
	}
	if _, err := zero.Propose(context.Background(), "x", "shop"); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("zero service Propose error = %v", err)
	}

	// Config validation.
	if err := (AIConfig{NLQuery: true}).Validate(); err == nil {
		t.Fatal("NL query sub-feature without master switch accepted")
	}
	cfg := DefaultNlQueryConfig()
	cfg.AI = AIConfig{Enabled: true, NLQuery: true}
	if _, err := NewNlQueryService(cfg); err == nil {
		t.Fatal("NL query enabled without provider/sampler accepted")
	}
	sampler, _ := NewSchemaSampler(DefaultSchemaSamplerConfig(newFakeSchemaSource(t)))
	cfg.Provider = &fakeProvider{}
	cfg.Sampler = sampler
	cfg.CostGuard.MaxEstimatedCost = -1
	if _, err := NewNlQueryService(cfg); err == nil {
		t.Fatal("negative cost guard accepted")
	}

	// HTTP provider validation.
	if _, err := NewHTTPProvider(HTTPProviderConfig{Kind: "bogus", Model: "m"}); err == nil {
		t.Fatal("bogus provider kind accepted")
	}
	if _, err := NewHTTPProvider(HTTPProviderConfig{Kind: "openai"}); err == nil {
		t.Fatal("missing model accepted")
	}
	if _, err := NewHTTPProvider(HTTPProviderConfig{Kind: "openai", BaseURL: "http://example.com/v1", Model: "m"}); err == nil {
		t.Fatal("non-loopback http provider accepted")
	}
	if _, err := NewHTTPProvider(HTTPProviderConfig{Kind: "openai", BaseURL: "http://127.0.0.1:9999/v1", Model: "m"}); err != nil {
		t.Fatalf("loopback provider rejected: %v", err)
	}
}

func TestSchemaSamplerRedactsSecretsAndEncryptedFields(t *testing.T) {
	source := newFakeSchemaSource(t)
	sampler, err := NewSchemaSampler(DefaultSchemaSamplerConfig(source))
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := sampler.Build(context.Background(), "shop")
	if err != nil {
		t.Fatal(err)
	}
	if ctx.Epoch == 0 || ctx.Text == "" || len(ctx.Collections) != 1 {
		t.Fatalf("schema context = %+v", ctx)
	}
	for _, want := range []string{"collection: orders", "status", "total", "_id", "status_1(status:1)"} {
		if !strings.Contains(ctx.Text, want) {
			t.Fatalf("schema context missing %q:\n%s", want, ctx.Text)
		}
	}
	for _, banned := range []string{
		"password", "hunter2", "apiKey", "sk-live-secret-token", "123-45-6789",
		"vaultToken", "vault-secret", "creditCard", "ZW5jcnlwdGVkLWNhcmQ", "encrypted-card",
		"blob", "blob-encrypted-value", "eyJhbGciOiJIUzI1NiJ9", "payload.sig", "system.profile",
		"_sync_scopes", "password_idx",
	} {
		if strings.Contains(ctx.Text, banned) {
			t.Fatalf("schema context leaked %q:\n%s", banned, ctx.Text)
		}
	}
	if !strings.Contains(ctx.Text, `note`) || !strings.Contains(ctx.Text, "<redacted>") {
		t.Fatalf("secret-looking sample not redacted:\n%s", ctx.Text)
	}

	// Changing the sampled schema changes the epoch/context.
	epoch1 := ctx.Epoch
	source.mu.Lock()
	source.docs["shop|orders"] = append(source.docs["shop|orders"], mustJSONDoc(t, `{"_id":"o3","region":"eu"}`))
	source.mu.Unlock()
	ctx2, err := sampler.Build(context.Background(), "shop")
	if err != nil {
		t.Fatal(err)
	}
	if ctx2.Epoch == epoch1 || !strings.Contains(ctx2.Text, "region") {
		t.Fatalf("schema change did not alter context/epoch: %+v", ctx2)
	}
}

func TestNLQueryTranslateCachesAuditsAndRedactsPrompt(t *testing.T) {
	source := newFakeSchemaSource(t)
	provider := &fakeProvider{model: "mid", response: `{"language":"mql","query":"{\"find\":\"orders\",\"filter\":{\"status\":\"paid\"},\"limit\":10}","explanation":"paid orders"}`}
	svc, audits := newTestNLService(t, provider, source, nil)

	proposal, err := svc.Propose(context.Background(), "Show   paid ORDERS", "shop")
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if provider.callCount() != 1 {
		t.Fatalf("provider calls = %d", provider.callCount())
	}
	if proposal.Language != "mql" || !proposal.ReadOnly || proposal.Writes {
		t.Fatalf("proposal = %+v", proposal)
	}
	if !proposal.RequiresConfirmation || proposal.Executed || proposal.Cached {
		t.Fatalf("proposal confirmation flags = %+v", proposal)
	}
	if proposal.PlanHash == "" || proposal.Provider != "mock" || proposal.Model != "mid" || proposal.DataResidency != "local-test" {
		t.Fatalf("proposal metadata = %+v", proposal)
	}
	if proposal.SchemaEpoch == 0 || proposal.ID == "" {
		t.Fatalf("proposal ids = %+v", proposal)
	}
	if proposal.NormalizedNL != "show paid orders" {
		t.Fatalf("normalized NL = %q", proposal.NormalizedNL)
	}
	req := provider.lastRequest()
	if req.Model != "m1" || req.SystemPrompt == "" || !strings.Contains(req.Prompt, "status") {
		t.Fatalf("provider request = %+v", req)
	}
	for _, banned := range []string{"password", "hunter2", "sk-live", "creditCard", "blob-encrypted"} {
		if strings.Contains(req.Prompt, banned) {
			t.Fatalf("provider prompt leaked %q:\n%s", banned, req.Prompt)
		}
	}

	// Normalized NL cache hit avoids another provider call.
	hit, err := svc.Propose(context.Background(), "  show   PAID orders ", "shop")
	if err != nil {
		t.Fatal(err)
	}
	if !hit.Cached || hit.ID != proposal.ID || provider.callCount() != 1 {
		t.Fatalf("cache hit = %+v calls=%d", hit, provider.callCount())
	}
	// Different namespace misses cache.
	if _, err := svc.Propose(context.Background(), "show paid orders", "other"); err != nil {
		t.Fatal(err)
	}
	if provider.callCount() != 2 {
		t.Fatalf("namespace cache miss calls = %d", provider.callCount())
	}
	// Schema epoch change misses cache.
	source.mu.Lock()
	source.docs["shop|orders"] = append(source.docs["shop|orders"], mustJSONDoc(t, `{"_id":"o4","region":"us"}`))
	source.mu.Unlock()
	if _, err := svc.Propose(context.Background(), "show paid orders", "shop"); err != nil {
		t.Fatal(err)
	}
	if provider.callCount() != 3 {
		t.Fatalf("schema epoch cache miss calls = %d", provider.callCount())
	}

	events := strings.Join(*audits, ",")
	for _, want := range []string{"ai.nl.query.request", "ai.nl.query.translated", "ai.nl.query.cache_hit"} {
		if !strings.Contains(events, want) {
			t.Fatalf("audit events %q missing %q", events, want)
		}
	}

	// Translate returns the validated query string without executing.
	q, err := svc.Translate("show paid orders", "shop")
	if err != nil || !strings.Contains(q, `"find":"orders"`) {
		t.Fatalf("Translate = %q err=%v", q, err)
	}
	if c, _ := svc.Proposal(proposal.ID); c.Executed {
		t.Fatal("Translate executed proposal")
	}
}

type fakeExecutor struct {
	plans  []query.LogicalPlan
	result any
	err    error
}

func (f *fakeExecutor) exec(_ context.Context, plan query.LogicalPlan) (any, error) {
	f.plans = append(f.plans, plan)
	if f.err != nil {
		return nil, f.err
	}
	return f.result, nil
}

func TestNLQueryValidationRejectionsAndConfirmFlow(t *testing.T) {
	source := newFakeSchemaSource(t)
	exec := &fakeExecutor{result: "ok"}
	provider := &fakeProvider{response: `{"language":"mql","query":"{\"find\":\"orders\",\"filter\":{\"status\":\"paid\"},\"limit\":10}","explanation":"paid"}`}
	svc, _ := newTestNLService(t, provider, source, func(cfg *NlQueryConfig) {
		cfg.Executor = exec.exec
	})
	proposal, err := svc.Propose(context.Background(), "show paid", "shop")
	if err != nil {
		t.Fatal(err)
	}
	// Read-only still requires confirmation by default.
	if _, err := svc.Execute(context.Background(), proposal.ID, false); err == nil {
		t.Fatal("unconfirmed read-only execution allowed")
	} else if ce, ok := core.AsError(err); !ok || ce.Details["reason"] != "confirmation_required" {
		t.Fatalf("confirmation error = %v", err)
	}
	if len(exec.plans) != 0 {
		t.Fatal("executor called before confirmation")
	}
	result, err := svc.Execute(context.Background(), proposal.ID, true)
	if err != nil || result != "ok" || len(exec.plans) != 1 {
		t.Fatalf("confirmed Execute result=%v err=%v plans=%d", result, err, len(exec.plans))
	}
	if p, _ := svc.Proposal(proposal.ID); !p.Executed {
		t.Fatal("proposal not marked executed")
	}
	if _, err := svc.Execute(context.Background(), "missing", true); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing proposal error = %v", err)
	}

	// AutoRunReadOnly opt-in executes read-only proposals without confirmation.
	autoSvc, _ := newTestNLService(t, provider, source, func(cfg *NlQueryConfig) {
		cfg.AI.AutoRunReadOnly = true
		cfg.Executor = exec.exec
	})
	prop2, err := autoSvc.Propose(context.Background(), "show paid orders", "shop")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := autoSvc.Execute(context.Background(), prop2.ID, false); err != nil {
		t.Fatalf("auto-run read-only: %v", err)
	}

	// $where is rejected and never executed.
	whereProvider := &fakeProvider{response: `{"language":"mql","query":"{\"find\":\"orders\",\"filter\":{\"$where\":\"this.status=='paid'\"}}","explanation":"js"}`}
	whereSvc, _ := newTestNLService(t, whereProvider, source, func(cfg *NlQueryConfig) {
		cfg.Executor = exec.exec
	})
	_, err = whereSvc.Propose(context.Background(), "use js", "shop")
	if err == nil || !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("$where error = %v", err)
	}
	if ce, ok := core.AsError(err); !ok || ce.Details["reason"] != "unsafe_query" {
		t.Fatalf("$where reason = %v", err)
	}

	// Writes are rejected by default.
	writeProvider := &fakeProvider{response: `{"language":"sql","query":"DELETE FROM orders","explanation":"delete rows"}`}
	writeSvc, _ := newTestNLService(t, writeProvider, source, func(cfg *NlQueryConfig) {
		cfg.Executor = exec.exec
	})
	if _, err := writeSvc.Propose(context.Background(), "delete all orders", "shop"); err == nil {
		t.Fatal("write proposal accepted without opt-in")
	} else if ce, ok := core.AsError(err); !ok || ce.Details["reason"] != "write_not_allowed" {
		t.Fatalf("write rejection = %v", err)
	}

	// With AllowWrites, writes still require explicit confirmation even with
	// AutoRunReadOnly enabled.
	allowSvc, _ := newTestNLService(t, writeProvider, source, func(cfg *NlQueryConfig) {
		cfg.AI.AllowWrites = true
		cfg.AI.AutoRunReadOnly = true
		cfg.Executor = exec.exec
	})
	wprop, err := allowSvc.Propose(context.Background(), "delete all orders", "shop")
	if err != nil {
		t.Fatalf("allowed write propose: %v", err)
	}
	if wprop.ReadOnly || !wprop.Writes || !wprop.RequiresConfirmation {
		t.Fatalf("write proposal flags = %+v", wprop)
	}
	before := len(exec.plans)
	if _, err := allowSvc.Execute(context.Background(), wprop.ID, false); err == nil {
		t.Fatal("unconfirmed write executed")
	} else if ce, ok := core.AsError(err); !ok || ce.Details["reason"] != "confirmation_required" {
		t.Fatalf("write confirmation error = %v", err)
	}
	if len(exec.plans) != before {
		t.Fatal("executor called for unconfirmed write")
	}
	if _, err := allowSvc.Execute(context.Background(), wprop.ID, true); err != nil {
		t.Fatalf("confirmed write execute: %v", err)
	}

	// Cost guard rejects expensive plans.
	expensiveProvider := &fakeProvider{response: `{"language":"mql","query":"{\"find\":\"orders\",\"filter\":{\"status\":\"paid\"},\"limit\":10}","explanation":"paid"}`}
	costSvc, _ := newTestNLService(t, expensiveProvider, source, func(cfg *NlQueryConfig) {
		cfg.Stats = nlTestStats(1_000_000)
		cfg.CostGuard = CostGuard{MaxEstimatedCost: 10}
	})
	if _, err := costSvc.Propose(context.Background(), "show paid", "shop"); err == nil {
		t.Fatal("cost guard did not reject expensive query")
	} else if ce, ok := core.AsError(err); !ok || ce.Details["reason"] != "cost_guard_cost" {
		t.Fatalf("cost guard error = %v", err)
	}

	// Malformed provider output is rejected.
	badProvider := &fakeProvider{response: "not json"}
	badSvc, _ := newTestNLService(t, badProvider, source, nil)
	if _, err := badSvc.Propose(context.Background(), "show paid", "shop"); err == nil {
		t.Fatal("malformed provider output accepted")
	}
	badLang := &fakeProvider{response: `{"language":"javascript","query":"x","explanation":"x"}`}
	badLangSvc, _ := newTestNLService(t, badLang, source, nil)
	if _, err := badLangSvc.Propose(context.Background(), "show paid", "shop"); err == nil {
		t.Fatal("unsupported language accepted")
	}
}

func TestHTTPProviderOpenAIOllamaAndErrors(t *testing.T) {
	var mu sync.Mutex
	var gotAuth, gotPath string
	var gotBody map[string]any
	openai := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"model":"m1","choices":[{"message":{"role":"assistant","content":"{\"language\":\"mql\",\"query\":\"{}\"}"}}]}`))
	}))
	defer openai.Close()
	p, err := NewHTTPProvider(HTTPProviderConfig{Kind: "openai", BaseURL: openai.URL + "/v1", APIKey: "sk-test", Model: "m1"})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := p.Complete(context.Background(), NLProviderRequest{SystemPrompt: "sys", Prompt: "user"})
	if err != nil {
		t.Fatalf("openai Complete: %v", err)
	}
	if resp.Text == "" || resp.Model != "m1" || resp.Provider != "http-openai" {
		t.Fatalf("openai response = %+v", resp)
	}
	mu.Lock()
	if gotPath != "/v1/chat/completions" || gotAuth != "Bearer sk-test" || gotBody["model"] != "m1" {
		t.Fatalf("openai request path=%q auth=%q body=%v", gotPath, gotAuth, gotBody)
	}
	mu.Unlock()

	ollama := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/chat" {
			t.Errorf("ollama path = %q", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "" {
			t.Errorf("ollama got auth header")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"model":"llama","message":{"role":"assistant","content":"{\"language\":\"sql\",\"query\":\"SELECT 1\"}"}}`))
	}))
	defer ollama.Close()
	op, err := NewHTTPProvider(HTTPProviderConfig{Kind: "ollama", BaseURL: ollama.URL, Model: "llama"})
	if err != nil {
		t.Fatal(err)
	}
	oresp, err := op.Complete(context.Background(), NLProviderRequest{SystemPrompt: "s", Prompt: "p"})
	if err != nil || oresp.Text == "" || oresp.Provider != "http-ollama" {
		t.Fatalf("ollama Complete = %+v err=%v", oresp, err)
	}

	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/ratelimit/") {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"slow"}}`))
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
	}))
	defer errSrv.Close()
	ep, _ := NewHTTPProvider(HTTPProviderConfig{Kind: "openai", BaseURL: errSrv.URL + "/ratelimit/v1", Model: "m"})
	if _, err := ep.Complete(context.Background(), NLProviderRequest{SystemPrompt: "s", Prompt: "p"}); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("429 error kind = %v", err)
	}
	bp, _ := NewHTTPProvider(HTTPProviderConfig{Kind: "openai", BaseURL: errSrv.URL + "/bad/v1", Model: "m"})
	if _, err := bp.Complete(context.Background(), NLProviderRequest{SystemPrompt: "s", Prompt: "p"}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("400 error kind = %v", err)
	}
}
