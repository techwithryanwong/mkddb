package edge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

const (
	MaxScopesPerClient       = 32
	MaxCollectionsPerScope   = 16
	MaxScopeFilterDepth      = 20
	MaxScopeProjectionFields = 64
	ScopeCollectionName      = core.SystemCollScope
)

type ScopePolicy interface {
	Filter(security.Principal, string) (*doc.Filter, error)
	AuthzEpoch() uint64
}

type StoredScope struct {
	ClientID   string
	Owner      security.Principal
	Definition Scope
	AuthzEpoch uint64
}

type scopeKey struct{ client, scope string }
type scopePredicate struct {
	policy     *doc.Filter
	filter     *doc.Filter
	projection *doc.Projection
	paths      []string
}
type compiledScope struct {
	spec        StoredScope
	collections map[string]scopePredicate
}

type ScopeEngine struct {
	mu        sync.RWMutex
	policy    ScopePolicy
	store     *doc.CollectionHandle
	scopes    map[scopeKey]*compiledScope
	coverage  map[string]map[scopeKey]*compiledScope
	evaluated atomic.Uint64
}

// OpenScopeEngine restores persisted definitions and recompiles policy against
// the current authorization epoch. The store must be the internal collection.
func OpenScopeEngine(ctx context.Context, store *doc.CollectionHandle, policy ScopePolicy) (*ScopeEngine, error) {
	e := &ScopeEngine{policy: policy, store: store, scopes: make(map[scopeKey]*compiledScope), coverage: make(map[string]map[scopeKey]*compiledScope)}
	if store == nil {
		return e, nil
	}
	if store.Name != ScopeCollectionName && !strings.HasSuffix(store.Name, "."+ScopeCollectionName) {
		return nil, core.Newf(core.KindValidation, "scope definitions require %s", ScopeCollectionName)
	}
	cursor, err := store.Find(ctx, nil, doc.FindOptions{})
	if err != nil {
		return nil, err
	}
	defer cursor.Close()
	for {
		row, ok, err := cursor.Next(ctx)
		if err != nil {
			return nil, err
		}
		if !ok {
			return e, nil
		}
		var spec StoredScope
		for _, f := range row {
			if f.Key == "definition" {
				if err = json.Unmarshal(f.Value.Bytes, &spec); err != nil {
					return nil, core.Wrap(core.KindCorrupt, err, "decode scope definition")
				}
			}
		}
		scoped, err := e.compile(spec, false)
		if err != nil {
			return nil, err
		}
		e.install(scoped)
	}
}

func (e *ScopeEngine) epoch() uint64 {
	if e.policy == nil {
		return 0
	}
	return e.policy.AuthzEpoch()
}

func (e *ScopeEngine) compile(spec StoredScope, checkPolicy bool) (*compiledScope, error) {
	def := spec.Definition
	if def.ID == "" || spec.ClientID == "" || spec.Owner.Name == "" || len(def.Collections) == 0 || len(def.Collections) > MaxCollectionsPerScope {
		return nil, core.Newf(core.KindValidation, "invalid scope ID, owner or collection count")
	}
	copyDef := Scope{ID: def.ID, Collections: make(map[string]ScopeCollection, len(def.Collections))}
	compiled := &compiledScope{collections: make(map[string]scopePredicate, len(def.Collections))}
	for name, entry := range def.Collections {
		db, coll, ok := strings.Cut(name, ".")
		if !ok {
			return nil, core.Newf(core.KindValidation, "scope collection %q must be qualified", name)
		}
		if err := core.ValidateNamespace(db, coll); err != nil {
			return nil, err
		}
		if len(entry.Fields) > MaxScopeProjectionFields {
			return nil, core.Newf(core.KindValidation, "scope projection field limit exceeded")
		}
		raw := strings.TrimSpace(entry.Filter)
		if raw == "" {
			raw = "{}"
		}
		decoded, err := codec.FromJSON(raw)
		if err != nil {
			return nil, err
		}
		if scopeDepth(core.Value{Kind: core.KindDocument, Doc: decoded}, 1) > MaxScopeFilterDepth {
			return nil, core.Newf(core.KindValidation, "scope filter depth limit exceeded")
		}
		// Top-level conditions are commutative. Embedded document literals keep
		// their ordering because it is significant to BSON equality.
		sort.SliceStable(decoded, func(i, j int) bool { return decoded[i].Key < decoded[j].Key })
		ordered, err := codec.ToExtendedJSON(decoded)
		if err != nil {
			return nil, err
		}
		predicate, err := doc.CompileFilterDocument(decoded)
		if err != nil {
			return nil, err
		}
		var access *doc.Filter
		if e.policy != nil {
			access, err = e.policy.Filter(spec.Owner, name)
			if err != nil && checkPolicy {
				return nil, err
			}
		}
		entry.Fields = append([]string(nil), entry.Fields...)
		sort.Strings(entry.Fields)
		selection := make(map[string]int, len(entry.Fields))
		for _, path := range entry.Fields {
			if _, err := codec.ParsePath(path); err != nil {
				return nil, err
			}
			if selection[path] != 0 {
				return nil, core.Newf(core.KindValidation, "duplicate scope projection field %q", path)
			}
			selection[path] = 1
		}
		var projection *doc.Projection
		if len(selection) > 0 {
			b, err := json.Marshal(selection)
			if err != nil {
				return nil, err
			}
			projection, err = doc.ParseProjection(string(b))
			if err != nil {
				return nil, err
			}
		}
		paths := append(predicate.Fields(), entry.Fields...)
		if access != nil {
			paths = append(paths, access.Fields()...)
		}
		sort.Strings(paths)
		paths = uniqueScopePaths(paths)
		compiled.collections[name] = scopePredicate{policy: access, filter: predicate, projection: projection, paths: paths}
		// The ordered encoding retains order-sensitive embedded document equality.
		entry.Filter = ordered
		copyDef.Collections[name] = entry
	}
	raw, err := json.Marshal(copyDef)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(raw)
	copyDef.Hash = hex.EncodeToString(hash[:])
	spec.Definition = copyDef
	spec.AuthzEpoch = e.epoch()
	compiled.spec = spec
	return compiled, nil
}

func uniqueScopePaths(paths []string) []string {
	out := paths[:0]
	for _, p := range paths {
		if len(out) == 0 || out[len(out)-1] != p {
			out = append(out, p)
		}
	}
	return out
}

func scopeDepth(v core.Value, level int) int {
	maxDepth := level
	for _, f := range v.Doc {
		maxDepth = max(maxDepth, scopeDepth(f.Value, level+1))
	}
	for _, el := range v.Array {
		maxDepth = max(maxDepth, scopeDepth(el, level+1))
	}
	return maxDepth
}

func (e *ScopeEngine) install(next *compiledScope) {
	key := scopeKey{next.spec.ClientID, next.spec.Definition.ID}
	if prev := e.scopes[key]; prev != nil {
		for coll := range prev.collections {
			delete(e.coverage[coll], key)
			if len(e.coverage[coll]) == 0 {
				delete(e.coverage, coll)
			}
		}
	}
	e.scopes[key] = next
	for coll := range next.collections {
		if e.coverage[coll] == nil {
			e.coverage[coll] = make(map[scopeKey]*compiledScope)
		}
		e.coverage[coll][key] = next
	}
}

func (e *ScopeEngine) Put(ctx context.Context, client string, owner security.Principal, definition Scope) (Scope, error) {
	// Clone map/slices before retaining the authenticated identity.
	principal, err := json.Marshal(owner)
	if err != nil {
		return Scope{}, err
	}
	var saved security.Principal
	if err = json.Unmarshal(principal, &saved); err != nil {
		return Scope{}, err
	}
	next, err := e.compile(StoredScope{ClientID: client, Owner: saved, Definition: definition}, true)
	if err != nil {
		return Scope{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	key := scopeKey{client, definition.ID}
	if old := e.scopes[key]; old != nil {
		if old.spec.Owner.Name != owner.Name {
			return Scope{}, core.Newf(core.KindValidation, "scope owner mismatch")
		}
	} else {
		count := 0
		for k := range e.scopes {
			if k.client == client {
				count++
			}
		}
		if count >= MaxScopesPerClient {
			return Scope{}, core.Newf(core.KindValidation, "scope count limit exceeded")
		}
	}
	if e.store != nil {
		idBytes, _ := json.Marshal([]string{client, definition.ID})
		id := core.Value{Kind: core.KindString, Str: string(idBytes)}
		payload, err := json.Marshal(next.spec)
		if err != nil {
			return Scope{}, err
		}
		value := core.Value{Kind: core.KindBinary, Bytes: payload}
		if e.scopes[key] == nil {
			if _, err = e.store.InsertOne(ctx, core.Document{{Key: "_id", Value: id}, {Key: "definition", Value: value}}); err != nil {
				return Scope{}, err
			}
		} else {
			filter, err := doc.CompileFilterDocument(core.Document{{Key: "_id", Value: id}})
			if err != nil {
				return Scope{}, err
			}
			raw, err := codec.ToExtendedJSON(core.Document{{Key: "$set", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "definition", Value: value}}}}})
			if err != nil {
				return Scope{}, err
			}
			update, err := doc.ParseUpdate(raw, nil)
			if err != nil {
				return Scope{}, err
			}
			result, err := e.store.UpdateOne(ctx, filter, update)
			if err != nil {
				return Scope{}, err
			}
			if result.MatchedCount != 1 {
				return Scope{}, core.Newf(core.KindNotFound, "persisted scope is missing")
			}
		}
	}
	e.install(next)
	def := next.spec.Definition
	def.Collections = make(map[string]ScopeCollection, len(next.spec.Definition.Collections))
	for name, c := range next.spec.Definition.Collections {
		c.Fields = append([]string(nil), c.Fields...)
		def.Collections[name] = c
	}
	return def, nil
}

type ScopeMatch struct {
	ClientID, ScopeID, ScopeHash string
	AuthzEpoch                   uint64
	Change                       Change
}

func (e *ScopeEngine) Coverage(client, id, collection string) []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	sc := e.coverage[collection][scopeKey{client, id}]
	if sc == nil {
		return nil
	}
	return append([]string(nil), sc.collections[collection].paths...)
}

func (e *ScopeEngine) Evaluated() uint64 { return e.evaluated.Load() }

func (e *ScopeEngine) Evaluate(namespace string, change Change, before, after core.Document) ([]ScopeMatch, error) {
	e.mu.RLock()
	scopes := make([]*compiledScope, 0, len(e.coverage[namespace]))
	for _, scope := range e.coverage[namespace] {
		scopes = append(scopes, scope)
	}
	e.mu.RUnlock()
	sort.Slice(scopes, func(i, j int) bool {
		a, b := scopes[i].spec, scopes[j].spec
		if a.ClientID != b.ClientID {
			return a.ClientID < b.ClientID
		}
		return a.Definition.ID < b.Definition.ID
	})
	epoch := e.epoch()
	var out []ScopeMatch
	for _, sc := range scopes {
		e.evaluated.Add(1)
		predicate := sc.collections[namespace]
		beforeFilter, afterFilter := predicate.filter, predicate.filter
		authorized := true
		if e.policy != nil {
			current, err := e.policy.Filter(sc.spec.Owner, namespace)
			authorized = err == nil
			if authorized {
				afterFilter, err = doc.AndFilters(predicate.filter, current)
				if err != nil {
					return nil, err
				}
			}
			beforeFilter = afterFilter
			if epoch != sc.spec.AuthzEpoch && predicate.policy != nil {
				beforeFilter, err = doc.AndFilters(predicate.filter, predicate.policy)
				if err != nil {
					return nil, err
				}
			}
		}
		var was, now bool
		var err error
		if before != nil && (authorized || predicate.policy != nil) {
			was, err = beforeFilter.Match(before)
			if err != nil {
				return nil, err
			}
		}
		if after != nil && authorized {
			now, err = afterFilter.Match(after)
			if err != nil {
				return nil, err
			}
		}
		if !was && !now {
			continue
		}
		event := change
		event.Namespace = namespace
		event.UpdatedFields, event.RemovedFields = nil, nil
		if !now {
			event.Op, event.Doc, event.Tombstone = OpScopeExit, nil, true
		} else {
			d := after
			if predicate.projection != nil {
				d, err = predicate.projection.Apply(after)
				if err != nil {
					return nil, err
				}
			}
			event.Doc, err = codec.EncodeBSON(d)
			if err != nil {
				return nil, err
			}
			if !was {
				event.Op = OpInsert
			}
		}
		out = append(out, ScopeMatch{sc.spec.ClientID, sc.spec.Definition.ID, sc.spec.Definition.Hash, epoch, event})
	}
	if epoch != e.epoch() {
		return nil, core.Newf(core.KindConflict, "authorization changed while evaluating %s", namespace)
	}
	return out, nil
}

func (e *ScopeEngine) AuthzEpoch() uint64 { return e.epoch() }

// Get returns the current scope definition for (client, id).
func (e *ScopeEngine) Get(client, id string) (Scope, bool) {
	if e == nil {
		return Scope{}, false
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	sc := e.scopes[scopeKey{client, id}]
	if sc == nil {
		return Scope{}, false
	}
	return cloneScopeDefinition(sc.spec.Definition), true
}

// List returns all scope definitions owned by client sorted by scope id.
func (e *ScopeEngine) List(client string) []Scope {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]Scope, 0)
	for k, sc := range e.scopes {
		if k.client != client {
			continue
		}
		out = append(out, cloneScopeDefinition(sc.spec.Definition))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Delete removes a persisted scope definition for (client, id).
func (e *ScopeEngine) Delete(ctx context.Context, client, id string) error {
	if e == nil {
		return core.Newf(core.KindNotFound, "scope %q not found", id)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	key := scopeKey{client, id}
	sc := e.scopes[key]
	if sc == nil {
		return core.Newf(core.KindNotFound, "scope %q not found", id)
	}
	if e.store != nil {
		idBytes, _ := json.Marshal([]string{client, id})
		filter, err := doc.CompileFilterDocument(core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: string(idBytes)}}})
		if err != nil {
			return err
		}
		if _, err := e.store.DeleteOne(ctx, filter); err != nil {
			return err
		}
	}
	delete(e.scopes, key)
	for coll := range sc.collections {
		delete(e.coverage[coll], key)
		if len(e.coverage[coll]) == 0 {
			delete(e.coverage, coll)
		}
	}
	return nil
}

func cloneScopeDefinition(def Scope) Scope {
	out := Scope{ID: def.ID, Hash: def.Hash, Collections: make(map[string]ScopeCollection, len(def.Collections))}
	for name, c := range def.Collections {
		c.Fields = append([]string(nil), c.Fields...)
		out.Collections[name] = c
	}
	return out
}
