package doc

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

type PolicyHook interface {
	Filter(security.Principal, string) (*Filter, error)
	ValidateWrite(security.Principal, string, core.Document) error
}

type actionPolicy interface {
	FilterAction(security.Principal, string, security.Action) (*Filter, error)
}

type policyContextKey struct{}

func WithPrincipal(ctx context.Context, p security.Principal) context.Context {
	return context.WithValue(ctx, policyContextKey{}, p)
}

func PrincipalFromContext(ctx context.Context) (security.Principal, bool) {
	p, ok := ctx.Value(policyContextKey{}).(security.Principal)
	return p, ok && p.Name != ""
}

// AndFilters composes compiled filters without reparsing input or letting a
// caller override a mandatory predicate.
func AndFilters(filters ...*Filter) (*Filter, error) {
	var nodes filterAnd
	for _, f := range filters {
		if f == nil {
			continue
		}
		state, err := f.ensureState()
		if err != nil {
			return nil, err
		}
		if state.node != nil {
			nodes = append(nodes, state.node)
		}
	}
	if len(nodes) == 0 {
		return ParseFilter("")
	}
	return &Filter{state: mqBuildFilterState(nodes)}, nil
}

type DocumentPolicy struct {
	Registry *security.RoleRegistry
	mu       sync.Mutex
	epoch    uint64
	cache    map[policyKey]*Filter
}

type policyKey struct {
	Identity   string
	Collection string
	Action     security.Action
}

func (p *DocumentPolicy) Filter(principal security.Principal, coll string) (*Filter, error) {
	return p.FilterAction(principal, coll, security.ActionFind)
}

func (p *DocumentPolicy) FilterAction(principal security.Principal, coll string, action security.Action) (*Filter, error) {
	if p.Registry == nil || principal.Name == "" {
		return nil, core.Newf(core.KindValidation, "document access requires an authorized principal")
	}
	identity, err := json.Marshal(principal)
	if err != nil {
		return nil, err
	}
	key := policyKey{string(identity), coll, action}
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		epoch := p.Registry.AuthzEpoch()
		if epoch != p.epoch || p.cache == nil {
			p.cache = make(map[policyKey]*Filter)
			p.epoch = epoch
		}
		if cached, ok := p.cache[key]; ok {
			return cached, nil
		}
		raw, err := p.Registry.DocumentFilter(principal, coll, action)
		if err != nil {
			return nil, err
		}
		filter, err := ParseFilter(raw)
		if err != nil {
			return nil, err
		}
		if p.Registry.AuthzEpoch() != epoch {
			continue
		}
		if len(p.cache) >= 1024 {
			clear(p.cache)
		}
		p.cache[key] = filter
		return filter, nil
	}
}

func (p *DocumentPolicy) ValidateWrite(principal security.Principal, coll string, d core.Document) error {
	f, err := p.FilterAction(principal, coll, security.ActionInsert)
	if err != nil {
		return err
	}
	return matchPolicy(f, d)
}

func matchPolicy(f *Filter, d core.Document) error {
	ok, err := f.Match(d)
	if err != nil {
		return err
	}
	if !ok {
		return core.Newf(core.KindValidation, "document rejected by access policy")
	}
	return nil
}

// AuthorizedFilter is the common entry point for scans and index scans,
// including scans used by lookups, distinct and count.
func (h *CollectionHandle) AuthorizedFilter(ctx context.Context, user *Filter, action security.Action) (*Filter, error) {
	if h.Hooks.Policy == nil {
		if user == nil {
			return ParseFilter("")
		}
		return user, nil
	}
	principal, ok := PrincipalFromContext(ctx)
	if !ok {
		return nil, core.Newf(core.KindValidation, "document access requires a principal")
	}
	var f *Filter
	var err error
	if policy, ok := h.Hooks.Policy.(actionPolicy); ok {
		f, err = policy.FilterAction(principal, h.Name, action)
	} else {
		f, err = h.Hooks.Policy.Filter(principal, h.Name)
	}
	if err != nil {
		return nil, err
	}
	return AndFilters(f, user)
}

func (h *CollectionHandle) validatePolicy(ctx context.Context, action security.Action, d core.Document) error {
	if h.Hooks.Policy == nil {
		return nil
	}
	filter, err := h.AuthorizedFilter(ctx, nil, action)
	if err != nil {
		return err
	}
	if err = matchPolicy(filter, d); err != nil {
		return err
	}
	if _, ok := h.Hooks.Policy.(actionPolicy); ok {
		return nil
	}
	principal, _ := PrincipalFromContext(ctx)
	return h.Hooks.Policy.ValidateWrite(principal, h.Name, d)
}

// VisibleChange evaluates both versions independently so a filtered stream
// can emit a removal while withholding the now-restricted post-image.
func (h *CollectionHandle) VisibleChange(ctx context.Context, change DocumentChange) (before, after bool, err error) {
	filter, err := h.AuthorizedFilter(ctx, nil, security.ActionChangeStream)
	if err != nil {
		return false, false, err
	}
	if change.Before != nil {
		before, err = filter.Match(change.Before)
	}
	if err == nil && change.After != nil {
		after, err = filter.Match(change.After)
	}
	return before, after, err
}

func (p *DocumentPolicy) AuthzEpoch() uint64 {
	if p.Registry == nil {
		return 0
	}
	return p.Registry.AuthzEpoch()
}

func (h *CollectionHandle) PolicyEpoch() uint64 {
	if policy, ok := h.Hooks.Policy.(interface{ AuthzEpoch() uint64 }); ok {
		return policy.AuthzEpoch()
	}
	return 0
}
