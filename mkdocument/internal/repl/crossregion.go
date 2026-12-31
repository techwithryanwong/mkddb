package repl

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Cross-region async replication and global tables with per-collection conflict
// resolution strategies: LWW (default), max/min, merge, custom resolver, causal
// consistency tokens, and merkle-range anti-entropy repair.
//
// Each CrossRegion instance models a cluster of region replicas. Writes are
// applied locally and enqueued for asynchronous delivery to the other regions;
// Step/Replicate drains the delivery queue. Every record carries an HLC, its
// origin region and a version vector, so concurrent writes are detected and
// resolved deterministically (commutative resolution converges regardless of
// delivery order or direction).

// ConflictPolicy selects a conflict resolution strategy.
type ConflictPolicy uint8

const (
	ConflictLWW ConflictPolicy = iota
	ConflictMax
	ConflictMin
	ConflictMergeMap
	ConflictCustom
)

// String renders the policy name.
func (p ConflictPolicy) String() string {
	switch p {
	case ConflictLWW:
		return "lww"
	case ConflictMax:
		return "max"
	case ConflictMin:
		return "min"
	case ConflictMergeMap:
		return "merge_map"
	case ConflictCustom:
		return "custom"
	default:
		return "unknown"
	}
}

func validConflictPolicy(p ConflictPolicy) bool {
	return p >= ConflictLWW && p <= ConflictCustom
}

// RegionVersion is the causal metadata attached to every regional record.
type RegionVersion struct {
	HLC    core.HLC          `json:"hlc"`
	Origin string            `json:"origin"`
	Vector map[string]uint64 `json:"vector,omitempty"`
}

// Clone returns a deep copy of the version metadata.
func (v RegionVersion) Clone() RegionVersion {
	out := RegionVersion{HLC: v.HLC, Origin: v.Origin}
	if len(v.Vector) > 0 {
		out.Vector = make(map[string]uint64, len(v.Vector))
		for k, c := range v.Vector {
			out.Vector[k] = c
		}
	}
	return out
}

func vectorEqual(a, b map[string]uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// Equal reports whether both versions carry identical causal metadata.
func (v RegionVersion) Equal(other RegionVersion) bool {
	return v.HLC == other.HLC && v.Origin == other.Origin && vectorEqual(v.Vector, other.Vector)
}

// Dominates reports whether v strictly causally dominates other (its version
// vector is componentwise >= and strictly greater in at least one region).
func (v RegionVersion) Dominates(other RegionVersion) bool {
	strict := false
	for k, c := range other.Vector {
		mine := v.Vector[k]
		if mine < c {
			return false
		}
		if mine > c {
			strict = true
		}
	}
	for k, c := range v.Vector {
		if c > 0 && other.Vector[k] == 0 {
			strict = true
		}
	}
	return strict
}

// Concurrent reports whether neither version causally dominates the other.
func (v RegionVersion) Concurrent(other RegionVersion) bool {
	return !v.Dominates(other) && !other.Dominates(v)
}

// Merge returns the componentwise max version vector. HLC/Origin follow the
// deterministic LWW winner (higher HLC, then lexicographically larger origin).
func (v RegionVersion) Merge(other RegionVersion) RegionVersion {
	out := RegionVersion{HLC: v.HLC, Origin: v.Origin}
	out.Vector = make(map[string]uint64, len(v.Vector)+len(other.Vector))
	for k, c := range v.Vector {
		out.Vector[k] = c
	}
	for k, c := range other.Vector {
		if c > out.Vector[k] {
			out.Vector[k] = c
		}
	}
	if compareHLCAndOrigin(other.HLC, other.Origin, v.HLC, v.Origin) > 0 {
		out.HLC = other.HLC
		out.Origin = other.Origin
	}
	return out
}

func compareHLCAndOrigin(aHLC core.HLC, aOrigin string, bHLC core.HLC, bOrigin string) int {
	if c := core.CompareHLC(aHLC, bHLC); c != 0 {
		return c
	}
	return strings.Compare(aOrigin, bOrigin)
}

// RegionRecord is one replicated key/value version.
type RegionRecord struct {
	Collection string        `json:"collection"`
	Key        string        `json:"key"`
	Value      []byte        `json:"value,omitempty"`
	Deleted    bool          `json:"deleted,omitempty"`
	Version    RegionVersion `json:"version"`
}

// Clone returns a deep copy of the record.
func (r RegionRecord) Clone() RegionRecord {
	out := r
	if r.Value != nil {
		out.Value = append([]byte(nil), r.Value...)
	}
	out.Version = r.Version.Clone()
	return out
}

func (r RegionRecord) sameState(other RegionRecord) bool {
	return r.Collection == other.Collection && r.Key == other.Key &&
		r.Deleted == other.Deleted && bytes.Equal(r.Value, other.Value) &&
		r.Version.Equal(other.Version)
}

// ConflictContext is passed to a custom conflict resolver.
type ConflictContext struct {
	Collection string
	Policy     ConflictPolicy
	Local      RegionRecord
	Remote     RegionRecord
}

// ConflictResolver resolves concurrent versions and returns the winning value.
// It must be deterministic and commutative for regions to converge.
type ConflictResolver func(ctx ConflictContext) ([]byte, error)

// GlobalTable resolves conflicting versions. The zero value is usable and
// defaults every collection to ConflictLWW.
type GlobalTable struct {
	mu              sync.RWMutex
	policies        map[string]ConflictPolicy
	resolvers       map[string]ConflictResolver
	defaultResolver ConflictResolver
}

// NewGlobalTable returns an empty policy table with LWW defaults.
func NewGlobalTable() *GlobalTable { return &GlobalTable{} }

func (g *GlobalTable) ensureLocked() {
	if g.policies == nil {
		g.policies = make(map[string]ConflictPolicy)
	}
	if g.resolvers == nil {
		g.resolvers = make(map[string]ConflictResolver)
	}
}

// SetPolicy configures the conflict policy for a collection.
func (g *GlobalTable) SetPolicy(collection string, policy ConflictPolicy) error {
	if collection == "" {
		return core.Newf(core.KindValidation, "cross-region collection name must not be empty")
	}
	if !validConflictPolicy(policy) {
		return core.Newf(core.KindValidation, "unknown cross-region conflict policy %d", policy)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ensureLocked()
	g.policies[collection] = policy
	return nil
}

// Policy returns the configured policy for a collection (ConflictLWW default).
func (g *GlobalTable) Policy(collection string) ConflictPolicy {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if p, ok := g.policies[collection]; ok {
		return p
	}
	return ConflictLWW
}

// SetResolver registers a custom resolver for a collection.
func (g *GlobalTable) SetResolver(collection string, resolver ConflictResolver) error {
	if collection == "" {
		return core.Newf(core.KindValidation, "cross-region collection name must not be empty")
	}
	if resolver == nil {
		return core.Newf(core.KindValidation, "custom conflict resolver must not be nil")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ensureLocked()
	g.resolvers[collection] = resolver
	return nil
}

// SetDefaultResolver registers a fallback custom resolver used by Resolve and
// collections without a registered resolver.
func (g *GlobalTable) SetDefaultResolver(resolver ConflictResolver) error {
	if resolver == nil {
		return core.Newf(core.KindValidation, "custom conflict resolver must not be nil")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.defaultResolver = resolver
	return nil
}

func (g *GlobalTable) resolverForLocked(collection string) ConflictResolver {
	if r, ok := g.resolvers[collection]; ok {
		return r
	}
	return g.defaultResolver
}

// Resolve resolves a conflict between unversioned local and remote values.
// For LWW without timestamps the tie-break is deterministic: the
// lexicographically greater value wins.
func (g *GlobalTable) Resolve(policy ConflictPolicy, local, remote []byte) ([]byte, error) {
	if !validConflictPolicy(policy) {
		return nil, core.Newf(core.KindValidation, "unknown cross-region conflict policy %d", policy)
	}
	if bytes.Equal(local, remote) {
		return append([]byte(nil), local...), nil
	}
	switch policy {
	case ConflictLWW:
		if bytes.Compare(local, remote) >= 0 {
			return append([]byte(nil), local...), nil
		}
		return append([]byte(nil), remote...), nil
	case ConflictMax, ConflictMin:
		ln, err := numericValue(local)
		if err != nil {
			return nil, core.Newf(core.KindValidation, "conflict %s: local value: %v", policy, err)
		}
		rn, err := numericValue(remote)
		if err != nil {
			return nil, core.Newf(core.KindValidation, "conflict %s: remote value: %v", policy, err)
		}
		if ln == rn {
			return deterministicBytesWinner(local, remote), nil
		}
		pickLocal := (ln > rn) == (policy == ConflictMax)
		if pickLocal {
			return append([]byte(nil), local...), nil
		}
		return append([]byte(nil), remote...), nil
	case ConflictMergeMap:
		out, err := mergeJSONMaps(local, remote, func(a, b []byte) ([]byte, error) {
			return deterministicBytesWinner(a, b), nil
		})
		if err != nil {
			return nil, err
		}
		return out, nil
	case ConflictCustom:
		g.mu.RLock()
		r := g.resolverForLocked("")
		g.mu.RUnlock()
		if r == nil {
			return nil, core.Newf(core.KindValidation, "custom conflict resolver is not configured")
		}
		ctx := ConflictContext{
			Policy: ConflictCustom,
			Local:  RegionRecord{Value: append([]byte(nil), local...), Version: RegionVersion{Origin: "local"}},
			Remote: RegionRecord{Value: append([]byte(nil), remote...), Version: RegionVersion{Origin: "remote"}},
		}
		out, err := r(ctx)
		if err != nil {
			return nil, err
		}
		return append([]byte(nil), out...), nil
	}
	return nil, core.Newf(core.KindValidation, "unknown cross-region conflict policy %d", policy)
}

// ResolveRecord resolves two versioned records for a collection and returns the
// canonical merged record (including the merged version vector).
func (g *GlobalTable) ResolveRecord(collection string, local, remote RegionRecord) (RegionRecord, error) {
	g.mu.RLock()
	policy := ConflictLWW
	if p, ok := g.policies[collection]; ok {
		policy = p
	}
	resolver := g.resolverForLocked(collection)
	g.mu.RUnlock()
	if !validConflictPolicy(policy) {
		return RegionRecord{}, core.Newf(core.KindValidation, "unknown cross-region conflict policy %d", policy)
	}

	mergedVersion := local.Version.Merge(remote.Version)
	out := RegionRecord{
		Collection: collection,
		Key:        local.Key,
		Version:    mergedVersion,
	}
	if out.Key == "" {
		out.Key = remote.Key
	}

	// Identical values (including tombstones) still merge causal metadata so
	// replicas converge on an identical version vector.
	if local.Deleted == remote.Deleted && bytes.Equal(local.Value, remote.Value) {
		out.Value = append([]byte(nil), local.Value...)
		out.Deleted = local.Deleted
		out.Version = mergedVersion
		if local.Version.Origin != "" && remote.Version.Origin != "" && !local.Version.Equal(remote.Version) {
			if compareHLCAndOrigin(local.Version.HLC, local.Version.Origin, remote.Version.HLC, remote.Version.Origin) < 0 {
				out.Version.HLC = remote.Version.HLC
				out.Version.Origin = remote.Version.Origin
			}
		}
		return out, nil
	}

	switch policy {
	case ConflictLWW:
		win := lwwWinner(local, remote)
		out.Value = append([]byte(nil), win.Value...)
		out.Deleted = win.Deleted
		out.Version.HLC = win.Version.HLC
		out.Version.Origin = win.Version.Origin
	case ConflictMax, ConflictMin:
		if local.Deleted || remote.Deleted {
			win := lwwWinner(local, remote)
			out.Value = append([]byte(nil), win.Value...)
			out.Deleted = win.Deleted
			out.Version.HLC = win.Version.HLC
			out.Version.Origin = win.Version.Origin
			break
		}
		ln, err := numericValue(local.Value)
		if err != nil {
			return RegionRecord{}, core.Newf(core.KindValidation, "conflict %s: local value: %v", policy, err)
		}
		rn, err := numericValue(remote.Value)
		if err != nil {
			return RegionRecord{}, core.Newf(core.KindValidation, "conflict %s: remote value: %v", policy, err)
		}
		var win RegionRecord
		if ln == rn {
			win = lwwWinner(local, remote)
		} else if (ln > rn) == (policy == ConflictMax) {
			win = local
		} else {
			win = remote
		}
		out.Value = append([]byte(nil), win.Value...)
		out.Deleted = win.Deleted
		out.Version.HLC = win.Version.HLC
		out.Version.Origin = win.Version.Origin
	case ConflictMergeMap:
		if local.Deleted || remote.Deleted {
			win := lwwWinner(local, remote)
			out.Value = append([]byte(nil), win.Value...)
			out.Deleted = win.Deleted
			out.Version.HLC = win.Version.HLC
			out.Version.Origin = win.Version.Origin
			break
		}
		// Conflicting leaves follow the whole-record LWW winner, making the
		// merge commutative regardless of local/remote argument order.
		win := lwwWinner(local, remote)
		preferLocal := bytes.Equal(win.Value, local.Value) &&
			win.Deleted == local.Deleted &&
			win.Version.Equal(local.Version)
		merged, err := mergeJSONMaps(local.Value, remote.Value, func(a, b []byte) ([]byte, error) {
			if preferLocal {
				return append([]byte(nil), a...), nil
			}
			return append([]byte(nil), b...), nil
		})
		if err != nil {
			return RegionRecord{}, err
		}
		out.Value = merged
		out.Version.HLC = win.Version.HLC
		out.Version.Origin = win.Version.Origin
	case ConflictCustom:
		if resolver == nil {
			return RegionRecord{}, core.Newf(core.KindValidation, "custom conflict resolver is not configured for collection %q", collection)
		}
		value, err := resolver(ConflictContext{
			Collection: collection,
			Policy:     ConflictCustom,
			Local:      local.Clone(),
			Remote:     remote.Clone(),
		})
		if err != nil {
			return RegionRecord{}, err
		}
		win := lwwWinner(local, remote)
		out.Value = append([]byte(nil), value...)
		out.Deleted = win.Deleted
		out.Version.HLC = win.Version.HLC
		out.Version.Origin = win.Version.Origin
	}
	return out, nil
}

func lwwWinner(local, remote RegionRecord) RegionRecord {
	if compareHLCAndOrigin(remote.Version.HLC, remote.Version.Origin, local.Version.HLC, local.Version.Origin) > 0 {
		return remote
	}
	if compareHLCAndOrigin(local.Version.HLC, local.Version.Origin, remote.Version.HLC, remote.Version.Origin) > 0 {
		return local
	}
	// Same HLC and origin: deterministic value tie-break.
	if bytes.Compare(local.Value, remote.Value) >= 0 {
		return local
	}
	return remote
}

func deterministicBytesWinner(a, b []byte) []byte {
	if bytes.Compare(a, b) >= 0 {
		return append([]byte(nil), a...)
	}
	return append([]byte(nil), b...)
}

func numericValue(raw []byte) (float64, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return 0, errors.New("empty numeric value")
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		// Accept a quoted numeric JSON string.
		var q string
		if uerr := json.Unmarshal(raw, &q); uerr == nil {
			v, err = strconv.ParseFloat(strings.TrimSpace(q), 64)
		}
	}
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, errors.New("value is not a finite number")
	}
	return v, nil
}

func mergeJSONMaps(local, remote []byte, chooseLeaf func(a, b []byte) ([]byte, error)) ([]byte, error) {
	var lm, rm map[string]json.RawMessage
	if err := json.Unmarshal(local, &lm); err != nil || lm == nil {
		if err == nil {
			err = errors.New("not a JSON object")
		}
		return nil, core.Newf(core.KindValidation, "merge conflict: local value is not a JSON object: %v", err)
	}
	if err := json.Unmarshal(remote, &rm); err != nil || rm == nil {
		if err == nil {
			err = errors.New("not a JSON object")
		}
		return nil, core.Newf(core.KindValidation, "merge conflict: remote value is not a JSON object: %v", err)
	}
	out, err := mergeRawMaps(lm, rm, chooseLeaf)
	if err != nil {
		return nil, err
	}
	return json.Marshal(out)
}

func mergeRawMaps(local, remote map[string]json.RawMessage, chooseLeaf func(a, b []byte) ([]byte, error)) (map[string]json.RawMessage, error) {
	keys := make(map[string]struct{}, len(local)+len(remote))
	for k := range local {
		keys[k] = struct{}{}
	}
	for k := range remote {
		keys[k] = struct{}{}
	}
	sorted := make([]string, 0, len(keys))
	for k := range keys {
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)

	out := make(map[string]json.RawMessage, len(sorted))
	for _, k := range sorted {
		lv, lok := local[k]
		rv, rok := remote[k]
		switch {
		case lok && !rok:
			out[k] = append(json.RawMessage(nil), lv...)
		case !lok && rok:
			out[k] = append(json.RawMessage(nil), rv...)
		default:
			ltrim := bytes.TrimSpace(lv)
			rtrim := bytes.TrimSpace(rv)
			if isJSONObject(ltrim) && isJSONObject(rtrim) {
				var lsub, rsub map[string]json.RawMessage
				_ = json.Unmarshal(ltrim, &lsub)
				_ = json.Unmarshal(rtrim, &rsub)
				merged, err := mergeRawMaps(lsub, rsub, chooseLeaf)
				if err != nil {
					return nil, err
				}
				raw, err := json.Marshal(merged)
				if err != nil {
					return nil, err
				}
				out[k] = raw
			} else {
				chosen, err := chooseLeaf(ltrim, rtrim)
				if err != nil {
					return nil, err
				}
				out[k] = append(json.RawMessage(nil), bytes.TrimSpace(chosen)...)
			}
		}
	}
	return out, nil
}

func isJSONObject(raw []byte) bool {
	if len(raw) == 0 || raw[0] != '{' {
		return false
	}
	var m map[string]json.RawMessage
	return json.Unmarshal(raw, &m) == nil && m != nil
}

// CrossRegionConfig configures a cross-region replication manager.
type CrossRegionConfig struct {
	// LocalRegion is the primary region served by this manager.
	LocalRegion string
	// Regions is the topology of participating region names.
	Regions []string
	// Policies maps collection names to conflict policies (LWW default).
	Policies map[string]ConflictPolicy
	// Resolvers provides custom resolvers for collections using ConflictCustom.
	Resolvers map[string]ConflictResolver
	// Now supplies wall-clock milliseconds for HLC ticks and lag accounting.
	Now func() int64
}

// CrossRegionMetrics is a snapshot of replication statistics.
type CrossRegionMetrics struct {
	Writes             uint64
	Applied            uint64
	ConflictsResolved  uint64
	PendingOps         int
	AntiEntropyRepairs uint64
	IgnoredStale       uint64
	ByPolicy           map[string]uint64
	LagMs              int64
	PendingByRegion    map[string]int
}

type pendingOp struct {
	target     string
	record     RegionRecord
	enqueuedAt int64
	seq        uint64
}

type regionState struct {
	name    string
	store   map[string]RegionRecord // key: collection + "\x00" + key
	applied map[string]core.HLC     // origin -> max applied HLC
	clock   core.HLC
	seq     uint64
}

// CrossRegion coordinates asynchronous replication across a set of regions.
type CrossRegion struct {
	mu      sync.Mutex
	cfg     CrossRegionConfig
	local   string
	regions map[string]*regionState
	table   *GlobalTable
	pending []pendingOp
	opSeq   uint64
	now     func() int64
	waitCh  chan struct{}
	metrics CrossRegionMetrics
}

// NewCrossRegion creates a region topology with async replication queues.
func NewCrossRegion(cfg CrossRegionConfig) (*CrossRegion, error) {
	if len(cfg.Regions) == 0 {
		return nil, core.Newf(core.KindValidation, "cross-region topology requires at least one region")
	}
	if cfg.LocalRegion == "" {
		return nil, core.Newf(core.KindValidation, "cross-region local region must be set")
	}
	seen := make(map[string]struct{}, len(cfg.Regions))
	for _, name := range cfg.Regions {
		if name == "" {
			return nil, core.Newf(core.KindValidation, "cross-region region name must not be empty")
		}
		if _, dup := seen[name]; dup {
			return nil, core.Newf(core.KindValidation, "duplicate cross-region %q", name)
		}
		seen[name] = struct{}{}
	}
	if _, ok := seen[cfg.LocalRegion]; !ok {
		return nil, core.Newf(core.KindValidation, "local region %q is not in the topology", cfg.LocalRegion)
	}
	tbl := NewGlobalTable()
	for coll, policy := range cfg.Policies {
		if err := tbl.SetPolicy(coll, policy); err != nil {
			return nil, err
		}
	}
	for coll, resolver := range cfg.Resolvers {
		if err := tbl.SetResolver(coll, resolver); err != nil {
			return nil, err
		}
	}
	c := &CrossRegion{
		cfg:     cfg,
		local:   cfg.LocalRegion,
		regions: make(map[string]*regionState, len(cfg.Regions)),
		table:   tbl,
		now:     cfg.Now,
		waitCh:  make(chan struct{}),
		metrics: CrossRegionMetrics{ByPolicy: make(map[string]uint64)},
	}
	if c.now == nil {
		c.now = func() int64 { return time.Now().UnixMilli() }
	}
	for _, name := range cfg.Regions {
		c.regions[name] = &regionState{
			name:    name,
			store:   make(map[string]RegionRecord),
			applied: make(map[string]core.HLC),
		}
	}
	return c, nil
}

// Table exposes the underlying policy table.
func (c *CrossRegion) Table() *GlobalTable { return c.table }

// SetPolicy configures a collection's conflict policy.
func (c *CrossRegion) SetPolicy(collection string, policy ConflictPolicy) error {
	if err := c.table.SetPolicy(collection, policy); err != nil {
		return err
	}
	c.mu.Lock()
	c.bumpPolicyMetricLocked(policy, 0)
	c.mu.Unlock()
	return nil
}

// SetResolver registers a custom conflict resolver for a collection.
func (c *CrossRegion) SetResolver(collection string, resolver ConflictResolver) error {
	return c.table.SetResolver(collection, resolver)
}

func recordKey(collection, key string) string { return collection + "\x00" + key }

func (c *CrossRegion) notifyLocked() {
	close(c.waitCh)
	c.waitCh = make(chan struct{})
}

func hlcGreater(a, b core.HLC) core.HLC {
	if core.CompareHLC(a, b) >= 0 {
		return a
	}
	return b
}

// Write writes a value in the local region and enqueues async replication to
// every remote region.
func (c *CrossRegion) Write(collection, key string, value []byte) (RegionRecord, error) {
	return c.WriteAt(c.local, collection, key, value)
}

// Delete writes a tombstone in the local region and enqueues replication.
func (c *CrossRegion) Delete(collection, key string) (RegionRecord, error) {
	return c.DeleteAt(c.local, collection, key)
}

// WriteAt writes a value in the named region.
func (c *CrossRegion) WriteAt(region, collection, key string, value []byte) (RegionRecord, error) {
	return c.writeAt(region, collection, key, value, false)
}

// DeleteAt writes a tombstone in the named region.
func (c *CrossRegion) DeleteAt(region, collection, key string) (RegionRecord, error) {
	return c.writeAt(region, collection, key, nil, true)
}

func (c *CrossRegion) writeAt(region, collection, key string, value []byte, deleted bool) (RegionRecord, error) {
	if collection == "" {
		return RegionRecord{}, core.Newf(core.KindValidation, "cross-region collection must not be empty")
	}
	if key == "" {
		return RegionRecord{}, core.Newf(core.KindValidation, "cross-region key must not be empty")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	rs, ok := c.regions[region]
	if !ok {
		return RegionRecord{}, core.Newf(core.KindNotFound, "unknown region %q", region).WithDetail("region", region)
	}
	nowMS := c.now()
	hlc := rs.clock.Tick(uint64(maxInt64(nowMS, 0)))
	rs.clock = hlc
	rs.seq++

	rk := recordKey(collection, key)
	vec := make(map[string]uint64)
	if existing, ok := rs.store[rk]; ok {
		for k, v := range existing.Version.Vector {
			vec[k] = v
		}
	}
	if rs.seq > vec[region] {
		vec[region] = rs.seq
	} else {
		rs.seq = vec[region] + 1
		vec[region] = rs.seq
	}
	rec := RegionRecord{
		Collection: collection,
		Key:        key,
		Value:      append([]byte(nil), value...),
		Deleted:    deleted,
		Version: RegionVersion{
			HLC:    hlc,
			Origin: region,
			Vector: vec,
		},
	}
	rs.store[rk] = rec.Clone()
	rs.applied[region] = hlcGreater(rs.applied[region], hlc)
	c.metrics.Writes++
	for _, name := range c.cfg.Regions {
		if name == region {
			continue
		}
		c.opSeq++
		c.pending = append(c.pending, pendingOp{
			target:     name,
			record:     rec.Clone(),
			enqueuedAt: nowMS,
			seq:        c.opSeq,
		})
	}
	if region == c.local {
		c.notifyLocked()
	}
	return rec, nil
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// Read returns the local region's record for a key.
func (c *CrossRegion) Read(collection, key string) (RegionRecord, bool) {
	return c.ReadAt(c.local, collection, key)
}

// ReadAt returns the named region's record for a key.
func (c *CrossRegion) ReadAt(region, collection, key string) (RegionRecord, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rs, ok := c.regions[region]
	if !ok {
		return RegionRecord{}, false
	}
	rec, ok := rs.store[recordKey(collection, key)]
	if !ok {
		return RegionRecord{}, false
	}
	return rec.Clone(), true
}

// Pending returns the number of queued async replication operations.
func (c *CrossRegion) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}

// Step applies one queued replication operation. It returns false when the
// queue is empty.
func (c *CrossRegion) Step() (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.pending) == 0 {
		return false, nil
	}
	op := c.pending[0]
	c.pending = c.pending[1:]
	if _, err := c.applyLocked(op.target, op.record, false); err != nil {
		return true, err
	}
	return true, nil
}

// Replicate drains the async queue, returning the number of operations applied.
func (c *CrossRegion) Replicate() (int, error) {
	n := 0
	for {
		did, err := c.Step()
		if err != nil {
			return n, err
		}
		if !did {
			return n, nil
		}
		n++
	}
}

// ApplyRemote directly applies an incoming record to a destination region
// (used by network ingress and anti-entropy repair). It is not queued.
func (c *CrossRegion) ApplyRemote(dest string, rec RegionRecord) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applyLocked(dest, rec, false)
}

// Inject stores a record directly in a region without enqueueing replication.
// It is intended for anti-entropy tests and out-of-band repair ingress.
func (c *CrossRegion) Inject(region string, rec RegionRecord) error {
	if rec.Collection == "" || rec.Key == "" {
		return core.Newf(core.KindValidation, "injected record requires collection and key")
	}
	if rec.Version.Origin == "" {
		rec.Version.Origin = region
	}
	if rec.Version.Vector == nil {
		rec.Version.Vector = map[string]uint64{region: 1}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	rs, ok := c.regions[region]
	if !ok {
		return core.Newf(core.KindNotFound, "unknown region %q", region)
	}
	rs.store[recordKey(rec.Collection, rec.Key)] = rec.Clone()
	rs.clock = hlcGreater(rs.clock, rec.Version.HLC)
	rs.applied[rec.Version.Origin] = hlcGreater(rs.applied[rec.Version.Origin], rec.Version.HLC)
	if region == c.local {
		c.notifyLocked()
	}
	return nil
}

func (c *CrossRegion) applyLocked(dest string, incoming RegionRecord, repair bool) (bool, error) {
	if incoming.Collection == "" || incoming.Key == "" {
		return false, core.Newf(core.KindValidation, "replicated record requires collection and key")
	}
	rs, ok := c.regions[dest]
	if !ok {
		return false, core.Newf(core.KindNotFound, "unknown region %q", dest)
	}
	rs.clock = rs.clock.Update(incoming.Version.HLC)
	if incoming.Version.Origin != "" {
		rs.applied[incoming.Version.Origin] = hlcGreater(rs.applied[incoming.Version.Origin], incoming.Version.HLC)
	}

	rk := recordKey(incoming.Collection, incoming.Key)
	existing, exists := rs.store[rk]
	if !exists {
		rs.store[rk] = incoming.Clone()
		c.metrics.Applied++
		if repair {
			c.metrics.AntiEntropyRepairs++
		}
		if dest == c.local {
			c.notifyLocked()
		}
		return true, nil
	}
	if existing.sameState(incoming) {
		return false, nil
	}
	if existing.Version.Dominates(incoming.Version) {
		c.metrics.IgnoredStale++
		return false, nil
	}
	if incoming.Version.Dominates(existing.Version) {
		rs.store[rk] = incoming.Clone()
		c.metrics.Applied++
		if repair {
			c.metrics.AntiEntropyRepairs++
		}
		if dest == c.local {
			c.notifyLocked()
		}
		return true, nil
	}

	// Concurrent (or equal-vector divergent) versions: resolve by policy.
	resolved, err := c.table.ResolveRecord(incoming.Collection, existing, incoming)
	if err != nil {
		return false, err
	}
	resolved.Collection = incoming.Collection
	resolved.Key = incoming.Key
	if existing.Deleted == incoming.Deleted && bytes.Equal(existing.Value, incoming.Value) {
		// Same value, only causal metadata differs: merge without counting a
		// policy conflict.
		rs.store[rk] = resolved.Clone()
		if dest == c.local {
			c.notifyLocked()
		}
		return true, nil
	}
	c.metrics.ConflictsResolved++
	policy := c.table.Policy(incoming.Collection)
	c.bumpPolicyMetricLocked(policy, 1)
	rs.store[rk] = resolved.Clone()
	c.metrics.Applied++
	if repair {
		c.metrics.AntiEntropyRepairs++
	}
	if dest == c.local {
		c.notifyLocked()
	}
	return true, nil
}

func (c *CrossRegion) bumpPolicyMetricLocked(policy ConflictPolicy, add uint64) {
	if c.metrics.ByPolicy == nil {
		c.metrics.ByPolicy = make(map[string]uint64)
	}
	if add > 0 {
		c.metrics.ByPolicy[policy.String()] += add
	}
}

// CausalToken returns the local region's applied watermark per origin region.
func (c *CrossRegion) CausalToken() map[string]core.HLC {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tokenLocked(c.local)
}

// TokenAt returns the named region's applied watermark per origin.
func (c *CrossRegion) TokenAt(region string) map[string]core.HLC {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tokenLocked(region)
}

func (c *CrossRegion) tokenLocked(region string) map[string]core.HLC {
	out := make(map[string]core.HLC)
	rs, ok := c.regions[region]
	if !ok {
		return out
	}
	for origin, h := range rs.applied {
		out[origin] = h
	}
	return out
}

// WaitCausal blocks until the local region has applied at least every clock in
// the client's causal token, or until ctx is done.
func (c *CrossRegion) WaitCausal(ctx context.Context, token map[string]core.HLC) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		c.mu.Lock()
		applied := c.regions[c.local].applied
		satisfied := true
		for origin, want := range token {
			if core.CompareHLC(applied[origin], want) < 0 {
				satisfied = false
				break
			}
		}
		ch := c.waitCh
		c.mu.Unlock()
		if satisfied {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

// PendingLag returns the number of queued operations targeting a region.
func (c *CrossRegion) PendingLag(region string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, op := range c.pending {
		if op.target == region {
			n++
		}
	}
	return n
}

// Lag returns the age of the oldest queued operation targeting a region.
func (c *CrossRegion) Lag(region string) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lagLocked(region)
}

func (c *CrossRegion) lagLocked(region string) time.Duration {
	var oldest int64
	found := false
	for _, op := range c.pending {
		if op.target != region {
			continue
		}
		if !found || op.enqueuedAt < oldest {
			oldest = op.enqueuedAt
			found = true
		}
	}
	if !found {
		return 0
	}
	age := c.now() - oldest
	if age < 0 {
		age = 0
	}
	return time.Duration(age) * time.Millisecond
}

// ReplicationLag returns how far behind a destination region is relative to an
// origin's latest observed HLC (zero when caught up or unknown).
func (c *CrossRegion) ReplicationLag(region, origin string) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	src, ok := c.regions[origin]
	if !ok {
		return 0
	}
	dst, ok := c.regions[region]
	if !ok {
		return 0
	}
	srcHLC := src.clock
	if h, ok := src.applied[origin]; ok && core.CompareHLC(h, srcHLC) > 0 {
		srcHLC = h
	}
	dstHLC := dst.applied[origin]
	if dstHLC.WallMs >= srcHLC.WallMs {
		return 0
	}
	return time.Duration(srcHLC.WallMs-dstHLC.WallMs) * time.Millisecond
}

// Metrics returns a snapshot of replication statistics.
func (c *CrossRegion) Metrics() CrossRegionMetrics {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.metrics
	out.PendingOps = len(c.pending)
	out.ByPolicy = make(map[string]uint64, len(c.metrics.ByPolicy))
	for k, v := range c.metrics.ByPolicy {
		out.ByPolicy[k] = v
	}
	out.PendingByRegion = make(map[string]int, len(c.regions))
	var maxLag int64
	for name := range c.regions {
		n := 0
		for _, op := range c.pending {
			if op.target == name {
				n++
			}
		}
		out.PendingByRegion[name] = n
		if d := int64(c.lagLocked(name) / time.Millisecond); d > maxLag {
			maxLag = d
		}
	}
	out.LagMs = maxLag
	return out
}

// MerkleRange is one hashed key-range bucket used for anti-entropy detection.
type MerkleRange struct {
	Region     string
	Collection string
	StartKey   string
	EndKey     string
	Count      int
	Hash       [32]byte
}

const merkleLeafSize = 8

func recordFingerprint(rec RegionRecord) [32]byte {
	h := sha256.New()
	var buf [16]byte
	binary.BigEndian.PutUint64(buf[:8], rec.Version.HLC.WallMs)
	binary.BigEndian.PutUint32(buf[8:12], rec.Version.HLC.Logical)
	h.Write(buf[:12])
	h.Write([]byte(rec.Version.Origin))
	keys := make([]string, 0, len(rec.Version.Vector))
	for k := range rec.Version.Vector {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		binary.BigEndian.PutUint64(buf[:8], uint64(len(k)))
		h.Write(buf[:8])
		h.Write([]byte(k))
		binary.BigEndian.PutUint64(buf[:8], rec.Version.Vector[k])
		h.Write(buf[:8])
	}
	if rec.Deleted {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	binary.BigEndian.PutUint64(buf[:8], uint64(len(rec.Value)))
	h.Write(buf[:8])
	h.Write(rec.Value)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func (c *CrossRegion) sortedRecordsLocked(region, collection string) ([]RegionRecord, bool) {
	rs, ok := c.regions[region]
	if !ok {
		return nil, false
	}
	out := make([]RegionRecord, 0)
	prefix := ""
	if collection != "" {
		prefix = collection + "\x00"
	}
	for rk, rec := range rs.store {
		if collection != "" && !strings.HasPrefix(rk, prefix) {
			continue
		}
		out = append(out, rec.Clone())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Collection != out[j].Collection {
			return out[i].Collection < out[j].Collection
		}
		return out[i].Key < out[j].Key
	})
	return out, true
}

// MerkleRanges builds the leaf hash buckets for a region's collection.
func (c *CrossRegion) MerkleRanges(region, collection string) ([]MerkleRange, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	recs, ok := c.sortedRecordsLocked(region, collection)
	if !ok {
		return nil, core.Newf(core.KindNotFound, "unknown region %q", region)
	}
	if len(recs) == 0 {
		return nil, nil
	}
	out := make([]MerkleRange, 0, (len(recs)+merkleLeafSize-1)/merkleLeafSize)
	for i := 0; i < len(recs); i += merkleLeafSize {
		end := i + merkleLeafSize
		if end > len(recs) {
			end = len(recs)
		}
		h := sha256.New()
		for _, rec := range recs[i:end] {
			fp := recordFingerprint(rec)
			h.Write([]byte(rec.Collection))
			h.Write([]byte{0})
			h.Write([]byte(rec.Key))
			h.Write([]byte{0})
			h.Write(fp[:])
		}
		var sum [32]byte
		copy(sum[:], h.Sum(nil))
		out = append(out, MerkleRange{
			Region:     region,
			Collection: collection,
			StartKey:   recs[i].Key,
			EndKey:     recs[end-1].Key,
			Count:      end - i,
			Hash:       sum,
		})
	}
	return out, nil
}

// MerkleRoot hashes all leaf ranges for a region's collection.
func (c *CrossRegion) MerkleRoot(region, collection string) ([32]byte, error) {
	ranges, err := c.MerkleRanges(region, collection)
	if err != nil {
		return [32]byte{}, err
	}
	h := sha256.New()
	for _, r := range ranges {
		h.Write(r.Hash[:])
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}

// AntiEntropyReport summarizes one anti-entropy repair pass.
type AntiEntropyReport struct {
	Collections      []string
	MerkleRanges     int
	MismatchedRanges int
	DivergentKeys    int
	Repairs          uint64
}

// AntiEntropy compares region contents using merkle ranges, detects divergence
// (including missing keys), computes the canonical policy-resolved record, and
// repairs every region. An empty collection checks all collections.
func (c *CrossRegion) AntiEntropy(collection string) (AntiEntropyReport, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	names := append([]string(nil), c.cfg.Regions...)
	sort.Strings(names)
	collections := []string{}
	if collection != "" {
		collections = append(collections, collection)
	} else {
		seen := map[string]struct{}{}
		for _, name := range names {
			for _, rec := range c.regions[name].store {
				if _, ok := seen[rec.Collection]; !ok {
					seen[rec.Collection] = struct{}{}
					collections = append(collections, rec.Collection)
				}
			}
		}
		sort.Strings(collections)
	}
	report := AntiEntropyReport{Collections: collections}

	for _, coll := range collections {
		// Merkle range comparison for detection accounting.
		rangeMaps := make([]map[string][32]byte, len(names))
		unionKeys := make(map[string]struct{})
		for i, name := range names {
			ranges, err := func() ([]MerkleRange, error) {
				// Inline range build under the held lock.
				recs, ok := c.sortedRecordsLocked(name, coll)
				if !ok {
					return nil, core.Newf(core.KindNotFound, "unknown region %q", name)
				}
				for _, rec := range recs {
					unionKeys[rec.Key] = struct{}{}
				}
				return buildMerkleRanges(name, coll, recs), nil
			}()
			if err != nil {
				return report, err
			}
			m := make(map[string][32]byte, len(ranges))
			for _, r := range ranges {
				m[r.StartKey+"\x00"+r.EndKey] = r.Hash
				report.MerkleRanges++
			}
			rangeMaps[i] = m
		}
		if len(names) > 1 {
			base := rangeMaps[0]
			for i := 1; i < len(names); i++ {
				for k, h := range rangeMaps[i] {
					if bh, ok := base[k]; !ok || bh != h {
						report.MismatchedRanges++
					}
				}
				for k, bh := range base {
					if mh, ok := rangeMaps[i][k]; !ok || mh != bh {
						report.MismatchedRanges++
					}
				}
			}
		}

		keys := make([]string, 0, len(unionKeys))
		for k := range unionKeys {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, key := range keys {
			rk := recordKey(coll, key)
			var canon RegionRecord
			haveCanon := false
			divergent := false
			var firstFP [32]byte
			haveFirst := false
			for _, name := range names {
				rec, ok := c.regions[name].store[rk]
				if !ok {
					divergent = true
					continue
				}
				fp := recordFingerprint(rec)
				if !haveFirst {
					firstFP = fp
					haveFirst = true
				} else if fp != firstFP {
					divergent = true
				}
				if !haveCanon {
					canon = rec.Clone()
					haveCanon = true
					continue
				}
				merged, err := c.mergeCanonicalLocked(coll, canon, rec)
				if err != nil {
					return report, err
				}
				canon = merged
			}
			if !divergent || !haveCanon {
				continue
			}
			report.DivergentKeys++
			for _, name := range names {
				rs := c.regions[name]
				existing, ok := rs.store[rk]
				if ok && existing.sameState(canon) {
					continue
				}
				if _, err := c.applyLocked(name, canon, true); err != nil {
					return report, err
				}
				report.Repairs++
			}
		}
	}
	return report, nil
}

func buildMerkleRanges(region, collection string, recs []RegionRecord) []MerkleRange {
	if len(recs) == 0 {
		return nil
	}
	out := make([]MerkleRange, 0, (len(recs)+merkleLeafSize-1)/merkleLeafSize)
	for i := 0; i < len(recs); i += merkleLeafSize {
		end := i + merkleLeafSize
		if end > len(recs) {
			end = len(recs)
		}
		h := sha256.New()
		for _, rec := range recs[i:end] {
			fp := recordFingerprint(rec)
			h.Write([]byte(rec.Collection))
			h.Write([]byte{0})
			h.Write([]byte(rec.Key))
			h.Write([]byte{0})
			h.Write(fp[:])
		}
		var sum [32]byte
		copy(sum[:], h.Sum(nil))
		out = append(out, MerkleRange{
			Region:     region,
			Collection: collection,
			StartKey:   recs[i].Key,
			EndKey:     recs[end-1].Key,
			Count:      end - i,
			Hash:       sum,
		})
	}
	return out
}

func (c *CrossRegion) mergeCanonicalLocked(collection string, canon, rec RegionRecord) (RegionRecord, error) {
	if canon.Version.Dominates(rec.Version) {
		return canon, nil
	}
	if rec.Version.Dominates(canon.Version) {
		return rec.Clone(), nil
	}
	resolved, err := c.table.ResolveRecord(collection, canon, rec)
	if err != nil {
		return RegionRecord{}, err
	}
	resolved.Collection = collection
	resolved.Key = canon.Key
	return resolved, nil
}

// ReplicationSyncState reports per-region applied watermarks and pending counts.
type ReplicationSyncState struct {
	Region  string
	Applied map[string]core.HLC
	Pending int
	Lag     time.Duration
}

// SyncState returns a snapshot of every region's replication state.
func (c *CrossRegion) SyncState() []ReplicationSyncState {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]ReplicationSyncState, 0, len(c.cfg.Regions))
	for _, name := range c.cfg.Regions {
		rs := c.regions[name]
		applied := make(map[string]core.HLC, len(rs.applied))
		for k, v := range rs.applied {
			applied[k] = v
		}
		pending := 0
		for _, op := range c.pending {
			if op.target == name {
				pending++
			}
		}
		out = append(out, ReplicationSyncState{
			Region:  name,
			Applied: applied,
			Pending: pending,
			Lag:     c.lagLocked(name),
		})
	}
	return out
}
