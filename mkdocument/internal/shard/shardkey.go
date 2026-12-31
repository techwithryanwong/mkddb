package shard

import (
	"bytes"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

// ShardKeyStrategy selects hash vs range sharding.
type ShardKeyStrategy uint8

const (
	ShardHashed ShardKeyStrategy = iota
	ShardRange
)

// ShardKeySpec defines a collection's shard key (task M9-01):
//   - Fields are dotted document paths (usually a single field); an empty
//     Fields list defaults to the hashed `_id` key (DefaultShardKey).
//   - Strategy selects hashed or range sharding.
//   - HashKey computes a stable 64-bit hash (local XXHash64, seed 0) of encoded
//     key bytes, pinned by vectors in shardkey_test.go.
//   - Extract encodes the shard key tuple with the order-preserving index key
//     encoding (index.EncodeKey); missing or array-valued fields are rejected.
//   - ValidateUpdate rejects changes to the shard key fields on update.
//   - Unique index rules require a unique index to begin with the shard key
//     fields as a prefix (compound shard keys require all fields in order).
//   - ExtractBounds derives encoded range/equality/IN bounds from MQL query
//     predicates for chunk pruning (equality, range, $in, $and, simple $or).
type ShardKeySpec struct {
	Fields   []string
	Strategy ShardKeyStrategy
}

func (s ShardKeySpec) effectiveFields() []string {
	if len(s.Fields) == 0 {
		return []string{"_id"}
	}
	return s.Fields
}

func shardKeyHash64(keyBytes []byte) uint64 {
	return index.XXHash64(keyBytes, 0)
}

// Validate checks the shard key specification.
func (s ShardKeySpec) Validate() error {
	if s.Strategy != ShardHashed && s.Strategy != ShardRange {
		return core.Newf(core.KindValidation, "invalid shard key strategy %d", uint8(s.Strategy))
	}
	fields := s.effectiveFields()
	if err := core.ValidateCompoundIndexFields(len(fields)); err != nil {
		return err
	}
	seen := make(map[string]bool, len(fields))
	for _, field := range fields {
		norm, err := normalizeShardPath(field)
		if err != nil {
			return err
		}
		if seen[norm] {
			return core.Newf(core.KindValidation, "duplicate shard key field %q", field)
		}
		seen[norm] = true
	}
	return nil
}

func normalizeShardPath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", core.Newf(core.KindValidation, "shard key field path must not be empty")
	}
	p, err := codec.ParsePath(path)
	if err != nil {
		if core.IsKind(err, core.KindValidation) {
			return "", err
		}
		return "", core.Wrap(core.KindValidation, err, "invalid shard key field path %q", path)
	}
	if p.Wildcard || len(p.Segments) == 0 {
		return "", core.Newf(core.KindValidation, "invalid shard key field path %q", path)
	}
	for _, seg := range p.Segments {
		if strings.HasPrefix(seg.Raw, "$") {
			return "", core.Newf(core.KindValidation, "positional/dollar segment in shard key field path %q", path)
		}
	}
	return p.Dotted(), nil
}

// extractShardKey extracts and order-preservingly encodes the shard key tuple.
// Missing and array-valued shard key fields are rejected with KindValidation.
func extractShardKey(s ShardKeySpec, document core.Document) ([]byte, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	fields := s.effectiveFields()
	values := make([]core.Value, 0, len(fields))
	for _, field := range fields {
		p, err := codec.ParsePath(field)
		if err != nil {
			return nil, core.Wrap(core.KindValidation, err, "invalid shard key field path %q", field)
		}
		value, ok := codec.GetPath(document, p)
		if !ok || value.Kind == core.KindArray {
			return nil, core.Newf(core.KindValidation, "missing or array-valued shard key field %q", field)
		}
		values = append(values, value)
	}
	k, err := index.EncodeKey(values)
	if err != nil {
		if core.IsKind(err, core.KindValidation) {
			return nil, err
		}
		return nil, core.Wrap(core.KindValidation, err, "encode shard key")
	}
	out := make([]byte, len(k.Bytes))
	copy(out, k.Bytes)
	return out, nil
}

// ValidateUpdate rejects modifications to the shard key fields. It returns nil
// when the encoded shard keys of oldDoc and newDoc are identical.
func (s ShardKeySpec) ValidateUpdate(oldDoc, newDoc core.Document) error {
	oldKey, err := extractShardKey(s, oldDoc)
	if err != nil {
		return err
	}
	newKey, err := extractShardKey(s, newDoc)
	if err != nil {
		return err
	}
	if bytes.Equal(oldKey, newKey) {
		return nil
	}
	return &core.Error{
		Kind: core.KindValidation,
		Msg:  "shard key fields are immutable and cannot be modified",
		Details: map[string]string{
			"reason": "shard_key_immutable",
			"fields": strings.Join(s.effectiveFields(), ","),
		},
	}
}

// ValidateImmutableUpdate is an alias for ValidateUpdate.
func (s ShardKeySpec) ValidateImmutableUpdate(oldDoc, newDoc core.Document) error {
	return s.ValidateUpdate(oldDoc, newDoc)
}

// CheckUniqueIndex enforces the sharded-unique-index rule: a unique secondary
// index must include all shard key fields as its leading prefix, in order.
func (s ShardKeySpec) CheckUniqueIndex(uniqueFields []string) error {
	if err := s.Validate(); err != nil {
		return err
	}
	shardFields := s.effectiveFields()
	if len(uniqueFields) < len(shardFields) {
		return core.Newf(core.KindValidation, "unique index must include shard key fields %v as its prefix", shardFields)
	}
	for i, sf := range shardFields {
		normShard, err := normalizeShardPath(sf)
		if err != nil {
			return err
		}
		normIdx, err := normalizeShardPath(uniqueFields[i])
		if err != nil {
			return err
		}
		if normShard != normIdx {
			return &core.Error{
				Kind: core.KindValidation,
				Msg:  "unique index must include shard key fields as its prefix",
				Details: map[string]string{
					"reason":      "shard_key_unique_compat",
					"shard_field": sf,
					"index_field": uniqueFields[i],
				},
			}
		}
	}
	return nil
}

// UniqueIndexCompatible reports whether uniqueFields may back a unique index.
func (s ShardKeySpec) UniqueIndexCompatible(uniqueFields []string) bool {
	return s.CheckUniqueIndex(uniqueFields) == nil
}

// CheckUniqueIndexSpec validates a unique IndexSpec against the shard key.
// Non-unique indexes are always allowed.
func (s ShardKeySpec) CheckUniqueIndexSpec(spec index.IndexSpec) error {
	if !spec.Unique {
		return nil
	}
	if spec.Collation != "" && spec.Collation != "simple" {
		return core.Newf(core.KindValidation, "sharded unique index %q requires simple collation", spec.Name)
	}
	fields := make([]string, len(spec.Keys))
	for i, k := range spec.Keys {
		fields[i] = k.Path
	}
	return s.CheckUniqueIndex(fields)
}

// ShardKeyBounds is the encoded range/equality bound derived from a query
// predicate on the leading shard key fields.
//
// Min/Max are encoded shard-key tuples (index.EncodeKey order). They cover the
// query's matching shard keys; Prefix is the number of leading shard key fields
// fully constrained (equality/IN). Exact means every shard key field is pinned
// to a single value. Empty means the predicate is unsatisfiable on the shard
// key (prune everything). Alternatives holds disjunctive intervals from $in
// and $or; Min/Max is a conservative bounding box of the alternatives.
type ShardKeyBounds struct {
	Min          []byte
	Max          []byte
	HasMin       bool
	HasMax       bool
	MinExclusive bool
	MaxExclusive bool
	Prefix       int
	Exact        bool
	Empty        bool
	Alternatives []ShardKeyBounds
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func cloneBounds(b ShardKeyBounds) ShardKeyBounds {
	out := b
	out.Min = cloneBytes(b.Min)
	out.Max = cloneBytes(b.Max)
	if b.Alternatives != nil {
		out.Alternatives = make([]ShardKeyBounds, len(b.Alternatives))
		for i := range b.Alternatives {
			out.Alternatives[i] = cloneBounds(b.Alternatives[i])
		}
	}
	return out
}

func compareBoundBytes(a, b []byte) int {
	return bytes.Compare(a, b)
}

func nextBytePrefix(prefix []byte) []byte {
	if len(prefix) == 0 {
		return nil
	}
	out := make([]byte, len(prefix))
	copy(out, prefix)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 0xFF {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

type shardFieldConstraint struct {
	hasEq bool
	eq    core.Value

	hasIn bool
	in    []core.Value

	hasMin bool
	min    core.Value
	minInc bool

	hasMax bool
	max    core.Value
	maxInc bool

	contradictory bool
}

func (c *shardFieldConstraint) addEq(v core.Value) {
	if c.contradictory {
		return
	}
	if c.hasEq {
		if core.CompareBSON(c.eq, v) != 0 {
			c.contradictory = true
		}
		return
	}
	c.hasEq = true
	c.eq = v.Clone()
}

func (c *shardFieldConstraint) addIn(values []core.Value) {
	if c.contradictory {
		return
	}
	vals := make([]core.Value, 0, len(values))
	seen := make([]core.Value, 0, len(values))
	for _, v := range values {
		dup := false
		for _, s := range seen {
			if core.CompareBSON(s, v) == 0 {
				dup = true
				break
			}
		}
		if !dup {
			seen = append(seen, v.Clone())
			vals = append(vals, v.Clone())
		}
	}
	if !c.hasIn {
		c.hasIn = true
		c.in = vals
		return
	}
	out := make([]core.Value, 0, len(c.in))
	for _, old := range c.in {
		for _, v := range vals {
			if core.CompareBSON(old, v) == 0 {
				out = append(out, old)
				break
			}
		}
	}
	c.in = out
	if len(c.in) == 0 {
		c.contradictory = true
	}
}

func (c *shardFieldConstraint) addLower(v core.Value, inclusive bool) {
	if c.contradictory {
		return
	}
	v = v.Clone()
	if !c.hasMin {
		c.hasMin = true
		c.min = v
		c.minInc = inclusive
		return
	}
	cmp := core.CompareBSON(v, c.min)
	if cmp > 0 {
		c.min = v
		c.minInc = inclusive
	} else if cmp == 0 {
		c.minInc = c.minInc && inclusive
	}
}

func (c *shardFieldConstraint) addUpper(v core.Value, inclusive bool) {
	if c.contradictory {
		return
	}
	v = v.Clone()
	if !c.hasMax {
		c.hasMax = true
		c.max = v
		c.maxInc = inclusive
		return
	}
	cmp := core.CompareBSON(v, c.max)
	if cmp < 0 {
		c.max = v
		c.maxInc = inclusive
	} else if cmp == 0 {
		c.maxInc = c.maxInc && inclusive
	}
}

func satisfiesLower(v core.Value, c *shardFieldConstraint) bool {
	if !c.hasMin {
		return true
	}
	cmp := core.CompareBSON(v, c.min)
	if cmp > 0 {
		return true
	}
	if cmp < 0 {
		return false
	}
	return c.minInc
}

func satisfiesUpper(v core.Value, c *shardFieldConstraint) bool {
	if !c.hasMax {
		return true
	}
	cmp := core.CompareBSON(v, c.max)
	if cmp < 0 {
		return true
	}
	if cmp > 0 {
		return false
	}
	return c.maxInc
}

func (c *shardFieldConstraint) normalize() {
	if c.contradictory {
		return
	}
	if c.hasEq {
		if c.hasIn {
			found := false
			for _, v := range c.in {
				if core.CompareBSON(c.eq, v) == 0 {
					found = true
					break
				}
			}
			if !found {
				c.contradictory = true
				return
			}
		}
		if !satisfiesLower(c.eq, c) || !satisfiesUpper(c.eq, c) {
			c.contradictory = true
			return
		}
	}
	if c.hasIn {
		kept := c.in[:0]
		for _, v := range c.in {
			if satisfiesLower(v, c) && satisfiesUpper(v, c) {
				kept = append(kept, v)
			}
		}
		c.in = kept
		if len(c.in) == 0 {
			c.contradictory = true
			return
		}
	}
	if c.hasMin && c.hasMax {
		cmp := core.CompareBSON(c.min, c.max)
		if cmp > 0 || (cmp == 0 && (!c.minInc || !c.maxInc)) {
			c.contradictory = true
		}
	}
}

func (c *shardFieldConstraint) merge(other shardFieldConstraint) {
	if c.contradictory {
		return
	}
	if other.contradictory {
		c.contradictory = true
		return
	}
	if other.hasEq {
		c.addEq(other.eq)
	}
	if other.hasIn {
		c.addIn(other.in)
	}
	if other.hasMin {
		c.addLower(other.min, other.minInc)
	}
	if other.hasMax {
		c.addUpper(other.max, other.maxInc)
	}
	c.normalize()
}

func applyQueryValue(c *shardFieldConstraint, value core.Value) {
	if value.Kind != core.KindDocument {
		c.addEq(value)
		return
	}
	hasOp := false
	for _, f := range value.Doc {
		if strings.HasPrefix(f.Key, "$") {
			hasOp = true
			break
		}
	}
	if !hasOp {
		c.addEq(value)
		return
	}
	for _, f := range value.Doc {
		switch f.Key {
		case "$eq":
			c.addEq(f.Value)
		case "$in":
			if f.Value.Kind != core.KindArray {
				continue
			}
			values := make([]core.Value, 0, len(f.Value.Array))
			hasRegex := false
			for _, item := range f.Value.Array {
				if item.Kind == core.KindRegex {
					hasRegex = true
					break
				}
				values = append(values, item)
			}
			if hasRegex {
				continue
			}
			if len(values) == 0 {
				c.contradictory = true
				return
			}
			c.addIn(values)
		case "$gt":
			c.addLower(f.Value, false)
		case "$gte":
			c.addLower(f.Value, true)
		case "$lt":
			c.addUpper(f.Value, false)
		case "$lte":
			c.addUpper(f.Value, true)
		default:
		}
	}
	c.normalize()
}

func (s ShardKeySpec) fieldIndexMap() (map[string]int, error) {
	fields := s.effectiveFields()
	m := make(map[string]int, len(fields))
	for i, f := range fields {
		norm, err := normalizeShardPath(f)
		if err != nil {
			return nil, err
		}
		m[norm] = i
	}
	return m, nil
}

func (s ShardKeySpec) extractConjunctive(doc core.Document, idx map[string]int) ([]shardFieldConstraint, error) {
	constraints := make([]shardFieldConstraint, len(s.effectiveFields()))
	var walk func(d core.Document) error
	walk = func(d core.Document) error {
		for _, f := range d {
			if f.Key == "$and" {
				if f.Value.Kind != core.KindArray {
					continue
				}
				for _, item := range f.Value.Array {
					if item.Kind == core.KindDocument {
						sub, err := s.extractConjunctive(item.Doc, idx)
						if err != nil {
							return err
						}
						for i := range constraints {
							constraints[i].merge(sub[i])
						}
					}
				}
				continue
			}
			if strings.HasPrefix(f.Key, "$") {
				continue
			}
			norm, err := normalizeShardPath(f.Key)
			if err != nil {
				continue
			}
			pos, ok := idx[norm]
			if !ok {
				continue
			}
			applyQueryValue(&constraints[pos], f.Value)
		}
		return nil
	}
	if err := walk(doc); err != nil {
		return nil, err
	}
	for i := range constraints {
		constraints[i].normalize()
	}
	return constraints, nil
}

// ExtractBounds derives shard-key bounds from a query predicate. The argument
// may be an MQL JSON string, a core.Document, a core.Value document, or nil
// (unbounded). Query operators supported for pruning: equality, $gt/$gte/$lt/
// $lte, $in, $and, and a top-level $or (other operators are treated as
// unbounded to avoid false pruning).
func (s ShardKeySpec) ExtractBounds(input any) (ShardKeyBounds, error) {
	if err := s.Validate(); err != nil {
		return ShardKeyBounds{}, err
	}
	switch q := input.(type) {
	case nil:
		return ShardKeyBounds{}, nil
	case string:
		if strings.TrimSpace(q) == "" {
			return ShardKeyBounds{}, nil
		}
		doc, err := codec.FromJSON(q)
		if err != nil {
			if core.IsKind(err, core.KindValidation) {
				return ShardKeyBounds{}, err
			}
			return ShardKeyBounds{}, core.Wrap(core.KindValidation, err, "invalid query filter")
		}
		return s.boundsFromDocument(doc)
	case core.Document:
		return s.boundsFromDocument(q)
	case core.Value:
		if q.Kind != core.KindDocument {
			return ShardKeyBounds{}, core.Newf(core.KindValidation, "shard key bounds query must be a document, got %s", q.TypeName())
		}
		return s.boundsFromDocument(q.Doc)
	default:
		return ShardKeyBounds{}, core.Newf(core.KindValidation, "unsupported shard key bounds input %T", input)
	}
}

// ExtractBoundsFromDocument is an explicit document-typed alias for ExtractBounds.
func (s ShardKeySpec) ExtractBoundsFromDocument(doc core.Document) (ShardKeyBounds, error) {
	return s.ExtractBounds(doc)
}

// BoundsFromQuery is an alias for ExtractBounds.
func (s ShardKeySpec) BoundsFromQuery(input any) (ShardKeyBounds, error) {
	return s.ExtractBounds(input)
}

func (s ShardKeySpec) boundsFromDocument(doc core.Document) (ShardKeyBounds, error) {
	idx, err := s.fieldIndexMap()
	if err != nil {
		return ShardKeyBounds{}, err
	}
	baseCons, err := s.extractConjunctive(doc, idx)
	if err != nil {
		return ShardKeyBounds{}, err
	}
	var orArrays []core.Value
	for _, f := range doc {
		if f.Key == "$or" && f.Value.Kind == core.KindArray {
			orArrays = append(orArrays, f.Value)
		}
	}
	if len(orArrays) == 0 {
		return s.boundsFromConstraints(baseCons)
	}
	orArr := orArrays[0]
	if len(orArr.Array) == 0 {
		return ShardKeyBounds{Empty: true}, nil
	}
	var alts []ShardKeyBounds
	for _, item := range orArr.Array {
		if item.Kind != core.KindDocument {
			continue
		}
		branchCons, err := s.extractConjunctive(item.Doc, idx)
		if err != nil {
			return ShardKeyBounds{}, err
		}
		merged := make([]shardFieldConstraint, len(baseCons))
		for i := range baseCons {
			merged[i] = baseCons[i]
			merged[i].normalize()
			merged[i].merge(branchCons[i])
		}
		b, err := s.boundsFromConstraints(merged)
		if err != nil {
			return ShardKeyBounds{}, err
		}
		if !b.Empty {
			alts = append(alts, b)
		}
	}
	if len(alts) == 0 {
		return ShardKeyBounds{Empty: true}, nil
	}
	if len(alts) == 1 {
		return cloneBounds(alts[0]), nil
	}
	return combineShardAlternatives(alts), nil
}

func encodePrefixTuple(prefix []core.Value, extra ...core.Value) ([]byte, error) {
	vals := make([]core.Value, 0, len(prefix)+len(extra))
	vals = append(vals, prefix...)
	vals = append(vals, extra...)
	if len(vals) == 0 {
		return nil, nil
	}
	k, err := index.EncodeKey(vals)
	if err != nil {
		if core.IsKind(err, core.KindValidation) {
			return nil, err
		}
		return nil, core.Wrap(core.KindValidation, err, "encode shard key bound")
	}
	out := make([]byte, len(k.Bytes))
	copy(out, k.Bytes)
	return out, nil
}

func (s ShardKeySpec) prefixIntervalBounds(prefix []core.Value) (ShardKeyBounds, error) {
	if len(prefix) == 0 {
		return ShardKeyBounds{}, nil
	}
	enc, err := encodePrefixTuple(prefix)
	if err != nil {
		return ShardKeyBounds{}, err
	}
	b := ShardKeyBounds{
		Min:    enc,
		HasMin: true,
		Prefix: len(prefix),
	}
	if len(prefix) == len(s.effectiveFields()) {
		b.Max = cloneBytes(enc)
		b.HasMax = true
		b.MaxExclusive = false
		b.Exact = true
		return b, nil
	}
	upper := nextBytePrefix(enc)
	if upper != nil {
		b.Max = upper
		b.HasMax = true
		b.MaxExclusive = true
	}
	return b, nil
}

func (s ShardKeySpec) rangeBounds(prefix []core.Value, c *shardFieldConstraint, fieldIdx int) (ShardKeyBounds, error) {
	total := len(s.effectiveFields())
	if fieldIdx == total-1 && c.hasMin && c.hasMax && c.minInc && c.maxInc && core.CompareBSON(c.min, c.max) == 0 {
		enc, err := encodePrefixTuple(prefix, c.min)
		if err != nil {
			return ShardKeyBounds{}, err
		}
		return ShardKeyBounds{
			Min:    enc,
			Max:    cloneBytes(enc),
			HasMin: true,
			HasMax: true,
			Prefix: fieldIdx + 1,
			Exact:  true,
		}, nil
	}
	b := ShardKeyBounds{Prefix: fieldIdx + 1}
	if c.hasMin {
		enc, err := encodePrefixTuple(prefix, c.min)
		if err != nil {
			return ShardKeyBounds{}, err
		}
		if c.minInc {
			b.Min = enc
			b.HasMin = true
			b.MinExclusive = false
		} else {
			upper := nextBytePrefix(enc)
			if upper != nil {
				b.Min = upper
			} else {
				b.Min = enc
			}
			b.HasMin = true
			b.MinExclusive = false
		}
	}
	if c.hasMax {
		enc, err := encodePrefixTuple(prefix, c.max)
		if err != nil {
			return ShardKeyBounds{}, err
		}
		if c.maxInc {
			upper := nextBytePrefix(enc)
			if upper != nil {
				b.Max = upper
				b.HasMax = true
				b.MaxExclusive = true
			} else {
				b.Max = enc
				b.HasMax = true
				b.MaxExclusive = false
			}
		} else {
			b.Max = enc
			b.HasMax = true
			b.MaxExclusive = true
		}
	}
	return b, nil
}

func (s ShardKeySpec) boundsFromConstraints(cons []shardFieldConstraint) (ShardKeyBounds, error) {
	for i := range cons {
		cons[i].normalize()
		if cons[i].contradictory {
			return ShardKeyBounds{Empty: true}, nil
		}
	}
	states := [][]core.Value{{}}
	for i, c := range cons {
		if c.hasEq {
			for si := range states {
				states[si] = append(states[si], c.eq.Clone())
			}
			continue
		}
		if c.hasIn {
			var next [][]core.Value
			for _, st := range states {
				for _, v := range c.in {
					prefix := make([]core.Value, len(st), len(st)+1)
					copy(prefix, st)
					prefix = append(prefix, v.Clone())
					next = append(next, prefix)
				}
			}
			states = next
			if len(states) == 0 {
				return ShardKeyBounds{Empty: true}, nil
			}
			continue
		}
		if c.hasMin || c.hasMax {
			var alts []ShardKeyBounds
			for _, st := range states {
				b, err := s.rangeBounds(st, &c, i)
				if err != nil {
					return ShardKeyBounds{}, err
				}
				if !b.Empty {
					alts = append(alts, b)
				}
			}
			if len(alts) == 0 {
				return ShardKeyBounds{Empty: true}, nil
			}
			if len(alts) == 1 {
				return cloneBounds(alts[0]), nil
			}
			return combineShardAlternatives(alts), nil
		}
		return s.finalizePrefixStates(states)
	}
	return s.finalizePrefixStates(states)
}

func (s ShardKeySpec) finalizePrefixStates(states [][]core.Value) (ShardKeyBounds, error) {
	var alts []ShardKeyBounds
	for _, st := range states {
		b, err := s.prefixIntervalBounds(st)
		if err != nil {
			return ShardKeyBounds{}, err
		}
		alts = append(alts, b)
	}
	if len(alts) == 0 {
		return ShardKeyBounds{}, nil
	}
	if len(alts) == 1 {
		return cloneBounds(alts[0]), nil
	}
	return combineShardAlternatives(alts), nil
}

func combineShardAlternatives(alts []ShardKeyBounds) ShardKeyBounds {
	cleaned := make([]ShardKeyBounds, 0, len(alts))
	for _, a := range alts {
		if a.Empty {
			continue
		}
		cleaned = append(cleaned, cloneBounds(a))
	}
	if len(cleaned) == 0 {
		return ShardKeyBounds{Empty: true}
	}
	if len(cleaned) == 1 {
		return cleaned[0]
	}
	out := ShardKeyBounds{Alternatives: cleaned}
	prefix := cleaned[0].Prefix
	for _, a := range cleaned {
		if a.Prefix < prefix {
			prefix = a.Prefix
		}
	}
	allMin, allMax := true, true
	for _, a := range cleaned {
		if !a.HasMin {
			allMin = false
		}
		if !a.HasMax {
			allMax = false
		}
	}
	if allMin {
		var best []byte
		bestExcl := true
		for _, a := range cleaned {
			if best == nil || compareBoundBytes(a.Min, best) < 0 {
				best = cloneBytes(a.Min)
				bestExcl = a.MinExclusive
			} else if compareBoundBytes(a.Min, best) == 0 {
				bestExcl = bestExcl && a.MinExclusive
			}
		}
		out.Min = best
		out.MinExclusive = bestExcl
		out.HasMin = true
	}
	if allMax {
		var best []byte
		bestExcl := true
		for _, a := range cleaned {
			if best == nil || compareBoundBytes(a.Max, best) > 0 {
				best = cloneBytes(a.Max)
				bestExcl = a.MaxExclusive
			} else if compareBoundBytes(a.Max, best) == 0 {
				bestExcl = bestExcl && a.MaxExclusive
			}
		}
		out.Max = best
		out.MaxExclusive = bestExcl
		out.HasMax = true
	}
	out.Prefix = prefix
	out.Exact = false
	return out
}

// MatchesKey reports whether an encoded shard key tuple would satisfy the
// extracted bounds.
func (b ShardKeyBounds) MatchesKey(key []byte) bool {
	if b.Empty {
		return false
	}
	if len(b.Alternatives) > 0 {
		for _, a := range b.Alternatives {
			if a.MatchesKey(key) {
				return true
			}
		}
		return false
	}
	if b.HasMin {
		c := compareBoundBytes(key, b.Min)
		if c < 0 || (c == 0 && b.MinExclusive) {
			return false
		}
	}
	if b.HasMax {
		c := compareBoundBytes(key, b.Max)
		if c > 0 || (c == 0 && b.MaxExclusive) {
			return false
		}
	}
	return true
}

// CanPrune reports whether a chunk spanning the half-open encoded key range
// [chunkMin, chunkMax) can be skipped for this query (no matching shard keys).
// A nil chunkMin/chunkMax means unbounded on that side.
func (b ShardKeyBounds) CanPrune(chunkMin, chunkMax []byte) bool {
	if b.Empty {
		return true
	}
	if len(b.Alternatives) > 0 {
		for _, a := range b.Alternatives {
			if !a.CanPrune(chunkMin, chunkMax) {
				return false
			}
		}
		return true
	}
	if !b.HasMin && !b.HasMax {
		return false
	}
	if b.HasMin && chunkMax != nil {
		if compareBoundBytes(chunkMax, b.Min) <= 0 {
			return true
		}
	}
	if b.HasMax && chunkMin != nil {
		c := compareBoundBytes(chunkMin, b.Max)
		if c > 0 || (c == 0 && b.MaxExclusive) {
			return true
		}
	}
	return false
}
