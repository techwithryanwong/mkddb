// Package workloads loads the application-shaped benchmark workload specs
// (cms.json, reddit.json, logging_analytics.json) for the bench harness
// (task M1-30, audit G25). The files are embedded so tests/binaries do not
// depend on the working directory; engine execution is wired once the bench
// runner and engine APIs exist.
package workloads

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"sort"
	"strings"
)

//go:embed cms.json reddit.json logging_analytics.json
var embeddedFS embed.FS

// Names lists the embedded workload names.
var Names = []string{"cms", "reddit", "logging_analytics"}

// Workload is the parsed top-level workload spec.
type Workload struct {
	Workload           string                        `json:"workload"`
	Version            int                           `json:"version"`
	Description        string                        `json:"description"`
	Status             string                        `json:"status"`
	Deployments        map[string]json.RawMessage    `json:"deployments"`
	Collections        []Collection                  `json:"collections"`
	Indexes            []Index                       `json:"indexes"`
	IndexKeyOrder      map[string][]string           `json:"-"`
	Operations         []Operation                   `json:"operations"`
	WorkloadMixes      map[string]map[string]float64 `json:"workloadMixes"`
	DurabilityVariants []DurabilityVariant           `json:"durabilityVariants"`
	CorrectnessChecks  []string                      `json:"correctnessChecks"`
	ParameterSources   map[string]json.RawMessage    `json:"parameterSources"`
	Performance        map[string]json.RawMessage    `json:"performance"`
}

// Collection describes one seeded collection.
type Collection struct {
	Name        string                     `json:"name"`
	Kind        string                     `json:"kind,omitempty"`
	DocCount    map[string]int             `json:"docCount"`
	AvgDocBytes float64                    `json:"avgDocBytes"`
	Options     map[string]json.RawMessage `json:"options,omitempty"`
	Fields      map[string]json.RawMessage `json:"fields,omitempty"`
}

// Index describes one index creation.
type Index struct {
	Collection string                     `json:"collection"`
	Name       string                     `json:"name"`
	Key        map[string]any             `json:"key"`
	KeyOrder   []string                   `json:"-"`
	Options    map[string]json.RawMessage `json:"options,omitempty"`
}

// Operation is one weighted workload operation.
type Operation struct {
	Name          string         `json:"name"`
	Weight        float64        `json:"weight"`
	Phase         string         `json:"phase"`
	Operation     map[string]any `json:"operation"`
	ExpectedRows  string         `json:"expectedRows,omitempty"`
	IndexExpected string         `json:"indexExpected,omitempty"`
	Notes         string         `json:"notes,omitempty"`
}

// DurabilityVariant names a durability configuration to run separately.
type DurabilityVariant struct {
	Name                 string `json:"name"`
	CollectionDurability string `json:"collection_durability"`
}

// LoadEmbedded parses and validates all embedded workload specs.
func LoadEmbedded() (map[string]*Workload, error) {
	out := make(map[string]*Workload, len(Names))
	for _, name := range Names {
		w, err := Load(name)
		if err != nil {
			return nil, err
		}
		out[name] = w
	}
	return out, nil
}

// Load parses and validates one workload by name (with or without .json).
func Load(name string) (*Workload, error) {
	base := strings.TrimSuffix(filepath.Base(name), ".json")
	data, err := embeddedFS.ReadFile(base + ".json")
	if err != nil {
		return nil, fmt.Errorf("workload %q: %w", name, err)
	}
	return Parse(data)
}

// Parse parses and validates a workload spec from JSON bytes.
func Parse(data []byte) (*Workload, error) {
	var w Workload
	if err := json.Unmarshal(data, &w); err != nil {
		return nil, fmt.Errorf("parse workload: %w", err)
	}
	if err := w.Validate(); err != nil {
		return nil, err
	}
	w.IndexKeyOrder = parseIndexKeyOrder(data)
	for i := range w.Indexes {
		w.Indexes[i].KeyOrder = w.IndexKeyOrder[w.Indexes[i].Name]
	}
	return &w, nil
}

// parseIndexKeyOrder extracts the declared key field order for every index
// from raw spec JSON (map decoding loses key order).
func parseIndexKeyOrder(data []byte) map[string][]string {
	out := map[string][]string{}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return out
	}
	raw, ok := top["indexes"]
	if !ok {
		return out
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(raw, &arr); err != nil {
		return out
	}
	for _, item := range arr {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(item, &obj); err != nil {
			continue
		}
		var name string
		if err := json.Unmarshal(obj["name"], &name); err != nil || name == "" {
			continue
		}
		out[name] = orderedJSONKeys(obj["key"])
	}
	return out
}

func orderedJSONKeys(raw json.RawMessage) []string {
	var keys []string
	if len(raw) == 0 {
		return keys
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return keys
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return keys
	}
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			break
		}
		if k, ok := t.(string); ok {
			keys = append(keys, k)
			var v any
			_ = dec.Decode(&v)
		}
	}
	return keys
}

// Validate checks required fields and structural invariants.
func (w *Workload) Validate() error {
	if w.Workload == "" {
		return fmt.Errorf("workload: missing name")
	}
	if w.Version < 1 {
		return fmt.Errorf("workload %q: version must be >= 1", w.Workload)
	}
	if len(w.Collections) == 0 {
		return fmt.Errorf("workload %q: no collections", w.Workload)
	}
	names := make(map[string]bool, len(w.Collections))
	for _, c := range w.Collections {
		if c.Name == "" {
			return fmt.Errorf("workload %q: collection missing name", w.Workload)
		}
		if names[c.Name] {
			return fmt.Errorf("workload %q: duplicate collection %q", w.Workload, c.Name)
		}
		names[c.Name] = true
		for env, n := range c.DocCount {
			if n < 0 {
				return fmt.Errorf("workload %q: collection %q docCount[%s] < 0", w.Workload, c.Name, env)
			}
		}
	}
	for _, idx := range w.Indexes {
		if idx.Collection == "" || idx.Name == "" {
			return fmt.Errorf("workload %q: index missing collection/name", w.Workload)
		}
		if !names[idx.Collection] {
			return fmt.Errorf("workload %q: index %q references unknown collection %q", w.Workload, idx.Name, idx.Collection)
		}
		if len(idx.Key) == 0 {
			return fmt.Errorf("workload %q: index %q has empty key", w.Workload, idx.Name)
		}
	}
	if len(w.Operations) == 0 {
		return fmt.Errorf("workload %q: no operations", w.Workload)
	}
	opNames := make(map[string]bool, len(w.Operations))
	for _, op := range w.Operations {
		if op.Name == "" {
			return fmt.Errorf("workload %q: operation missing name", w.Workload)
		}
		if opNames[op.Name] {
			return fmt.Errorf("workload %q: duplicate operation %q", w.Workload, op.Name)
		}
		opNames[op.Name] = true
		if !(op.Weight > 0) || math.IsNaN(op.Weight) || math.IsInf(op.Weight, 0) {
			return fmt.Errorf("workload %q: operation %q weight must be > 0", w.Workload, op.Name)
		}
		if op.Phase == "" {
			return fmt.Errorf("workload %q: operation %q missing phase", w.Workload, op.Name)
		}
		if len(op.Operation) == 0 {
			return fmt.Errorf("workload %q: operation %q missing operation body", w.Workload, op.Name)
		}
	}
	return nil
}

// TotalWeight returns the sum of operation weights.
func (w *Workload) TotalWeight() float64 {
	var total float64
	for _, op := range w.Operations {
		total += op.Weight
	}
	return total
}

// SelectOperation deterministically picks an operation for the given RNG and
// returns its name. Weights are normalized automatically.
func (w *Workload) SelectOperation(rng *rand.Rand) string {
	total := w.TotalWeight()
	if total <= 0 {
		return ""
	}
	x := rng.Float64() * total
	var acc float64
	for _, op := range w.Operations {
		acc += op.Weight
		if x < acc {
			return op.Name
		}
	}
	return w.Operations[len(w.Operations)-1].Name
}

// OperationNames returns operation names in file order.
func (w *Workload) OperationNames() []string {
	out := make([]string, len(w.Operations))
	for i, op := range w.Operations {
		out[i] = op.Name
	}
	return out
}

// SortedCollectionNames returns collection names sorted lexicographically.
func (w *Workload) SortedCollectionNames() []string {
	out := make([]string, len(w.Collections))
	for i, c := range w.Collections {
		out[i] = c.Name
	}
	sort.Strings(out)
	return out
}
