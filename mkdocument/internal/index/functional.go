package index

import (
	"fmt"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// ExpressionEvaluator evaluates a function expression against a document.
type ExpressionEvaluator interface {
	Eval(doc core.Document, expr string) (core.Value, error)
}

// FunctionalIndex extracts keys by evaluating a function expression.
type FunctionalIndex struct {
	spec      IndexSpec
	Expr      string
	Evaluator ExpressionEvaluator
	inner     map[string][]DocRef
}

// NewFunctionalIndex creates a functional index; returns error if no evaluator.
func NewFunctionalIndex(spec IndexSpec, expr string, eval ExpressionEvaluator) (*FunctionalIndex, error) {
	if eval == nil {
		return nil, core.Newf(core.KindValidation, "functional index requires an expression evaluator")
	}
	return &FunctionalIndex{spec: spec, Expr: expr, Evaluator: eval, inner: map[string][]DocRef{}}, nil
}

func (f *FunctionalIndex) Spec() *IndexSpec { return &f.spec }

// ExtractKeys evaluates the expression and returns a single key value.
func (f *FunctionalIndex) ExtractKeys(doc core.Document) ([]core.Value, error) {
	if f.Evaluator == nil {
		return nil, core.Newf(core.KindValidation, "functional index requires an expression evaluator")
	}
	v, err := f.Evaluator.Eval(doc, f.Expr)
	if err != nil {
		return nil, err
	}
	return []core.Value{v}, nil
}

// ValidateSpec rejects functional indexes without evaluator support.
func ValidateFunctionalSpec(spec IndexSpec, hasEvaluator bool) error {
	if spec.Kind != KindFunctional {
		return nil
	}
	if !hasEvaluator {
		return core.Newf(core.KindValidation, "functional index unsupported without evaluator")
	}
	return nil
}

func (f *FunctionalIndex) Insert(k IndexKey, d DocRef) error {
	f.inner[string(k.Bytes)] = append(f.inner[string(k.Bytes)], d)
	return nil
}
func (f *FunctionalIndex) Remove(k IndexKey, d DocRef) error {
	key := string(k.Bytes)
	list := f.inner[key]
	out := list[:0]
	for _, r := range list {
		if r.DocID != d.DocID || r.Version != d.Version {
			out = append(out, r)
		}
	}
	f.inner[key] = out
	return nil
}
func (f *FunctionalIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	return append([]DocRef(nil), f.inner[string(k.Bytes)]...), nil
}
func (f *FunctionalIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	var out []DocRef
	for _, l := range f.inner {
		out = append(out, l...)
	}
	return out, nil
}
func (f *FunctionalIndex) Stats() IndexStats {
	n := uint64(0)
	for _, l := range f.inner {
		n += uint64(len(l))
	}
	return IndexStats{Entries: n}
}

var _ Index = (*FunctionalIndex)(nil)

var _ = fmt.Sprintf
