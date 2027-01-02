package codec

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type Segment struct {
	Raw     string
	IsIndex bool
}

// Path is a sequence of field names, optionally ending in a descendant wildcard.
type Path struct {
	Segments []Segment
	Wildcard bool
}

func ParsePath(s string) (Path, error) {
	var p Path
	var part strings.Builder
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
			if i == len(s) || (s[i] != '.' && s[i] != '\\') {
				return Path{}, core.Newf(core.KindValidation, "invalid path escape")
			}
			part.WriteByte(s[i])
		case '.':
			if err := p.addSegment(part.String(), false); err != nil {
				return Path{}, err
			}
			part.Reset()
		default:
			part.WriteByte(s[i])
		}
	}
	if err := p.addSegment(part.String(), true); err != nil {
		return Path{}, err
	}
	return p, nil
}

func (p *Path) addSegment(raw string, last bool) error {
	if raw == "" || !utf8.ValidString(raw) || len(p.Segments) >= core.MaxBSONNestingDepth || (raw == "$**" && !last) {
		return core.Newf(core.KindValidation, "invalid path segment %q", raw)
	}
	if err := core.ValidateFieldName(raw); err != nil {
		return err
	}
	if raw == "$**" {
		p.Wildcard = true
		return nil
	}
	numeric := len(raw) == 1 || raw[0] != '0'
	for i := range len(raw) {
		numeric = numeric && raw[i] >= '0' && raw[i] <= '9'
	}
	p.Segments = append(p.Segments, Segment{raw, numeric})
	return nil
}

var dottedPathEscaper = strings.NewReplacer(`\`, `\\`, `.`, `\.`)

func (p Path) Dotted() string {
	var parts []string
	esc := dottedPathEscaper
	for _, seg := range p.Segments {
		parts = append(parts, esc.Replace(seg.Raw))
	}
	if p.Wildcard {
		parts = append(parts, "$**")
	}
	return strings.Join(parts, ".")
}

func GetPath(doc core.Document, p Path) (core.Value, bool) {
	if p.Wildcard || len(p.Segments) == 0 {
		return core.Value{}, false
	}
	v := core.Value{Kind: core.KindDocument, Doc: doc}
	for _, seg := range p.Segments {
		switch v.Kind {
		case core.KindDocument:
			child, ok := Get(v.Doc, seg.Raw)
			if !ok {
				return core.Value{}, false
			}
			v = child
		case core.KindArray:
			i, err := strconv.Atoi(seg.Raw)
			if !seg.IsIndex || err != nil || i < 0 || i >= len(v.Array) {
				return core.Value{}, false
			}
			v = v.Array[i]
		default:
			return core.Value{}, false
		}
	}
	return v, true
}

// GetPathAll fans out over arrays when the next component is a field name.
func GetPathAll(doc core.Document, p Path) []core.Value {
	var out []core.Value
	var visit func(core.Value, []Segment, int)
	visit = func(v core.Value, tail []Segment, depth int) {
		if depth > core.MaxBSONNestingDepth {
			return
		}
		if len(tail) == 0 {
			if !p.Wildcard {
				out = append(out, v)
				return
			}
			switch v.Kind {
			case core.KindDocument:
				for _, f := range v.Doc {
					visit(f.Value, nil, depth+1)
				}
			case core.KindArray:
				for _, e := range v.Array {
					visit(e, nil, depth+1)
				}
			default:
				out = append(out, v)
			}
			return
		}
		seg := tail[0]
		switch v.Kind {
		case core.KindDocument:
			if child, ok := Get(v.Doc, seg.Raw); ok {
				visit(child, tail[1:], depth+1)
			}
		case core.KindArray:
			if seg.IsIndex {
				if i, err := strconv.Atoi(seg.Raw); err == nil && i >= 0 && i < len(v.Array) {
					visit(v.Array[i], tail[1:], depth+1)
				}
			} else {
				for _, child := range v.Array {
					visit(child, tail, depth+1)
				}
			}
		}
	}
	if len(p.Segments) > 0 || p.Wildcard {
		visit(core.Value{Kind: core.KindDocument, Doc: doc}, p.Segments, 0)
	}
	return out
}

// SetPath creates arrays for missing intermediates followed by an index.
// Within a document numeric segments are literal keys. New array gaps are null.
func SetPath(doc *core.Document, p Path, value core.Value) error {
	if doc == nil || p.Wildcard || len(p.Segments) == 0 || len(p.Segments) > core.MaxBSONNestingDepth {
		return core.Newf(core.KindValidation, "invalid writable path")
	}
	root := core.Value{Kind: core.KindDocument, Doc: *doc}
	var set func(core.Value, []Segment) (core.Value, error)
	set = func(v core.Value, tail []Segment) (core.Value, error) {
		if len(tail) == 0 {
			return value, nil
		}
		seg := tail[0]
		var old core.Value
		var exists bool
		var i int
		switch v.Kind {
		case core.KindDocument:
			old, exists = Get(v.Doc, seg.Raw)
		case core.KindArray:
			var err error
			i, err = strconv.Atoi(seg.Raw)
			if err != nil || !seg.IsIndex || i < 0 || i >= core.MaxArrayElements {
				return core.Value{}, core.Newf(core.KindValidation, "invalid array index %q", seg.Raw)
			}
			if i < len(v.Array) {
				old, exists = v.Array[i], true
			}
		default:
			return core.Value{}, core.Newf(core.KindValidation, "cannot traverse scalar at %q", seg.Raw)
		}
		if !exists && len(tail) > 1 {
			old.Kind = core.KindDocument
			if tail[1].IsIndex {
				old.Kind = core.KindArray
			}
		}
		child, err := set(old, tail[1:])
		if err != nil {
			return core.Value{}, err
		}
		if v.Kind == core.KindDocument {
			Set(&v.Doc, seg.Raw, child)
		} else {
			for i >= len(v.Array) {
				v.Array = append(v.Array, core.Value{Kind: core.KindNull})
			}
			v.Array[i] = child
		}
		return v, nil
	}
	changed, err := set(root, p.Segments)
	if err == nil {
		*doc = changed.Doc
	}
	return err
}

// UnsetPath preserves empty parents and replaces array elements with null.
func UnsetPath(doc *core.Document, p Path) bool {
	if doc == nil || p.Wildcard || len(p.Segments) == 0 || len(p.Segments) > core.MaxBSONNestingDepth {
		return false
	}
	var unset func(*core.Value, []Segment) bool
	unset = func(v *core.Value, tail []Segment) bool {
		seg := tail[0]
		switch v.Kind {
		case core.KindDocument:
			if len(tail) == 1 {
				return Remove(&v.Doc, seg.Raw)
			}
			for i := range v.Doc {
				if v.Doc[i].Key == seg.Raw {
					return unset(&v.Doc[i].Value, tail[1:])
				}
			}
		case core.KindArray:
			i, err := strconv.Atoi(seg.Raw)
			if seg.IsIndex && err == nil && i >= 0 && i < len(v.Array) {
				if len(tail) == 1 {
					v.Array[i] = core.Value{Kind: core.KindNull}
					return true
				}
				return unset(&v.Array[i], tail[1:])
			}
		}
		return false
	}
	root := core.Value{Kind: core.KindDocument, Doc: *doc}
	changed := unset(&root, p.Segments)
	*doc = root.Doc
	return changed
}
