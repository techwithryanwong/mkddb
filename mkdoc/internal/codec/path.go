package codec

import (
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// Segment is one component of a field path (field name or numeric array index).
type Segment struct {
	Raw     string
	IsIndex bool
}

// Path is a parsed field path such as `a.b`, `items.0.sku`, or `$**`.
// Parsed paths are meant to be cached/interned so the planner and executor never
// re-parse per row.
type Path struct {
	Segments []Segment
	// Wildcard is true when the path ends with `$**`.
	Wildcard bool
}

// ParsePath parses a dotted field path.
// TODO(M2): escaped dots (`a\.b`), positional operators `$`, `$[]`, `$[<id>]`
// (index bounds later); empty segment validation.
func ParsePath(s string) (Path, error) {
	if s == "" {
		return Path{}, core.Newf(core.KindValidation, "empty path")
	}
	if s == "$**" {
		return Path{Wildcard: true}, nil
	}
	parts := strings.Split(s, ".")
	p := Path{Segments: make([]Segment, 0, len(parts))}
	for _, raw := range parts {
		if raw == "" {
			return Path{}, core.Newf(core.KindValidation, "empty segment in path %q", s)
		}
		seg := Segment{Raw: raw}
		if _, err := strconv.Atoi(raw); err == nil {
			seg.IsIndex = true
		}
		p.Segments = append(p.Segments, seg)
	}
	return p, nil
}

// Dotted renders the path back to dotted form.
func (p Path) Dotted() string {
	if p.Wildcard {
		return "$**"
	}
	parts := make([]string, len(p.Segments))
	for i, s := range p.Segments {
		parts[i] = s.Raw
	}
	return strings.Join(parts, ".")
}

// GetPath returns the value at path inside doc.
// TODO(M2): nested docs, array traversal (numeric index + fan-out semantics),
// missing vs null distinction.
func GetPath(doc core.Document, path Path) (core.Value, bool) {
	panic("TODO(M2): GetPath")
}

// SetPath sets the value at path, creating intermediate documents/arrays.
func SetPath(doc *core.Document, path Path, value core.Value) error {
	panic("TODO(M2): SetPath")
}

// UnsetPath removes the value at path, returning whether anything was removed.
func UnsetPath(doc *core.Document, path Path) bool {
	panic("TODO(M2): UnsetPath")
}
