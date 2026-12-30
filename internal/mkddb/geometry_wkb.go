package mkddb

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	wkbPoint              = 1
	wkbLineString         = 2
	wkbPolygon            = 3
	wkbMultiPoint         = 4
	wkbMultiLineString    = 5
	wkbMultiPolygon       = 6
	wkbGeometryCollection = 7
)

func wkbAppendPoint(dst []byte, x, y float64) []byte {
	var b [16]byte
	binary.LittleEndian.PutUint64(b[0:8], math.Float64bits(x))
	binary.LittleEndian.PutUint64(b[8:16], math.Float64bits(y))
	return append(dst, b[:]...)
}

func wkbAppendHeader(dst []byte, typ uint32) []byte {
	dst = append(dst, 1) // little endian
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], typ)
	return append(dst, b[:]...)
}

func parseWKTNumberList(s string) ([][2]float64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	parts := strings.Split(s, ",")
	out := make([][2]float64, 0, len(parts))
	for _, p := range parts {
		fields := strings.Fields(strings.TrimSpace(p))
		if len(fields) < 2 {
			return nil, fmt.Errorf("invalid WKT coordinate %q", p)
		}
		if len(fields) > 2 {
			return nil, fmt.Errorf("3D WKT geometry is not supported: %q", p)
		}
		x, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			return nil, fmt.Errorf("invalid WKT coordinate %q", p)
		}
		y, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			return nil, fmt.Errorf("invalid WKT coordinate %q", p)
		}
		out = append(out, [2]float64{x, y})
	}
	return out, nil
}

func stripOuterParens(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '(' || s[len(s)-1] != ')' {
		return s, false
	}
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && i != len(s)-1 {
				return s, false
			}
		}
	}
	if depth != 0 {
		return s, false
	}
	return strings.TrimSpace(s[1 : len(s)-1]), true
}

func splitWKTTopLevel(s string) []string {
	return splitTopLevelCommaSQL(s)
}

func wkbEncodePointBody(body string) ([]byte, error) {
	body = strings.TrimSpace(body)
	if body == "" {
		return wkbAppendHeader(nil, wkbPoint), nil
	}
	pts, err := parseWKTNumberList(body)
	if err != nil {
		return nil, err
	}
	if len(pts) != 1 {
		return nil, fmt.Errorf("POINT requires exactly one coordinate")
	}
	out := wkbAppendHeader(nil, wkbPoint)
	out = wkbAppendPoint(out, pts[0][0], pts[0][1])
	return out, nil
}

func wkbEncodePointListWKB(pts [][2]float64) []byte {
	out := wkbAppendHeader(nil, wkbPoint)
	if len(pts) > 0 {
		out = wkbAppendPoint(out, pts[0][0], pts[0][1])
	}
	return out
}

func wkbEncodeLineString(body string) ([]byte, error) {
	body = strings.TrimSpace(body)
	out := wkbAppendHeader(nil, wkbLineString)
	if body == "" {
		var z [4]byte
		return append(out, z[:]...), nil
	}
	pts, err := parseWKTNumberList(body)
	if err != nil {
		return nil, err
	}
	var n [4]byte
	binary.LittleEndian.PutUint32(n[:], uint32(len(pts)))
	out = append(out, n[:]...)
	for _, p := range pts {
		out = wkbAppendPoint(out, p[0], p[1])
	}
	return out, nil
}

func wkbEncodePolygon(body string) ([]byte, error) {
	body = strings.TrimSpace(body)
	out := wkbAppendHeader(nil, wkbPolygon)
	if body == "" {
		var z [4]byte
		return append(out, z[:]...), nil
	}
	groups := splitWKTTopLevel(body)
	var nrings [4]byte
	binary.LittleEndian.PutUint32(nrings[:], uint32(len(groups)))
	out = append(out, nrings[:]...)
	for _, g := range groups {
		ring, ok := stripOuterParens(g)
		if !ok {
			return nil, fmt.Errorf("invalid POLYGON ring %q", g)
		}
		pts, err := parseWKTNumberList(ring)
		if err != nil {
			return nil, err
		}
		var n [4]byte
		binary.LittleEndian.PutUint32(n[:], uint32(len(pts)))
		out = append(out, n[:]...)
		for _, p := range pts {
			out = wkbAppendPoint(out, p[0], p[1])
		}
	}
	return out, nil
}

// mysqlWKBForWKT encodes standard WKT into MySQL's internal geometry format:
// 4-byte little-endian SRID followed by little-endian WKB.
func mysqlWKBForWKT(wkt string) ([]byte, error) {
	wkt = strings.TrimSpace(wkt)
	if wkt == "" {
		return nil, fmt.Errorf("empty geometry value")
	}
	up := strings.ToUpper(wkt)
	name := up
	rest := ""
	if i := strings.IndexAny(up, "( "); i >= 0 {
		name = strings.TrimSpace(up[:i])
		rest = strings.TrimSpace(wkt[i:])
	}
	empty := false
	if name == "GEOMETRYCOLLECTION" && strings.HasPrefix(strings.ToUpper(rest), "EMPTY") {
		empty = true
		rest = ""
	} else if rest == "" || strings.EqualFold(rest, "EMPTY") {
		empty = true
		rest = ""
	}
	var wkb []byte
	var err error
	switch name {
	case "POINT":
		if empty {
			wkb, err = wkbEncodePointBody("")
		} else {
			body, ok := stripOuterParens(rest)
			if !ok {
				err = fmt.Errorf("invalid POINT WKT %q", wkt)
				break
			}
			wkb, err = wkbEncodePointBody(body)
		}
	case "LINESTRING":
		if empty {
			wkb, err = wkbEncodeLineString("")
		} else {
			body, ok := stripOuterParens(rest)
			if !ok {
				err = fmt.Errorf("invalid LINESTRING WKT %q", wkt)
				break
			}
			wkb, err = wkbEncodeLineString(body)
		}
	case "POLYGON":
		if empty {
			wkb, err = wkbEncodePolygon("")
		} else {
			body, ok := stripOuterParens(rest)
			if !ok {
				err = fmt.Errorf("invalid POLYGON WKT %q", wkt)
				break
			}
			wkb, err = wkbEncodePolygon(body)
		}
	case "MULTIPOINT":
		wkb = wkbAppendHeader(nil, wkbMultiPoint)
		if empty {
			wkb = append(wkb, 0, 0, 0, 0)
		} else {
			body, ok := stripOuterParens(rest)
			if !ok {
				err = fmt.Errorf("invalid MULTIPOINT WKT %q", wkt)
				break
			}
			parts := splitWKTTopLevel(body)
			var n [4]byte
			binary.LittleEndian.PutUint32(n[:], uint32(len(parts)))
			wkb = append(wkb, n[:]...)
			for _, p := range parts {
				inner, has := stripOuterParens(p)
				if has {
					p = inner
				}
				pts, perr := parseWKTNumberList(strings.TrimSpace(p))
				if perr != nil || len(pts) != 1 {
					err = fmt.Errorf("invalid MULTIPOINT member %q", p)
					break
				}
				wkb = append(wkb, wkbEncodePointListWKB(pts)...)
			}
		}
	case "MULTILINESTRING":
		wkb = wkbAppendHeader(nil, wkbMultiLineString)
		if empty {
			wkb = append(wkb, 0, 0, 0, 0)
		} else {
			body, ok := stripOuterParens(rest)
			if !ok {
				err = fmt.Errorf("invalid MULTILINESTRING WKT %q", wkt)
				break
			}
			parts := splitWKTTopLevel(body)
			var n [4]byte
			binary.LittleEndian.PutUint32(n[:], uint32(len(parts)))
			wkb = append(wkb, n[:]...)
			for _, p := range parts {
				inner, has := stripOuterParens(p)
				if !has {
					err = fmt.Errorf("invalid MULTILINESTRING member %q", p)
					break
				}
				ls, lerr := wkbEncodeLineString(inner)
				if lerr != nil {
					err = lerr
					break
				}
				wkb = append(wkb, ls...)
			}
		}
	case "MULTIPOLYGON":
		wkb = wkbAppendHeader(nil, wkbMultiPolygon)
		if empty {
			wkb = append(wkb, 0, 0, 0, 0)
		} else {
			body, ok := stripOuterParens(rest)
			if !ok {
				err = fmt.Errorf("invalid MULTIPOLYGON WKT %q", wkt)
				break
			}
			parts := splitWKTTopLevel(body)
			var n [4]byte
			binary.LittleEndian.PutUint32(n[:], uint32(len(parts)))
			wkb = append(wkb, n[:]...)
			for _, p := range parts {
				inner, has := stripOuterParens(p)
				if !has {
					err = fmt.Errorf("invalid MULTIPOLYGON member %q", p)
					break
				}
				pg, perr := wkbEncodePolygon(inner)
				if perr != nil {
					err = perr
					break
				}
				wkb = append(wkb, pg...)
			}
		}
	case "GEOMETRYCOLLECTION":
		wkb = wkbAppendHeader(nil, wkbGeometryCollection)
		if empty {
			wkb = append(wkb, 0, 0, 0, 0)
		} else {
			body, ok := stripOuterParens(rest)
			if !ok {
				err = fmt.Errorf("invalid GEOMETRYCOLLECTION WKT %q", wkt)
				break
			}
			parts := splitWKTTopLevel(body)
			var n [4]byte
			binary.LittleEndian.PutUint32(n[:], uint32(len(parts)))
			wkb = append(wkb, n[:]...)
			for _, p := range parts {
				child, cerr := mysqlWKBForWKT(p)
				if cerr != nil {
					err = cerr
					break
				}
				if len(child) < 4 {
					err = fmt.Errorf("invalid geometry collection member")
					break
				}
				wkb = append(wkb, child[4:]...)
			}
		}
	default:
		err = fmt.Errorf("unsupported WKT geometry type %q", name)
	}
	if err != nil {
		return nil, err
	}
	out := make([]byte, 4, 4+len(wkb))
	copy(out, []byte{0, 0, 0, 0}) // SRID 0
	out = append(out, wkb...)
	return out, nil
}

func geometryLooksLikeWKB(b []byte) bool {
	if len(b) < 5 || (b[0] != 0 && b[0] != 1) {
		return false
	}
	var typ uint32
	if b[0] == 1 {
		typ = binary.LittleEndian.Uint32(b[1:5])
	} else {
		typ = binary.BigEndian.Uint32(b[1:5])
	}
	typ &= 0x0fffffff
	return typ >= 1 && typ <= 7
}

// geometryValueToMySQLBlob converts an engine geometry value (WKT or raw WKB)
// into MySQL's internal geometry blob format (SRID + WKB).
func geometryValueToMySQLBlob(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty geometry value")
	}
	if isASCIIWKTBytes(raw) {
		return mysqlWKBForWKT(string(raw))
	}
	// Already an internal blob? Check for a plausible SRID prefix followed by
	// a valid WKB header.
	if len(raw) >= 9 && geometryLooksLikeWKB(raw[4:]) {
		return append([]byte(nil), raw...), nil
	}
	if geometryLooksLikeWKB(raw) {
		out := make([]byte, 4, 4+len(raw))
		out = append(out, raw...)
		return out, nil
	}
	return append([]byte(nil), raw...), nil
}

func wkbReadPoint(b []byte, off int) (float64, float64, int, error) {
	if off+16 > len(b) {
		return 0, 0, off, fmt.Errorf("short WKB point")
	}
	x := math.Float64frombits(binary.LittleEndian.Uint64(b[off : off+8]))
	y := math.Float64frombits(binary.LittleEndian.Uint64(b[off+8 : off+16]))
	return x, y, off + 16, nil
}

func fmtWKTFloat(f float64) string {
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func wkbReadGeometryWKT(b []byte, off int) (string, int, error) {
	if off+5 > len(b) {
		return "", off, fmt.Errorf("short WKB header")
	}
	order := b[off]
	off++
	var bo binary.ByteOrder = binary.LittleEndian
	if order == 0 {
		bo = binary.BigEndian
	} else if order != 1 {
		return "", off, fmt.Errorf("invalid WKB byte order %d", order)
	}
	typ := bo.Uint32(b[off : off+4])
	off += 4
	typ &= 0x0fffffff
	switch typ {
	case wkbPoint:
		if off+16 > len(b) {
			return "", off, fmt.Errorf("short WKB point")
		}
		x := math.Float64frombits(bo.Uint64(b[off : off+8]))
		y := math.Float64frombits(bo.Uint64(b[off+8 : off+16]))
		return fmt.Sprintf("POINT(%s %s)", fmtWKTFloat(x), fmtWKTFloat(y)), off + 16, nil
	case wkbLineString:
		if off+4 > len(b) {
			return "", off, fmt.Errorf("short WKB linestring count")
		}
		n := int(bo.Uint32(b[off : off+4]))
		off += 4
		var parts []string
		for i := 0; i < n; i++ {
			if off+16 > len(b) {
				return "", off, fmt.Errorf("short WKB linestring point")
			}
			x := math.Float64frombits(bo.Uint64(b[off : off+8]))
			y := math.Float64frombits(bo.Uint64(b[off+8 : off+16]))
			off += 16
			parts = append(parts, fmt.Sprintf("%s %s", fmtWKTFloat(x), fmtWKTFloat(y)))
		}
		return "LINESTRING(" + strings.Join(parts, ",") + ")", off, nil
	case wkbPolygon:
		if off+4 > len(b) {
			return "", off, fmt.Errorf("short WKB polygon count")
		}
		nr := int(bo.Uint32(b[off : off+4]))
		off += 4
		var rings []string
		for r := 0; r < nr; r++ {
			if off+4 > len(b) {
				return "", off, fmt.Errorf("short WKB ring count")
			}
			n := int(bo.Uint32(b[off : off+4]))
			off += 4
			var pts []string
			for i := 0; i < n; i++ {
				if off+16 > len(b) {
					return "", off, fmt.Errorf("short WKB ring point")
				}
				x := math.Float64frombits(bo.Uint64(b[off : off+8]))
				y := math.Float64frombits(bo.Uint64(b[off+8 : off+16]))
				off += 16
				pts = append(pts, fmt.Sprintf("%s %s", fmtWKTFloat(x), fmtWKTFloat(y)))
			}
			rings = append(rings, "("+strings.Join(pts, ",")+")")
		}
		return "POLYGON(" + strings.Join(rings, ",") + ")", off, nil
	case wkbMultiPoint:
		if off+4 > len(b) {
			return "", off, fmt.Errorf("short WKB multipoint count")
		}
		n := int(bo.Uint32(b[off : off+4]))
		off += 4
		var parts []string
		for i := 0; i < n; i++ {
			child, next, err := wkbReadGeometryWKT(b, off)
			if err != nil {
				return "", off, err
			}
			off = next
			if strings.HasPrefix(child, "POINT") {
				child = strings.TrimPrefix(child, "POINT")
			}
			parts = append(parts, child)
		}
		return "MULTIPOINT(" + strings.Join(parts, ",") + ")", off, nil
	case wkbMultiLineString:
		if off+4 > len(b) {
			return "", off, fmt.Errorf("short WKB multilinestring count")
		}
		n := int(bo.Uint32(b[off : off+4]))
		off += 4
		var parts []string
		for i := 0; i < n; i++ {
			child, next, err := wkbReadGeometryWKT(b, off)
			if err != nil {
				return "", off, err
			}
			off = next
			parts = append(parts, strings.TrimPrefix(child, "LINESTRING"))
		}
		return "MULTILINESTRING(" + strings.Join(parts, ",") + ")", off, nil
	case wkbMultiPolygon:
		if off+4 > len(b) {
			return "", off, fmt.Errorf("short WKB multipolygon count")
		}
		n := int(bo.Uint32(b[off : off+4]))
		off += 4
		var parts []string
		for i := 0; i < n; i++ {
			child, next, err := wkbReadGeometryWKT(b, off)
			if err != nil {
				return "", off, err
			}
			off = next
			parts = append(parts, strings.TrimPrefix(child, "POLYGON"))
		}
		return "MULTIPOLYGON(" + strings.Join(parts, ",") + ")", off, nil
	case wkbGeometryCollection:
		if off+4 > len(b) {
			return "", off, fmt.Errorf("short WKB collection count")
		}
		n := int(bo.Uint32(b[off : off+4]))
		off += 4
		var parts []string
		for i := 0; i < n; i++ {
			child, next, err := wkbReadGeometryWKT(b, off)
			if err != nil {
				return "", off, err
			}
			off = next
			parts = append(parts, child)
		}
		return "GEOMETRYCOLLECTION(" + strings.Join(parts, ",") + ")", off, nil
	default:
		return "", off, fmt.Errorf("unsupported WKB geometry type %d", typ)
	}
}

func mysqlBlobToGeometryWKT(raw []byte) (string, error) {
	if len(raw) < 4 {
		return "", fmt.Errorf("short MySQL geometry blob")
	}
	wkt, _, err := wkbReadGeometryWKT(raw, 4)
	if err != nil {
		return "", err
	}
	return wkt, nil
}

func geometrySubtypeCode(subType string) uint64 {
	switch strings.ToUpper(strings.TrimSpace(subType)) {
	case "POINT":
		return 1
	case "LINESTRING":
		return 2
	case "POLYGON":
		return 3
	case "MULTIPOINT":
		return 4
	case "MULTILINESTRING":
		return 5
	case "MULTIPOLYGON":
		return 6
	case "GEOMETRYCOLLECTION", "GEOMCOLLECTION":
		return 7
	}
	return 0
}
