package mkddb

import (
	"context"
	"fmt"
	"os"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

func (db *DB) execSelectInto(qctx context.Context, sel *query.Select, params []any) (*ResultSet, error) {
	cp := *sel
	cp.Into = nil
	rs, err := db.execQuerySelectCtx(qctx, &cp, params)
	if err != nil {
		return nil, err
	}
	ic := sel.Into
	switch strings.ToUpper(ic.Kind) {
	case "VARS":
		if len(rs.Rows) > 1 {
			return nil, fmt.Errorf("Result consisted of more than one row")
		}
		if len(rs.Rows) == 0 {
			db.addWarning("Warning", 1329, "No data - zero rows fetched, selected, or processed")
			return &ResultSet{}, nil
		}
		row := rs.Rows[0]
		if len(row) != len(ic.Vars) {
			return nil, fmt.Errorf("The number of columns in the result set differs from the number of variables")
		}
		if db.userVars == nil {
			db.userVars = map[string]any{}
		}
		for i, name := range ic.Vars {
			key := strings.ToLower(strings.TrimPrefix(strings.Trim(name, "` "), "@"))
			db.userVars[key] = row[i]
		}
		return &ResultSet{}, nil
	case "OUTFILE", "DUMPFILE":
		if ic.File == "" {
			return nil, fmt.Errorf("SELECT INTO file name is empty")
		}
		f, err := os.OpenFile(ic.File, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			if os.IsExist(err) {
				return nil, fmt.Errorf("File '%s' already exists", ic.File)
			}
			return nil, err
		}
		closeWith := func(werr error) error {
			if cerr := f.Close(); cerr != nil && werr == nil {
				return cerr
			}
			return werr
		}
		if strings.EqualFold(ic.Kind, "DUMPFILE") {
			if len(rs.Rows) > 1 {
				return nil, closeWith(fmt.Errorf("Result consisted of more than one row"))
			}
			if len(rs.Rows) == 1 {
				var b strings.Builder
				for _, v := range rs.Rows[0] {
					b.WriteString(outfileRawCell(v))
				}
				if _, err := f.WriteString(b.String()); err != nil {
					return nil, closeWith(err)
				}
			}
			return &ResultSet{}, closeWith(nil)
		}
		opts := parseOutfileOptions(ic.Options)
		var b strings.Builder
		for _, row := range rs.Rows {
			for j, v := range row {
				if j > 0 {
					b.WriteString(opts.fieldTerm)
				}
				b.WriteString(outfileEscapedCell(v, opts.escape, opts.enclosed))
			}
			b.WriteString(opts.lineTerm)
		}
		if _, err := f.WriteString(b.String()); err != nil {
			return nil, closeWith(err)
		}
		return &ResultSet{}, closeWith(nil)
	}
	return nil, fmt.Errorf("unsupported SELECT INTO kind %q", ic.Kind)
}

type outfileOptions struct {
	fieldTerm string
	lineTerm  string
	enclosed  string
	escape    string
}

func unquoteOutfileToken(tok string) string {
	if len(tok) >= 2 && tok[0] == '\'' && tok[len(tok)-1] == '\'' {
		s := tok[1 : len(tok)-1]
		return strings.ReplaceAll(s, "''", "'")
	}
	return tok
}

func parseOutfileOptions(tokens []string) outfileOptions {
	opts := outfileOptions{fieldTerm: "\t", lineTerm: "\n", escape: "\\"}
	section := "FIELDS"
	for i := 0; i < len(tokens); i++ {
		up := strings.ToUpper(strings.Trim(tokens[i], "'"))
		switch up {
		case "FIELDS", "COLUMNS":
			section = "FIELDS"
		case "LINES":
			section = "LINES"
		case "TERMINATED":
			if i+2 < len(tokens) && strings.EqualFold(tokens[i+1], "BY") {
				val := unquoteOutfileToken(tokens[i+2])
				if section == "LINES" {
					opts.lineTerm = val
				} else {
					opts.fieldTerm = val
				}
				i += 2
			}
		case "ENCLOSED":
			if i+2 < len(tokens) && strings.EqualFold(tokens[i+1], "BY") {
				opts.enclosed = unquoteOutfileToken(tokens[i+2])
				i += 2
			}
		case "ESCAPED":
			if i+2 < len(tokens) && strings.EqualFold(tokens[i+1], "BY") {
				opts.escape = unquoteOutfileToken(tokens[i+2])
				i += 2
			}
		}
	}
	return opts
}

func outfileRawCell(v any) string {
	switch x := v.(type) {
	case nil:
		return `\N`
	case string:
		return x
	case []byte:
		return string(x)
	case Decimal:
		return x.String()
	default:
		return stringSQL(v)
	}
}

func outfileEscapedCell(v any, escape, enclosed string) string {
	raw := outfileRawCell(v)
	var b strings.Builder
	var escByte byte
	if len(escape) > 0 {
		escByte = escape[0]
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if escByte != 0 {
			switch c {
			case escByte:
				b.WriteByte(escByte)
				b.WriteByte(escByte)
				continue
			case '\n':
				b.WriteByte(escByte)
				b.WriteByte('n')
				continue
			case '\r':
				b.WriteByte(escByte)
				b.WriteByte('r')
				continue
			case '\t':
				b.WriteByte(escByte)
				b.WriteByte('t')
				continue
			case 0:
				b.WriteByte(escByte)
				b.WriteByte('0')
				continue
			}
		}
		if len(enclosed) > 0 && c == enclosed[0] && enclosed[0] == '\'' {
			b.WriteByte(enclosed[0])
			b.WriteByte(enclosed[0])
			continue
		}
		b.WriteByte(c)
	}
	if len(enclosed) > 0 {
		return enclosed + b.String() + enclosed
	}
	return b.String()
}
