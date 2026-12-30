package mkddb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

type udfHelperResponse struct {
	Value any    `json:"value"`
	Type  string `json:"type,omitempty"`
	Error string `json:"error,omitempty"`
	Code  int    `json:"error_code,omitempty"`
}

func splitCommandLine(s string) []string {
	var out []string
	var cur strings.Builder
	var quote byte
	flush := func() {
		if cur.Len() > 0 {
			out = append(out, cur.String())
			cur.Reset()
		}
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == quote {
				quote = 0
				continue
			}
			if c == '\\' && quote == '"' && i+1 < len(s) {
				i++
				cur.WriteByte(s[i])
				continue
			}
			cur.WriteByte(c)
			continue
		}
		switch c {
		case '\'', '"':
			quote = c
		case ' ', '\t', '\n':
			flush()
		default:
			cur.WriteByte(c)
		}
	}
	flush()
	return out
}

func udfHelperError(rd *RoutineDef, detail string, code int) error {
	lib := ""
	if rd != nil {
		lib = rd.Library
	}
	if code != 0 {
		state := mysqlStateForCode(code)
		msg := detail
		if msg == "" {
			msg = fmt.Sprintf("Can't open shared library '%s'", lib)
		}
		return &mysqlDiagnosticError{code: code, state: state, message: msg}
	}
	low := strings.ToLower(detail)
	switch {
	case strings.Contains(low, "symbol"):
		return &mysqlDiagnosticError{code: 1127, state: "HY000", message: fmt.Sprintf("Can't find symbol in library '%s': %s", lib, detail)}
	default:
		extra := detail
		if extra == "" {
			extra = "cannot open shared object file: No such file or directory"
		}
		return &mysqlDiagnosticError{code: 1126, state: "HY000", message: fmt.Sprintf("Can't open shared library '%s' (errno: 0 %s: %s)", lib, lib, extra)}
	}
}

func callUDFHelper(rd *RoutineDef, request map[string]any) (any, error) {
	cmdline := UDFHelperCommand()
	if cmdline == "" {
		return nil, udfHelperError(rd, "no UDF helper configured", 1126)
	}
	parts := splitCommandLine(cmdline)
	if len(parts) == 0 {
		return nil, udfHelperError(rd, "empty UDF helper command", 1126)
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, parts[0], parts[1:]...)
	cmd.Stdin = bytes.NewReader(payload)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	if runErr != nil && stdout.Len() == 0 {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = runErr.Error()
		}
		return nil, udfHelperError(rd, detail, 0)
	}
	var resp udfHelperResponse
	dec := json.NewDecoder(bytes.NewReader(stdout.Bytes()))
	dec.UseNumber()
	if derr := dec.Decode(&resp); derr != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = derr.Error()
		}
		return nil, udfHelperError(rd, detail, 0)
	}
	if resp.Code != 0 || resp.Error != "" {
		return nil, udfHelperError(rd, resp.Error, resp.Code)
	}
	return udfHelperConvertValue(resp.Value, resp.Type), nil
}

func udfHelperConvertValue(v any, typ string) any {
	if v == nil {
		return nil
	}
	num, isNum := v.(json.Number)
	if isNum {
		switch strings.ToLower(typ) {
		case "int", "integer", "int64":
			if n, err := num.Int64(); err == nil {
				return n
			}
		case "float", "double", "real":
			if f, err := num.Float64(); err == nil {
				return f
			}
		default:
			if n, err := num.Int64(); err == nil {
				return n
			}
			if f, err := num.Float64(); err == nil {
				return f
			}
		}
	}
	switch strings.ToLower(typ) {
	case "string", "str":
		if s, ok := v.(string); ok {
			return s
		}
		return fmt.Sprint(v)
	case "int", "integer", "int64":
		if n, ok := intSQL(v); ok {
			return n
		}
	case "float", "double", "real":
		if f, ok := floatSQL(v); ok {
			return f
		}
	case "nil", "null":
		return nil
	}
	return v
}

// callUDFHelperScalar invokes a native scalar UDF through the configured helper.
func callUDFHelperScalar(rd *RoutineDef, args []any) (any, error) {
	req := map[string]any{
		"library":   rd.Library,
		"name":      rd.Name,
		"returns":   rd.ReturnType,
		"aggregate": false,
		"args":      args,
	}
	return callUDFHelper(rd, req)
}

// callUDFHelperAggregate invokes a native aggregate UDF through the helper,
// passing the argument rows of the group.
func callUDFHelperAggregate(rd *RoutineDef, rows [][]any) (any, error) {
	req := map[string]any{
		"library":   rd.Library,
		"name":      rd.Name,
		"returns":   rd.ReturnType,
		"aggregate": true,
		"rows":      rows,
	}
	return callUDFHelper(rd, req)
}

// evalAggregateUDF evaluates an AGGREGATE FUNCTION ... SONAME user-defined
// aggregate over the current group rows.
func (ctx *evalCtx) evalAggregateUDF(fc *query.FuncCall, rd *RoutineDef) (any, error) {
	if !ctx.grouped {
		return nil, fmt.Errorf("aggregate %s used outside aggregate context", strings.ToUpper(fc.Name))
	}
	rows := make([][]any, 0, len(ctx.group))
	for _, r := range ctx.group {
		cp := *ctx
		cp.row = r
		cp.group = nil
		cp.grouped = false
		cp.windowResults = nil
		cp.aliases = nil
		vals := make([]any, len(fc.Args))
		for i, a := range fc.Args {
			v, err := evalE(&cp, a)
			if err != nil {
				return nil, err
			}
			vals[i] = v
		}
		rows = append(rows, vals)
	}
	if fnRaw, exists := udfAggregateRegistry.Load(strings.ToLower(fc.Name)); exists {
		return fnRaw.(UDFAggregateFunc)(rows)
	}
	if UDFHelperCommand() != "" {
		return callUDFHelperAggregate(rd, rows)
	}
	return nil, udfHelperError(rd, "no UDF helper configured", 1126)
}
