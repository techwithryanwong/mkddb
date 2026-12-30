package mkddb

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

type optimizerHintSet struct {
	maxExecutionTimeMs int64
	setVars            [][2]string
	joinOrder          []string
	noJoinReorder      bool
	noSemiJoin         bool
	semiJoinHintSet    bool
}

func parseOptimizerHints(raw []string) optimizerHintSet {
	var out optimizerHintSet
	for _, body := range raw {
		s := body
		for {
			s = strings.TrimLeft(s, " \t\r\n,")
			if s == "" {
				break
			}
			i := 0
			for i < len(s) && (s[i] >= 'a' && s[i] <= 'z' || s[i] >= 'A' && s[i] <= 'Z' || s[i] >= '0' && s[i] <= '9' || s[i] == '_') {
				i++
			}
			if i == 0 {
				break
			}
			name := strings.ToUpper(s[:i])
			s = strings.TrimLeft(s[i:], " \t\r\n")
			arg := ""
			if strings.HasPrefix(s, "(") {
				depth := 0
				var quote byte
				end := -1
				for j := 0; j < len(s); j++ {
					c := s[j]
					if quote != 0 {
						if c == quote {
							quote = 0
						}
						continue
					}
					if c == '\'' || c == '"' || c == '`' {
						quote = c
						continue
					}
					if c == '(' {
						depth++
					} else if c == ')' {
						depth--
						if depth == 0 {
							end = j
							break
						}
					}
				}
				if end < 0 {
					break
				}
				arg = strings.TrimSpace(s[1:end])
				s = s[end+1:]
			}
			switch name {
			case "MAX_EXECUTION_TIME":
				if n, err := strconv.ParseInt(strings.TrimSpace(arg), 10, 64); err == nil && n >= 0 {
					out.maxExecutionTimeMs = n
				}
			case "SET_VAR":
				eq := strings.Index(arg, "=")
				if eq > 0 {
					k := strings.ToLower(strings.TrimSpace(arg[:eq]))
					v := strings.TrimSpace(arg[eq+1:])
					v = strings.Trim(v, "'\"`")
					out.setVars = append(out.setVars, [2]string{k, v})
				}
			case "JOIN_ORDER":
				out.joinOrder = nil
				for _, part := range strings.Split(arg, ",") {
					nm := strings.ToLower(strings.Trim(strings.TrimSpace(part), "`"))
					if nm != "" {
						out.joinOrder = append(out.joinOrder, nm)
					}
				}
			case "NO_JOIN_REORDER":
				out.noJoinReorder = true
			case "NO_SEMIJOIN":
				out.noSemiJoin = true
				out.semiJoinHintSet = true
			case "SEMIJOIN":
				out.semiJoinHintSet = true
			case "NO_INDEX", "NO_RANGE_OPTIMIZATION", "NO_BNL", "NO_HASH_JOIN", "BKA", "MRR":
				// Accepted; no engine-level toggle required for these hints.
			}
		}
	}
	return out
}

func (ctx *evalCtx) applyQueryHints(hints optimizerHintSet) (func(), error) {
	noop := func() {}
	if ctx == nil || ctx.db == nil || len(hints.setVars) == 0 {
		return noop, nil
	}
	db := ctx.db
	type savedVar struct {
		name string
		val  string
		had  bool
	}
	var saved []savedVar
	oldSQLMode, oldSQLModeSet := db.sqlMode, db.sqlModeSet
	oldCollationConn := db.collationConn
	restore := func() {
		for i := len(saved) - 1; i >= 0; i-- {
			s := saved[i]
			if s.had {
				if db.sessionVars == nil {
					db.sessionVars = map[string]string{}
				}
				db.sessionVars[s.name] = s.val
			} else if db.sessionVars != nil {
				delete(db.sessionVars, s.name)
			}
		}
		db.sqlMode, db.sqlModeSet = oldSQLMode, oldSQLModeSet
		db.collationConn = oldCollationConn
	}
	for _, kv := range hints.setVars {
		name := kv[0]
		old, had := "", false
		if db.sessionVars != nil {
			old, had = db.sessionVars[name]
		}
		saved = append(saved, savedVar{name: name, val: old, had: had})
		if err := db.setServerVarSQL("session", name, kv[1]); err != nil {
			restore()
			return noop, err
		}
	}
	return restore, nil
}

func mapQueryTimeoutError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &mysqlDiagnosticError{code: 3024, state: "HY000", message: "Query execution was interrupted, maximum statement execution time exceeded"}
	}
	return err
}

func tableIndexHints(sel *query.Select) []query.IndexHint {
	if sel == nil {
		return nil
	}
	if tn, ok := sel.From.(*query.TableName); ok {
		return tn.Hints
	}
	return nil
}

func schemaIndexNameForCols(s *Schema, cols []*Column) string {
	if s != nil && len(cols) > 0 {
		for _, idx := range s.Indexes {
			if len(idx.Columns) != len(cols) {
				continue
			}
			same := true
			for i := range cols {
				if !strings.EqualFold(idx.Columns[i], cols[i].Name) {
					same = false
					break
				}
			}
			if same {
				return idx.Name
			}
		}
	}
	if len(cols) > 0 {
		return cols[0].Name
	}
	return ""
}

func indexAllowedByHints(s *Schema, cols []*Column, hints []query.IndexHint) bool {
	if len(hints) == 0 {
		return true
	}
	name := schemaIndexNameForCols(s, cols)
	hasForce, forceMatch := false, false
	useRestrict, useMatch := false, false
	for _, h := range hints {
		match := false
		for _, n := range h.Indexes {
			if strings.EqualFold(n, name) || (len(cols) > 0 && strings.EqualFold(n, cols[0].Name)) {
				match = true
				break
			}
		}
		switch strings.ToUpper(h.Action) {
		case "IGNORE":
			if match {
				return false
			}
		case "FORCE":
			hasForce = true
			if len(h.Indexes) == 0 || match {
				forceMatch = true
			}
		case "USE":
			if len(h.Indexes) > 0 {
				useRestrict = true
				if match {
					useMatch = true
				}
			}
		}
	}
	if hasForce && !forceMatch {
		return false
	}
	if useRestrict && !useMatch {
		return false
	}
	return true
}

func (ctx *evalCtx) withQueryTimeoutHints(hints optimizerHintSet) (func(), error) {
	if hints.maxExecutionTimeMs <= 0 || ctx == nil {
		return func() {}, nil
	}
	base := context.Background()
	if ctx.budget != nil && ctx.budget.ctx != nil {
		base = ctx.budget.ctx
	}
	tctx, cancel := context.WithTimeout(base, time.Duration(hints.maxExecutionTimeMs)*time.Millisecond)
	old := ctx.budget
	ctx.budget = &queryBudget{ctx: tctx}
	return func() {
		cancel()
		ctx.budget = old
	}, nil
}

func formatHintErrorf(format string, args ...any) error {
	return fmt.Errorf(format, args...)
}
