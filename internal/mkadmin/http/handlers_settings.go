package adminhttp

import (
	"fmt"
	"net/http"
	"strings"

	"world.local/playground/internal/mkadmin"
)

func (s *Server) handleGetSettings(w http.ResponseWriter, r *http.Request) {
	gs, err := mkadmin.GetGlobalSettings(r.Context(), s.cfg.Engine)
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"settings": map[string]any{
			"backfill_row":           gs.BackfillRow,
			"truncaterow_on_compact": gs.TruncateRowOnCompact,
		},
		"fields": []map[string]any{
			{
				"name":        "backfill_row",
				"value":       gs.BackfillRow,
				"label":       "Backfill rows",
				"description": "Reuse deleted/empty fixed-width row slots on INSERT instead of appending. For rowid integer primary keys, auto-increment IDs can be reused.",
			},
			{
				"name":        "truncaterow_on_compact",
				"value":       gs.TruncateRowOnCompact,
				"label":       "TRUNCATEROW on compact",
				"description": "Run TRUNCATEROW on every table during COMPACT to remove deleted/empty slots, renumber rowid keys, and shrink .fdb.",
			},
		},
	})
}

func (s *Server) handleSetSettings(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) || s.writeForbidden(w, r) {
		return
	}
	var body struct {
		BackfillRow          *bool `json:"backfill_row,omitempty"`
		TruncateRowOnCompact *bool `json:"truncaterow_on_compact,omitempty"`
		Persist              bool  `json:"persist,omitempty"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	ctx := r.Context()
	var changes []string
	type update struct {
		name string
		on   bool
	}
	var updates []update
	if body.BackfillRow != nil {
		updates = append(updates, update{"backfill_row", *body.BackfillRow})
	}
	if body.TruncateRowOnCompact != nil {
		updates = append(updates, update{"truncaterow_on_compact", *body.TruncateRowOnCompact})
	}
	if len(updates) == 0 {
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "no settings provided"})
		return
	}
	for _, u := range updates {
		if err := mkadmin.SetGlobalSetting(ctx, s.cfg.Engine, u.name, u.on, body.Persist); err != nil {
			writeServerError(w, err)
			return
		}
		scope := "GLOBAL"
		if body.Persist {
			scope = "PERSIST"
		}
		changes = append(changes, fmt.Sprintf("SET %s %s=%d", scope, u.name, boolInt(u.on)))
	}
	setAuditDetail(r, strings.Join(changes, "; "))
	gs, err := mkadmin.GetGlobalSettings(ctx, s.cfg.Engine)
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"persist":  body.Persist,
		"settings": map[string]any{"backfill_row": gs.BackfillRow, "truncaterow_on_compact": gs.TruncateRowOnCompact},
	})
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (s *Server) handleTruncateRow(w http.ResponseWriter, r *http.Request) {
	if s.writeForbidden(w, r) {
		return
	}
	ctx := r.Context()
	canonical, err := s.resolveTable(ctx, r.PathValue("name"))
	if err != nil {
		writeServerError(w, err)
		return
	}
	setAuditDetail(r, "TRUNCATEROW TABLE "+canonical)
	if le, ok := s.cfg.Engine.(*mkadmin.LocalEngine); ok {
		report, terr := le.TruncateRow(canonical)
		if terr != nil {
			writeServerError(w, terr)
			return
		}
		writeJSON(w, http.StatusOK, report)
		return
	}
	res, err := s.cfg.Engine.Exec(ctx, "TRUNCATEROW TABLE "+mkadmin.QuoteIdent(canonical), nil)
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"table":         canonical,
		"rows_affected": res.RowsAffected,
		"message":       res.Message,
	})
}
