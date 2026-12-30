package mkddb

import "strings"

// SetQueryAttributes installs the per-statement query attributes exposed to
// mysql_query_attribute_string().
func (db *DB) SetQueryAttributes(attrs map[string]string) {
	if db == nil {
		return
	}
	if len(attrs) == 0 {
		db.queryAttrs = nil
		return
	}
	cp := make(map[string]string, len(attrs))
	for k, v := range attrs {
		cp[strings.ToLower(k)] = v
	}
	db.queryAttrs = cp
}

// ClearQueryAttributes drops any query attributes on the session.
func (db *DB) ClearQueryAttributes() {
	if db != nil {
		db.queryAttrs = nil
	}
}

// QueryAttribute looks up a query attribute by name.
func (db *DB) QueryAttribute(name string) (string, bool) {
	if db == nil || db.queryAttrs == nil {
		return "", false
	}
	v, ok := db.queryAttrs[strings.ToLower(strings.TrimSpace(name))]
	return v, ok
}

// SetSessionVariable stores a session-scoped system variable for this DB view.
func (db *DB) SetSessionVariable(name, val string) {
	if db == nil {
		return
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.sessionVars == nil {
		db.sessionVars = map[string]string{}
	}
	db.sessionVars[strings.ToLower(strings.TrimSpace(name))] = val
}
