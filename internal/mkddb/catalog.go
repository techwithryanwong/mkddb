package mkddb

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

const catalogFormatVersion = 1

type ViewDef struct {
	Name      string   `json:"name"`
	Columns   []string `json:"columns,omitempty"`
	QuerySQL  string   `json:"query_sql"`
	Definer   string   `json:"definer,omitempty"`
	Security  string   `json:"security,omitempty"`
	Algorithm string   `json:"algorithm,omitempty"`
}

type RoutineDef struct {
	Name          string `json:"name"`
	Kind          string `json:"kind"` // procedure, function, udf
	ParamsSQL     string `json:"params_sql,omitempty"`
	BodySQL       string `json:"body_sql,omitempty"`
	ReturnType    string `json:"return_type,omitempty"`
	Library       string `json:"library,omitempty"`
	Aggregate     bool   `json:"aggregate,omitempty"`
	Deterministic bool   `json:"deterministic,omitempty"`
	DataAccess    string `json:"data_access,omitempty"`
	Security      string `json:"security,omitempty"`
	Comment       string `json:"comment,omitempty"`
	Definer       string `json:"definer,omitempty"`
}

// TriggerDef is a stored table trigger (row-level DML event).
type TriggerDef struct {
	Name    string `json:"name"`
	Timing  string `json:"timing"` // before / after
	Event   string `json:"event"`  // insert / update / delete
	Table   string `json:"table"`
	BodySQL string `json:"body_sql"`
	Enabled bool   `json:"enabled"`
}

// EventDef is a scheduled SQL event.
type EventDef struct {
	Name               string `json:"name"`
	ScheduleSQL        string `json:"schedule_sql,omitempty"`
	BodySQL            string `json:"body_sql"`
	AtMs               int64  `json:"at_ms,omitempty"`
	EveryMs            int64  `json:"every_ms,omitempty"`
	IntervalValue      int64  `json:"interval_value,omitempty"`
	IntervalField      string `json:"interval_field,omitempty"`
	StartsMs           int64  `json:"starts_ms,omitempty"`
	EndsMs             int64  `json:"ends_ms,omitempty"`
	NextRunMs          int64  `json:"next_run_ms,omitempty"`
	LastRunMs          int64  `json:"last_run_ms,omitempty"`
	OneShot            bool   `json:"one_shot,omitempty"`
	Enabled            bool   `json:"enabled"`
	DisabledOnSlave    bool   `json:"disabled_on_slave,omitempty"`
	PreserveCompletion bool   `json:"preserve_completion,omitempty"`
	Comment            string `json:"comment,omitempty"`
}

type catalogFile struct {
	FormatVersion  int                          `json:"format_version"`
	Tables         map[string]*Schema           `json:"tables"`
	Views          map[string]*ViewDef          `json:"views,omitempty"`
	Routines       map[string]*RoutineDef       `json:"routines,omitempty"`
	Triggers       map[string]*TriggerDef       `json:"triggers,omitempty"`
	Events         map[string]*EventDef         `json:"events,omitempty"`
	Tablespaces    map[string]*TablespaceDef    `json:"tablespaces,omitempty"`
	Plugins        map[string]bool              `json:"plugins,omitempty"`
	ResourceGroups map[string]*ResourceGroupDef `json:"resource_groups,omitempty"`
}

func catalogPath(dir string) string { return filepath.Join(dir, "catalog.json") }

func readCatalog(dir string) (*catalogFile, error) {
	b, err := os.ReadFile(catalogPath(dir))
	if os.IsNotExist(err) {
		return &catalogFile{FormatVersion: catalogFormatVersion, Tables: map[string]*Schema{}}, nil
	}
	if err != nil {
		return nil, err
	}
	var c catalogFile
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("parse catalog: %w", err)
	}
	if c.FormatVersion != catalogFormatVersion {
		return nil, fmt.Errorf("unsupported catalog format version %d", c.FormatVersion)
	}
	if c.Tables == nil {
		c.Tables = map[string]*Schema{}
	}
	if c.Views == nil {
		c.Views = map[string]*ViewDef{}
	}
	if c.Routines == nil {
		c.Routines = map[string]*RoutineDef{}
	}
	if c.Triggers == nil {
		c.Triggers = map[string]*TriggerDef{}
	}
	if c.Events == nil {
		c.Events = map[string]*EventDef{}
	}
	if c.Tablespaces == nil {
		c.Tablespaces = map[string]*TablespaceDef{}
	}
	for name, s := range c.Tables {
		if s == nil {
			return nil, fmt.Errorf("catalog table %s is null", name)
		}
		s.Name = name
		if err := s.Validate(); err != nil {
			return nil, err
		}
	}
	return &c, nil
}

func writeCatalog(dir string, c *catalogFile) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".catalog-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		tmp.Close()
		os.Remove(tmpName)
	}
	if _, err := tmp.Write(append(b, '\n')); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, catalogPath(dir)); err != nil {
		os.Remove(tmpName)
		return err
	}
	return nil
}
