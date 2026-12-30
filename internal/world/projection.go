package world

import "encoding/json"

// Facts is the replayed per-entity payload view used by guards.
type Facts struct {
	LastByType map[string]Event
	Merged     map[string]json.RawMessage
}

// BuildFacts folds accepted events for one entity into latest event per type and
// merged payload fields (later events win for repeated field names).
func BuildFacts(events []Event) Facts {
	f := Facts{LastByType: map[string]Event{}, Merged: map[string]json.RawMessage{}}
	for _, e := range events {
		f.LastByType[e.EventType] = e
		var obj map[string]json.RawMessage
		if err := json.Unmarshal([]byte(e.PayloadJSON), &obj); err != nil {
			continue
		}
		for k, v := range obj {
			f.Merged[k] = v
		}
	}
	return f
}

func rawString(m map[string]json.RawMessage, key string) (string, bool) {
	raw, ok := m[key]
	if !ok {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func rawBool(m map[string]json.RawMessage, key string) (bool, bool) {
	raw, ok := m[key]
	if !ok {
		return false, false
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err != nil {
		return false, false
	}
	return b, true
}

func rawStringSlice(m map[string]json.RawMessage, key string) ([]string, bool) {
	raw, ok := m[key]
	if !ok {
		return nil, false
	}
	var xs []string
	if err := json.Unmarshal(raw, &xs); err != nil {
		return nil, false
	}
	return xs, true
}
