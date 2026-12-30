package mkddb

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	_ "time/tzdata"
)

const systemTimeZoneName = "UTC"

var tzLookupOnce sync.Once
var tzNameCanonical map[string]string

func initTZLookup() {
	tzNameCanonical = make(map[string]string, len(ianaZoneNames)+1)
	for _, n := range ianaZoneNames {
		tzNameCanonical[lowerASCII(n)] = n
	}
	tzNameCanonical["utc"] = "UTC"
}

func lowerASCII(s string) string {
	b := []byte(s)
	for i := range b {
		if b[i] >= 'A' && b[i] <= 'Z' {
			b[i] += 'a' - 'A'
		}
	}
	return string(b)
}

func canonicalZoneName(name string) (string, bool) {
	tzLookupOnce.Do(initTZLookup)
	n, ok := tzNameCanonical[lowerASCII(name)]
	return n, ok
}

var tzLocationCache sync.Map

func loadNamedZone(name string) (*time.Location, bool) {
	canon, ok := canonicalZoneName(name)
	if !ok {
		return nil, false
	}
	if v, ok2 := tzLocationCache.Load(canon); ok2 {
		return v.(*time.Location), true
	}
	loc, err := time.LoadLocation(canon)
	if err != nil {
		return nil, false
	}
	tzLocationCache.Store(canon, loc)
	return loc, true
}

var reTZOffset = regexp.MustCompile(`^([+-])([0-9]{1,2}):([0-9]{2})$`)

func parseTimeZoneOffset(name string) (string, int, bool) {
	m := reTZOffset.FindStringSubmatch(name)
	if m == nil {
		return "", 0, false
	}
	h := 0
	for _, c := range m[2] {
		h = h*10 + int(c-'0')
	}
	mi := int(m[3][0]-'0')*10 + int(m[3][1]-'0')
	if mi > 59 || h > 14 || (h == 14 && mi > 0) {
		return "", 0, false
	}
	secs := h*3600 + mi*60
	sign := 1
	if m[1] == "-" {
		sign = -1
	}
	return fmt.Sprintf("%s%02d:%02d", m[1], h, mi), sign * secs, true
}

func resolveTimeZoneName(raw string) (*time.Location, bool) {
	name := strings.TrimSpace(raw)
	if strings.EqualFold(name, "SYSTEM") {
		return systemLocation(), true
	}
	if canon, secs, ok := parseTimeZoneOffset(name); ok {
		_ = canon
		return time.FixedZone("", secs), true
	}
	return loadNamedZone(name)
}

func systemLocation() *time.Location { return time.UTC }

func normalizeTimeZoneSetting(raw string) (string, error) {
	name := strings.TrimSpace(strings.Trim(raw, "'\"`"))
	if name == "" {
		return "", &mysqlDiagnosticError{code: 1298, state: "HY000", message: fmt.Sprintf("Unknown or incorrect time zone: '%s'", raw)}
	}
	if strings.EqualFold(name, "SYSTEM") {
		return "SYSTEM", nil
	}
	if canon, _, ok := parseTimeZoneOffset(name); ok {
		return canon, nil
	}
	if canon, ok := canonicalZoneName(name); ok {
		return canon, nil
	}
	return "", &mysqlDiagnosticError{code: 1298, state: "HY000", message: fmt.Sprintf("Unknown or incorrect time zone: '%s'", name)}
}

// GlobalTimeZoneSetting returns the global time_zone setting.
func (db *DB) GlobalTimeZoneSetting() string {
	if db == nil || db.core == nil {
		return "SYSTEM"
	}
	db.core.varsMu.Lock()
	v := db.core.globalVars["time_zone"]
	db.core.varsMu.Unlock()
	if v == "" {
		return "SYSTEM"
	}
	return v
}

// SessionTimeZoneSetting returns the effective session time_zone setting.
func (db *DB) SessionTimeZoneSetting() string {
	if db == nil {
		return "SYSTEM"
	}
	if v := db.sessionVars["time_zone"]; v != "" {
		return v
	}
	return db.GlobalTimeZoneSetting()
}

// SessionLocation returns the effective *time.Location for date/time functions
// and TIMESTAMP conversion in this session.
func (db *DB) SessionLocation() *time.Location {
	if db == nil {
		return time.UTC
	}
	if loc, ok := resolveTimeZoneName(db.SessionTimeZoneSetting()); ok {
		return loc
	}
	return time.UTC
}

type timezoneCatalogData struct {
	names [][]any
	zones [][]any
	trans [][]any
	types [][]any
}

var timezoneCatOnce sync.Once
var timezoneCat *timezoneCatalogData

func loadTimezoneCatalog() *timezoneCatalogData {
	timezoneCatOnce.Do(func() {
		nameSet := map[string]bool{"UTC": true}
		for _, n := range ianaZoneNames {
			nameSet[n] = true
		}
		sorted := make([]string, 0, len(nameSet))
		for n := range nameSet {
			sorted = append(sorted, n)
		}
		sort.Strings(sorted)
		cat := &timezoneCatalogData{}
		idByName := map[string]int64{}
		nextID := int64(2)
		for _, n := range sorted {
			var id int64
			if n == "UTC" {
				id = 1
			} else {
				id = nextID
				nextID++
			}
			idByName[n] = id
			cat.names = append(cat.names, []any{n, id})
			cat.zones = append(cat.zones, []any{id, "N"})
		}
		for _, n := range sorted {
			zoneID := idByName[n]
			loc, ok := loadNamedZone(n)
			if !ok {
				continue
			}
			typeByKey := map[string]int64{}
			addType := func(t time.Time) int64 {
				abbr, off := t.Zone()
				dst := int64(0)
				if t.IsDST() {
					dst = 1
				}
				key := fmt.Sprintf("%d|%d|%s", off, dst, abbr)
				if id, ok := typeByKey[key]; ok {
					return id
				}
				id := int64(len(typeByKey))
				typeByKey[key] = id
				cat.types = append(cat.types, []any{zoneID, id, int64(off), dst, abbr})
				return id
			}
			cur := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC).In(loc)
			addType(cur)
			for i := 0; i < 512; i++ {
				_, end := cur.ZoneBounds()
				if end.IsZero() || end.Year() > 2038 {
					break
				}
				next := end.In(loc)
				if !next.After(end.Add(-time.Second)) {
					next = end.Add(time.Second).In(loc)
				}
				tid := addType(next)
				cat.trans = append(cat.trans, []any{zoneID, end.UTC().Unix(), tid})
				cur = next
			}
		}
		timezoneCat = cat
	})
	return timezoneCat
}
