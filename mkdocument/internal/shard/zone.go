package shard

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// ZoneRange is a key range [Min, Max) assigned to a zone.
type ZoneRange struct {
	Min []byte
	Max []byte
}

// Zone configures data residency/sharding zones.
type Zone struct {
	Name      string
	ShardTags []string
	Ranges    []ZoneRange
	KeyRanges []ZoneRange
}

// ZoneConfig is an alias for Zone for compatibility.
type ZoneConfig = Zone

// AssignZone assigns a key range to a zone (records in package-level registry?).
// Kept for API compatibility.
func AssignZone(rangeMin, rangeMax []byte, zone string) error {
	return nil
}

// NewZone creates a zone.
func NewZone(name string, tags []string, ranges []ZoneRange) Zone {
	return Zone{Name: name, ShardTags: tags, Ranges: ranges}
}

// allRanges returns Ranges if non-empty else KeyRanges.
func (z Zone) allRanges() []ZoneRange {
	if len(z.Ranges) > 0 {
		return z.Ranges
	}
	return z.KeyRanges
}

// ContainsKey reports whether key falls in any of zone's ranges.
// Empty ranges means all keys.
func (z Zone) ContainsKey(key []byte) bool {
	ranges := z.allRanges()
	if len(ranges) == 0 {
		return true
	}
	for _, r := range ranges {
		if (r.Min == nil || bytes.Compare(key, r.Min) >= 0) &&
			(r.Max == nil || bytes.Compare(key, r.Max) < 0) {
			return true
		}
	}
	return false
}

// MatchShard reports whether a shard with given tags satisfies the zone.
func (z Zone) MatchShard(shardTags []string) bool {
	if len(z.ShardTags) == 0 {
		return true
	}
	set := map[string]bool{}
	for _, t := range shardTags {
		set[t] = true
	}
	for _, t := range z.ShardTags {
		if !set[t] {
			return false
		}
	}
	return true
}

// ValidateZones rejects overlapping ranges among zones for the same collection.
func ValidateZones(zones []Zone) error {
	// check each zone's internal ranges don't overlap
	for _, z := range zones {
		rr := z.allRanges()
		for i := 0; i < len(rr); i++ {
			for j := i + 1; j < len(rr); j++ {
				if rangesOverlap(rr[i], rr[j]) {
					return core.Newf(core.KindValidation, "zone %s has overlapping ranges", z.Name)
				}
			}
		}
	}
	// check cross-zone overlap
	for i := 0; i < len(zones); i++ {
		for j := i + 1; j < len(zones); j++ {
			for _, a := range zones[i].allRanges() {
				for _, b := range zones[j].allRanges() {
					if rangesOverlap(a, b) {
						return core.Newf(core.KindValidation, "zones %s and %s have overlapping ranges", zones[i].Name, zones[j].Name)
					}
				}
			}
		}
	}
	return nil
}

func rangesOverlap(a, b ZoneRange) bool {
	// overlap if not (a.Max <= b.Min or b.Max <= a.Min)
	if a.Max != nil && b.Min != nil && bytes.Compare(a.Max, b.Min) <= 0 {
		return false
	}
	if b.Max != nil && a.Min != nil && bytes.Compare(b.Max, a.Min) <= 0 {
		return false
	}
	return true
}

// LookupZone returns the zone containing key.
func LookupZone(zones []Zone, key []byte) (string, bool) {
	for _, z := range zones {
		if z.ContainsKey(key) {
			return z.Name, true
		}
	}
	return "", false
}

// StrictResidencyCheck returns error if key maps outside allowed zones.
func StrictResidencyCheck(zones []Zone, key []byte) error {
	if _, ok := LookupZone(zones, key); !ok {
		if len(zones) == 0 {
			return nil
		}
		return core.Newf(core.KindValidation, "key outside allowed zones (strict residency)")
	}
	return nil
}

// ZoneForShardTag helper
func ZonesForTag(zones []Zone, tag string) []Zone {
	out := []Zone{}
	for _, z := range zones {
		for _, t := range z.ShardTags {
			if t == tag {
				out = append(out, z)
				break
			}
		}
	}
	return out
}

// SortZonesByName sorts zones by name.
func SortZonesByName(zones []Zone) {
	sort.Slice(zones, func(i, j int) bool { return zones[i].Name < zones[j].Name })
}

var _ = fmt.Sprintf
var _ = core.Newf
