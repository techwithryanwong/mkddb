package txn

import (
	"fmt"
	"sort"
	"strings"
	"testing"
)

// ElleRead is one list-append read operation returning the observed set of
// values on Key.
type ElleRead struct {
	Key    string
	Values []int64
}

// ElleAppend is one append operation of a globally unique Value to Key.
type ElleAppend struct {
	Key   string
	Value int64
}

// ElleTxn is one transaction in a list-append history. Start/End are logical
// real-time stamps ordered around Begin/Commit (Start < End); overlapping
// intervals represent concurrency.
type ElleTxn struct {
	ID      uint64
	Start   int64
	End     int64
	Reads   []ElleRead
	Appends []ElleAppend
	Aborted bool
}

// ElleHistory is a list-append history.
type ElleHistory struct {
	Txns []ElleTxn
}

// ElleReport is the result of checking a history.
type ElleReport struct {
	Valid     bool
	Anomalies []string
}

const (
	ElleAnomalyAbortedRead    = "G1a: aborted read"
	ElleAnomalyIntermediate   = "G1b: intermediate read"
	ElleAnomalyCircularInfo   = "G1c: circular information flow"
	ElleAnomalyStaleRead      = "G1c: stale/fractured read (missing committed write)"
	ElleAnomalyFutureRead     = "future read: observed write committed after snapshot"
	ElleAnomalySerializable   = "G2: serialization cycle"
	ElleAnomalyDuplicateValue = "duplicate append value"
	ElleAnomalyUnknownValue   = "read of unknown value"
	ElleAnomalyDuplicateRead  = "duplicate value in read result"
)

// CheckElleListAppend checks a list-append history for snapshot-isolation
// anomalies (serializable=false) or full serializability (serializable=true).
// It detects G0/G1 anomalies (aborted reads, intermediate reads, stale/future
// reads, circular info flow), duplicate values, and, in serializable mode,
// cycles in the wr + rw + real-time dependency graph (write skew etc.).
func CheckElleListAppend(h ElleHistory, serializable bool) ElleReport {
	rep := ElleReport{Valid: true}
	seenAnom := map[string]bool{}
	add := func(format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		if !seenAnom[msg] {
			seenAnom[msg] = true
			rep.Anomalies = append(rep.Anomalies, msg)
		}
	}
	txns := make(map[uint64]ElleTxn, len(h.Txns))
	appender := map[int64]ElleTxn{}
	appendsByTxnKey := map[uint64]map[string][]int64{}
	appendsByKey := map[string][]ElleTxn{}
	for _, tx := range h.Txns {
		if _, dup := txns[tx.ID]; dup {
			add("duplicate txn ID %d", tx.ID)
		}
		txns[tx.ID] = tx
		if appendsByTxnKey[tx.ID] == nil {
			appendsByTxnKey[tx.ID] = map[string][]int64{}
		}
		for _, a := range tx.Appends {
			if prev, ok := appender[a.Value]; ok && prev.ID != tx.ID {
				add("%s: value %d appended by txn %d and %d", ElleAnomalyDuplicateValue, a.Value, prev.ID, tx.ID)
			}
			appender[a.Value] = tx
			appendsByTxnKey[tx.ID][a.Key] = append(appendsByTxnKey[tx.ID][a.Key], a.Value)
			appendsByKey[a.Key] = append(appendsByKey[a.Key], tx)
		}
	}
	// Committed transactions only participate in visibility/dependency checks.
	committed := map[uint64]bool{}
	for _, tx := range h.Txns {
		if !tx.Aborted {
			committed[tx.ID] = true
		}
	}
	// Dependency graph edges: source -> target.
	deps := map[uint64]map[uint64]bool{}
	addEdge := func(a, b uint64) {
		if a == b || !committed[a] || !committed[b] {
			return
		}
		if deps[a] == nil {
			deps[a] = map[uint64]bool{}
		}
		deps[a][b] = true
	}
	// wr + real-time graph for circular information flow (G1c).
	info := map[uint64]map[uint64]bool{}
	addInfo := func(a, b uint64) {
		if a == b || !committed[a] || !committed[b] {
			return
		}
		if info[a] == nil {
			info[a] = map[uint64]bool{}
		}
		info[a][b] = true
	}
	for _, a := range h.Txns {
		if a.Aborted {
			continue
		}
		for _, b := range h.Txns {
			if b.Aborted || a.ID == b.ID {
				continue
			}
			if a.End < b.Start {
				addEdge(a.ID, b.ID)
				addInfo(a.ID, b.ID)
			}
		}
	}
	for _, tx := range h.Txns {
		if tx.Aborted {
			continue
		}
		for _, rd := range tx.Reads {
			observed := map[int64]bool{}
			for _, v := range rd.Values {
				if observed[v] {
					add("%s: txn %d key %s value %d", ElleAnomalyDuplicateRead, tx.ID, rd.Key, v)
					continue
				}
				observed[v] = true
				app, ok := appender[v]
				if !ok {
					add("%s: txn %d key %s value %d", ElleAnomalyUnknownValue, tx.ID, rd.Key, v)
					continue
				}
				if app.Aborted {
					add("%s: txn %d saw value %d from aborted txn %d", ElleAnomalyAbortedRead, tx.ID, v, app.ID)
					continue
				}
				if app.ID != tx.ID {
					addEdge(app.ID, tx.ID)
					addInfo(app.ID, tx.ID)
					if !serializable && app.End > tx.Start {
						add("%s: txn %d (start=%d) saw value %d from txn %d (end=%d)", ElleAnomalyFutureRead, tx.ID, tx.Start, v, app.ID, app.End)
					}
				}
			}
			// G1b: intermediate read detects observing only a proper subset of
			// the values appended by one txn to this key.
			observedByAppender := map[uint64]map[int64]bool{}
			for v := range observed {
				if app, ok := appender[v]; ok && !app.Aborted && app.ID != tx.ID {
					if observedByAppender[app.ID] == nil {
						observedByAppender[app.ID] = map[int64]bool{}
					}
					observedByAppender[app.ID][v] = true
				}
			}
			for appID, obsVals := range observedByAppender {
				allVals := appendsByTxnKey[appID][rd.Key]
				if len(allVals) > len(obsVals) {
					add("%s: txn %d key %s observed %d/%d appends of txn %d", ElleAnomalyIntermediate, tx.ID, rd.Key, len(obsVals), len(allVals), appID)
				}
			}
			// rw antidependency: T read old state missing another committed
			// transaction's append(s) on this key.
			for _, app := range appendsByKey[rd.Key] {
				if app.Aborted || app.ID == tx.ID {
					continue
				}
				missed := false
				for _, v := range appendsByTxnKey[app.ID][rd.Key] {
					if !observed[v] {
						missed = true
						break
					}
				}
				if !missed {
					continue
				}
				addEdge(tx.ID, app.ID)
				if app.End < tx.Start {
					if !serializable {
						add("%s: txn %d (start=%d) missed txn %d (end=%d) on key %s", ElleAnomalyStaleRead, tx.ID, tx.Start, app.ID, app.End, rd.Key)
					}
				}
			}
		}
	}
	if cyc := findTxnCycle(committed, info); len(cyc) > 0 {
		add("%s: %s", ElleAnomalyCircularInfo, fmtTxnCycle(cyc))
	}
	if serializable {
		if cyc := findTxnCycle(committed, deps); len(cyc) > 0 {
			add("%s: %s", ElleAnomalySerializable, fmtTxnCycle(cyc))
		}
	}
	sort.Strings(rep.Anomalies)
	rep.Valid = len(rep.Anomalies) == 0
	return rep
}

func fmtTxnCycle(cyc []uint64) string {
	parts := make([]string, len(cyc))
	for i, id := range cyc {
		parts[i] = fmt.Sprintf("%d", id)
	}
	return strings.Join(parts, " -> ")
}

func findTxnCycle(nodes map[uint64]bool, edges map[uint64]map[uint64]bool) []uint64 {
	ids := make([]uint64, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := map[uint64]int{}
	var stack []uint64
	var cycle []uint64
	var dfs func(id uint64) bool
	adj := func(id uint64) []uint64 {
		out := make([]uint64, 0, len(edges[id]))
		for to := range edges[id] {
			out = append(out, to)
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	dfs = func(id uint64) bool {
		color[id] = gray
		stack = append(stack, id)
		for _, to := range adj(id) {
			switch color[to] {
			case white:
				if dfs(to) {
					return true
				}
			case gray:
				idx := 0
				for i, v := range stack {
					if v == to {
						idx = i
						break
					}
				}
				cycle = append([]uint64(nil), stack[idx:]...)
				cycle = append(cycle, to)
				return true
			}
		}
		stack = stack[:len(stack)-1]
		color[id] = black
		return false
	}
	for _, id := range ids {
		if color[id] == white {
			if dfs(id) {
				return cycle
			}
		}
	}
	return nil
}

// TestElleCheckerSelfTests verifies that the checker passes clean histories
// and detects injected anomalies (G1a, G1b, stale/future reads, G2 cycles).
func TestElleCheckerSelfTests(t *testing.T) {
	t.Run("clean serial history", func(t *testing.T) {
		h := ElleHistory{Txns: []ElleTxn{
			{ID: 1, Start: 1, End: 2, Appends: []ElleAppend{{Key: "a", Value: 1}}},
			{ID: 2, Start: 3, End: 4, Reads: []ElleRead{{Key: "a", Values: []int64{1}}}, Appends: []ElleAppend{{Key: "a", Value: 2}}},
		}}
		if rep := CheckElleListAppend(h, false); !rep.Valid {
			t.Fatalf("SI rejected clean history: %v", rep.Anomalies)
		}
		if rep := CheckElleListAppend(h, true); !rep.Valid {
			t.Fatalf("serializable rejected clean history: %v", rep.Anomalies)
		}
	})
	t.Run("G1a aborted read", func(t *testing.T) {
		h := ElleHistory{Txns: []ElleTxn{
			{ID: 1, Start: 1, End: 2, Aborted: true, Appends: []ElleAppend{{Key: "a", Value: 1}}},
			{ID: 2, Start: 3, End: 4, Reads: []ElleRead{{Key: "a", Values: []int64{1}}}},
		}}
		rep := CheckElleListAppend(h, true)
		if rep.Valid || !hasAnomaly(rep, ElleAnomalyAbortedRead) {
			t.Fatalf("expected G1a anomaly, got %v", rep.Anomalies)
		}
	})
	t.Run("G1b intermediate read", func(t *testing.T) {
		h := ElleHistory{Txns: []ElleTxn{
			{ID: 1, Start: 1, End: 2, Appends: []ElleAppend{{Key: "a", Value: 1}, {Key: "a", Value: 2}}},
			{ID: 2, Start: 3, End: 4, Reads: []ElleRead{{Key: "a", Values: []int64{1}}}},
		}}
		rep := CheckElleListAppend(h, true)
		if rep.Valid || !hasAnomaly(rep, ElleAnomalyIntermediate) {
			t.Fatalf("expected G1b anomaly, got %v", rep.Anomalies)
		}
	})
	t.Run("stale read of committed write", func(t *testing.T) {
		h := ElleHistory{Txns: []ElleTxn{
			{ID: 1, Start: 1, End: 2, Appends: []ElleAppend{{Key: "a", Value: 1}}},
			{ID: 2, Start: 3, End: 4, Reads: []ElleRead{{Key: "a", Values: nil}}},
		}}
		if rep := CheckElleListAppend(h, false); rep.Valid || !hasAnomaly(rep, ElleAnomalyStaleRead) {
			t.Fatalf("SI failed to detect stale read: %v", rep.Anomalies)
		}
		if rep := CheckElleListAppend(h, true); rep.Valid || !hasAnomaly(rep, ElleAnomalySerializable) {
			t.Fatalf("serializable failed to detect stale read: %v", rep.Anomalies)
		}
	})
	t.Run("future read detected under SI snapshot", func(t *testing.T) {
		h := ElleHistory{Txns: []ElleTxn{
			{ID: 1, Start: 1, End: 4, Appends: []ElleAppend{{Key: "a", Value: 1}}},
			{ID: 2, Start: 2, End: 5, Reads: []ElleRead{{Key: "a", Values: []int64{1}}}},
		}}
		if rep := CheckElleListAppend(h, false); rep.Valid || !hasAnomaly(rep, ElleAnomalyFutureRead) {
			t.Fatalf("SI failed to detect future read: %v", rep.Anomalies)
		}
	})
	t.Run("write skew detected only by serializable", func(t *testing.T) {
		h := ElleHistory{Txns: []ElleTxn{
			{ID: 1, Start: 1, End: 3, Reads: []ElleRead{{Key: "a", Values: nil}, {Key: "b", Values: nil}}, Appends: []ElleAppend{{Key: "a", Value: 1}}},
			{ID: 2, Start: 2, End: 4, Reads: []ElleRead{{Key: "a", Values: nil}, {Key: "b", Values: nil}}, Appends: []ElleAppend{{Key: "b", Value: 2}}},
		}}
		if rep := CheckElleListAppend(h, false); !rep.Valid {
			t.Fatalf("SI should allow write skew: %v", rep.Anomalies)
		}
		rep := CheckElleListAppend(h, true)
		if rep.Valid || !hasAnomaly(rep, ElleAnomalySerializable) {
			t.Fatalf("serializable failed to detect write skew: %v", rep.Anomalies)
		}
	})
	t.Run("duplicate and unknown values", func(t *testing.T) {
		h := ElleHistory{Txns: []ElleTxn{
			{ID: 1, Start: 1, End: 2, Appends: []ElleAppend{{Key: "a", Value: 9}}},
			{ID: 2, Start: 3, End: 4, Appends: []ElleAppend{{Key: "a", Value: 9}}},
			{ID: 3, Start: 5, End: 6, Reads: []ElleRead{{Key: "a", Values: []int64{77}}}},
		}}
		rep := CheckElleListAppend(h, true)
		if rep.Valid || !hasAnomaly(rep, ElleAnomalyDuplicateValue) || !hasAnomaly(rep, ElleAnomalyUnknownValue) {
			t.Fatalf("expected duplicate/unknown anomalies, got %v", rep.Anomalies)
		}
	})
}

func hasAnomaly(rep ElleReport, prefix string) bool {
	for _, a := range rep.Anomalies {
		if strings.HasPrefix(a, prefix) {
			return true
		}
	}
	return false
}
