package shard

import (
	"container/heap"
	"io"
	"math"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
)

type SyncEntry struct {
	ClusterTime txn.ClusterTime
	ShardID     string
	Seq         uint64
	OpIndex     uint32
	TxnID       string
	Data        []byte
}

type SyncSource struct {
	ShardID string
	// RetainedFrom is the first sequence still available for resuming.
	RetainedFrom uint64
	Next         func() (SyncEntry, error)
}

type SyncCheckpoint struct {
	Watermark txn.ClusterTime
	Sequences map[string]uint64
}

type SyncMergeResult struct {
	Checkpoint   SyncCheckpoint
	ResyncReason string
}

func CompareSyncEntries(a, b SyncEntry) int {
	if a.ClusterTime.Time < b.ClusterTime.Time {
		return -1
	}
	if a.ClusterTime.Time > b.ClusterTime.Time {
		return 1
	}
	if a.ClusterTime.Inc < b.ClusterTime.Inc {
		return -1
	}
	if a.ClusterTime.Inc > b.ClusterTime.Inc {
		return 1
	}
	if a.ShardID < b.ShardID {
		return -1
	}
	if a.ShardID > b.ShardID {
		return 1
	}
	if a.OpIndex < b.OpIndex {
		return -1
	}
	if a.OpIndex > b.OpIndex {
		return 1
	}
	return 0
}

type syncHead struct {
	entry  SyncEntry
	source int
}
type syncHeap []syncHead

func (h syncHeap) Len() int           { return len(h) }
func (h syncHeap) Less(i, j int) bool { return CompareSyncEntries(h[i].entry, h[j].entry) < 0 }
func (h syncHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *syncHeap) Push(v any)        { *h = append(*h, v.(syncHead)) }
func (h *syncHeap) Pop() any {
	i := len(*h) - 1
	v := (*h)[i]
	(*h)[i] = syncHead{}
	*h = (*h)[:i]
	return v
}

// MergeSync streams clock-ordered groups. At a shared clock, entries belonging
// to one transaction are emitted together, in order of the group's first entry.
// The callback must atomically apply the group and any checkpoint it persists.
func MergeSync(sources []SyncSource, checkpoint SyncCheckpoint, maxEntries int, maxBytes int64, emit func([]SyncEntry) error) (SyncMergeResult, error) {
	result := SyncMergeResult{Checkpoint: SyncCheckpoint{Sequences: make(map[string]uint64), Watermark: checkpoint.Watermark}}
	for shard, seq := range checkpoint.Sequences {
		result.Checkpoint.Sequences[shard] = seq
	}
	if maxEntries < 1 || maxBytes < 1 || len(sources) > maxEntries || emit == nil {
		return result, core.Newf(core.KindValidation, "invalid sync merge spool bounds")
	}
	seen := make(map[string]bool, len(sources))
	for _, s := range sources {
		if s.ShardID == "" || s.Next == nil || seen[s.ShardID] {
			return result, core.Newf(core.KindValidation, "invalid or duplicate sync source %q", s.ShardID)
		}
		seen[s.ShardID] = true
		seq, resumed := checkpoint.Sequences[s.ShardID]
		if resumed && seq != math.MaxUint64 && s.RetainedFrom > seq+1 {
			result.ResyncReason = "tombstone_gap"
			return result, nil
		}
	}
	var heads syncHeap
	last := make([]SyncEntry, len(sources))
	var spoolBytes int64
	add := func(i int) error {
		for {
			entry, err := sources[i].Next()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if entry.ShardID != sources[i].ShardID || entry.Seq == 0 {
				return core.Newf(core.KindCorrupt, "invalid sharded sync entry")
			}
			if entry.Seq <= checkpoint.Sequences[entry.ShardID] || entry.Seq == last[i].Seq {
				continue
			}
			if last[i].Seq != 0 && (entry.Seq < last[i].Seq || CompareSyncEntries(entry, last[i]) < 0) {
				return core.Newf(core.KindCorrupt, "sync source %s is out of order", entry.ShardID)
			}
			size := syncEntrySize(entry)
			if size > maxBytes-spoolBytes {
				return core.Newf(core.KindOverloaded, "sync spool byte limit exceeded")
			}
			spoolBytes += size
			last[i] = entry
			last[i].Data = nil
			// The source may reuse the buffer on its next call.
			entry.Data = append([]byte(nil), entry.Data...)
			heap.Push(&heads, syncHead{entry, i})
			return nil
		}
	}
	for i := range sources {
		if err := add(i); err != nil {
			return result, err
		}
	}
	for heads.Len() > 0 {
		clock := heads[0].entry.ClusterTime
		groups := make([][]SyncEntry, 0)
		txGroups := make(map[string]int)
		count := 0
		for heads.Len() > 0 && heads[0].entry.ClusterTime == clock {
			if count == maxEntries {
				return result, core.Newf(core.KindOverloaded, "sync spool entry limit exceeded")
			}
			item := heap.Pop(&heads).(syncHead)
			e := item.entry
			if g, ok := txGroups[e.TxnID]; ok {
				groups[g] = append(groups[g], e)
			} else {
				if e.TxnID != "" {
					txGroups[e.TxnID] = len(groups)
				}
				groups = append(groups, []SyncEntry{e})
			}
			count++
			if err := add(item.source); err != nil {
				return result, err
			}
			if count+heads.Len() > maxEntries {
				return result, core.Newf(core.KindOverloaded, "sync spool entry limit exceeded")
			}
		}
		// Publish the watermark after every group at this clock. Grouping can
		// deliver a later sequence before an earlier non-transactional entry.
		for _, group := range groups {
			if err := emit(group); err != nil {
				return result, err
			}
		}
		for _, group := range groups {
			for _, e := range group {
				result.Checkpoint.Sequences[e.ShardID] = max(result.Checkpoint.Sequences[e.ShardID], e.Seq)
				spoolBytes -= syncEntrySize(e)
			}
		}
		result.Checkpoint.Watermark = clock
	}
	return result, nil
}

func syncEntrySize(e SyncEntry) int64 {
	return 64 + int64(len(e.ShardID)) + int64(len(e.TxnID)) + int64(len(e.Data))
}
