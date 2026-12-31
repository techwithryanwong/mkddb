package shard

import (
	"fmt"
	"io"
	"math/rand"
	"reflect"
	"sort"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
)

func syncTestSource(shard string, entries []SyncEntry) SyncSource {
	return SyncSource{ShardID: shard, Next: func() (SyncEntry, error) {
		if len(entries) == 0 {
			return SyncEntry{}, io.EOF
		}
		e := entries[0]
		entries = entries[1:]
		return e, nil
	}}
}

func TestSyncMergeMatchesGlobalOrder(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for range 25 {
		var sources []SyncSource
		var expected []SyncEntry
		for i := range 6 {
			shard := fmt.Sprintf("shard-%d", i)
			var data []SyncEntry
			var wall uint64
			for j := range 35 {
				wall += uint64(rng.Intn(3))
				e := SyncEntry{ShardID: shard, Seq: uint64(j + 1), ClusterTime: txn.ClusterTime{Time: wall}, OpIndex: uint32(j)}
				data = append(data, e)
				if rng.Intn(5) == 0 {
					data = append(data, e)
				}
				expected = append(expected, e)
			}
			sources = append(sources, syncTestSource(shard, data))
		}
		sort.Slice(expected, func(i, j int) bool { return CompareSyncEntries(expected[i], expected[j]) < 0 })
		var actual []SyncEntry
		result, err := MergeSync(sources, SyncCheckpoint{}, 100, 1<<20, func(group []SyncEntry) error { actual = append(actual, group...); return nil })
		if err != nil || !reflect.DeepEqual(actual, expected) {
			t.Fatalf("merge count %d expected %d error %v", len(actual), len(expected), err)
		}
		for _, seq := range result.Checkpoint.Sequences {
			if seq != 35 {
				t.Fatalf("watermark %+v", result)
			}
		}
	}
}

func TestSyncMergeGroupsGapAndSpool(t *testing.T) {
	input := func() []SyncSource {
		clock := txn.ClusterTime{Time: 9}
		return []SyncSource{
			syncTestSource("a", []SyncEntry{{ShardID: "a", Seq: 1, TxnID: "tx", ClusterTime: clock}, {ShardID: "a", Seq: 2, ClusterTime: clock, OpIndex: 1}}),
			syncTestSource("b", []SyncEntry{{ShardID: "b", Seq: 1, TxnID: "tx", ClusterTime: clock}}),
		}
	}
	var groups [][]SyncEntry
	_, err := MergeSync(input(), SyncCheckpoint{}, 8, 2048, func(es []SyncEntry) error { groups = append(groups, es); return nil })
	if err != nil || len(groups) != 2 || len(groups[0]) != 2 || groups[0][1].TxnID != "tx" {
		t.Fatalf("groups %+v %v", groups, err)
	}
	sources := input()
	sources[0].RetainedFrom = 5
	res, err := MergeSync(sources, SyncCheckpoint{Sequences: map[string]uint64{"a": 2}}, 8, 2048, func([]SyncEntry) error { t.Fatal("emitted through tombstone gap"); return nil })
	if err != nil || res.ResyncReason != "tombstone_gap" {
		t.Fatalf("gap %+v %v", res, err)
	}
	if _, err = MergeSync(input(), SyncCheckpoint{}, 2, 99, func([]SyncEntry) error { return nil }); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("spool error %v", err)
	}
}
