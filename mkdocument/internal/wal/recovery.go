package wal

import (
	"sort"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// RecoveryReport summarizes a recovery pass.
type RecoveryReport struct {
	ReplayedRecords    uint64
	ReplayedTxns       uint64
	TruncatedTailBytes int64
	FirstLSN           core.LSN
	LastLSN            core.LSN
}

// Recover scans WAL segments from sinceLSN, decodes frames, reconstructs
// committed transactions, and calls apply for committed records (and records
// without an owning transaction) in LSN order.
func Recover(walDir string, sinceLSN core.LSN, apply func(*Record) error) (RecoveryReport, error) {
	report := RecoveryReport{}
	vfs := storage.DefaultVFS
	ids, err := listSegments(vfs, walDir)
	if err != nil {
		return report, err
	}
	openTxns := make(map[core.TxnID][]*Record)
	var committed, standalone []*Record
	visit := func(rec *Record) {
		if rec.LSN <= sinceLSN {
			return
		}
		if report.FirstLSN == 0 {
			report.FirstLSN = rec.LSN
		}
		report.LastLSN = rec.LSN
		if !rec.HasTxn {
			standalone = append(standalone, rec)
			return
		}
		switch rec.Type {
		case RecTxCommit:
			committed = append(committed, openTxns[rec.TxnID]...)
			delete(openTxns, rec.TxnID)
			report.ReplayedTxns++
		case RecTxAbort:
			delete(openTxns, rec.TxnID)
		default:
			openTxns[rec.TxnID] = append(openTxns[rec.TxnID], rec)
		}
	}
	var next core.LSN
	for i, id := range ids {
		if i > 0 && id != ids[i-1]+1 {
			return report, core.Newf(core.KindCorrupt, "nonconsecutive WAL segments")
		}
		last := i == len(ids)-1
		seg, err := scanSegment(vfs, walDir, id, next, false, last, visit)
		if err != nil {
			return report, err
		}
		next = seg.nextLSN
		report.TruncatedTailBytes += seg.truncatedTail
		if err = seg.Close(); err != nil {
			return report, err
		}
		if !last && seg.nextLSN == seg.baseLSN {
			return report, core.Newf(core.KindCorrupt, "empty sealed WAL segment")
		}
	}

	all := append([]*Record{}, standalone...)
	all = append(all, committed...)
	sort.Slice(all, func(i, j int) bool { return all[i].LSN < all[j].LSN })

	if apply != nil {
		for _, rec := range all {
			if err := apply(rec); err != nil {
				return report, err
			}
			report.ReplayedRecords++
		}
	} else {
		report.ReplayedRecords = uint64(len(all))
	}
	return report, nil
}

// DecodeAll reads all committed/standalone records without applying.
func DecodeAll(walDir string, sinceLSN core.LSN) ([]*Record, RecoveryReport, error) {
	var out []*Record
	report, err := Recover(walDir, sinceLSN, func(r *Record) error {
		out = append(out, r)
		return nil
	})
	return out, report, err
}

// RecoverParallel runs Recover over multiple WAL dirs concurrently.
func RecoverParallel(dirs []string, sinceLSN core.LSN, apply func(*Record) error) ([]RecoveryReport, error) {
	reports := make([]RecoveryReport, len(dirs))
	errs := make([]error, len(dirs))
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i, d := range dirs {
		i, d := i, d
		wg.Add(1)
		go func() {
			defer wg.Done()
			wrapped := apply
			if apply != nil {
				wrapped = func(r *Record) error {
					mu.Lock()
					defer mu.Unlock()
					return apply(r)
				}
			}
			rep, err := Recover(d, sinceLSN, wrapped)
			reports[i] = rep
			errs[i] = err
		}()
	}
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			return reports, e
		}
	}
	return reports, nil
}
