package txn

import (
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func newTestOCC() (*OCCValidator, *map[string]uint64, *sync.Mutex) {
	m := map[string]uint64{}
	var mu sync.Mutex
	lookup := func(coll string, id core.DocID) (uint64, bool, error) {
		mu.Lock()
		defer mu.Unlock()
		v, ok := m[coll+"/"+utoa(uint64(id))]
		return v, ok, nil
	}
	return NewOCCValidator(lookup), &m, &mu
}

func TestOCCValidateUnchangedPasses(t *testing.T) {
	v, m, mu := newTestOCC()
	mu.Lock()
	(*m)["c/1"] = 5
	(*m)["c/2"] = 0 // exists version 0 treated as absent by contract
	mu.Unlock()
	var reads ReadSet
	var writes WriteSet
	AddRead(&reads, "c", 1, 5)
	AddWrite(&writes, "c", 1, 5)
	AddWrite(&writes, "c", 99, 0) // absent insert target
	if err := v.Validate(reads, writes); err != nil {
		t.Fatalf("unchanged validation failed: %v", err)
	}
	if err := v.Validate(ReadSet{}, WriteSet{}); err != nil {
		t.Fatalf("empty validation failed: %v", err)
	}
	// Method helpers work too.
	var rs ReadSet
	rs.AddRead("c", 1, 5)
	var ws WriteSet
	ws.AddWrite("c", 1, 5)
	if err := v.Validate(rs, ws); err != nil {
		t.Fatal(err)
	}
}

func TestOCCValidateConflictsAndDetails(t *testing.T) {
	v, m, mu := newTestOCC()
	mu.Lock()
	(*m)["c/1"] = 6
	(*m)["c/2"] = 3
	mu.Unlock()

	// Read observed old version -> conflict.
	var reads ReadSet
	reads.AddRead("c", 1, 5)
	err := v.Validate(reads, WriteSet{})
	if !core.IsKind(err, core.KindConflict) {
		t.Fatalf("read changed err=%v want conflict", err)
	}
	ce, ok := core.AsError(err)
	if !ok || ce.Collection != "c" || ce.Details["doc_id"] != "1" || ce.Details["reason"] != "read_version_changed" {
		t.Fatalf("conflict details = %+v", ce)
	}
	// Observed existing doc as absent -> conflict.
	reads = ReadSet{}
	reads.AddRead("c", 2, 0)
	if err := v.Validate(reads, WriteSet{}); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("observed absent conflict err=%v", err)
	}
	// Observed absent doc that now exists -> conflict.
	reads = ReadSet{}
	reads.AddRead("c", 1, 0)
	if err := v.Validate(reads, WriteSet{}); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("read non-free err=%v", err)
	}
	// Write target expected absent but exists -> conflict.
	var writes WriteSet
	writes.AddWrite("c", 1, 0)
	err = v.Validate(ReadSet{}, writes)
	if !core.IsKind(err, core.KindConflict) {
		t.Fatalf("write non-free err=%v", err)
	}
	ce, _ = core.AsError(err)
	if ce.Details["reason"] != "write_target_not_free" || ce.Details["collection"] != "c" || ce.Key != "1" {
		t.Fatalf("write conflict details = %+v", ce)
	}
	// Write target changed from expected base version.
	writes = WriteSet{}
	writes.AddWrite("c", 2, 2)
	err = v.Validate(ReadSet{}, writes)
	if !core.IsKind(err, core.KindConflict) {
		t.Fatalf("write target changed err=%v", err)
	}
	// Write-write conflict deterministic details.
	writes = WriteSet{}
	writes.AddWrite("c", 2, 3)
	writes.AddWrite("c", 2, 2) // second conflicting write? same doc expected same base actually both 3? last is wrong
	err = v.Validate(ReadSet{}, writes)
	if !core.IsKind(err, core.KindConflict) {
		t.Fatalf("expected conflict for second write observation: %v", err)
	}
	// Missing lookup configured.
	var zero OCCValidator
	var r2 ReadSet
	r2.AddRead("c", 1, 1)
	if err := zero.Validate(r2, WriteSet{}); !core.IsKind(err, core.KindInternal) {
		t.Fatalf("nil lookup err=%v want internal", err)
	}
}

func TestOCCValidateConcurrentRace(t *testing.T) {
	v, m, mu := newTestOCC()
	mu.Lock()
	for i := 1; i <= 10; i++ {
		(*m)["c/"+utoa(uint64(i))] = uint64(i)
	}
	mu.Unlock()
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				id := core.DocID(1 + (g+i)%10)
				ver := uint64(id) // matches current
				var rs ReadSet
				var ws WriteSet
				rs.AddRead("c", id, ver)
				ws.AddWrite("c", id, ver)
				if err := v.Validate(rs, ws); err != nil {
					t.Errorf("race validate failed: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestOCCWriteWriteConflictAcrossValidations(t *testing.T) {
	v, m, mu := newTestOCC()
	mu.Lock()
	(*m)["c/1"] = 5
	mu.Unlock()
	var ws WriteSet
	ws.AddWrite("c", 1, 5)
	if err := v.Validate(ReadSet{}, ws); err != nil {
		t.Fatalf("first write validation failed: %v", err)
	}
	// Concurrent transaction commits version 6.
	mu.Lock()
	(*m)["c/1"] = 6
	mu.Unlock()
	err := v.Validate(ReadSet{}, ws)
	if !core.IsKind(err, core.KindConflict) {
		t.Fatalf("write-write conflict not detected: %v", err)
	}
	ce, _ := core.AsError(err)
	if ce.Collection != "c" || ce.Key != "1" || ce.Details["expected_version"] != "5" || ce.Details["actual_version"] != "6" {
		t.Fatalf("write-write conflict details = %+v", ce)
	}
}
