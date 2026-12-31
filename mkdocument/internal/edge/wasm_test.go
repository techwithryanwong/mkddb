package edge

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func wasmFixture(t *testing.T, file string) []byte {
	t.Helper()
	wasm, err := os.ReadFile("testdata/" + file)
	if err != nil {
		t.Fatal(err)
	}
	return wasm
}

type testWasmQuery struct{ calls atomic.Int32 }

func (q *testWasmQuery) QueryRead(_ context.Context, name string, filter json.RawMessage) (json.RawMessage, error) {
	if name != "c" || string(filter) != "{}" {
		return nil, core.Newf(core.KindValidation, "unexpected query arguments")
	}
	q.calls.Add(1)
	return json.RawMessage("null"), nil
}

func TestWasmLimitsClockAndHostBudget(t *testing.T) {
	raw := wasmFixture(t, "udf_v1.wasm")
	reader := &testWasmQuery{}
	r := NewWasmRuntime(WasmOptions{Fuel: 200, MemoryPages: 2, Timeout: time.Second, NowMS: func() int64 { return 4 }, Reader: reader, QueryCalls: 1})
	defer r.Close(context.Background())
	mod, err := r.LoadModule(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ export, input, want string }{
		{"udf", `{"x":"a"}`, `{"x":"a"}`},
		{"on_update", `{}`, "4"},
		{"on_insert", `{"flag":0}`, `{"flag":7}`},
	} {
		result, err := r.Call(mod, test.export, []byte(test.input))
		if err != nil || string(result) != test.want {
			t.Fatalf("%s got %q want %q: %v", test.export, result, test.want, err)
		}
	}
	for _, test := range []struct{ export, kind string }{{"merge_resolver", "fuel"}, {"on_delete", "memory"}, {"validate", "query budget"}} {
		_, err := r.Call(mod, test.export, []byte("{}"))
		if !core.IsKind(err, core.KindOverloaded) || !strings.Contains(err.Error(), test.kind) {
			t.Fatalf("%s: %v", test.export, err)
		}
	}
	if reader.calls.Load() != 1 {
		t.Fatalf("query calls = %d", reader.calls.Load())
	}
	bounded := NewWasmRuntime(WasmOptions{HostCalls: 1})
	defer bounded.Close(context.Background())
	handle, err := bounded.LoadModule(raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = bounded.Call(handle, "on_update", []byte("{}")); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("host budget %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = bounded.CallContext(ctx, handle, "udf", []byte("{}")); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("timeout %v", err)
	}
	noImports := append([]byte(nil), raw...)
	i := strings.Index(string(noImports), "mkdocument")
	copy(noImports[i:], "other")
	if _, err = r.LoadModule(noImports); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unsupported import %v", err)
	}
}

func TestWasmRegistryPinningTriggersAndRace(t *testing.T) {
	raw := wasmFixture(t, "udf_v1.wasm")
	other := wasmFixture(t, "udf_v2.wasm")
	r := NewWasmRuntime(WasmOptions{})
	defer r.Close(context.Background())
	first, err := r.Reload("rules", raw)
	if err != nil {
		t.Fatal(err)
	}
	repeated, err := r.LoadModule(raw)
	if err != nil || first.Handle != repeated {
		t.Fatalf("compile cache %d %v", repeated, err)
	}
	second, err := r.Reload("rules", other)
	if err != nil {
		t.Fatal(err)
	}
	pinned, ok := r.Pin("rules")
	if !ok || pinned.Handle != second.Handle || first.Handle == second.Handle {
		t.Fatalf("version pin %v %v", pinned, ok)
	}
	if err = r.SetTriggers("collection", []WasmVersion{second, first}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			actual, err := r.RunTriggers(context.Background(), "collection", "on_insert", []byte("{}"))
			if err != nil || string(actual) != `{"flag":7}` {
				t.Errorf("ordered triggers %q %v", actual, err)
			}
			actual, err = r.Call(first.Handle, "on_insert", []byte("{}"))
			if err != nil || string(actual) != `{"flag":7}` {
				t.Errorf("pinned module %q %v", actual, err)
			}
			actual, err = r.Call(second.Handle, "on_insert", []byte("{}"))
			if err != nil || string(actual) != `{"flag":8}` {
				t.Errorf("reloaded module %q %v", actual, err)
			}
		})
	}
	wg.Wait()
}
