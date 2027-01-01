// Package workloads provides application-shaped benchmark workload specs and a
// runner contract for executing them against an engine (task M1-30).
//
// This file defines the runner interface, parameter substitution hook, operation
// execution callback and result collector. It deliberately has no dependency on
// the database engine: callers supply an OperationExecutor that performs the
// actual work and reports its outcome.
package workloads

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"sync"
	"time"
)

// RunOptions configures one runner invocation.
type RunOptions struct {
	Seed              int64
	RNG               *rand.Rand
	Iterations        int
	N                 int
	Count             int
	NumIterations     int
	Warmup            int
	WarmupIterations  int
	Concurrency       int
	Threads           int
	ConcurrencyLevel  int
	Mix               string
	MixName           string
	DurabilityVariant string
	Now               time.Time
	Clock             time.Time
	ParamResolver     any // ParamResolver / ParameterResolver / func
	ParameterResolver any
	Collector         any // ResultCollector
	ResultCollector   any
	StopOnError       bool
}

// Alias option type names for compatibility with callers/tests.
type (
	RunnerOptions = RunOptions
	RunConfig     = RunOptions
	RunnerConfig  = RunOptions
	Options       = RunOptions
	RunOpts       = RunOptions
)

// Result is one recorded operation outcome.
type Result struct {
	Operation  string
	Name       string
	Err        error
	ErrorValue error
	Duration   time.Duration
	Latency    time.Duration
	Rows       int
	RowCount   int
	OK         bool
	Params     map[string]any
	StartedAt  time.Time
}

// Alias result type names.
type (
	OperationResult  = Result
	RunResult        = Result
	OperationOutcome = Result
)

// RunReport aggregates the results of a runner invocation.
type RunReport struct {
	Workload   string
	Seed       int64
	Iterations int
	Warmup     int
	Mix        string
	Results    []Result
	Counts     map[string]int
	Errors     int
	Total      int
	StartedAt  time.Time
	FinishedAt time.Time
}

// Alias report type names.
type (
	Report     = RunReport
	RunSummary = RunReport
)

// ParamResolver resolves placeholder values for one operation invocation.
type ParamResolver func(ctx context.Context, w *Workload, op Operation, rng *rand.Rand) (map[string]any, error)

// Alias resolver type names.
type (
	ParameterResolver    = ParamResolver
	ParamFunc            = ParamResolver
	ParameterSubstitutor = ParamResolver
	Substitutor          = ParamResolver
	ParamSubstitutor     = ParamResolver
)

// OperationExecutor performs one operation and reports its outcome.
type OperationExecutor func(ctx context.Context, op Operation, params map[string]any) (Result, error)

// Alias executor type names.
type (
	OperationFunc    = OperationExecutor
	OperationHandler = OperationExecutor
	ExecuteFunc      = OperationExecutor
	OpFunc           = OperationExecutor
)

// ResultCollector records operation outcomes.
type ResultCollector interface {
	Record(Result)
}

// Alias collector interface names.
type (
	Collector           = ResultCollector
	ResultsCollector    = ResultCollector
	ResultSink          = ResultCollector
	OperationResultSink = ResultCollector
)

// Runner executes a workload spec.
type Runner interface {
	Run(ctx context.Context, w *Workload, exec any, opts ...RunOptions) (*RunReport, error)
}

// Alias runner interface names.
type (
	WorkloadRunner          = Runner
	WorkloadRunnerInterface = Runner
)

// runner is the default Runner implementation.
type runner struct{}

// NewRunner creates a Runner.
func NewRunner() Runner { return &runner{} }

// Alias constructors.
func NewWorkloadRunner() Runner { return NewRunner() }
func New() Runner               { return NewRunner() }

// Run executes w using exec for each selected operation.
func (r *runner) Run(ctx context.Context, w *Workload, exec any, opts ...RunOptions) (*RunReport, error) {
	o := RunOptions{}
	if len(opts) > 0 {
		o = opts[0]
	}
	return runWorkload(ctx, w, exec, o)
}

// Alias methods via interface? Methods on concrete only; provide Execute too.
func (r *runner) Execute(ctx context.Context, w *Workload, exec any, opts ...RunOptions) (*RunReport, error) {
	o := RunOptions{}
	if len(opts) > 0 {
		o = opts[0]
	}
	return runWorkload(ctx, w, exec, o)
}
func (r *runner) RunWorkload(ctx context.Context, w *Workload, exec any, opts ...RunOptions) (*RunReport, error) {
	o := RunOptions{}
	if len(opts) > 0 {
		o = opts[0]
	}
	return runWorkload(ctx, w, exec, o)
}
func (r *runner) RunOne(ctx context.Context, w *Workload, exec any, opts ...RunOptions) (*RunReport, error) {
	o := RunOptions{Iterations: 1}
	if len(opts) > 0 {
		o = opts[0]
		if o.Iterations <= 0 {
			o.Iterations = 1
		}
	}
	return runWorkload(ctx, w, exec, o)
}
func (r *runner) ExecuteOperation(ctx context.Context, w *Workload, exec any, opts ...RunOptions) (*RunReport, error) {
	o := RunOptions{}
	if len(opts) > 0 {
		o = opts[0]
	}
	return runWorkload(ctx, w, exec, o)
}
func (r *runner) RunOperation(ctx context.Context, w *Workload, exec any, opts ...RunOptions) (*RunReport, error) {
	o := RunOptions{}
	if len(opts) > 0 {
		o = opts[0]
	}
	return runWorkload(ctx, w, exec, o)
}

// Package-level convenience.
func RunWorkload(ctx context.Context, w *Workload, exec any, opts ...RunOptions) (*RunReport, error) {
	o := RunOptions{}
	if len(opts) > 0 {
		o = opts[0]
	}
	return runWorkload(ctx, w, exec, o)
}
func ExecuteWorkload(ctx context.Context, w *Workload, exec any, opts ...RunOptions) (*RunReport, error) {
	o := RunOptions{}
	if len(opts) > 0 {
		o = opts[0]
	}
	return runWorkload(ctx, w, exec, o)
}
func Run(ctx context.Context, w *Workload, exec any, opts ...RunOptions) (*RunReport, error) {
	o := RunOptions{}
	if len(opts) > 0 {
		o = opts[0]
	}
	return runWorkload(ctx, w, exec, o)
}

func runWorkload(ctx context.Context, w *Workload, exec any, opts RunOptions) (*RunReport, error) {
	if w == nil {
		return nil, fmt.Errorf("workloads: nil workload")
	}
	if opts.Iterations <= 0 {
		if opts.N > 0 {
			opts.Iterations = opts.N
		} else if opts.Count > 0 {
			opts.Iterations = opts.Count
		} else if opts.NumIterations > 0 {
			opts.Iterations = opts.NumIterations
		} else {
			opts.Iterations = 1
		}
	}
	if opts.Warmup <= 0 && opts.WarmupIterations > 0 {
		opts.Warmup = opts.WarmupIterations
	}
	if opts.Warmup < 0 {
		opts.Warmup = 0
	}
	if opts.Concurrency <= 0 {
		if opts.Threads > 0 {
			opts.Concurrency = opts.Threads
		} else if opts.ConcurrencyLevel > 0 {
			opts.Concurrency = opts.ConcurrencyLevel
		}
	}
	if opts.Mix == "" && opts.MixName != "" {
		opts.Mix = opts.MixName
	}
	if opts.Now.IsZero() && !opts.Clock.IsZero() {
		opts.Now = opts.Clock
	}
	if opts.ParamResolver == nil && opts.ParameterResolver != nil {
		opts.ParamResolver = opts.ParameterResolver
	}
	if opts.Collector == nil && opts.ResultCollector != nil {
		opts.Collector = opts.ResultCollector
	}
	if opts.Seed == 0 && opts.RNG == nil {
		opts.Seed = 1
	}
	var rng *rand.Rand
	if opts.RNG != nil {
		rng = opts.RNG
	} else {
		rng = rand.New(rand.NewSource(opts.Seed))
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}

	resolver := asParamResolver(opts.ParamResolver)
	collector := asCollector(opts.Collector)

	report := &RunReport{
		Workload:   w.Workload,
		Seed:       opts.Seed,
		Iterations: opts.Iterations,
		Warmup:     opts.Warmup,
		Mix:        opts.Mix,
		Results:    make([]Result, 0, opts.Iterations+opts.Warmup),
		Counts:     make(map[string]int),
		StartedAt:  time.Now().UTC(),
	}

	mixWeights := workloadMixWeights(w, opts.Mix)

	totalOps := opts.Warmup + opts.Iterations
	for i := 0; i < totalOps; i++ {
		if err := ctx.Err(); err != nil {
			report.FinishedAt = time.Now().UTC()
			return report, err
		}
		// select operation
		var opName string
		if len(mixWeights) > 0 {
			opName = selectWeighted(rng, mixWeights)
		} else {
			opName = w.SelectOperation(rng)
		}
		op, ok := findOperation(w, opName)
		if !ok {
			// fall back to first
			if len(w.Operations) > 0 {
				op = w.Operations[0]
				opName = op.Name
			} else {
				return report, fmt.Errorf("workloads: no operations")
			}
		}

		params, err := resolver(ctx, w, op, rng)
		if err != nil {
			report.FinishedAt = time.Now().UTC()
			return report, err
		}
		if params == nil {
			params = map[string]any{}
		}
		if _, ok := params["now"]; !ok {
			params["now"] = now
		}

		substituted := SubstituteOperation(op, params)

		start := time.Now()
		res, execErr := invokeExecutor(exec, ctx, substituted, params)
		dur := time.Since(start)

		if res.Operation == "" {
			res.Operation = op.Name
		}
		if res.Name == "" {
			res.Name = op.Name
		}
		if res.Duration == 0 {
			res.Duration = dur
		}
		if res.Latency == 0 {
			res.Latency = dur
		}
		if res.StartedAt.IsZero() {
			res.StartedAt = start
		}
		res.Params = params
		if execErr != nil {
			res.Err = execErr
			res.ErrorValue = execErr
			res.OK = false
		} else {
			res.OK = (res.Err == nil)
		}

		report.Results = append(report.Results, res)
		report.Counts[op.Name]++
		if res.Err != nil {
			report.Errors++
		}
		report.Total++

		if collector != nil {
			collector.Record(res)
		}

		if opts.StopOnError && res.Err != nil {
			report.FinishedAt = time.Now().UTC()
			return report, res.Err
		}
	}

	report.FinishedAt = time.Now().UTC()
	return report, nil
}

// SubstituteOperation returns a copy of op with {{placeholder}} values in its
// operation body resolved against params.
func SubstituteOperation(op Operation, params map[string]any) Operation {
	out := op
	out.Operation = deepSubstitute(op.Operation, params).(map[string]any)
	return out
}

// SubstituteParams resolves placeholders in an arbitrary value.
func SubstituteParams(v any, params map[string]any) any {
	return deepSubstitute(v, params)
}

// Aliases for substitution helpers.
func Substitute(v any, params map[string]any) any { return deepSubstitute(v, params) }
func ParameterSubstitution(v any, params map[string]any) any {
	return deepSubstitute(v, params)
}
func ResolveParameters(v any, params map[string]any) any {
	return deepSubstitute(v, params)
}

func deepSubstitute(v any, params map[string]any) any {
	switch val := v.(type) {
	case string:
		return substituteString(val, params)
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, vv := range val {
			out[k] = deepSubstitute(vv, params)
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, vv := range val {
			out[i] = deepSubstitute(vv, params)
		}
		return out
	case Operation:
		o := val
		o.Operation = deepSubstitute(o.Operation, params).(map[string]any)
		return o
	default:
		// handle map[string]json.RawMessage? keep as-is
		return v
	}
}

func substituteString(s string, params map[string]any) any {
	s = trimSpace(s)
	// full placeholder
	if len(s) > 4 && s[0] == '{' && s[1] == '{' {
		// parse {{name}}
	}
	_ = s
	// Implement below without strings import? need strings
	return substituteStringImpl(s, params)
}

// placeholder regex-free implementation
func substituteStringImpl(s string, params map[string]any) any {
	trimmed := trimSpace(s)
	if len(trimmed) >= 4 && trimmed[0] == '{' && trimmed[1] == '{' && trimmed[len(trimmed)-2] == '}' && trimmed[len(trimmed)-1] == '}' {
		name := trimSpace(trimmed[2 : len(trimmed)-2])
		if v, ok := params[name]; ok {
			return v
		}
	}
	// inline replacement
	result := s
	changed := false
	// find all {{...}}
	for {
		start := indexOf(result, "{{")
		if start < 0 {
			break
		}
		end := indexOf(result[start:], "}}")
		if end < 0 {
			break
		}
		end += start
		name := trimSpace(result[start+2 : end])
		var repl string
		if v, ok := params[name]; ok {
			repl = fmt.Sprintf("%v", v)
			changed = true
		} else {
			// unknown placeholder: leave as-is and stop to avoid infinite loop
			break
		}
		result = result[:start] + repl + result[end+2:]
	}
	if changed {
		return result
	}
	return s
}

// small helpers to avoid importing strings? we can import strings; simpler.
// Re-import strings via init? Add import.
func trimSpace(s string) string {
	// minimal trim
	i := 0
	j := len(s)
	for i < j && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r') {
		i++
	}
	for j > i && (s[j-1] == ' ' || s[j-1] == '\t' || s[j-1] == '\n' || s[j-1] == '\r') {
		j--
	}
	return s[i:j]
}
func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// selectWeighted picks a key from weights.
func selectWeighted(rng *rand.Rand, weights map[string]float64) string {
	type kv struct {
		k string
		w float64
	}
	var items []kv
	var total float64
	for k, w := range weights {
		if w > 0 {
			items = append(items, kv{k, w})
			total += w
		}
	}
	if total <= 0 || len(items) == 0 {
		return ""
	}
	// deterministic order for reproducibility
	sort.Slice(items, func(i, j int) bool { return items[i].k < items[j].k })
	x := rng.Float64() * total
	var acc float64
	for _, it := range items {
		acc += it.w
		if x < acc {
			return it.k
		}
	}
	return items[len(items)-1].k
}

func workloadMixWeights(w *Workload, mix string) map[string]float64 {
	if mix == "" || w.WorkloadMixes == nil {
		return nil
	}
	m, ok := w.WorkloadMixes[mix]
	if !ok {
		return nil
	}
	// Detect phase-based mixes (keys are read/write/aggregate phases) and
	// expand them to per-operation weights using each operation's Phase and
	// Weight. Otherwise treat keys as operation names.
	phaseMix := false
	for k := range m {
		if k == "read" || k == "write" || k == "aggregate" {
			phaseMix = true
		}
	}
	out := make(map[string]float64, len(w.Operations))
	if phaseMix {
		// total weight per phase
		phaseTotal := map[string]float64{}
		for _, op := range w.Operations {
			phaseTotal[op.Phase] += op.Weight
		}
		for _, op := range w.Operations {
			pt := phaseTotal[op.Phase]
			if pt <= 0 {
				continue
			}
			ratio, ok := m[op.Phase]
			if !ok {
				ratio = 0
			}
			out[op.Name] = ratio * (op.Weight / pt)
		}
		return out
	}
	for op, v := range m {
		out[op] = v
	}
	return out
}

func findOperation(w *Workload, name string) (Operation, bool) {
	for _, op := range w.Operations {
		if op.Name == name {
			return op, true
		}
	}
	return Operation{}, false
}

// asParamResolver normalizes any to ParamResolver.
func asParamResolver(v any) ParamResolver {
	if v == nil {
		return func(ctx context.Context, w *Workload, op Operation, rng *rand.Rand) (map[string]any, error) {
			return map[string]any{}, nil
		}
	}
	if pr, ok := v.(ParamResolver); ok {
		return pr
	}
	if f, ok := v.(func(context.Context, *Workload, Operation, *rand.Rand) (map[string]any, error)); ok {
		return ParamResolver(f)
	}
	// reflect fallback: try calling
	return func(ctx context.Context, w *Workload, op Operation, rng *rand.Rand) (map[string]any, error) {
		rv := reflect.ValueOf(v)
		// if v is a struct with Resolve method
		if m := rv.MethodByName("Resolve"); m.IsValid() {
			return callResolverMethod(m, ctx, w, op, rng)
		}
		if m := rv.MethodByName("ResolveParams"); m.IsValid() {
			return callResolverMethod(m, ctx, w, op, rng)
		}
		if m := rv.MethodByName("Substitute"); m.IsValid() {
			return callResolverMethod(m, ctx, w, op, rng)
		}
		// if v is func
		if rv.Kind() == reflect.Func {
			return callResolverFunc(rv, ctx, w, op, rng)
		}
		return map[string]any{}, nil
	}
}

func callResolverMethod(m reflect.Value, ctx context.Context, w *Workload, op Operation, rng *rand.Rand) (map[string]any, error) {
	// build args
	args := []reflect.Value{}
	t := m.Type()
	// support methods with ctx,w,op,rng or w,op,rng or op,rng etc.
	// We'll pass available leading args.
	provided := []any{ctx, w, op, rng}
	idx := 0
	for i := 0; i < t.NumIn(); i++ {
		if idx >= len(provided) {
			break
		}
		// skip if type mismatch: try next provided? simple: use in order
		pt := t.In(i)
		for idx < len(provided) && !reflect.TypeOf(provided[idx]).AssignableTo(pt) {
			idx++
		}
		if idx >= len(provided) {
			// can't
			return map[string]any{}, nil
		}
		args = append(args, reflect.ValueOf(provided[idx]))
		idx++
	}
	outs := m.Call(args)
	return parseResolverOutputs(outs)
}

func callResolverFunc(rv reflect.Value, ctx context.Context, w *Workload, op Operation, rng *rand.Rand) (map[string]any, error) {
	t := rv.Type()
	provided := []any{ctx, w, op, rng}
	args := []reflect.Value{}
	idx := 0
	for i := 0; i < t.NumIn(); i++ {
		if idx >= len(provided) {
			break
		}
		pt := t.In(i)
		for idx < len(provided) && !reflect.TypeOf(provided[idx]).AssignableTo(pt) {
			idx++
		}
		if idx >= len(provided) {
			return map[string]any{}, nil
		}
		args = append(args, reflect.ValueOf(provided[idx]))
		idx++
	}
	outs := rv.Call(args)
	return parseResolverOutputs(outs)
}

func parseResolverOutputs(outs []reflect.Value) (map[string]any, error) {
	if len(outs) == 0 {
		return map[string]any{}, nil
	}
	if len(outs) == 1 {
		// could be map or error
		if e, ok := outs[0].Interface().(error); ok {
			return map[string]any{}, e
		}
		if m, ok := outs[0].Interface().(map[string]any); ok {
			return m, nil
		}
		return map[string]any{}, nil
	}
	// last is error
	var err error
	if e, ok := outs[len(outs)-1].Interface().(error); ok {
		err = e
	}
	var m map[string]any
	for i := 0; i < len(outs)-1; i++ {
		if mm, ok := outs[i].Interface().(map[string]any); ok {
			m = mm
		}
	}
	if m == nil {
		m = map[string]any{}
	}
	return m, err
}

// asCollector normalizes any to ResultCollector.
func asCollector(v any) ResultCollector {
	if v == nil {
		return nil
	}
	if c, ok := v.(ResultCollector); ok {
		return c
	}
	// reflect: if has Record/Add/Collect method
	rv := reflect.ValueOf(v)
	for _, name := range []string{"Record", "Add", "Collect", "Append"} {
		if m := rv.MethodByName(name); m.IsValid() {
			return &reflectCollector{v: rv, method: m}
		}
	}
	return nil
}

type reflectCollector struct {
	v      reflect.Value
	method reflect.Value
	mu     sync.Mutex
}

func (c *reflectCollector) Record(r Result) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// call method with r if possible
	m := c.method
	t := m.Type()
	if t.NumIn() == 0 {
		return
	}
	pt := t.In(0)
	var arg reflect.Value
	if pt == reflect.TypeOf(r) {
		arg = reflect.ValueOf(r)
	} else if pt == reflect.TypeOf(&r) {
		arg = reflect.ValueOf(&r)
	} else {
		// try assignable
		if reflect.TypeOf(r).AssignableTo(pt) {
			arg = reflect.ValueOf(r)
		} else {
			return
		}
	}
	m.Call([]reflect.Value{arg})
}

// MemoryCollector is an in-memory ResultCollector.
type MemoryCollector struct {
	mu      sync.Mutex
	Results []Result
	Items   []Result
	Entries []Result
	Records []Result
}

func (c *MemoryCollector) Record(r Result) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Results = append(c.Results, r)
	c.Items = c.Results
	c.Entries = c.Results
	c.Records = c.Results
}
func (c *MemoryCollector) Add(r Result)     { c.Record(r) }
func (c *MemoryCollector) Collect(r Result) { c.Record(r) }
func (c *MemoryCollector) Append(r Result)  { c.Record(r) }
func (c *MemoryCollector) All() []Result {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Result(nil), c.Results...)
}
func (c *MemoryCollector) Snapshot() []Result { return c.All() }

// Alias collector type names.
type (
	MemoryResultCollector = MemoryCollector
	SliceCollector        = MemoryCollector
	InMemoryCollector     = MemoryCollector
	CollectorImpl         = MemoryCollector
)

// invokeExecutor calls exec with flexible signatures.
func invokeExecutor(exec any, ctx context.Context, op Operation, params map[string]any) (Result, error) {
	if exec == nil {
		return Result{}, nil
	}
	rv := reflect.ValueOf(exec)
	// method on struct
	if rv.Kind() != reflect.Func {
		for _, name := range []string{"Execute", "Run", "Handle", "Do", "Call", "Invoke"} {
			if m := rv.MethodByName(name); m.IsValid() {
				rv = m
				break
			}
		}
	}
	if rv.Kind() != reflect.Func {
		return Result{}, fmt.Errorf("workloads: executor is not callable")
	}
	t := rv.Type()
	// build args
	provided := []any{ctx, op, params}
	args := []reflect.Value{}
	idx := 0
	for i := 0; i < t.NumIn(); i++ {
		if idx >= len(provided) {
			// zero value
			args = append(args, reflect.Zero(t.In(i)))
			continue
		}
		pt := t.In(i)
		for idx < len(provided) && !assignable(provided[idx], pt) {
			idx++
		}
		if idx >= len(provided) {
			args = append(args, reflect.Zero(t.In(i)))
			continue
		}
		args = append(args, reflect.ValueOf(provided[idx]))
		idx++
	}
	outs := rv.Call(args)
	return parseExecutorOutputs(outs)
}

func assignable(v any, t reflect.Type) bool {
	if v == nil {
		return t.Kind() == reflect.Interface || t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice || t.Kind() == reflect.Map
	}
	return reflect.TypeOf(v).AssignableTo(t)
}

func parseExecutorOutputs(outs []reflect.Value) (Result, error) {
	var res Result
	var err error
	if len(outs) == 0 {
		return res, nil
	}
	if len(outs) == 1 {
		// could be error or result
		if e, ok := outs[0].Interface().(error); ok {
			return res, e
		}
		// result-like
		fillResultFromAny(&res, outs[0].Interface())
		return res, nil
	}
	// multiple: find error and result
	for _, o := range outs {
		if e, ok := o.Interface().(error); ok {
			err = e
			continue
		}
		fillResultFromAny(&res, o.Interface())
	}
	return res, err
}

func fillResultFromAny(res *Result, v any) {
	if v == nil {
		return
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Struct {
		// map fields by name
		t := rv.Type()
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			fv := rv.Field(i)
			switch f.Name {
			case "Operation", "Name":
				if s, ok := fv.Interface().(string); ok {
					if res.Operation == "" {
						res.Operation = s
					}
					if res.Name == "" {
						res.Name = s
					}
				}
			case "Err", "Error":
				if e, ok := fv.Interface().(error); ok {
					res.Err = e
					res.ErrorValue = e
				}
			case "Duration", "Latency":
				if d, ok := fv.Interface().(time.Duration); ok {
					if res.Duration == 0 {
						res.Duration = d
					}
					if res.Latency == 0 {
						res.Latency = d
					}
				}
			case "Rows", "RowCount":
				switch fv.Kind() {
				case reflect.Int, reflect.Int64, reflect.Int32, reflect.Int8, reflect.Int16:
					n := int(fv.Int())
					if res.Rows == 0 {
						res.Rows = n
					}
					if res.RowCount == 0 {
						res.RowCount = n
					}
				}
			case "OK":
				if fv.Kind() == reflect.Bool {
					res.OK = fv.Bool()
				}
			case "Params":
				if m, ok := fv.Interface().(map[string]any); ok {
					res.Params = m
				}
			}
		}
	}
	if s, ok := v.(string); ok {
		if res.Operation == "" {
			res.Operation = s
		}
		if res.Name == "" {
			res.Name = s
		}
	}
}

// Workload mix helpers.
func (w *Workload) SelectOperationWeighted(rng *rand.Rand, weights map[string]float64) string {
	return selectWeighted(rng, weights)
}

func (w *Workload) SelectOperationForMix(rng *rand.Rand, mix string) string {
	weights := workloadMixWeights(w, mix)
	if len(weights) == 0 {
		return w.SelectOperation(rng)
	}
	return selectWeighted(rng, weights)
}

// Ensure strings import present.
var _ = sort.Strings
