//go:build cgo && (linux || darwin)

package main

/*
#cgo linux LDFLAGS: -ldl
#include <dlfcn.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>

typedef struct {
  char maybe_null;
  unsigned int decimals;
  unsigned long max_length;
  char *ptr;
  char const_item;
  void *extension;
} UDF_INIT_M;

typedef struct {
  unsigned int arg_count;
  int *arg_type;
  char **args;
  unsigned long *lengths;
  char *maybe_null;
  char **attributes;
  unsigned long *attribute_lengths;
  void *extension;
} UDF_ARGS_M;

static void* mw_open(const char* p, const char** err) {
  void* h = dlopen(p, RTLD_NOW | RTLD_LOCAL);
  if (!h && err) *err = dlerror();
  return h;
}
static void* mw_sym(void* h, const char* s) { return dlsym(h, s); }
static int mw_call_init(void* f, UDF_INIT_M* init, UDF_ARGS_M* args, char* err) {
  return ((int(*)(UDF_INIT_M*, UDF_ARGS_M*, char*))f)(init, args, err);
}
static void mw_call_scalar(void* f, UDF_INIT_M* init, UDF_ARGS_M* args, char* res, unsigned long* len, char* is_null, char* err) {
  ((void(*)(UDF_INIT_M*, UDF_ARGS_M*, char*, unsigned long*, char*, char*))f)(init, args, res, len, is_null, err);
}
static void mw_call_deinit(void* f, UDF_INIT_M* init) {
  if (f) ((void(*)(UDF_INIT_M*))f)(init);
}
static void mw_call_clear(void* f, UDF_INIT_M* init, char* is_null, char* err) {
  ((void(*)(UDF_INIT_M*, char*, char*))f)(init, is_null, err);
}
static void mw_call_add(void* f, UDF_INIT_M* init, UDF_ARGS_M* args, char* is_null, char* err) {
  ((void(*)(UDF_INIT_M*, UDF_ARGS_M*, char*, char*))f)(init, args, is_null, err);
}
static void mw_call_agg(void* f, UDF_INIT_M* init, UDF_ARGS_M* args, char* res, unsigned long* len, char* is_null, char* err) {
  ((void(*)(UDF_INIT_M*, UDF_ARGS_M*, char*, unsigned long*, char*, char*))f)(init, args, res, len, is_null, err);
}
*/
import "C"

import (
	"fmt"
	"strings"
	"unsafe"
)

func cstr(s string) *C.char { return C.CString(s) }

type cUDFArgs struct {
	args      C.UDF_ARGS_M
	argTypes  []C.int
	argPtrs   []*C.char
	lengths   []C.ulong
	maybeNull []C.char
}

func buildCArgs(values []any) *cUDFArgs {
	n := len(values)
	a := &cUDFArgs{
		argTypes:  make([]C.int, n),
		argPtrs:   make([]*C.char, n),
		lengths:   make([]C.ulong, n),
		maybeNull: make([]C.char, n),
	}
	// Item_result: REAL=1, INT=2, ROW=3, STRING=4, DECIMAL=5.
	for i, v := range values {
		switch x := v.(type) {
		case nil:
			a.maybeNull[i] = 1
			a.argTypes[i] = 4
		case string:
			a.argTypes[i] = 4
			a.argPtrs[i] = cstr(x)
			a.lengths[i] = C.ulong(len(x))
		case []byte:
			a.argTypes[i] = 4
			a.argPtrs[i] = cstr(string(x))
			a.lengths[i] = C.ulong(len(x))
		case float64:
			a.argTypes[i] = 1
			s := cstr(fmt.Sprint(x))
			a.argPtrs[i] = s
			a.lengths[i] = C.ulong(len(fmt.Sprint(x)))
		case int64, int, int32:
			a.argTypes[i] = 2
			s := cstr(fmt.Sprint(x))
			a.argPtrs[i] = s
			a.lengths[i] = C.ulong(len(fmt.Sprint(x)))
		case bool:
			a.argTypes[i] = 2
			sv := "0"
			if x {
				sv = "1"
			}
			a.argPtrs[i] = cstr(sv)
			a.lengths[i] = 1
		default:
			a.argTypes[i] = 4
			s := fmt.Sprint(v)
			a.argPtrs[i] = cstr(s)
			a.lengths[i] = C.ulong(len(s))
		}
	}
	if n > 0 {
		a.args.arg_count = C.uint(n)
		a.args.arg_type = (*C.int)(unsafe.Pointer(&a.argTypes[0]))
		a.args.args = (**C.char)(unsafe.Pointer(&a.argPtrs[0]))
		a.args.lengths = (*C.ulong)(unsafe.Pointer(&a.lengths[0]))
		a.args.maybe_null = (*C.char)(unsafe.Pointer(&a.maybeNull[0]))
	}
	return a
}

func resultTypeName(returns string) string {
	switch strings.ToLower(strings.TrimSpace(returns)) {
	case "integer", "int":
		return "int"
	case "real":
		return "float"
	case "decimal", "dec":
		return "string"
	default:
		return "string"
	}
}

func runNative(req helperRequest) helperResponse {
	path := req.Library
	if !strings.HasPrefix(path, "/") {
		// The dynamic loader searches system paths for bare SONAME values.
	}
	var cerr *C.char
	h := C.mw_open(cstr(path), &cerr)
	if h == nil {
		msg := "cannot open shared object file"
		if cerr != nil {
			msg = C.GoString(cerr)
		}
		return helperResponse{Error: fmt.Sprintf("cannot open shared object file: %s", msg), Code: 1126}
	}
	name := req.Name
	initFn := C.mw_sym(h, cstr(name+"_init"))
	deinitFn := C.mw_sym(h, cstr(name+"_deinit"))
	valueFn := C.mw_sym(h, cstr(name))
	if valueFn == nil {
		return helperResponse{Error: fmt.Sprintf("Can't find symbol '%s' in library", name), Code: 1127}
	}
	if req.Aggregate {
		addFn := C.mw_sym(h, cstr(name+"_add"))
		clearFn := C.mw_sym(h, cstr(name+"_clear"))
		if addFn == nil {
			return helperResponse{Error: fmt.Sprintf("Can't find symbol '%s_add' in library", name), Code: 1127}
		}
		var init C.UDF_INIT_M
		errbuf := make([]C.char, 512)
		firstArgs := buildCArgs(nil)
		if len(req.Rows) > 0 {
			firstArgs = buildCArgs(req.Rows[0])
		}
		if initFn != nil {
			if rc := C.mw_call_init(initFn, &init, &firstArgs.args, &errbuf[0]); rc != 0 {
				return helperResponse{Error: C.GoString(&errbuf[0]), Code: 1126}
			}
		}
		isNull := C.char(0)
		for _, row := range req.Rows {
			args := buildCArgs(row)
			C.mw_call_add(addFn, &init, &args.args, &isNull, &errbuf[0])
		}
		res := make([]byte, 4096)
		resLen := C.ulong(len(res))
		C.mw_call_agg(valueFn, &init, &firstArgs.args, (*C.char)(unsafe.Pointer(&res[0])), &resLen, &isNull, &errbuf[0])
		if clearFn != nil {
			C.mw_call_clear(clearFn, &init, &isNull, &errbuf[0])
		}
		if deinitFn != nil {
			C.mw_call_deinit(deinitFn, &init)
		}
		if isNull != 0 {
			return helperResponse{Value: nil, Type: "nil"}
		}
		return helperResponse{Value: string(res[:int(resLen)]), Type: resultTypeName(req.Returns)}
	}
	args := buildCArgs(req.Args)
	var init C.UDF_INIT_M
	errbuf := make([]C.char, 512)
	if initFn != nil {
		if rc := C.mw_call_init(initFn, &init, &args.args, &errbuf[0]); rc != 0 {
			return helperResponse{Error: C.GoString(&errbuf[0]), Code: 1126}
		}
	}
	res := make([]byte, 4096)
	if init.max_length > 0 && int(init.max_length) > len(res) {
		res = make([]byte, int(init.max_length))
	}
	resLen := C.ulong(len(res))
	isNull := C.char(0)
	C.mw_call_scalar(valueFn, &init, &args.args, (*C.char)(unsafe.Pointer(&res[0])), &resLen, &isNull, &errbuf[0])
	if deinitFn != nil {
		C.mw_call_deinit(deinitFn, &init)
	}
	if isNull != 0 {
		return helperResponse{Value: nil, Type: "nil"}
	}
	return helperResponse{Value: string(res[:int(resLen)]), Type: resultTypeName(req.Returns)}
}
