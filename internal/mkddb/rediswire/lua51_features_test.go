package rediswire

import (
	"fmt"
	"testing"
)

func luaEval(t *testing.T, srv *Server, script string) any {
	t.Helper()
	c := dialRESP(t, srv.Addr())
	return c.do(t, "EVAL", script, "0")
}

func luaSlice(v any) []any {
	if a, ok := v.([]any); ok {
		return a
	}
	return nil
}

func TestLua51MetatablesAndCoroutines(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)

	if got := luaEval(t, srv, `local t=setmetatable({},{__index=function(t,k) return k.."!" end}); return t.foo`); got != "foo!" {
		t.Fatalf("__index=%v", got)
	}
	if got := luaEval(t, srv, `local t=setmetatable({},{__newindex=function(t,k,v) rawset(t,k,v*2) end}); t.x=5; return t.x`); got != int64(10) {
		t.Fatalf("__newindex=%v", got)
	}
	res := luaSlice(luaEval(t, srv, `
local mt={__add=function(a,b) return a.v+b.v end, __tostring=function(a) return "V"..a.v end, __call=function(self,x) return self.v+x end, __eq=function(a,b) return a.v==b.v end, __lt=function(a,b) return a.v<b.v end}
local a=setmetatable({v=2},mt); local b=setmetatable({v=3},mt); local c=setmetatable({v=2},mt)
return {a+b, tostring(a), a(4), a==b, a==c, a<b, a>b}`))
	want := []any{int64(5), "V2", int64(6), nil, int64(1), int64(1), nil}
	if len(res) != len(want) {
		t.Fatalf("metamethod results len=%d %v", len(res), res)
	}
	for i := range want {
		if fmt.Sprint(res[i]) != fmt.Sprint(want[i]) {
			t.Fatalf("metamethod[%d]=%v want %v (%v)", i, res[i], want[i], res)
		}
	}

	// Multi-return pcall / xpcall / unpack / select.
	res = luaSlice(luaEval(t, srv, `
local ok,a,b=pcall(function() return 1,2 end)
local ok2,msg=pcall(function() error("bad") end)
local x,y=unpack({7,8,9})
local n=select('#',1,2,3)
local s=select(2,"a","b","c")
return {ok,a,b,tostring(ok2),msg,x,y,n,s}`))
	want = []any{int64(1), int64(1), int64(2), "false", "bad", int64(7), int64(8), int64(3), "b"}
	for i := range want {
		if fmt.Sprint(res[i]) != fmt.Sprint(want[i]) {
			t.Fatalf("multi[%d]=%v want %v (%v)", i, res[i], want[i], res)
		}
	}
	if got := luaEval(t, srv, `local function f(...) local n=select('#',...) local a,b=... return n,a,b end; local n,a,b=f("x","y"); return n..a..b`); got != "2xy" {
		t.Fatalf("varargs=%v", got)
	}

	// Coroutine create/resume/yield/status/wrap.
	res = luaSlice(luaEval(t, srv, `
local co=coroutine.create(function(a)
  local b=coroutine.yield(a+1, a+2)
  return b*2
end)
local ok,x,y=coroutine.resume(co,10)
local st1=coroutine.status(co)
local ok2,z=coroutine.resume(co,7)
local st2=coroutine.status(co)
local ok3=coroutine.resume(co)
return {tostring(ok),x,y,st1,z,st2,tostring(ok3)}`))
	want = []any{"true", int64(11), int64(12), "suspended", int64(14), "dead", "false"}
	for i := range want {
		if fmt.Sprint(res[i]) != fmt.Sprint(want[i]) {
			t.Fatalf("coroutine[%d]=%v want %v (%v)", i, res[i], want[i], res)
		}
	}
	if got := luaEval(t, srv, `
local gen=coroutine.wrap(function() coroutine.yield(1); coroutine.yield(2); return 3 end)
return gen()+gen()+gen()`); got != int64(6) {
		t.Fatalf("wrap=%v", got)
	}
	if got := luaEval(t, srv, `local s=0; local i=0; repeat i=i+1; s=s+i until i>=5; return s`); got != int64(15) {
		t.Fatalf("repeat=%v", got)
	}
}

func TestLua51Libraries(t *testing.T) {
	srv, _, _ := startRedisTestServer(t, 0, 0)
	if got := luaEval(t, srv, `local t={3,1,2}; table.sort(t,function(a,b) return a>b end); return table.concat(t,",")`); got != "3,2,1" {
		t.Fatalf("table.sort=%v", got)
	}
	res := luaSlice(luaEval(t, srv, `
local s="hello 123 world 456"
local a,b,c=string.find(s,"(%d+)")
local m1,m2=string.match(s,"(%a+) (%d+)")
local n,count=string.gsub(s,"%d+","X")
local out={}
for w in string.gmatch("a1b22c333","%d+") do table.insert(out,w) end
return {a,b,c,m1,m2,n,count,table.concat(out,",")}`))
	want := []any{int64(7), int64(9), "123", "hello", "123", "hello X world X", int64(2), "1,22,333"}
	for i := range want {
		if fmt.Sprint(res[i]) != fmt.Sprint(want[i]) {
			t.Fatalf("string[%d]=%v want %v (%v)", i, res[i], want[i], res)
		}
	}
	res = luaSlice(luaEval(t, srv, `return {bit.tobit(0xffffffff), bit.band(0xf0,0x3c), bit.bor(1,2), bit.bxor(5,3), bit.lshift(1,4), bit.rshift(-1,1), bit.tohex(255,4)}`))
	want = []any{int64(-1), int64(0x30), int64(3), int64(6), int64(16), int64(2147483647), "00FF"}
	for i := range want {
		if fmt.Sprint(res[i]) != fmt.Sprint(want[i]) {
			t.Fatalf("bit[%d]=%v want %v (%v)", i, res[i], want[i], res)
		}
	}
	if got := luaEval(t, srv, `local f=loadstring("return 2+3"); return f()`); got != int64(5) {
		t.Fatalf("loadstring=%v", got)
	}
	if got := luaEval(t, srv, `return math.floor(math.sqrt(81))+bit.tobit(bit.bnot(0))`); got != int64(8) {
		t.Fatalf("math=%v", got)
	}
	if got := luaEval(t, srv, `local t={a=1,b=2}; local s=0; for k,v in pairs(t) do s=s+v end; return s`); got != int64(3) {
		t.Fatalf("pairs=%v", got)
	}
	if got := luaEval(t, srv, `local t={10,20,30}; local s=0; for i,v in ipairs(t) do s=s+i+v end; return s*100+#t`); got != int64(6603) {
		t.Fatalf("ipairs/len=%v", got)
	}
}
