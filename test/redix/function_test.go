//go:build redix_whitebox

package redix

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/lee-ext/redix/test/check"
)

func TestFunctionBuildersAndValidation(t *testing.T) {
	plain := Script.RegisterFunc("plain_fn", `function(keys, args) return 1 end`)
	check.Require.Equal(t, "#!lua name=plain_fn\nredis.register_function(\"plain_fn\", function(keys, args) return 1 end)\n", plain.Source())

	fn := Script.RegisterFunc("double_incr", `function(keys, args)
		return redis.call('INCRBY', keys[1], tonumber(args[1]) * 2)
	end`, FuncAllowOOM)
	check.Require.Equal(t, "double_incr", fn.Name())
	src := fn.Source()
	check.Require.True(t, strings.HasPrefix(src, "#!lua name=double_incr\n"))
	check.Require.Contains(t, src, `function_name="double_incr"`)
	check.Require.Contains(t, src, `flags={"allow-oom"}`)

	// Base call is immutable when branching Args.
	base := fn.Call("k1")
	c1 := base.Args(1)
	c2 := base.Args(2, 3)
	check.Require.Equal(t, []any{"double_incr", 1, "k1", 1}, c1.rawCmd().args)
	check.Require.Equal(t, []any{"double_incr", 1, "k1", 2, 3}, c2.rawCmd().args)
	check.Require.Equal(t, []any{"double_incr", 1, "k1"}, base.rawCmd().args)

	// Script.Lua trims a single leading newline for multiline Go raw strings.
	s := Script.Lua("\nreturn 1")
	check.Require.Equal(t, "return 1", s.Source())

	// Script.Lib prepends "#!lua name=<name>" automatically and preserves existing headers.
	pureLib := Script.Lib("embedded_lib", "\nredis.register_function('f', function() return 1 end)")
	check.Require.Equal(t, "embedded_lib", pureLib.Name())
	check.Require.Equal(t, "#!lua name=embedded_lib\nredis.register_function('f', function() return 1 end)", pureLib.Source())

	// Multi-function library handles must delete via LuaLib.Delete, not LuaFunc.Delete.
	check.Require.ErrorIs(t, pureLib.Func("f").Delete().Exec(&Pool{}).Err(), _ErrDeleteSharedLibFun)

	// Reject sources that already include a #! metadata header to avoid name mismatch.
	existingHeaderLib := Script.Lib("hdr_lib", "#!lua name=hdr_lib\nredis.register_function('f', function() return 1 end)")
	check.Require.ErrorContains(t, existingHeaderLib.Load().Exec(&Pool{}).Err(), "#! metadata header")

	// Pure Script.Func has no attached source.
	ext := Script.Func("already_loaded")
	check.Require.ErrorIs(t, ext.Load().Exec(&Pool{}).Err(), _ErrNoFuncSource)
	check.Require.ErrorIs(t, ext.Delete().Exec(&Pool{}).Err(), _ErrNoFuncSource)
	check.Require.ErrorIs(t, ext.Call("k").Fallback().Exec(&Pool{}).Err(), _ErrNoFuncSource)

	// Invalid names and empty callbacks report errors cleanly.
	check.Require.Error(t, Script.RegisterFunc("bad name", "function() end").Load().Exec(&Pool{}).Err())
	check.Require.Error(t, Script.RegisterFunc("ok_name", "   ").Load().Exec(&Pool{}).Err())
	check.Require.Error(t, Script.Lib("bad name", "redis.register_function('f', function() end)").Load().Exec(&Pool{}).Err())
	check.Require.Error(t, Script.Lib("ok_lib", "").Load().Exec(&Pool{}).Err())

	var nilLib *LuaLib
	var nilFn *LuaFunc
	check.Require.ErrorIs(t, nilLib.Load().Exec(&Pool{}).Err(), _ErrNilLib)
	check.Require.ErrorIs(t, nilLib.Delete().Exec(&Pool{}).Err(), _ErrNilLib)
	check.Require.ErrorIs(t, nilFn.Call("k").Exec(&Pool{}).Err(), _ErrNilFunc)
	check.Require.ErrorIs(t, nilFn.Call("k").Fallback().Exec(&Pool{}).Err(), _ErrNilFunc)
}

func TestEvalROAndFunctionFallbackWire(t *testing.T) {
	// EvalSHARO().Fallback() retries with EVAL_RO.
	script := Script.Lua("return redis.call('GET', KEYS[1])")
	pool := newDialPool("", WithProtocol(RESP2), dialTestConn("-NOSCRIPT missing\r\n$3\r\nval\r\n", io.Discard))
	defer pool.Close()

	val, ok, err := script.EvalSHARO("k1").Args("a").Fallback().Exec(pool).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, "val", val)

	// FuncFallback runs FUNCTION LOAD REPLACE and retries FCALL on "Function not found".
	fn := Script.RegisterFunc("my_fn", `function(keys, args) return 7 end`)
	fnPool := newDialPool("", WithProtocol(RESP2), dialTestConn("-ERR Function not found\r\n+my_fn\r\n:7\r\n", io.Discard))
	defer fnPool.Close()

	n, ok, err := fn.Call("k1").Args(1).Fallback().Exec(fnPool).Get[int64]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, int64(7), n)
}

func TestRedisFunctionsServer(t *testing.T) {
	ver, err := redisServerVersion()
	check.Require.NoError(t, err)
	if ver.major < 7 {
		t.Skipf("Redis Functions require Redis 7.0+, got %d.%d", ver.major, ver.minor)
	}

	addr, err := DefaultServerAddr()
	check.Require.NoError(t, err)
	pool, err := DialPool(addr, defaultServerOptions()...)
	check.Require.NoError(t, err)
	defer pool.Close()

	var suffixBytes [4]byte
	_, err = rand.Read(suffixBytes[:])
	check.Require.NoError(t, err)
	suffix := hex.EncodeToString(suffixBytes[:])

	key := "redix:test:fn:" + suffix
	fnName := "redix_double_incr_" + suffix
	libName := "redix_lib_" + suffix
	fnAdd := "redix_add_" + suffix
	fnPeek := "redix_peek_" + suffix

	libSrc := fmt.Sprintf(`
local function scale(v) return tonumber(v) * 10 end
redis.register_function('%s', function(keys, args)
	return redis.call('INCRBY', keys[1], scale(args[1]))
end)
redis.register_function{
	function_name = '%s',
	callback = function(keys, args)
		return redis.call('GET', keys[1])
	end,
	flags = {'no-writes'}
}
`, fnAdd, fnPeek)
	lib := Script.Lib(libName, libSrc)

	doubleIncr := Script.RegisterFunc(fnName, `function(keys, args)
		return redis.call('INCRBY', keys[1], tonumber(args[1]) * 2)
	end`)

	t.Cleanup(func() {
		_ = Cmd.Del(key).Exec(pool).Err()
		_ = doubleIncr.Delete().Exec(pool).Err()
		_ = lib.Delete().Exec(pool).Err()
	})

	// 1. RegisterFunc + Fallback auto-load + Call + Pipe + Delete
	n, ok, err := doubleIncr.Call(key).Args(5).Fallback().Exec(pool).Get[int64]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, int64(10), n)

	results, err := Pipe.Batch(
		doubleIncr.Call(key).Args(3),
		Cmd.Get(key),
	).Exec(pool)
	check.Require.NoError(t, err)
	n, _, err = results[0].Get[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(16), n)
	n, _, err = results[1].Get[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(16), n)

	check.Require.NoError(t, doubleIncr.Delete().Exec(pool).Err())

	// 2. Script.Lib (raw Lua library source) + write & read-only CallRO
	loadedName, ok, err := lib.Load().Replace().Exec(pool).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, libName, loadedName)

	n, _, err = lib.Func(fnAdd).Call(key).Args(2).Exec(pool).Get[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(36), n)

	v, ok, err := lib.Func(fnPeek).CallRO(key).Exec(pool).Get[int64]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, int64(36), v)

	// Pure Script.Func handle calling an already-loaded function.
	v, _, err = Script.Func(fnPeek).CallRO(key).Exec(pool).Get[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(36), v)

	check.Require.NoError(t, lib.Delete().Exec(pool).Err())
}
