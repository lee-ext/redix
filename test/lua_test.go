package test

import (
	"strconv"
	"sync"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
)

func TestLuaScript(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			ctx := t.Context()
			conn, err := pool.GetConnWithCtx(ctx)
			check.Require.NoError(t, err)
			t.Cleanup(conn.CloseQuiet)

			key := integrationKey("lua:counter")
			t.Cleanup(func() {
				delRes := redix.Cmd.Del(key).Exec(conn)
				_, _, err := delRes.Get[int64]()
				check.Require.NoError(t, err)
			})

			script := redix.Script.Lua(`
local previous = tonumber(redis.call("GET", KEYS[1]) or "0")
local current = redis.call("INCRBY", KEYS[1], ARGV[1])
return {previous, current}
`)

			result := script.Eval(key).Args(3).ExecWithCtx(ctx, conn)
			counts, present, err := result.GetT2[int64, int64]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, [2]bool{true, true}, present)
			check.Require.Equal(t, redix.T2[int64, int64]{V0: 0, V1: 3}, counts)

			result = script.EvalSHA(key).Args(2).Exec(conn)
			counts, present, err = result.GetT2[int64, int64]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, [2]bool{true, true}, present)
			check.Require.Equal(t, redix.T2[int64, int64]{V0: 3, V1: 5}, counts)

			// The first command caches the source for the next command in EXEC.
			incr := redix.Script.Lua("--" + key + "\n" + `return redis.call("INCRBY", KEYS[1], ARGV[1])`)
			args := []any{4}
			call := incr.Eval(key).Args(args...)
			args[0] = 99
			tx := redix.Tx.Batch(call, incr.EvalSHA(key).Args(1), redix.Cmd.Get(key))
			replies, _, err := tx.Exec(conn).MGet[int64]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, []int64{9, 10, 10}, replies)
		})
	}
}

func TestScriptFallbackConn(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			conn, err := pool.GetConn()
			check.Require.NoError(t, err)
			defer conn.CloseQuiet()

			key := integrationKey("fallback")
			script := redix.Script.Lua("--" + key + "\nreturn {KEYS[1], ARGV[1]}")
			args := []any{"original"}
			sha := script.EvalSHA(key).Args(args...)
			call := sha.Fallback()
			args[0] = "changed"

			// A previous NOSCRIPT belongs to its sender. It must remain unread.
			check.Require.NoError(t, sha.Send(conn))
			check.Require.ErrorContains(t, call.Exec(conn).Err(), "pending replies")
			check.Require.NoError(t, conn.Flush())
			check.Require.ErrorContains(t, conn.Receive().Err(), "NOSCRIPT")

			check.Require.NoError(t, redix.Cmd.Multi().Exec(conn).Err())
			check.Require.ErrorContains(t, call.Exec(conn).Err(), "MULTI")
			check.Require.NoError(t, redix.Cmd.Discard().Exec(conn).Err())

			check.Require.ErrorContains(t, sha.Exec(conn).Err(), "NOSCRIPT")
			res := call.ExecWithCtx(t.Context(), conn)
			got, _, err := res.MGet[string]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, []string{key, "original"}, got)
			check.Require.NoError(t, sha.Exec(conn).Err())
			check.Require.NoError(t, script.Eval(key).Args("x").Exec(conn).Err())
		})
	}
}

func TestScriptFallbackConcurrent(t *testing.T) {
	pool := integrationPool(t, redix.RESP3)
	key := integrationKey("fallback")
	t.Cleanup(func() { check.Require.NoError(t, redix.Cmd.Del(key).Exec(pool).Err()) })
	script := redix.Script.Lua("--" + key + "\nreturn redis.call('INCR', KEYS[1])")
	call := script.EvalSHA(key).Fallback()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := call.ExecWithCtx(t.Context(), pool).Err(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	res := redix.Cmd.Get(key).Exec(pool)
	n, _, err := res.Get[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(8), n)
}
