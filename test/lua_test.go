package test

import (
	"strconv"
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
			t.Cleanup(conn.Close)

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
`, 1)

			result := script.Eval(key, 3).ExecWithCtx(ctx, conn)
			counts, present, err := result.GetT2[int64, int64]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, [2]bool{true, true}, present)
			check.Require.Equal(t, redix.T2[int64, int64]{V0: 0, V1: 3}, counts)

			result = script.EvalSHA(key, 2).Exec(conn)
			counts, present, err = result.GetT2[int64, int64]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, [2]bool{true, true}, present)
			check.Require.Equal(t, redix.T2[int64, int64]{V0: 3, V1: 5}, counts)

			// The first command caches the source for the next command in EXEC.
			incr := redix.Script.Lua("--"+key+"\n"+`return redis.call("INCRBY", KEYS[1], ARGV[1])`, 1)
			args := []any{key, 4}
			call := incr.Eval(args...)
			args[1] = 99
			tx := redix.Tx.Batch(call, incr.EvalSHA(key, 1), redix.Cmd.Get(key))
			replies, _, err := tx.Exec(conn).MGet[int64]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, []int64{9, 10, 10}, replies)
		})
	}
}
