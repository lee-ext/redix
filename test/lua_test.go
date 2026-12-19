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
			check.Require.NoError(t, conn.Send("EVALSHA", script.Hash(), 1, key, "original"))
			check.Require.ErrorContains(t, call.Exec(conn).Err(), "pending replies")
			check.Require.NoError(t, conn.Flush())
			check.Require.ErrorContains(t, conn.Receive().Err(), "NOSCRIPT")

			check.Require.NoError(t, redix.Tx.Multi().Exec(conn).Err())
			check.Require.ErrorContains(t, call.Exec(conn).Err(), "MULTI")
			check.Require.NoError(t, redix.Tx.Discard().Exec(conn).Err())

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

func TestGetStruct(t *testing.T) {
	type userInfo struct {
		Age   int `json:"age"`
		Level int `json:"level"`
	}
	type user struct {
		Name   string   `json:"name"`
		Score  float64  `json:"score"`
		Active bool     `json:"active"`
		Items  []string `json:"items"`
		Info   userInfo `json:"info"`
	}

	mapScript := redix.Script.Lua(`
redis.setresp(3)
return {
	map = {
		name = "Lee",
		score = {double = 99.5},
		active = true,
		items = {},
		info = {
			map = {
				age = 20,
				level = 10
			}
		}
	}
}
`)
	arrayScript := redix.Script.Lua(`
redis.setresp(3)
return {
	{map = {age = 20, level = 1}},
	{map = {age = 30, level = 2}}
}
`)
	nullScript := redix.Script.Lua(`
redis.setresp(3)
return nil
`)

	pool3 := integrationPool(t, redix.RESP3)
	got, present, err := mapScript.EvalSHA().Fallback().Exec(pool3).GetStruct[user]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, user{
		Name:   "Lee",
		Score:  99.5,
		Active: true,
		Items:  []string{},
		Info:   userInfo{Age: 20, Level: 10},
	}, got)

	list, present, err := arrayScript.Eval().Exec(pool3).GetStruct[[]userInfo]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []userInfo{{Age: 20, Level: 1}, {Age: 30, Level: 2}}, list)

	zero, present, err := nullScript.Eval().Exec(pool3).GetStruct[user]()
	check.Require.NoError(t, err)
	check.Require.False(t, present)
	check.Require.Equal(t, user{}, zero)

	// Without redis.setresp(3), Lua true arrives as 1 and false as null; both
	// still decode into bool. tostring(true) yields "true".
	type flags struct {
		A bool  `json:"a"`
		B bool  `json:"b"`
		C bool  `json:"c"`
		D *bool `json:"d"`
	}
	boolScript := redix.Script.Lua(`return {map = {a = true, b = false, c = tostring(true), d = "0"}}`)
	fl, present, err := boolScript.Eval().Exec(pool3).GetStruct[flags]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.True(t, fl.A)
	check.Require.False(t, fl.B)
	check.Require.True(t, fl.C)
	check.Require.NotNil(t, fl.D)
	check.Require.False(t, *fl.D)

	// HGETALL returns strings; GetStruct parses numbers and booleans by field type.
	hashKey := integrationKey("struct_hash")
	t.Cleanup(func() { check.Require.NoError(t, redix.Cmd.Del(hashKey).Exec(pool3).Err()) })
	check.Require.NoError(t, redix.Cmd.HSet(hashKey, "name", "Lee", "score", "99.5", "vip", true, "admin", "0").Exec(pool3).Err())
	type hashUser struct {
		Name  string  `json:"name"`
		Score float64 `json:"score"`
		VIP   bool    `json:"vip"`
		Admin bool    `json:"admin"`
	}
	hGot, present, err := redix.Cmd.HGetAll(hashKey).Exec(pool3).GetStruct[hashUser]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, hashUser{Name: "Lee", Score: 99.5, VIP: true}, hGot)

	// A string field keeps the literal text, and invalid bools are rejected.
	type raw struct {
		VIP  string `json:"vip"`
		Name bool   `json:"name"`
	}
	_, _, err = redix.Cmd.HGetAll(hashKey).Exec(pool3).GetStruct[raw]()
	check.Require.ErrorContains(t, err, `invalid bool "Lee"`)
	type vipOnly struct {
		VIP string `json:"vip"`
	}
	vGot, _, err := redix.Cmd.HGetAll(hashKey).Exec(pool3).GetStruct[vipOnly]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "1", vGot.VIP)

	pool2 := integrationPool(t, redix.RESP2)
	_, _, err = mapScript.Eval().Exec(pool2).GetStruct[user]()
	check.Require.ErrorContains(t, err, "GetStruct requires RESP3")
	_, _, err = redix.Cmd.HGetAll(hashKey).Exec(pool2).GetStruct[hashUser]()
	check.Require.ErrorContains(t, err, "GetStruct requires RESP3")

	// Pipe.Batch preserves RESP3 protocol metadata on each BaseRes.
	pipeRes, err := redix.Pipe.Batch(redix.Cmd.HGetAll(hashKey), mapScript.Eval()).Exec(pool3)
	check.Require.NoError(t, err)
	check.Require.Equal(t, 2, len(pipeRes))
	pHash, present, err := pipeRes[0].GetStruct[hashUser]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, hashUser{Name: "Lee", Score: 99.5, VIP: true}, pHash)
	pUser, present, err := pipeRes[1].GetStruct[user]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, user{
		Name:   "Lee",
		Score:  99.5,
		Active: true,
		Items:  []string{},
		Info:   userInfo{Age: 20, Level: 10},
	}, pUser)

	pipeRes2, err := redix.Pipe.Batch(redix.Cmd.HGetAll(hashKey)).Exec(pool2)
	check.Require.NoError(t, err)
	_, _, err = pipeRes2[0].GetStruct[hashUser]()
	check.Require.ErrorContains(t, err, "GetStruct requires RESP3")

	// Tx.Batch preserves RESP3 protocol metadata on the EXEC reply.
	txRes := redix.Tx.Batch(redix.Cmd.HGetAll(hashKey), redix.Cmd.HGetAll(hashKey)).Exec(pool3)
	txUsers, present, err := txRes.GetStruct[[]hashUser]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	wantHash := hashUser{Name: "Lee", Score: 99.5, VIP: true}
	check.Require.Equal(t, []hashUser{wantHash, wantHash}, txUsers)

	_, _, err = redix.Tx.Batch(redix.Cmd.HGetAll(hashKey)).Exec(pool2).GetStruct[[]hashUser]()
	check.Require.ErrorContains(t, err, "GetStruct requires RESP3")
}
