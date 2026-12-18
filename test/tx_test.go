package test

import (
	"context"
	"strconv"
	"sync"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
)

func TestTxBatch(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			cmd := redix.Cmd
			key := integrationKey("tx")
			t.Cleanup(func() { check.Require.NoError(t, cmd.Del(key, key+":other").Exec(pool).Err()) })

			empty, committed, err := redix.Tx.Batch().Exec(pool).Get[redix.Value]()
			check.Require.NoError(t, err)
			check.Require.True(t, committed)
			check.Require.Equal(t, redix.KindArray, empty.Kind())
			check.Require.Zero(t, empty.Len())
			incr := cmd.Incr(key)
			tx := redix.Tx.Batch(&incr, cmd.Expire(key, 60))
			incr = cmd.Incr(key + ":other")
			first := tx.Exec(pool)
			check.Require.NoError(t, first.Err())
			check.Require.Equal(t, 1, pool.IdleCount())
			second := tx.ExecWithCtx(t.Context(), pool)
			for i, res := range []redix.BaseRes{first, second} {
				values, present, err := res.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{int64(i + 1), 1}, values)
				check.Require.Equal(t, []bool{true, true}, present)
			}

			// A queue error aborts the whole transaction and identifies the bad command.
			bad := redix.Tx.Batch(cmd.Incr(key), cmd.Raw("GET"), cmd.Del(key)).Exec(pool)
			check.Require.ErrorContains(t, bad.Err(), "tx command 2")
			var serverErr redix.Error
			check.Require.ErrorAs(t, bad.Err(), &serverErr)
			get := cmd.Get(key).Exec(pool)
			n, _, err := get.Get[int64]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, int64(2), n)

			// A runtime error stays in its EXEC array position. Later commands run.
			mixed := redix.Tx.Batch(cmd.LPush(key, "x"), cmd.Incr(key), cmd.Get(key+":absent")).Exec(pool)
			check.Require.NoError(t, mixed.Err())
			_, _, err = mixed.MGet[int64]()
			check.Require.ErrorContains(t, err, "WRONGTYPE")
			replies, found, err := mixed.MGet[redix.Value]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, []bool{true, true, false}, found)
			_, _, err = replies[0].Get[string]()
			check.Require.ErrorAs(t, err, &serverErr)
			n, _, err = replies[1].Get[int64]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, int64(3), n)

			conn, err := pool.GetConn()
			check.Require.NoError(t, err)
			defer conn.CloseQuiet()
			check.Require.NoError(t, redix.Tx.Watch(key).Exec(conn).Err())
			check.Require.NoError(t, cmd.Set(key, "42").Exec(pool).Err())
			_, committed, err = tx.Exec(conn).Get[redix.Value]()
			check.Require.NoError(t, err)
			check.Require.False(t, committed)
			values, _, err := tx.Exec(conn).MGet[int64]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, []int64{43, 1}, values)

			// A batch must leave a caller's existing transaction untouched.
			check.Require.NoError(t, redix.Tx.Multi().Exec(conn).Err())
			check.Require.NoError(t, cmd.Incr(key).Exec(conn).Err())
			check.Require.Error(t, tx.Exec(conn).Err())
			check.Require.NoError(t, redix.Tx.Discard().Exec(conn).Err())
			check.Require.NoError(t, cmd.Get(key).Send(conn))
			check.Require.Error(t, tx.Exec(conn).Err())
			check.Require.NoError(t, conn.Flush())
			n, _, err = conn.Receive().Get[int64]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, int64(43), n)
		})
	}
}

func TestTxBatchConcurrent(t *testing.T) {
	pool := integrationPool(t, redix.RESP3)
	key := integrationKey("tx")
	t.Cleanup(func() { check.Require.NoError(t, redix.Cmd.Del(key).Exec(pool).Err()) })
	tx := redix.Tx.Batch(redix.Cmd.Incr(key), redix.Cmd.Incr(key))
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			values, _, err := tx.ExecWithCtx(t.Context(), pool).MGet[int64]()
			if err != nil || len(values) != 2 || values[1] != values[0]+1 {
				t.Errorf("EXEC returned %v, %v", values, err)
			}
		})
	}
	wg.Wait()
	check.Require.Equal(t, pool.ActiveCount(), pool.IdleCount())
}

func TestTxBatchValidation(t *testing.T) {
	// No invalid batch should reach the pool, even if the last command fails.
	pool := &redix.Pool{}
	var nilCmd *redix.CmdGet
	var nilScript *redix.LuaScript
	for _, cmd := range []redix.PipeCmd{
		nil, nilCmd, redix.Cmd.Raw(""), redix.Cmd.Raw("mUlTi"), redix.Tx.Exec(),
		redix.Tx.Watch("key"), redix.Tx.Unwatch(), redix.Tx.Discard(),
		redix.Cmd.Raw("SELECT", 1), redix.Cmd.Raw("SUBSCRIBE", "ch"), nilScript.Eval(), nilScript.EvalSHA(),
	} {
		result := redix.Tx.Batch(redix.Cmd.Ping(), cmd).Exec(pool)
		check.Require.ErrorContains(t, result.Err(), "tx command 2")
	}
	sub := []byte("GETNAME")
	client := redix.Tx.Batch(redix.Cmd.Raw("CLIENT", sub))
	copy(sub, "SETNAME")
	check.Require.ErrorContains(t, client.Exec(pool).Err(), "session command")
	tx := redix.Tx.Batch(redix.Cmd.Ping())
	check.Require.Error(t, tx.Exec(nil).Err())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check.Require.ErrorIs(t, tx.ExecWithCtx(ctx, pool).Err(), context.Canceled)
}
