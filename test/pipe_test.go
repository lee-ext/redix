package test

import (
	"io"
	"strconv"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
)

func TestPipeReceiver(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			ctx := t.Context()
			conn, err := pool.GetConnWithCtx(ctx)
			check.Require.NoError(t, err)
			defer conn.CloseQuiet()

			key := integrationKey("pipe")
			t.Cleanup(func() {
				cleanup := getConn(pool)
				defer cleanup.CloseQuiet()
				delRes := redix.Cmd.Del(key).Exec(cleanup)
				_, _, err := delRes.Get[int64]()
				check.Require.NoError(t, err)
			})

			recv, err := redix.Pipe.Batch(
				redix.Cmd.Set(key, "Ada").NX(),
				redix.Cmd.Incr(key),
				redix.Cmd.Get(key),
				redix.Script.Lua("return 7", 0).Eval(),
			).SendWithCtx(ctx, conn)
			check.Require.NoError(t, err)
			check.Require.Equal(t, 4, recv.Remaining())

			status, present, err := recv.Receive().Get[string]()
			check.Require.NoError(t, err)
			check.Require.True(t, present)
			check.Require.Equal(t, "OK", status)
			check.Require.Equal(t, 3, recv.Remaining())

			var serverErr redix.Error
			check.Require.ErrorAs(t, recv.Receive().Err(), &serverErr)
			check.Require.Equal(t, 2, recv.Remaining())

			value, present, err := recv.Receive().Get[string]()
			check.Require.NoError(t, err)
			check.Require.True(t, present)
			check.Require.Equal(t, "Ada", value)
			number, present, err := recv.Receive().Get[int64]()
			check.Require.NoError(t, err)
			check.Require.True(t, present)
			check.Require.EqualValues(t, 7, number)
			check.Require.Zero(t, recv.Remaining())
			check.Require.ErrorIs(t, recv.Receive().Err(), io.EOF)

			recv, err = redix.Pipe.Batch(
				redix.Cmd.Set(key, "changed"),
				redix.Cmd.Raw("SUBSCRIBE", key),
			).Send(conn)
			check.Require.Nil(t, recv)
			check.Require.ErrorContains(t, err, "pipe command 2 (SUBSCRIBE)")
			getRes := redix.Cmd.Get(key).Exec(conn)
			value, present, err = getRes.Get[string]()
			check.Require.NoError(t, err)
			check.Require.True(t, present)
			check.Require.Equal(t, "Ada", value)
		})
	}
}
