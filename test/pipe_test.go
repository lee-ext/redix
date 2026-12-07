package test

import (
	"io"
	"strconv"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/stretchr/testify/require"
)

func TestPipeReceiver(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			ctx := t.Context()
			conn, err := pool.GetConnWithCtx(ctx)
			require.NoError(t, err)
			defer conn.Close()

			key := integrationKey("pipe")
			t.Cleanup(func() {
				cleanup := getConn(pool)
				defer cleanup.Close()
				delRes := redix.Cmd.Del(key).Exec(cleanup)
				_, _, err := delRes.Get[int64]()
				require.NoError(t, err)
			})

			recv, err := redix.Pipe.Batch(
				redix.Cmd.Set(key, "Ada").NX(),
				redix.Cmd.Incr(key),
				redix.Cmd.Get(key),
				redix.Cmd.Eval(redix.Script.Lua(0, "return 7")),
			).SendWithCtx(ctx, conn)
			require.NoError(t, err)
			require.Equal(t, 4, recv.Remaining())

			status, present, err := recv.Receive().Get[string]()
			require.NoError(t, err)
			require.True(t, present)
			require.Equal(t, "OK", status)
			require.Equal(t, 3, recv.Remaining())

			var serverErr redix.Error
			require.ErrorAs(t, recv.Receive().Err(), &serverErr)
			require.Equal(t, 2, recv.Remaining())

			value, present, err := recv.Receive().Get[string]()
			require.NoError(t, err)
			require.True(t, present)
			require.Equal(t, "Ada", value)
			number, present, err := recv.Receive().Get[int64]()
			require.NoError(t, err)
			require.True(t, present)
			require.EqualValues(t, 7, number)
			require.Zero(t, recv.Remaining())
			require.ErrorIs(t, recv.Receive().Err(), io.EOF)

			recv, err = redix.Pipe.Batch(
				redix.Cmd.Set(key, "changed"),
				redix.Cmd.Raw("SUBSCRIBE", key),
			).Send(conn)
			require.Nil(t, recv)
			require.ErrorContains(t, err, "pipe command 2 (SUBSCRIBE)")
			getRes := redix.Cmd.Get(key).Exec(conn)
			value, present, err = getRes.Get[string]()
			require.NoError(t, err)
			require.True(t, present)
			require.Equal(t, "Ada", value)
		})
	}
}
