package test

import (
	"context"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
)

func TestStream(t *testing.T) {
	pool := integrationPool(t, redix.RESP3)
	key := integrationKey("stream")
	t.Cleanup(func() {
		conn := getConn(pool)
		defer conn.CloseQuiet()
		delRes := redix.Cmd.Raw("DEL", key).Exec(conn)
		check.Require.NoError(t, delRes.Err())
	})
	ctx, cancel := context.WithTimeout(t.Context(), _IntegrationTimeout)
	defer cancel()
	stream, err := pool.GetConnWithCtx(ctx)
	check.Require.NoError(t, err)
	defer stream.CloseQuiet()

	const group = "workers"
	check.Require.NoError(t, redix.Cmd.XGroup("CREATE", key, group, "0", "MKSTREAM").ExecWithCtx(ctx, stream).Err())
	id, _, err := redix.Cmd.XAdd(key, "*", "user_id", int64(42), "payload", []byte{0, 255}).ExecWithCtx(ctx, stream).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, len(id) > 0)

	msgs, err := redix.Cmd.XRange(key, "-", "+", "COUNT", 1).ExecWithCtx(ctx, stream).Msgs()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 1, len(msgs))
	check.Require.Equal(t, id, msgs[0].ID)
	userID, present, err := msgs[0].GetField[int64]("user_id")
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.EqualValues(t, 42, userID)
	payload, present, err := msgs[0].GetField[[]byte]("payload")
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte{0, 255}, payload)

	query := getConn(pool)
	defer query.CloseQuiet()
	xRangeRes := redix.Cmd.XRange(key, "-", "+").Exec(query)
	byID, err := xRangeRes.GetMap[string, redix.Value]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, redix.KindArray, byID[id].Kind())
	xInfoRes := redix.Cmd.XInfo("STREAM", key).Exec(query)
	metadata, _, err := xInfoRes.MGetT2[string, redix.Value]()
	check.Require.NoError(t, err)
	check.Require.True(t, len(metadata) > 0)

	batches, err := redix.Stream.ReadWithCtx(ctx, stream, 1, 0, redix.StreamCursor{Key: key, ID: "0"}).Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []redix.StreamBatch{{Key: key, Msgs: msgs}}, batches)

	groupReader := redix.Stream.ReadGroupWithCtx(ctx, stream, group, "worker-1", 1, 0,
		redix.StreamCursor{Key: key, ID: ">"})
	batches, err = groupReader.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []redix.StreamBatch{{Key: key, Msgs: msgs}}, batches)
	check.Require.Equal(t, []string{id}, batches[0].IDs())
	count, _, err := groupReader.Ack(batches[0]).ExecWithCtx(ctx, stream).Get[int64]()
	check.Require.NoError(t, err)
	check.Require.EqualValues(t, 1, count)
	count, _, err = redix.Cmd.XAck(key, group, id).ExecWithCtx(ctx, stream).Get[int64]()
	check.Require.NoError(t, err)
	check.Require.Zero(t, count)

	tail := redix.Stream.ReadWithCtx(ctx, stream, 1, 0, redix.StreamCursor{Key: key, ID: "$"})
	batches, err = tail.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 0, len(batches))

	xAddRes := redix.Cmd.XAdd(key, "*", "user_id", 43).ExecWithCtx(ctx, stream)
	next, present, err := xAddRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	batches, err = tail.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 1, len(batches))
	check.Require.Equal(t, 1, len(batches[0].Msgs))
	check.Require.Equal(t, next, batches[0].Msgs[0].ID)
}
