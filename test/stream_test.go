package test

import (
	"context"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/stretchr/testify/require"
)

func TestStream(t *testing.T) {
	pool := integrationPool(t, redix.RESP3)
	key := integrationKey("stream")
	t.Cleanup(func() {
		conn := getConn(pool)
		defer conn.Close()
		delRes := redix.Cmd.Raw("DEL", key).Exec(conn)
		require.NoError(t, delRes.Err())
	})
	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	stream, err := pool.GetConnWithCtx(ctx)
	require.NoError(t, err)
	defer stream.Close()

	const group = "workers"
	require.NoError(t, redix.Stream.CreateGroupWithCtx(ctx, stream, key, group, "0", true))
	id, err := redix.Stream.AddWithCtx(ctx, stream, key, "*", "user_id", int64(42), "payload", []byte{0, 255})
	require.NoError(t, err)
	require.NotEmpty(t, id)

	msgs, err := redix.Stream.RangeWithCtx(ctx, stream, key, "-", "+", 1)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, id, msgs[0].ID)
	userID, present, err := msgs[0].GetField[int64]("user_id")
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 42, userID)
	payload, present, err := msgs[0].GetField[[]byte]("payload")
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, []byte{0, 255}, payload)

	query := getConn(pool)
	defer query.Close()
	xRangeRes := redix.Cmd.XRange(key, "-", "+").Exec(query)
	byID, err := xRangeRes.GetMap[string, redix.Value]()
	require.NoError(t, err)
	require.Equal(t, redix.KindArray, byID[id].Kind())
	xInfoRes := redix.Cmd.XInfo("STREAM", key).Exec(query)
	metadata, err := xInfoRes.MGetT2[string, redix.Value]()
	require.NoError(t, err)
	require.NotEmpty(t, metadata)

	batches, err := redix.Stream.ReadWithCtx(ctx, stream, 1, 0, redix.StreamCursor{Key: key, ID: "0"}).Receive()
	require.NoError(t, err)
	require.Equal(t, []redix.StreamBatch{{Name: key, Msgs: msgs}}, batches)

	batches, err = redix.Stream.ReadGroupWithCtx(ctx, stream, group, "worker-1", 1, 0,
		redix.StreamCursor{Key: key, ID: ">"}).Receive()
	require.NoError(t, err)
	require.Equal(t, []redix.StreamBatch{{Name: key, Msgs: msgs}}, batches)
	count, err := redix.Stream.AckWithCtx(ctx, stream, key, group, id)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	count, err = redix.Stream.AckWithCtx(ctx, stream, key, group, id)
	require.NoError(t, err)
	require.Zero(t, count)

	tail := redix.Stream.ReadWithCtx(ctx, stream, 1, 0, redix.StreamCursor{Key: key, ID: "$"})
	batches, err = tail.Receive()
	require.NoError(t, err)
	require.Empty(t, batches)

	xAddRes := redix.Cmd.XAdd(key, "*", "user_id", 43).ExecWithCtx(ctx, stream)
	next, present, err := xAddRes.Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	batches, err = tail.Receive()
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Len(t, batches[0].Msgs, 1)
	require.Equal(t, next, batches[0].Msgs[0].ID)
}
