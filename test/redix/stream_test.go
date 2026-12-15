//go:build redix_whitebox

package redix

import (
	"context"
	"testing"
	"time"

	"github.com/lee-ext/redix/test/check"
)

func TestStreamMsgFields(t *testing.T) {
	fields := []any{"field", []byte("value"), []byte("field"), []byte{}, []byte{0, 255}, nil}
	reply := []any{"stream", []any{[]any{"1-0", fields}}}
	stream, err := decodeStreamBatch(testData(reply))
	check.Require.NoError(t, err)
	check.Require.Equal(t, []StreamMsg{{
		ID: "1-0",
		Fields: []T2[string, []byte]{
			{V0: "field", V1: []byte("value")},
			{V0: "field", V1: []byte{}},
			{V0: "\x00\xff"},
		},
	}}, stream.Msgs)

	fields[1] = []any{int64(1)}
	_, err = decodeStreamBatch(testData(reply))
	check.Require.ErrorContains(t, err, "redix: stream message field 0 value")
}

func TestStreamGetField(t *testing.T) {
	msg := StreamMsg{Fields: []T2[string, []byte]{
		{V0: "user_id", V1: []byte("42")},
		{V0: "user_id", V1: []byte("99")},
		{V0: "empty", V1: []byte{}},
		{V0: "null"},
		{V0: "name", V1: []byte("Lee")},
	}}

	id, present, err := msg.GetField[int64]("user_id")
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.EqualValues(t, 42, id)

	empty, present, err := msg.GetField[[]byte]("empty")
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte{}, empty)

	for _, name := range []string{"missing", "null"} {
		value, present, err := msg.GetField[string](name)
		check.Require.NoError(t, err)
		check.Require.False(t, present)
		check.Require.Equal(t, 0, len(value))
	}

	id, present, err = msg.GetField[int64]("name")
	check.Require.ErrorContains(t, err, `stream field "name"`)
	check.Require.False(t, present)
	check.Require.Zero(t, id)
}

func TestRESP3StreamReply(t *testing.T) {
	connection, err := DialDefaultServer(WithProtocol(RESP3), WithReadTimeout(3*time.Second))
	check.Require.NoError(t, err)
	t.Cleanup(func() { check.Require.NoError(t, connection.Close()) })

	const key = "resp3:stream:reply"
	t.Cleanup(func() {
		_, err := connection.Do("DEL", key)
		check.Require.NoError(t, err)
	})
	stream := pooledTestConn(connection)
	check.Require.NoError(t, Cmd.XAdd(key, "1-0", "field", "value").ExecWithCtx(t.Context(), stream).Err())
	batches, err := Stream.ReadWithCtx(t.Context(), stream, 0, 0, StreamCursor{Key: key, ID: "0"}).Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []StreamBatch{{Key: key, Msgs: []StreamMsg{{
		ID:     "1-0",
		Fields: []T2[string, []byte]{{V0: "field", V1: []byte("value")}},
	}}}}, batches)
}

func TestStreamManagement(t *testing.T) {
	serverVersion, err := redisServerVersion()
	check.Require.NoError(t, err)
	supportsAutoClaim := serverVersion.major > 6 || serverVersion.major == 6 && serverVersion.minor >= 2
	for _, protocol := range []struct {
		name    string
		version Protocol
	}{{"RESP2", RESP2}, {"RESP3", RESP3}} {
		t.Run(protocol.name, func(t *testing.T) {
			raw, err := DialDefaultServer(WithProtocol(protocol.version), WithReadTimeout(3*time.Second))
			check.Require.NoError(t, err)
			t.Cleanup(func() { check.Require.NoError(t, raw.Close()) })
			stream := pooledTestConn(raw)
			const key, group = "test:stream:management", "workers"
			t.Cleanup(func() {
				_, err := raw.Do("DEL", key)
				check.Require.NoError(t, err)
			})
			check.Require.NoError(t, Cmd.XGroup("CREATE", key, group, "0", "MKSTREAM").Exec(stream).Err())
			info, err := Cmd.XInfo("STREAM", key).Exec(stream).StreamInfo()
			check.Require.NoError(t, err)
			check.Require.Nil(t, info.FirstEntry)
			check.Require.Nil(t, info.LastEntry)
			pending, err := Cmd.XPending(key, group).Exec(stream).Summary()
			check.Require.NoError(t, err)
			check.Require.Equal(t, StreamPending{}, pending)

			check.Require.NoError(t, Cmd.XAdd(key, "1-0", "item", "first").Exec(stream).Err())
			check.Require.NoError(t, Cmd.XAdd(key, "2-0", "item", "second").Exec(stream).Err())
			_, err = Stream.ReadGroup(stream, group, "worker-1", 0, 0, StreamCursor{Key: key, ID: ">"}).Receive()
			check.Require.NoError(t, err)

			pending, err = Cmd.XPending(key, group).Exec(stream).Summary()
			check.Require.NoError(t, err)
			check.Require.Equal(t, StreamPending{
				Count: 2, MinID: "1-0", MaxID: "2-0",
				Consumers: []T2[string, int64]{{V0: "worker-1", V1: 2}},
			}, pending)
			entries, err := Cmd.XPending(key, group, "-", "+", 10, "worker-1").Exec(stream).Entries()
			check.Require.NoError(t, err)
			check.Require.Equal(t, 2, len(entries))
			check.Require.Equal(t, "1-0", entries[0].ID)
			check.Require.Equal(t, "worker-1", entries[0].Consumer)
			check.Require.True(t, entries[0].Idle >= int64(0), "expected a value at least zero")
			check.Require.EqualValues(t, 1, entries[0].Deliveries)
			if supportsAutoClaim {
				entries, err = Cmd.XPending(key, group, "IDLE", time.Hour.Milliseconds(), "-", "+", 10).Exec(stream).Entries()
				check.Require.NoError(t, err)
				check.Require.Equal(t, 0, len(entries))
			}

			info, err = Cmd.XInfo("STREAM", key).Exec(stream).StreamInfo()
			check.Require.NoError(t, err)
			check.Require.EqualValues(t, 2, info.Length)
			check.Require.True(t, info.RadixTreeKeys > 0, "expected a positive value")
			check.Require.True(t, info.RadixTreeNodes > 0, "expected a positive value")
			check.Require.Equal(t, "2-0", info.LastGeneratedID)
			check.Require.EqualValues(t, 1, info.Groups)
			check.Require.NotNil(t, info.FirstEntry)
			check.Require.NotNil(t, info.LastEntry)
			check.Require.Equal(t, "1-0", info.FirstEntry.ID)
			check.Require.Equal(t, "2-0", info.LastEntry.ID)
			groups, err := Cmd.XInfo("GROUPS", key).Exec(stream).Groups()
			check.Require.NoError(t, err)
			check.Require.Equal(t, 1, len(groups))
			check.Require.Equal(t, group, groups[0].Name)
			check.Require.EqualValues(t, 2, groups[0].Pending)
			check.Require.Equal(t, "2-0", groups[0].LastDeliveredID)
			consumers, err := Cmd.XInfo("CONSUMERS", key, group).Exec(stream).Consumers()
			check.Require.NoError(t, err)
			check.Require.Equal(t, 1, len(consumers))
			check.Require.Equal(t, "worker-1", consumers[0].Name)
			check.Require.EqualValues(t, 2, consumers[0].Pending)

			if !supportsAutoClaim {
				return
			}
			claimed, err := Cmd.XAutoClaim(key, group, "worker-2", 0, "0-0", "COUNT", 1).Exec(stream).AutoClaim()
			check.Require.NoError(t, err)
			check.Require.Equal(t, "2-0", claimed.NextID)
			check.Require.Equal(t, []StreamMsg{*info.FirstEntry}, claimed.Entries)
			ids, err := Cmd.XAutoClaim(key, group, "worker-2", 0, claimed.NextID, "JUSTID").Exec(stream).AutoClaimIDs()
			check.Require.NoError(t, err)
			check.Require.Equal(t, "0-0", ids.NextID)
			check.Require.Equal(t, []string{"2-0"}, ids.Entries)
			entries, err = Cmd.XPending(key, group, "-", "+", 10, "worker-2").Exec(stream).Entries()
			check.Require.NoError(t, err)
			check.Require.Equal(t, 2, len(entries))
			check.Require.EqualValues(t, 2, entries[0].Deliveries)
			check.Require.EqualValues(t, 1, entries[1].Deliveries)

			_, err = raw.Do("XDEL", key, "2-0")
			check.Require.NoError(t, err)
			ids, err = Cmd.XAutoClaim(key, group, "worker-2", 0, "2-0", "COUNT", 1, "JUSTID").Exec(stream).AutoClaimIDs()
			check.Require.NoError(t, err)
			if serverVersion.major < 7 {
				// Redis 6.2 JUSTID can return an ID whose stream entry was deleted.
				check.Require.Equal(t, []string{"2-0"}, ids.Entries)
				check.Require.Nil(t, ids.DeletedIDs)
				return
			}
			check.Require.Equal(t, 0, len(ids.Entries))
			check.Require.Equal(t, []string{"2-0"}, ids.DeletedIDs)
		})
	}
}

func TestStreamReceiver(t *testing.T) {
	admin, err := DialDefaultServer()
	check.Require.NoError(t, err)
	t.Cleanup((pooledTestConn(admin)).CloseQuiet)

	addr, err := DefaultServerAddr()
	check.Require.NoError(t, err)
	raw, err := dial("tcp", addr, defaultServerOptions()...)
	check.Require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	stream := pooledTestConn(raw)
	defer stream.Close()
	const key = "stream-api-test"
	t.Cleanup(func() {
		_, err := admin.Do("DEL", key)
		check.Require.NoError(t, err)
	})

	err = Cmd.XAdd(key, "*", "field").ExecWithCtx(ctx, stream).Err()
	var serverErr Error
	check.Require.ErrorAs(t, err, &serverErr)

	id, _, err := Cmd.XAdd(key, "*", []byte("field"), []byte{0, 255}).ExecWithCtx(ctx, stream).Get[string]()
	check.Require.NoError(t, err)
	want := []StreamMsg{{ID: id, Fields: []T2[string, []byte]{
		{V0: "field", V1: []byte{0, 255}},
	}}}
	msgs, err := Cmd.XRange(key, "-", "+", "COUNT", 1).ExecWithCtx(ctx, stream).Msgs()
	check.Require.NoError(t, err)
	check.Require.Equal(t, want, msgs)

	cursors := []StreamCursor{{Key: key, ID: "0"}}
	reader := Stream.ReadWithCtx(ctx, stream, 0, 0, cursors...)
	batches, err := reader.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []StreamBatch{{Key: key, Msgs: want}}, batches)
	check.Require.Equal(t, "0", cursors[0].ID)

	reader.SetBlock(20 * time.Millisecond)
	batches, err = reader.Receive()
	check.Require.NoError(t, err)
	check.Require.Nil(t, batches)

	// Redis returns a null field list when reading a deleted pending entry.
	check.Require.NoError(t, Cmd.XGroup("CREATE", key, "workers", "0").ExecWithCtx(ctx, stream).Err())
	_, err = Stream.ReadGroupWithCtx(ctx, stream, "workers", "worker-1", 0, 0,
		StreamCursor{Key: key, ID: ">"}).Receive()
	check.Require.NoError(t, err)
	_, err = admin.Do("XDEL", key, id)
	check.Require.NoError(t, err)
	batches, err = Stream.ReadGroupWithCtx(ctx, stream, "workers", "worker-1", 0, 0,
		StreamCursor{Key: key, ID: "0"}).Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []StreamBatch{{Key: key, Msgs: []StreamMsg{{ID: id}}}}, batches)

	cancel()
	_, err = Stream.ReadWithCtx(ctx, stream, 0, 0, StreamCursor{Key: key, ID: "0"}).Receive()
	check.Require.ErrorIs(t, err, context.Canceled)
}
