package test

import (
	"context"
	"strconv"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
)

func TestPubSub(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			testPubSub(t, protocol)
		})
	}
}

func testPubSub(t *testing.T, protocol redix.Protocol) {
	pool := integrationPool(t, protocol)
	prefix := integrationKey("pubsub") + ":"
	channel, pattern := prefix+"direct", prefix+"events:*"
	patternChannel := prefix + "events:order"

	ctx, cancel := context.WithTimeout(t.Context(), _IntegrationTimeout)
	defer cancel()
	subConn, err := pool.GetConnWithCtx(ctx)
	check.Require.NoError(t, err)
	defer subConn.CloseQuiet()
	sub, err := redix.PubSub.SubscribeWithCtx(ctx, subConn, channel)
	check.Require.NoError(t, err)
	publisher := getConn(pool)
	defer publisher.CloseQuiet()
	receive := func(want redix.PubSubEvent) {
		t.Helper()
		event, err := sub.Receive()
		check.Require.NoError(t, err)
		check.Require.Equal(t, want, event)
		check.Require.Equal(t, want.PubSubKind(), event.PubSubKind())
	}
	receiveMsg := func(channel, pattern string) redix.PubSubMsg {
		t.Helper()
		event, err := sub.Receive()
		check.Require.NoError(t, err)
		msg, ok := event.(redix.PubSubMsg)
		check.Require.True(t, ok, "unexpected event %T", event)
		check.Require.Equal(t, "message", msg.PubSubKind())
		check.Require.Equal(t, channel, msg.Channel)
		check.Require.Equal(t, pattern, msg.Pattern)
		return msg
	}
	publish := func(channel string, payload []byte, want int64) {
		t.Helper()
		publishRes := redix.PubSub.Publish(channel, payload).Exec(publisher)
		count, present, err := publishRes.Get[int64]()
		check.Require.NoError(t, err)
		check.Require.True(t, present)
		check.Require.Equal(t, want, count)
	}

	receive(redix.PubSubAck{Action: "subscribe", Channel: channel, Count: 1})
	check.Require.NoError(t, sub.PSubscribe(pattern))
	receive(redix.PubSubAck{Action: "psubscribe", Channel: pattern, Count: 2})

	directPayload := []byte{0, 255}
	publish(channel, directPayload, 1)
	direct := receiveMsg(channel, "")
	data, err := direct.Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, directPayload, data)
	data[0] = 1
	snapshot, err := direct.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, string(directPayload), snapshot)

	patternPayload := []byte("created")
	publish(patternChannel, patternPayload, 1)
	matched := receiveMsg(patternChannel, pattern)
	_, err = matched.Get[int64]()
	check.Require.ErrorIs(t, err, strconv.ErrSyntax)
	text, err := matched.Take[string]()
	check.Require.NoError(t, err)
	_, err = matched.Take[string]()
	check.Require.ErrorIs(t, err, redix.ErrResultRead)

	publish(channel, []byte{}, 1)
	empty := receiveMsg(channel, "")
	body, err := empty.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte{}, body)

	// Earlier payloads must survive subsequent receives.
	check.Require.Equal(t, "created", text)
	owned, err := direct.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, directPayload, owned)
	owned[0] = 2
	check.Require.Equal(t, string(directPayload), snapshot)
	_, err = direct.Get[string]()
	check.Require.ErrorIs(t, err, redix.ErrResultRead)

	check.Require.NoError(t, sub.Ping("ready"))
	receive(redix.PubSubPong{Data: "ready"})
	check.Require.NoError(t, sub.Unsubscribe(channel))
	receive(redix.PubSubAck{Action: "unsubscribe", Channel: channel, Count: 1})
	check.Require.NoError(t, sub.PUnsubscribe(pattern))
	receive(redix.PubSubAck{Action: "punsubscribe", Channel: pattern, Count: 0})
	publish(channel, directPayload, 0)
	publish(patternChannel, patternPayload, 0)

	// Leave an active subscription for the pool to remove when returning the connection.
	check.Require.NoError(t, sub.Subscribe(channel))
	receive(redix.PubSubAck{Action: "subscribe", Channel: channel, Count: 1})
	subConn.CloseQuiet()
	reused := getConn(pool)
	defer reused.CloseQuiet()
	pingRes := redix.Cmd.Raw("PING").Exec(reused)
	pong, present, err := pingRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "PONG", pong)
	publish(channel, directPayload, 0)
	check.Require.Equal(t, "created", text)
	check.Require.Equal(t, []byte{2, 255}, owned)
}
