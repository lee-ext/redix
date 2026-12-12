package test

import (
	"context"
	"strconv"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
)

func TestPubSub(t *testing.T) {
	pool := integrationPool(t, redix.RESP3)
	prefix := integrationKey("pubsub") + ":"
	channel, pattern := prefix+"direct", prefix+"events:*"
	patternChannel := prefix + "events:order"

	ctx, cancel := context.WithTimeout(t.Context(), _IntegrationTimeout)
	defer cancel()
	subConn, err := pool.GetConnWithCtx(ctx)
	check.Require.NoError(t, err)
	defer subConn.Close()
	sub, err := redix.PubSub.SubscribeWithCtx(ctx, subConn, channel)
	check.Require.NoError(t, err)
	publisher := getConn(pool)
	defer publisher.Close()
	receive := func(want redix.PubSubEvent) {
		t.Helper()
		event, err := sub.Receive()
		check.Require.NoError(t, err)
		check.Require.Equal(t, want, event)
		check.Require.Equal(t, want.PubSubKind(), event.PubSubKind())
	}
	publish := func(channel string, payload []byte, want int64) {
		t.Helper()
		publishRes := redix.Cmd.Raw("PUBLISH", channel, payload).Exec(publisher)
		count, present, err := publishRes.Get[int64]()
		check.Require.NoError(t, err)
		check.Require.True(t, present)
		check.Require.Equal(t, want, count)
	}

	receive(redix.PubSubSubscription{Action: "subscribe", Channel: channel, Count: 1})
	check.Require.NoError(t, sub.PSubscribe(pattern))
	receive(redix.PubSubSubscription{Action: "psubscribe", Channel: pattern, Count: 2})

	directPayload := []byte{0, 255}
	publish(channel, directPayload, 1)
	msg, err := sub.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, redix.PubSubMsg{Channel: channel, Data: directPayload}, msg)
	check.Require.Equal(t, "message", msg.PubSubKind())
	data, err := msg.(redix.PubSubMsg).Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, directPayload, data)

	patternPayload := []byte("created")
	publish(patternChannel, patternPayload, 1)
	msg, err = sub.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, redix.PubSubMsg{Channel: patternChannel, Pattern: pattern, Data: patternPayload}, msg)
	check.Require.Equal(t, "message", msg.PubSubKind())
	text, err := msg.(redix.PubSubMsg).Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "created", text)
	_, err = msg.(redix.PubSubMsg).Get[int64]()
	check.Require.ErrorIs(t, err, strconv.ErrSyntax)

	check.Require.NoError(t, sub.Ping("ready"))
	receive(redix.PubSubPong{Data: "ready"})
	check.Require.NoError(t, sub.Unsubscribe(channel))
	receive(redix.PubSubSubscription{Action: "unsubscribe", Channel: channel, Count: 1})
	check.Require.NoError(t, sub.PUnsubscribe(pattern))
	receive(redix.PubSubSubscription{Action: "punsubscribe", Channel: pattern, Count: 0})
	publish(channel, directPayload, 0)
	publish(patternChannel, patternPayload, 0)

	// Leave an active subscription for the pool to remove when returning the connection.
	check.Require.NoError(t, sub.Subscribe(channel))
	receive(redix.PubSubSubscription{Action: "subscribe", Channel: channel, Count: 1})
	subConn.Close()
	reused := getConn(pool)
	defer reused.Close()
	pingRes := redix.Cmd.Raw("PING").Exec(reused)
	pong, present, err := pingRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "PONG", pong)
	publish(channel, directPayload, 0)
}
