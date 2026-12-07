//go:build redix_whitebox

package redix

import (
	"bytes"
	"context"
	"io"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPubSubPayloadConversions(t *testing.T) {
	msg := PubSubMsg{Data: []byte(" 42 ")}
	integer, err := msg.Get[int32]()
	require.NoError(t, err)
	require.Equal(t, int32(42), integer)
	number, err := msg.Get[float64]()
	require.NoError(t, err)
	require.Equal(t, float64(42), number)
	truth, err := msg.Get[bool]()
	require.NoError(t, err)
	require.True(t, truth)

	text, err := msg.Get[string]()
	require.NoError(t, err)
	body, err := msg.Get[[]byte]()
	require.NoError(t, err)
	frame, err := msg.Get[Value]()
	require.NoError(t, err)
	body[0] = 'x'
	require.Equal(t, " 42 ", string(msg.Data))
	msg.Data[0] = 'y'
	require.Equal(t, " 42 ", text)
	require.Equal(t, "$4\r\n 42 \r\n", string(frame.raw))

	empty, err := (PubSubMsg{}).Get[[]byte]()
	require.NoError(t, err)
	require.Equal(t, []byte{}, empty)
	_, err = (PubSubMsg{Data: []byte("2147483648")}).Get[int32]()
	require.ErrorIs(t, err, strconv.ErrRange)
}

func TestQueryConnRejectsSubscriptionCommands(t *testing.T) {
	for _, tt := range []struct {
		name     string
		protocol Protocol
		hello    string
	}{
		{name: "RESP2", protocol: RESP2},
		{name: "RESP3", protocol: RESP3, hello: "%1\r\n+proto\r\n:3\r\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var written bytes.Buffer
			query, err := DialCtx(t.Context(), "tcp", "", DialProtocol(tt.protocol), dialTestConn(tt.hello+"$2\r\nok\r\n", &written))
			require.NoError(t, err)
			t.Cleanup(query.Close)
			written.Reset()

			for _, cmd := range []string{"SUBSCRIBE", "psubscribe", "SSubscribe", "unsubscribe", "PUnsubscribe", "SUNSUBSCRIBE"} {
				rawRes := Cmd.Raw(cmd, "a", "b").Exec(query)
				require.ErrorIs(t, rawRes.Err(), errPubSubCmd, cmd)
				require.ErrorIs(t, query.Send(cmd, "a", "b"), errPubSubCmd, cmd)
			}
			require.NoError(t, query.Flush())
			require.Empty(t, written.String())
			getRes := Cmd.Raw("GET", "key").Exec(query)
			value, present, err := getRes.Get[string]()
			require.NoError(t, err)
			require.True(t, present)
			require.Equal(t, "ok", value)
			require.Equal(t, "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n", written.String())
		})
	}
}

func TestPubSubSubscribeDefaults(t *testing.T) {
	for cmd, subscribe := range map[string]func(Conn, ...string) (*PubSubReceiver, error){
		"SUBSCRIBE":  PubSub.Subscribe,
		"PSUBSCRIBE": PubSub.PSubscribe,
		"SSUBSCRIBE": PubSub.SSubscribe,
	} {
		t.Run(cmd, func(t *testing.T) {
			var wire bytes.Buffer
			conn, err := Dial("tcp", "", DialProtocol(RESP2), dialTestConn("", &wire))
			require.NoError(t, err)
			defer conn.Close()

			sub, err := subscribe(conn, "orders")
			require.NoError(t, err)
			require.Equal(t, baseCtx(), sub.ctx)
			require.Contains(t, wire.String(), "\r\n"+cmd+"\r\n")
		})
	}
}

func TestPubSubReceiveEvents(t *testing.T) {
	const events = "*3\r\n+subscribe\r\n+orders\r\n:1\r\n" +
		"*2\r\n+pong\r\n+ready\r\n" +
		"*3\r\n+message\r\n+orders\r\n$2\r\n42\r\n" +
		"*4\r\n+pmessage\r\n$0\r\n\r\n$0\r\n\r\n$2\r\n43\r\n"
	conn, err := dial("tcp", "", DialProtocol(RESP2), dialTestConn(events, io.Discard))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	handle := Conn{conn: conn}
	defer handle.Close()
	sub, err := PubSub.SubscribeWithCtx(ctx, handle, "orders")
	require.NoError(t, err)
	event, err := sub.Receive()
	require.NoError(t, err)
	require.Equal(t, Subscribe{Action: "subscribe", Channel: "orders", Count: 1}, event)
	require.Equal(t, "subscribe", event.PubSubKind())

	event, err = sub.Receive()
	require.NoError(t, err)
	require.Equal(t, PubSubPong{Data: "ready"}, event)
	require.Equal(t, "pong", event.PubSubKind())

	event, err = sub.Receive()
	require.NoError(t, err)
	require.Equal(t, PubSubMsg{Channel: "orders", Data: []byte("42")}, event)
	require.Equal(t, "message", event.PubSubKind())

	event, err = sub.Receive()
	require.NoError(t, err)
	require.Equal(t, PubSubMsg{Data: []byte("43")}, event)
	require.Equal(t, "message", event.PubSubKind())

	number, err := event.(PubSubMsg).Get[int64]()
	require.NoError(t, err)
	require.Equal(t, int64(43), number)

	cancel()
	_, err = sub.Receive()
	require.ErrorIs(t, err, context.Canceled)
}
