//go:build redix_whitebox

package redix

import (
	"bytes"
	"context"
	"io"
	"strconv"
	"testing"
	"unsafe"

	"github.com/lee-ext/redix/test/check"
)

func TestPubSubPayloadConversions(t *testing.T) {
	msg := PubSubMsg{data: []byte(" 42 ")}
	integer, err := msg.Get[int32]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int32(42), integer)
	unsigned, err := msg.Get[uint32]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, uint32(42), unsigned)
	number, err := msg.Get[float64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, float64(42), number)
	truth, err := msg.Get[bool]()
	check.Require.NoError(t, err)
	check.Require.True(t, truth)

	text, err := msg.Get[string]()
	check.Require.NoError(t, err)
	body, err := msg.Get[[]byte]()
	check.Require.NoError(t, err)
	frame, err := msg.Get[Value]()
	check.Require.NoError(t, err)
	body[0] = 'x'
	owned, err := msg.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, " 42 ", string(owned))
	owned[0] = 'y'
	check.Require.Equal(t, " 42 ", text)
	check.Require.Equal(t, KindBulkStr, frame.Kind())
	check.Require.Equal(t, " 42 ", string(frame.raw))

	emptyValue, err := (PubSubMsg{}).Get[Value]()
	check.Require.NoError(t, err)
	data, present, err := emptyValue.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte{}, data)

	empty, err := (PubSubMsg{}).Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte{}, empty)
	_, err = (PubSubMsg{data: []byte("2147483648")}).Get[int32]()
	check.Require.ErrorIs(t, err, strconv.ErrRange)
	_, err = (PubSubMsg{data: []byte("4294967296")}).Get[uint32]()
	check.Require.ErrorIs(t, err, strconv.ErrRange)
}

func TestPubSubTake(t *testing.T) {
	const prefix = "*3\r\n+message\r\n+orders\r\n$5\r\n"
	for _, asString := range []bool{true, false} {
		raw := []byte(prefix + "hello\r\n")
		start := &raw[len(prefix)]
		event, err := decodePubSubEvent(Value{raw: raw})
		check.Require.NoError(t, err)
		msg := event.(PubSubMsg)
		if asString {
			text, err := msg.Take[string]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, "hello", text)
			check.Require.True(t, unsafe.StringData(text) == start)
		} else {
			body, err := msg.Take[[]byte]()
			check.Require.NoError(t, err)
			check.Require.True(t, &body[0] == start)
			check.Require.Equal(t, len(body), cap(body))
		}
		check.Require.Nil(t, msg.data)
		check.Require.Equal(t, "orders", msg.Channel)
		_, err = msg.Get[Value]()
		check.Require.ErrorIs(t, err, ErrResultRead)
		_, err = msg.Take[[]byte]()
		check.Require.ErrorIs(t, err, ErrResultRead)
	}

	empty := PubSubMsg{}
	body, err := empty.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte{}, body)
	_, err = empty.Get[string]()
	check.Require.ErrorIs(t, err, ErrResultRead)
}

func TestConnRejectsSubscriptionCommands(t *testing.T) {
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
			query, err := borrowTestConn(t.Context(), "tcp", "", WithProtocol(tt.protocol), dialTestConn(tt.hello+"$2\r\nok\r\n", &written))
			check.Require.NoError(t, err)
			t.Cleanup(query.CloseQuiet)
			written.Reset()

			for _, cmd := range []string{"SUBSCRIBE", "psubscribe", "SSubscribe", "unsubscribe", "PUnsubscribe", "SUNSUBSCRIBE"} {
				rawRes := Cmd.Raw(cmd, "a", "b").Exec(query)
				check.Require.ErrorIs(t, rawRes.Err(), _ErrPubSubCmd, cmd)
				check.Require.ErrorIs(t, query.Send(cmd, "a", "b"), _ErrPubSubCmd, cmd)
			}
			check.Require.NoError(t, query.Flush())
			check.Require.Equal(t, 0, len(written.String()))
			getRes := Cmd.Raw("GET", "key").Exec(query)
			value, present, err := getRes.Get[string]()
			check.Require.NoError(t, err)
			check.Require.True(t, present)
			check.Require.Equal(t, "ok", value)
			check.Require.Equal(t, "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n", written.String())
		})
	}
}

func pubSubTestConn(t *testing.T, events string, wire io.Writer) Conn {
	t.Helper()
	raw, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn(events, wire))
	check.Require.NoError(t, err)
	conn := pooledTestConn(raw)
	// These scripted replies end before the pool's unsubscribe handshake.
	t.Cleanup(func() { check.Require.NoError(t, conn.discard()) })
	return conn
}

func TestPubSubSubscribeDefaults(t *testing.T) {
	for cmd, subscribe := range map[string]func(Conn, ...string) (*PubSubReceiver, error){
		"SUBSCRIBE":  PubSub.Subscribe,
		"PSUBSCRIBE": PubSub.PSubscribe,
		"SSUBSCRIBE": PubSub.SSubscribe,
	} {
		t.Run(cmd, func(t *testing.T) {
			var wire bytes.Buffer
			conn := pubSubTestConn(t, "", &wire)

			sub, err := subscribe(conn, "orders")
			check.Require.NoError(t, err)
			check.Require.Equal(t, baseCtx(), sub.ctx)
			check.Require.Contains(t, wire.String(), "\r\n"+cmd+"\r\n")
		})
	}
}

func TestPubSubReceiveEvents(t *testing.T) {
	const events = "*3\r\n+subscribe\r\n+orders\r\n:1\r\n" +
		"*2\r\n+pong\r\n+ready\r\n" +
		"*3\r\n+message\r\n+orders\r\n$2\r\n42\r\n" +
		"*4\r\n+pmessage\r\n$0\r\n\r\n$0\r\n\r\n$2\r\n43\r\n"
	conn := pubSubTestConn(t, events, io.Discard)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sub, err := PubSub.SubscribeWithCtx(ctx, conn, "orders")
	check.Require.NoError(t, err)
	event, err := sub.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, PubSubAck{Action: "subscribe", Channel: "orders", Count: 1}, event)
	check.Require.Equal(t, "subscribe", event.PubSubKind())

	event, err = sub.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, PubSubPong{Data: "ready"}, event)
	check.Require.Equal(t, "pong", event.PubSubKind())

	event, err = sub.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, PubSubMsg{Channel: "orders", data: []byte("42")}, event)
	check.Require.Equal(t, "message", event.PubSubKind())

	event, err = sub.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, PubSubMsg{data: []byte("43")}, event)
	check.Require.Equal(t, "message", event.PubSubKind())

	number, err := event.(PubSubMsg).Get[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(43), number)

	cancel()
	_, err = sub.Receive()
	check.Require.ErrorIs(t, err, context.Canceled)
}
