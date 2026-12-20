// Copyright 2012 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package redix

import (
	"context"
	"encoding/json/v2"
	"fmt"
)

// PubSubAPI starts subscriptions on a dedicated connection.
type PubSubAPI struct{}

// PubSub starts subscriptions on a dedicated connection.
var PubSub PubSubAPI

// PubSubReceiver receives events on the connection borrowed by the caller.
// Use one reader and one writer. Close the original Conn after both stop.
type PubSubReceiver struct {
	conn Conn
}

// Subscribe subscribes to channels and returns their receiver.
func (api PubSubAPI) Subscribe(conn Conn, channels ...string) (*PubSubReceiver, error) {
	return api.SubscribeWithCtx(baseCtx(), conn, channels...)
}

// SubscribeWithCtx subscribes to channels using ctx for the subscribe handshake.
func (PubSubAPI) SubscribeWithCtx(ctx context.Context, conn Conn, channels ...string) (*PubSubReceiver, error) {
	return openPubSub(ctx, conn, "SUBSCRIBE", channels)
}

// PSubscribe subscribes to patterns and returns their receiver.
func (api PubSubAPI) PSubscribe(conn Conn, patterns ...string) (*PubSubReceiver, error) {
	return api.PSubscribeWithCtx(baseCtx(), conn, patterns...)
}

// PSubscribeWithCtx subscribes to patterns using ctx for the subscribe handshake.
func (PubSubAPI) PSubscribeWithCtx(ctx context.Context, conn Conn, patterns ...string) (*PubSubReceiver, error) {
	return openPubSub(ctx, conn, "PSUBSCRIBE", patterns)
}

// SSubscribe subscribes to shard channels and returns their receiver.
func (api PubSubAPI) SSubscribe(conn Conn, channels ...string) (*PubSubReceiver, error) {
	return api.SSubscribeWithCtx(baseCtx(), conn, channels...)
}

// SSubscribeWithCtx subscribes to shard channels using ctx for the subscribe handshake.
func (PubSubAPI) SSubscribeWithCtx(ctx context.Context, conn Conn, channels ...string) (*PubSubReceiver, error) {
	return openPubSub(ctx, conn, "SSUBSCRIBE", channels)
}

func openPubSub(ctx context.Context, conn Conn, cmd string, channels []string) (*PubSubReceiver, error) {
	if ctx == nil {
		ctx = baseCtx()
	}
	p := &PubSubReceiver{conn: conn}
	if err := p.send(ctx, cmd, channels); err != nil {
		return nil, err
	}
	return p, nil
}

// PubSubEvent is a published message, subscription confirmation, or ping reply.
// PubSubKind returns the event kind.
type PubSubEvent interface {
	PubSubKind() string
}

// PubSubMsg is a published message. Pattern is empty for a direct subscription.
// The payload remains valid after subsequent receives and connection close.
type PubSubMsg struct {
	Channel string
	Pattern string
	data    []byte
	taken   bool
}

// PubSubKind returns "message".
func (PubSubMsg) PubSubKind() string { return "message" }

// Get decodes the payload without consuming it. Strings, byte slices and
// Values are independent copies. Get returns ErrResultRead after Take.
// Concurrent use is safe.
func (m PubSubMsg) Get[T RedisType]() (T, error) {
	if m.taken {
		return *new(T), ErrResultRead
	}
	return convertPayload[T](m.data)
}

// GetJSON decodes the JSON payload into T using encoding/json/v2 without
// consuming the message. GetJSON returns ErrResultRead after Take.
// Concurrent use is safe.
func (m PubSubMsg) GetJSON[T any](options ...json.Options) (T, error) {
	var result T
	if m.taken {
		return result, ErrResultRead
	}
	if err := json.Unmarshal(m.data, &result, options...); err != nil {
		return *new(T), fmt.Errorf("redix: decode JSON: %w", err)
	}
	return result, nil
}

// Take consumes the payload and transfers it as a string or writable byte
// slice without copying. Stop using all other copies of the message first.
// Later Get and Take calls on this message return ErrResultRead.
// Concurrent use is unsafe.
func (m *PubSubMsg) Take[T OwnedType]() (T, error) {
	if m == nil || m.taken {
		return *new(T), ErrResultRead
	}
	payload := m.data
	m.data, m.taken = nil, true
	if len(payload) == 0 {
		payload = []byte{}
	}
	v := bulkValue(payload)
	result, _, err := v.Take[T]()
	return result, err
}

// PubSubAck reports a subscription change and the remaining subscription count.
// Channel holds the channel or pattern, or is empty for a null channel reply.
type PubSubAck struct {
	Action  string
	Channel string
	Count   int
}

// PubSubKind returns the subscription action.
func (s PubSubAck) PubSubKind() string { return s.Action }

// PubSubPong is a response to Ping.
type PubSubPong struct{ Data string }

// PubSubKind returns "pong".
func (PubSubPong) PubSubKind() string { return "pong" }

// Subscribe requests subscriptions to channels. Read acknowledgments with Receive.
func (p *PubSubReceiver) Subscribe(channels ...string) error {
	return p.send(baseCtx(), "SUBSCRIBE", channels)
}

// PSubscribe requests subscriptions to patterns. Read acknowledgments with Receive.
func (p *PubSubReceiver) PSubscribe(patterns ...string) error {
	return p.send(baseCtx(), "PSUBSCRIBE", patterns)
}

// SSubscribe requests subscriptions to shard channels. Read acknowledgments with Receive.
// In a cluster, each call requires channels in one slot. Subscribe before other
// operations to bind the connection to the node serving that slot.
func (p *PubSubReceiver) SSubscribe(channels ...string) error {
	return p.send(baseCtx(), "SSUBSCRIBE", channels)
}

// Unsubscribe removes the selected channel subscriptions, or all if none are specified.
func (p *PubSubReceiver) Unsubscribe(channels ...string) error {
	return p.send(baseCtx(), "UNSUBSCRIBE", channels)
}

// PUnsubscribe removes the selected pattern subscriptions, or all if none are specified.
func (p *PubSubReceiver) PUnsubscribe(patterns ...string) error {
	return p.send(baseCtx(), "PUNSUBSCRIBE", patterns)
}

// SUnsubscribe removes the selected shard subscriptions, or all if none are specified.
func (p *PubSubReceiver) SUnsubscribe(channels ...string) error {
	return p.send(baseCtx(), "SUNSUBSCRIBE", channels)
}

// Ping sends a ping while subscribed. Read the PubSubPong with Receive.
func (p *PubSubReceiver) Ping(data string) error {
	return p.send(baseCtx(), "PING", []string{data})
}

func (p *PubSubReceiver) send(ctx context.Context, cmd string, channels []string) error {
	if p.conn == nil {
		return ErrNoConn
	}
	if err := p.conn.sendWithCtx(ctx, _Command{cmd: cmd, words: channels, info: lookupCmdInfo(cmd)}); err != nil {
		return err
	}
	if err := p.conn.flushWithCtx(ctx); err != nil {
		// The command may still be buffered. Drop the connection instead of
		// returning it to the pool with a pending subscription change.
		p.conn.abort(err)
		return err
	}
	return nil
}

// Receive reads the next event using the connection's read timeout.
func (p *PubSubReceiver) Receive() (PubSubEvent, error) {
	return p.ReceiveWithCtx(baseCtx())
}

// ReceiveWithCtx reads the next event with cancellation and deadline support.
func (p *PubSubReceiver) ReceiveWithCtx(ctx context.Context) (PubSubEvent, error) {
	if p.conn == nil {
		return nil, ErrNoConn
	}
	if ctx == nil {
		ctx = baseCtx()
	}
	reply, err := p.conn.receiveWithCtx(ctx)
	if err != nil {
		return nil, err
	}
	return decodePubSubEvent(reply)
}

func decodePubSubEvent(reply Value) (PubSubEvent, error) {
	var fields _ArrayView
	var err error
	switch reply.Kind() {
	case KindPush:
		fields, err = reply.indexItems(KindPush)
	case KindSimpleStr, KindBulkStr:
		// RESP3 PING replies as a regular string on a subscribed connection.
		data, err := reply.toString()
		return PubSubPong{Data: data}, err
	default:
		fields, err = reply.asArray()
	}
	if err != nil {
		return nil, err
	}
	kind, err := pubSubField[string](fields, 0)
	if err != nil {
		return nil, err
	}
	switch kind {
	case "message", "smessage", "pmessage":
		var msg PubSubMsg
		channelIndex := 1
		if kind == "pmessage" {
			msg.Pattern, err = pubSubField[string](fields, 1)
			if err != nil {
				return nil, err
			}
			channelIndex++
		}
		msg.Channel, err = pubSubField[string](fields, channelIndex)
		if err != nil {
			return nil, err
		}
		field, ok := fields.Get(channelIndex + 1)
		if !ok {
			return nil, fmt.Errorf("redix: missing pubsub field %d", channelIndex+1)
		}
		// The reply owns its bytes. Keep the payload alive without copying it.
		msg.data, err = field.toBytesView()
		if err != nil && err != _ErrNil {
			return nil, err
		}
		return msg, nil
	case "subscribe", "psubscribe", "ssubscribe", "unsubscribe", "punsubscribe", "sunsubscribe":
		channel, err := pubSubField[string](fields, 1)
		if err != nil {
			return nil, err
		}
		count, err := pubSubField[int64](fields, 2)
		if err != nil {
			return nil, err
		}
		return PubSubAck{Action: kind, Channel: channel, Count: int(count)}, nil
	case "pong":
		data, err := pubSubField[string](fields, 1)
		if err != nil {
			return nil, err
		}
		return PubSubPong{Data: data}, nil
	default:
		return nil, fmt.Errorf("redix: unknown pubsub event %q", kind)
	}
}

func pubSubField[T RedisType](fields _ArrayView, index int) (T, error) {
	var zero T
	field, ok := fields.Get(index)
	if !ok {
		return zero, fmt.Errorf("redix: missing pubsub field %d", index)
	}
	value, err := convertValue[T](field)
	if err == _ErrNil {
		return zero, nil
	}
	return value, err
}

// CmdPublish prepares PUBLISH.
type CmdPublish struct{ _AnyCmd[OneRes] }

func (PubSubAPI) Publish(channel string, msg any) CmdPublish {
	return CmdPublish{newAnyCmd[OneRes]("PUBLISH", channel, msg)}
}

// CmdSPublish prepares SPUBLISH.
type CmdSPublish struct{ _AnyCmd[OneRes] }

func (PubSubAPI) SPublish(channel string, msg any) CmdSPublish {
	return CmdSPublish{newAnyCmd[OneRes]("SPUBLISH", channel, msg)}
}
