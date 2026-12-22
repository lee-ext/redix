package redix

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync/atomic"
	"time"
)

// StreamAPI builds stateful stream consumer receivers.
// Use Cmd.X* for stateless stream commands and their typed decoders.
type StreamAPI struct{}

// Stream builds stateful stream consumer receivers (XREAD / XREADGROUP).
var Stream StreamAPI

// StreamReceiver reads successive batches on a borrowed connection.
// Use Receive or ReceiveWithCtx from one goroutine and close the original Conn after use.
type StreamReceiver struct {
	conn     Conn
	cmd      string
	group    string
	consumer string
	count    int
	block    atomic.Int64
	cursors  []StreamCursor
}

// SetBlock sets the next read's server wait time. Zero reads without waiting,
// a positive duration bounds the wait, and a negative duration waits indefinitely.
func (s *StreamReceiver) SetBlock(block time.Duration) { s.block.Store(int64(block)) }

// Batches yields non-empty stream batches until ctx is canceled, an error occurs,
// or the caller stops iterating. In non-blocking mode (block == 0), iteration ends
// once no more entries are returned; in blocking mode, empty timed-out polls are
// skipped while ctx remains active. On error, it yields (nil, err) and stops.
func (s *StreamReceiver) Batches(ctx context.Context) iter.Seq2[[]StreamBatch, error] {
	return func(yield func([]StreamBatch, error) bool) {
		for {
			batches, err := s.ReceiveWithCtx(ctx)
			if err != nil {
				yield(nil, err)
				return
			}
			if len(batches) == 0 {
				if s.block.Load() == 0 {
					return
				}
				if ctx != nil && ctx.Err() != nil {
					yield(nil, ctx.Err())
					return
				}
				continue
			}
			if !yield(batches, nil) {
				return
			}
		}
	}
}

// Ack prepares XACK for all entries in batch using this receiver's group.
func (s *StreamReceiver) Ack(batch StreamBatch) CmdXAck {
	return Cmd.XAck(batch.Key, s.group, batch.IDs()...)
}

// StreamCursor identifies a stream and the starting ID for a read.
type StreamCursor struct {
	Key string
	ID  string
}

// Read prepares a receiver that reads after each supplied cursor. The receiver
// copies the cursors and advances its own copy after a successful reply.
func (StreamAPI) Read(conn Conn, count int, block time.Duration, cursors ...StreamCursor) *StreamReceiver {
	s := &StreamReceiver{conn: conn, cmd: "XREAD", count: count, cursors: slices.Clone(cursors)}
	s.SetBlock(block)
	return s
}

// ReadGroup prepares a consumer group receiver. Use ">" to read new entries.
func (StreamAPI) ReadGroup(conn Conn, group, consumer string, count int, block time.Duration, cursors ...StreamCursor) *StreamReceiver {
	s := &StreamReceiver{conn: conn, cmd: "XREADGROUP", group: group, consumer: consumer, count: count, cursors: slices.Clone(cursors)}
	s.SetBlock(block)
	return s
}

func decodeStreamMsgs(reply Value) ([]StreamMsg, error) {
	items, err := reply.asArray()
	if err != nil {
		return nil, fmt.Errorf("redix: stream message list: %w", err)
	}
	return decodeStreamItems(items, "message", decodeStreamMsg)
}

func decodeStreamPending(reply Value) (StreamPending, error) {
	summary, present, err := reply.GetT4[int64, string, string, Value]()
	if err != nil {
		return StreamPending{}, err
	}
	if !present[0] {
		return StreamPending{}, _ProtocolError("missing pending count")
	}
	result := StreamPending{Count: summary.V0, MinID: summary.V1, MaxID: summary.V2}
	if !present[3] {
		return result, nil
	}
	items, err := summary.V3.asArray()
	if err != nil {
		return StreamPending{}, err
	}
	result.Consumers, err = decodeStreamItems(items, "pending consumer", func(value Value) (T2[string, int64], error) {
		pair, present, err := value.GetT2[string, int64]()
		if err == nil && present != [2]bool{true, true} {
			err = _ProtocolError("missing pending consumer field")
		}
		return pair, err
	})
	if err != nil {
		return StreamPending{}, err
	}
	return result, nil
}

func decodeStreamPendingEntries(reply Value) ([]StreamPendingEntry, error) {
	items, err := reply.asArray()
	if err != nil {
		return nil, err
	}
	return decodeStreamItems(items, "pending entry", func(value Value) (StreamPendingEntry, error) {
		entry, present, err := value.GetT4[string, string, int64, int64]()
		if err == nil && present != [4]bool{true, true, true, true} {
			err = _ProtocolError("missing pending entry field")
		}
		return StreamPendingEntry{ID: entry.V0, Consumer: entry.V1, Idle: entry.V2, Deliveries: entry.V3}, err
	})
}

func splitAutoClaimReply(reply Value) (string, _ArrayView, []string, error) {
	fields, err := reply.asArray()
	if err != nil {
		return "", _ArrayView{}, nil, err
	}
	if fields.Len() != 2 && fields.Len() != 3 {
		return "", _ArrayView{}, nil, _ProtocolError("invalid XAUTOCLAIM reply length")
	}
	next, err := fields.at(0).toString()
	if err != nil {
		return "", _ArrayView{}, nil, err
	}
	items, err := fields.at(1).asArray()
	if err != nil || fields.Len() == 2 {
		return next, items, nil, err
	}
	deleted, err := fields.at(2).asArray()
	if err != nil {
		return "", _ArrayView{}, nil, err
	}
	ids, err := decodeStreamItems(deleted, "deleted ID", Value.toString)
	return next, items, ids, err
}

func decodeStreamAutoClaim(reply Value) (StreamAutoClaim, error) {
	next, items, deleted, err := splitAutoClaimReply(reply)
	if err != nil {
		return StreamAutoClaim{}, err
	}
	entries, err := decodeStreamItems(items, "claimed entry", decodeStreamMsg)
	if err != nil {
		return StreamAutoClaim{}, err
	}
	return StreamAutoClaim{NextID: next, Entries: entries, DeletedIDs: deleted}, nil
}

func decodeStreamAutoClaimIDs(reply Value) (StreamAutoClaimIDs, error) {
	next, items, deleted, err := splitAutoClaimReply(reply)
	if err != nil {
		return StreamAutoClaimIDs{}, err
	}
	entries, err := decodeStreamItems(items, "claimed ID", Value.toString)
	if err != nil {
		return StreamAutoClaimIDs{}, err
	}
	return StreamAutoClaimIDs{NextID: next, Entries: entries, DeletedIDs: deleted}, nil
}

func streamMillis(duration time.Duration) int64 {
	millis := duration.Milliseconds()
	if duration%time.Millisecond > 0 {
		millis++
	}
	return millis
}

func decodeStreamInfo(reply Value) (StreamInfo, error) {
	fields, err := respFieldMap(reply)
	if err != nil {
		return StreamInfo{}, err
	}
	var info StreamInfo
	err = errors.Join(
		streamInfoField(fields, "length", &info.Length, Value.toInt64),
		streamInfoField(fields, "radix-tree-keys", &info.RadixTreeKeys, Value.toInt64),
		streamInfoField(fields, "radix-tree-nodes", &info.RadixTreeNodes, Value.toInt64),
		streamInfoField(fields, "last-generated-id", &info.LastGeneratedID, Value.toString),
		streamInfoField(fields, "max-deleted-entry-id", &info.MaxDeletedID, Value.toString),
		streamInfoField(fields, "entries-added", &info.EntriesAdded, Value.toInt64),
		streamInfoField(fields, "recorded-first-entry-id", &info.RecordedFirstID, Value.toString),
		streamInfoField(fields, "groups", &info.Groups, Value.toInt64),
		streamInfoField(fields, "first-entry", &info.FirstEntry, optionalStreamMsg),
		streamInfoField(fields, "last-entry", &info.LastEntry, optionalStreamMsg),
	)
	if err != nil {
		return StreamInfo{}, err
	}
	return info, nil
}

func decodeStreamGroups(reply Value) ([]StreamGroupInfo, error) {
	items, err := reply.asArray()
	if err != nil {
		return nil, err
	}
	return decodeStreamItems(items, "group info", func(value Value) (StreamGroupInfo, error) {
		fields, err := respFieldMap(value)
		if err != nil {
			return StreamGroupInfo{}, err
		}
		var info StreamGroupInfo
		err = errors.Join(
			streamInfoField(fields, "name", &info.Name, Value.toString),
			streamInfoField(fields, "consumers", &info.Consumers, Value.toInt64),
			streamInfoField(fields, "pending", &info.Pending, Value.toInt64),
			streamInfoField(fields, "last-delivered-id", &info.LastDeliveredID, Value.toString),
			streamInfoField(fields, "entries-read", &info.EntriesRead, optionalStreamInt),
			streamInfoField(fields, "lag", &info.Lag, optionalStreamInt),
		)
		return info, err
	})
}

func decodeStreamConsumers(reply Value) ([]StreamConsumerInfo, error) {
	items, err := reply.asArray()
	if err != nil {
		return nil, err
	}
	return decodeStreamItems(items, "consumer info", func(value Value) (StreamConsumerInfo, error) {
		fields, err := respFieldMap(value)
		if err != nil {
			return StreamConsumerInfo{}, err
		}
		var info StreamConsumerInfo
		err = errors.Join(
			streamInfoField(fields, "name", &info.Name, Value.toString),
			streamInfoField(fields, "pending", &info.Pending, Value.toInt64),
			streamInfoField(fields, "idle", &info.Idle, Value.toInt64),
			streamInfoField(fields, "inactive", &info.Inactive, optionalStreamInt),
		)
		return info, err
	})
}

func streamInfoField[T any](fields map[string]Value, name string, dst *T, decode _ConvFunc[T]) error {
	value, exists := fields[name]
	if !exists {
		return nil // Map decoding omits null fields.
	}
	decoded, err := decode(value)
	if err != nil {
		return fmt.Errorf("redix: stream info field %q: %w", name, err)
	}
	*dst = decoded
	return nil
}

func optionalStreamInt(value Value) (*int64, error) {
	number, err := value.toInt64()
	if err != nil {
		return nil, err
	}
	return &number, nil
}

func optionalStreamMsg(value Value) (*StreamMsg, error) {
	msg, err := decodeStreamMsg(value)
	if err != nil {
		return nil, err
	}
	return &msg, nil
}

// Receive reads one batch and advances cursors only after decoding succeeds.
// A server-side timeout or an empty reply returns nil, nil.
func (s *StreamReceiver) Receive() ([]StreamBatch, error) {
	return s.ReceiveWithCtx(baseCtx())
}

// ReceiveWithCtx is like Receive with per-call cancellation and deadline support.
func (s *StreamReceiver) ReceiveWithCtx(ctx context.Context) ([]StreamBatch, error) {
	if len(s.cursors) == 0 {
		return nil, errors.New("redix: stream read requires at least one cursor")
	}
	if s.conn == nil {
		return nil, ErrNoConn
	}
	if ctx == nil {
		ctx = baseCtx()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	cluster, clustered := s.conn.(*_ClusterConn)
	slot := -1
	followRedirects := false
	if clustered {
		slot = Slot(s.cursors[0].Key)
		for _, cursor := range s.cursors[1:] {
			if Slot(cursor.Key) != slot {
				return nil, Error("CROSSSLOT Keys in request don't hash to the same slot")
			}
		}
		// Resolving "$" can bind the connection before the first XREAD.
		followRedirects = cluster.unbound()
	}
	// Resolve "$" once so entries arriving between timed reads are visible.
	if s.cmd == "XREAD" {
		for i := range s.cursors {
			cursor := &s.cursors[i]
			if cursor.ID != "$" {
				continue
			}
			q := rawCommand("XREVRANGE", cursor.Key, "+", "-", "COUNT", 1)
			var data Value
			var err error
			if clustered {
				data, err = cluster.doQueryAtSlot(ctx, slot, followRedirects, &q)
			} else {
				data, err = s.conn.exec(ctx, q)
			}
			if err != nil {
				return nil, err
			}
			rows, _, err := data.MGetT2[string, Value]()
			if err != nil {
				return nil, err
			}
			cursor.ID = "0-0"
			if len(rows) > 0 {
				cursor.ID = rows[0].V0
			}
		}
	}

	args := make([]any, 0, 8)
	if s.cmd == "XREADGROUP" {
		args = append(args, "GROUP", s.group, s.consumer)
	}
	if s.count > 0 {
		args = append(args, "COUNT", s.count)
	}
	if block := time.Duration(s.block.Load()); block != 0 {
		args = append(args, "BLOCK", streamMillis(max(block, 0)))
	}
	args = append(args, "STREAMS")
	q := rawCommand(s.cmd, args...)
	q.words = make([]string, 2*len(s.cursors))
	for i, cursor := range s.cursors {
		q.words[i], q.words[len(s.cursors)+i] = cursor.Key, cursor.ID
	}

	var reply Value
	var err error
	if clustered {
		reply, err = cluster.doQueryAtSlot(ctx, slot, followRedirects, &q)
	} else {
		reply, err = s.conn.exec(ctx, q)
	}
	if err != nil {
		return nil, err
	}
	items, err := reply.asArray()
	if err == _ErrNil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("redix: stream reply list: %w", err)
	}
	batches, err := decodeStreamItems(items, "reply", decodeStreamBatch)
	if err != nil {
		return nil, err
	}
	for _, batch := range batches {
		if len(batch.Msgs) == 0 {
			continue
		}
		for i := range s.cursors {
			if s.cursors[i].Key == batch.Key && s.cursors[i].ID != ">" {
				s.cursors[i].ID = batch.Msgs[len(batch.Msgs)-1].ID
			}
		}
	}
	return batches, nil
}

// StreamBatch contains the key and messages of one stream.
type StreamBatch struct {
	Key  string
	Msgs []StreamMsg
}

// IDs returns the entry IDs in batch order.
func (b StreamBatch) IDs() []string {
	ids := make([]string, len(b.Msgs))
	for i, msg := range b.Msgs {
		ids[i] = msg.ID
	}
	return ids
}

// StreamMsg contains an entry ID and ordered field-value pairs.
// Each pair holds the field name in V0 and its raw value in V1.
// Fields is nil if a pending entry was deleted from the stream.
type StreamMsg struct {
	ID     string
	Fields []T2[string, []byte]
}

// GetField converts the first field with the given name. A missing field or
// null value returns the zero value, false, and a nil error.
// Byte slices and strings are independent of the field's raw value.
func (m StreamMsg) GetField[T RedisType](name string) (T, bool, error) {
	var zero T
	for _, field := range m.Fields {
		if field.V0 != name {
			continue
		}
		if field.V1 == nil {
			break
		}
		value, err := convertPayload[T](field.V1)
		if err != nil {
			return zero, false, fmt.Errorf("redix: stream field %q: %w", name, err)
		}
		return value, true, nil
	}
	return zero, false, nil
}

// GetFieldJSON decodes the first JSON field with the given name into T using
// encoding/json/v2. A missing field or null value returns (zero, false, nil).
func (m StreamMsg) GetFieldJSON[T any](name string, options ...json.Options) (T, bool, error) {
	var result T
	for _, field := range m.Fields {
		if field.V0 != name {
			continue
		}
		if field.V1 == nil {
			break
		}
		if err := json.Unmarshal(field.V1, &result, options...); err != nil {
			return *new(T), false, fmt.Errorf("redix: stream field %q: decode JSON: %w", name, err)
		}
		return result, true, nil
	}
	return result, false, nil
}

// StreamPending summarizes a consumer group's pending entries.
type StreamPending struct {
	Count     int64
	MinID     string
	MaxID     string
	Consumers []T2[string, int64]
}

// StreamPendingEntry describes an entry awaiting acknowledgment.
type StreamPendingEntry struct {
	ID         string
	Consumer   string
	Idle       int64
	Deliveries int64
}

// StreamAutoClaim contains claimed messages and the cursor for the next call.
type StreamAutoClaim struct {
	NextID     string
	Entries    []StreamMsg
	DeletedIDs []string
}

// StreamAutoClaimIDs contains claimed message IDs when JUSTID is used.
type StreamAutoClaimIDs struct {
	NextID     string
	Entries    []string
	DeletedIDs []string
}

// StreamInfo describes a stream and its first and last entries.
type StreamInfo struct {
	Length          int64      `json:"length"`
	RadixTreeKeys   int64      `json:"radix-tree-keys"`
	RadixTreeNodes  int64      `json:"radix-tree-nodes"`
	LastGeneratedID string     `json:"last-generated-id"`
	MaxDeletedID    string     `json:"max-deleted-entry-id"`
	EntriesAdded    int64      `json:"entries-added"`
	RecordedFirstID string     `json:"recorded-first-entry-id"`
	Groups          int64      `json:"groups"`
	FirstEntry      *StreamMsg `json:"first-entry"`
	LastEntry       *StreamMsg `json:"last-entry"`
}

// StreamGroupInfo describes a stream's consumer group.
type StreamGroupInfo struct {
	Name            string `json:"name"`
	Consumers       int64  `json:"consumers"`
	Pending         int64  `json:"pending"`
	LastDeliveredID string `json:"last-delivered-id"`
	EntriesRead     *int64 `json:"entries-read"`
	Lag             *int64 `json:"lag"`
}

// StreamConsumerInfo describes a consumer within a stream group.
type StreamConsumerInfo struct {
	Name     string `json:"name"`
	Pending  int64  `json:"pending"`
	Idle     int64  `json:"idle"`
	Inactive *int64 `json:"inactive"`
}

// decodeStreamBatch decodes one [stream key, messages] entry from an XREAD reply.
func decodeStreamBatch(reply Value) (StreamBatch, error) {
	values, err := reply.asArray()
	if err != nil {
		return StreamBatch{}, err
	}
	if values.Len() != 2 {
		return StreamBatch{}, fmt.Errorf("redix: expected 2 stream fields, got %d", values.Len())
	}
	key, err := values.at(0).toString()
	if err != nil {
		return StreamBatch{}, fmt.Errorf("redix: stream key: %w", err)
	}
	items, err := values.at(1).asArray()
	if err != nil {
		return StreamBatch{}, fmt.Errorf("redix: stream message list: %w", err)
	}
	msgs, err := decodeStreamItems(items, "message", decodeStreamMsg)
	if err != nil {
		return StreamBatch{}, err
	}
	return StreamBatch{Key: key, Msgs: msgs}, nil
}

func decodeStreamItems[T any](values _ArrayView, item string, decode _ConvFunc[T]) ([]T, error) {
	result := make([]T, values.Len())
	for i := range result {
		value, err := decode(values.at(i))
		if err != nil {
			return nil, fmt.Errorf("redix: stream %s %d: %w", item, i, err)
		}
		result[i] = value
	}
	return result, nil
}

func decodeStreamMsg(reply Value) (StreamMsg, error) {
	values, err := reply.asArray()
	if err != nil {
		return StreamMsg{}, err
	}
	if values.Len() != 2 {
		return StreamMsg{}, fmt.Errorf("redix: expected 2 message fields, got %d", values.Len())
	}
	id, err := values.at(0).toString()
	if err != nil {
		return StreamMsg{}, fmt.Errorf("redix: stream message ID: %w", err)
	}
	fields, err := values.at(1).asArray()
	switch err {
	case nil:
	case _ErrNil:
		return StreamMsg{ID: id}, nil
	default:
		return StreamMsg{}, fmt.Errorf("redix: stream message data: %w", err)
	}
	if fields.Len()%2 != 0 {
		return StreamMsg{}, fmt.Errorf("redix: expected an even number of message data fields, got %d", fields.Len())
	}
	type Field = T2[string, []byte]
	pairs := make([]Field, fields.Len()/2)
	for i := range pairs {
		name, err := fields.at(2 * i).toString()
		if err != nil {
			return StreamMsg{}, fmt.Errorf("redix: stream message field %d name: %w", i, err)
		}
		value, err := fields.at(2*i + 1).toBytes()
		if err != nil && err != _ErrNil {
			return StreamMsg{}, fmt.Errorf("redix: stream message field %d value: %w", i, err)
		}
		pairs[i] = Field{V0: name, V1: value}
	}
	return StreamMsg{ID: id, Fields: pairs}, nil
}
