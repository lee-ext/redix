package redix

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"
)

type _StreamAPI struct{}

// Stream builds stream receivers and provides structured stream operations.
var Stream _StreamAPI

// StreamReceiver reads successive batches on a borrowed connection.
// Use Receive from one goroutine and close the original Conn after use.
type StreamReceiver struct {
	conn     Conn
	ctx      context.Context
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

func streamDo(ctx context.Context, conn Conn, cmd string, args ...any) (Value, error) {
	return conn.exec(ctx, cmd, args...)
}

// StreamCursor identifies a stream and the starting ID for a read.
type StreamCursor struct {
	Key string
	ID  string
}

// Add appends alternating fields and values and returns the new entry ID.
// Pass "*" to let the server generate the ID.
func (s _StreamAPI) Add(conn Conn, key, id string, fields ...any) (string, error) {
	return s.AddWithCtx(baseCtx(), conn, key, id, fields...)
}

// AddWithCtx is like Add with cancellation.
func (s _StreamAPI) AddWithCtx(ctx context.Context, conn Conn, key, id string, fields ...any) (string, error) {
	reply, err := streamDo(ctx, conn, "XADD", append([]any{key, id}, fields...)...)
	if err != nil {
		return "", err
	}
	return reply.toString()
}

// Range returns messages in ascending ID order between start and end.
// Use "-" and "+" for the full range and zero count for no limit.
func (s _StreamAPI) Range(conn Conn, key, start, end string, count int) ([]StreamMsg, error) {
	return s.RangeWithCtx(baseCtx(), conn, key, start, end, count)
}

// RangeWithCtx is like Range with cancellation.
func (s _StreamAPI) RangeWithCtx(ctx context.Context, conn Conn, key, start, end string, count int) ([]StreamMsg, error) {
	args := []any{key, start, end}
	if count > 0 {
		args = append(args, "COUNT", count)
	}
	reply, err := streamDo(ctx, conn, "XRANGE", args...)
	if err != nil {
		return nil, err
	}
	items, err := reply.asArray()
	if err != nil {
		return nil, fmt.Errorf("redix: stream message list: %w", err)
	}
	return decodeStreamItems(items, "message", decodeStreamMsg)
}

// CreateGroup creates a consumer group starting at id. Set mkStream to create
// an empty stream if the key does not exist.
func (s _StreamAPI) CreateGroup(conn Conn, key, group, id string, mkStream bool) error {
	return s.CreateGroupWithCtx(baseCtx(), conn, key, group, id, mkStream)
}

// CreateGroupWithCtx is like CreateGroup with cancellation.
func (s _StreamAPI) CreateGroupWithCtx(ctx context.Context, conn Conn, key, group, id string, mkStream bool) error {
	args := []any{"CREATE", key, group, id}
	if mkStream {
		args = append(args, "MKSTREAM")
	}
	_, err := streamDo(ctx, conn, "XGROUP", args...)
	return err
}

// Read prepares a receiver that reads after each supplied cursor. The receiver
// copies the cursors and advances its own copy after a successful reply.
func (s _StreamAPI) Read(conn Conn, count int, block time.Duration, cursors ...StreamCursor) *StreamReceiver {
	return s.ReadWithCtx(baseCtx(), conn, count, block, cursors...)
}

// ReadWithCtx uses ctx for all reads from the receiver.
func (_StreamAPI) ReadWithCtx(ctx context.Context, conn Conn, count int, block time.Duration, cursors ...StreamCursor) *StreamReceiver {
	s := &StreamReceiver{conn: conn, ctx: ctx, cmd: "XREAD", count: count, cursors: slices.Clone(cursors)}
	s.SetBlock(block)
	return s
}

// ReadGroup prepares a consumer group receiver. Use ">" to read new entries.
func (s _StreamAPI) ReadGroup(conn Conn, group, consumer string, count int, block time.Duration, cursors ...StreamCursor) *StreamReceiver {
	return s.ReadGroupWithCtx(baseCtx(), conn, group, consumer, count, block, cursors...)
}

// ReadGroupWithCtx uses ctx for all reads from the receiver.
func (_StreamAPI) ReadGroupWithCtx(ctx context.Context, conn Conn, group, consumer string, count int, block time.Duration, cursors ...StreamCursor) *StreamReceiver {
	s := &StreamReceiver{conn: conn, ctx: ctx, cmd: "XREADGROUP", group: group, consumer: consumer, count: count, cursors: slices.Clone(cursors)}
	s.SetBlock(block)
	return s
}

// Ack acknowledges entries and returns the number removed from the pending list.
func (s _StreamAPI) Ack(conn Conn, key, group string, ids ...string) (int64, error) {
	return s.AckWithCtx(baseCtx(), conn, key, group, ids...)
}

// AckWithCtx is like Ack with cancellation.
func (s _StreamAPI) AckWithCtx(ctx context.Context, conn Conn, key, group string, ids ...string) (int64, error) {
	args := make([]any, 2, 2+len(ids))
	args[0], args[1] = key, group
	for _, id := range ids {
		args = append(args, id)
	}
	reply, err := streamDo(ctx, conn, "XACK", args...)
	if err != nil {
		return 0, err
	}
	return reply.toInt64()
}

// Pending returns the group's pending count, ID range, and per-consumer counts.
func (s _StreamAPI) Pending(conn Conn, key, group string) (StreamPending, error) {
	return s.PendingWithCtx(baseCtx(), conn, key, group)
}

// PendingWithCtx is like Pending with cancellation.
func (s _StreamAPI) PendingWithCtx(ctx context.Context, conn Conn, key, group string) (StreamPending, error) {
	reply := receivedRes(streamDo(ctx, conn, "XPENDING", key, group))
	summary, present, err := reply.GetT4[int64, string, string, Value]()
	if err != nil {
		return StreamPending{}, err
	}
	if !present[0] {
		return StreamPending{}, protocolError("missing pending count")
	}
	result := StreamPending{Count: summary.V0, MinId: summary.V1, MaxId: summary.V2}
	if !present[3] {
		return result, nil
	}
	items, err := summary.V3.asArray()
	if err != nil {
		return StreamPending{}, err
	}
	result.Consumers, err = decodeStreamItems(items, "pending consumer", func(value Value) (T2[string, int64], error) {
		pair, present, err := receivedRes(value, nil).GetT2[string, int64]()
		if err == nil && present != [2]bool{true, true} {
			err = protocolError("missing pending consumer field")
		}
		return pair, err
	})
	if err != nil {
		return StreamPending{}, err
	}
	return result, nil
}

// PendingEntries lists up to count pending entries. Use "-" and "+" for the
// full range. An empty consumer or nonpositive minIdle omits that filter.
func (s _StreamAPI) PendingEntries(conn Conn, key, group, start, end string, count int, minIdle time.Duration, consumer string) ([]StreamPendingEntry, error) {
	return s.PendingEntriesWithCtx(baseCtx(), conn, key, group, start, end, count, minIdle, consumer)
}

// PendingEntriesWithCtx is like PendingEntries with cancellation.
func (s _StreamAPI) PendingEntriesWithCtx(ctx context.Context, conn Conn, key, group, start, end string, count int, minIdle time.Duration, consumer string) ([]StreamPendingEntry, error) {
	args := []any{key, group}
	if minIdle > 0 {
		args = append(args, "IDLE", streamMillis(minIdle))
	}
	args = append(args, start, end, count)
	if consumer != "" {
		args = append(args, consumer)
	}
	reply, err := streamDo(ctx, conn, "XPENDING", args...)
	if err != nil {
		return nil, err
	}
	items, err := reply.asArray()
	if err != nil {
		return nil, err
	}
	return decodeStreamItems(items, "pending entry", func(value Value) (StreamPendingEntry, error) {
		entry, present, err := receivedRes(value, nil).GetT4[string, string, int64, int64]()
		if err == nil && present != [4]bool{true, true, true, true} {
			err = protocolError("missing pending entry field")
		}
		return StreamPendingEntry{Id: entry.V0, Consumer: entry.V1, Idle: entry.V2, Deliveries: entry.V3}, err
	})
}

// AutoClaim transfers sufficiently idle messages to consumer. Start at "0-0"
// and pass NextId to continue. A zero count uses the server default.
func (s _StreamAPI) AutoClaim(conn Conn, key, group, consumer string, minIdle time.Duration, start string, count int) (StreamAutoClaim, error) {
	return s.AutoClaimWithCtx(baseCtx(), conn, key, group, consumer, minIdle, start, count)
}

// AutoClaimWithCtx is like AutoClaim with cancellation.
func (s _StreamAPI) AutoClaimWithCtx(ctx context.Context, conn Conn, key, group, consumer string, minIdle time.Duration, start string, count int) (StreamAutoClaim, error) {
	next, items, deleted, err := s.autoClaim(ctx, conn, key, group, consumer, minIdle, start, count, false)
	if err != nil {
		return StreamAutoClaim{}, err
	}
	entries, err := decodeStreamItems(items, "claimed entry", decodeStreamMsg)
	if err != nil {
		return StreamAutoClaim{}, err
	}
	return StreamAutoClaim{NextId: next, Entries: entries, DeletedIds: deleted}, nil
}

// AutoClaimIds is like AutoClaim with JUSTID. It returns IDs and leaves each
// claimed message's delivery count unchanged.
func (s _StreamAPI) AutoClaimIds(conn Conn, key, group, consumer string, minIdle time.Duration, start string, count int) (StreamAutoClaimIds, error) {
	return s.AutoClaimIdsWithCtx(baseCtx(), conn, key, group, consumer, minIdle, start, count)
}

// AutoClaimIdsWithCtx is like AutoClaimIds with cancellation.
func (s _StreamAPI) AutoClaimIdsWithCtx(ctx context.Context, conn Conn, key, group, consumer string, minIdle time.Duration, start string, count int) (StreamAutoClaimIds, error) {
	next, items, deleted, err := s.autoClaim(ctx, conn, key, group, consumer, minIdle, start, count, true)
	if err != nil {
		return StreamAutoClaimIds{}, err
	}
	entries, err := decodeStreamItems(items, "claimed ID", Value.toString)
	if err != nil {
		return StreamAutoClaimIds{}, err
	}
	return StreamAutoClaimIds{NextId: next, Entries: entries, DeletedIds: deleted}, nil
}

func (s _StreamAPI) autoClaim(ctx context.Context, conn Conn, key, group, consumer string, minIdle time.Duration, start string, count int, justID bool) (string, arrayView, []string, error) {
	args := []any{key, group, consumer, streamMillis(minIdle), start}
	if count != 0 {
		args = append(args, "COUNT", count)
	}
	if justID {
		args = append(args, "JUSTID")
	}
	reply, err := streamDo(ctx, conn, "XAUTOCLAIM", args...)
	if err != nil {
		return "", arrayView{}, nil, err
	}
	fields, err := reply.asArray()
	if err != nil {
		return "", arrayView{}, nil, err
	}
	if fields.Len() != 2 && fields.Len() != 3 {
		return "", arrayView{}, nil, protocolError("invalid XAUTOCLAIM reply length")
	}
	next, err := fields.at(0).toString()
	if err != nil {
		return "", arrayView{}, nil, err
	}
	items, err := fields.at(1).asArray()
	if err != nil || fields.Len() == 2 {
		return next, items, nil, err
	}
	deleted, err := fields.at(2).asArray()
	if err != nil {
		return "", arrayView{}, nil, err
	}
	ids, err := decodeStreamItems(deleted, "deleted ID", Value.toString)
	return next, items, ids, err
}

func streamMillis(duration time.Duration) int64 {
	millis := duration.Milliseconds()
	if duration%time.Millisecond > 0 {
		millis++
	}
	return millis
}

// Info returns the stream's metadata and its first and last entries.
func (s _StreamAPI) Info(conn Conn, key string) (StreamInfo, error) {
	return s.InfoWithCtx(baseCtx(), conn, key)
}

// InfoWithCtx is like Info with cancellation.
func (s _StreamAPI) InfoWithCtx(ctx context.Context, conn Conn, key string) (StreamInfo, error) {
	reply, err := streamDo(ctx, conn, "XINFO", "STREAM", key)
	if err != nil {
		return StreamInfo{}, err
	}
	fields, err := streamInfoFields(reply)
	if err != nil {
		return StreamInfo{}, err
	}
	var info StreamInfo
	err = errors.Join(
		streamInfoField(fields, "length", &info.Length, Value.toInt64),
		streamInfoField(fields, "radix-tree-keys", &info.RadixTreeKeys, Value.toInt64),
		streamInfoField(fields, "radix-tree-nodes", &info.RadixTreeNodes, Value.toInt64),
		streamInfoField(fields, "last-generated-id", &info.LastGeneratedId, Value.toString),
		streamInfoField(fields, "max-deleted-entry-id", &info.MaxDeletedId, Value.toString),
		streamInfoField(fields, "entries-added", &info.EntriesAdded, Value.toInt64),
		streamInfoField(fields, "recorded-first-entry-id", &info.RecordedFirstId, Value.toString),
		streamInfoField(fields, "groups", &info.Groups, Value.toInt64),
		streamInfoField(fields, "first-entry", &info.FirstEntry, optionalStreamMsg),
		streamInfoField(fields, "last-entry", &info.LastEntry, optionalStreamMsg),
	)
	if err != nil {
		return StreamInfo{}, err
	}
	return info, nil
}

// Groups returns metadata for the stream's consumer groups.
func (s _StreamAPI) Groups(conn Conn, key string) ([]StreamGroupInfo, error) {
	return s.GroupsWithCtx(baseCtx(), conn, key)
}

// GroupsWithCtx is like Groups with cancellation.
func (s _StreamAPI) GroupsWithCtx(ctx context.Context, conn Conn, key string) ([]StreamGroupInfo, error) {
	reply, err := streamDo(ctx, conn, "XINFO", "GROUPS", key)
	if err != nil {
		return nil, err
	}
	items, err := reply.asArray()
	if err != nil {
		return nil, err
	}
	return decodeStreamItems(items, "group info", func(value Value) (StreamGroupInfo, error) {
		fields, err := streamInfoFields(value)
		if err != nil {
			return StreamGroupInfo{}, err
		}
		var info StreamGroupInfo
		err = errors.Join(
			streamInfoField(fields, "name", &info.Name, Value.toString),
			streamInfoField(fields, "consumers", &info.Consumers, Value.toInt64),
			streamInfoField(fields, "pending", &info.Pending, Value.toInt64),
			streamInfoField(fields, "last-delivered-id", &info.LastDeliveredId, Value.toString),
			streamInfoField(fields, "entries-read", &info.EntriesRead, optionalStreamInt),
			streamInfoField(fields, "lag", &info.Lag, optionalStreamInt),
		)
		return info, err
	})
}

// Consumers returns metadata for the consumers in a group.
func (s _StreamAPI) Consumers(conn Conn, key, group string) ([]StreamConsumerInfo, error) {
	return s.ConsumersWithCtx(baseCtx(), conn, key, group)
}

// ConsumersWithCtx is like Consumers with cancellation.
func (s _StreamAPI) ConsumersWithCtx(ctx context.Context, conn Conn, key, group string) ([]StreamConsumerInfo, error) {
	reply, err := streamDo(ctx, conn, "XINFO", "CONSUMERS", key, group)
	if err != nil {
		return nil, err
	}
	items, err := reply.asArray()
	if err != nil {
		return nil, err
	}
	return decodeStreamItems(items, "consumer info", func(value Value) (StreamConsumerInfo, error) {
		fields, err := streamInfoFields(value)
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

func streamInfoFields(reply Value) (map[string]Value, error) {
	if reply.Kind() == KindMap {
		return receivedRes(reply, nil).GetMap[string, Value]()
	}
	return receivedRes(reply, nil).GetMapFlat[string, Value]()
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
	if len(s.cursors) == 0 {
		return nil, errors.New("redix: stream read requires at least one cursor")
	}
	if s.conn.conn == nil {
		return nil, errNoConn
	}
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}

	cluster, clustered := s.conn.conn.(*clusterConn)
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
			args := []any{cursor.Key, "+", "-", "COUNT", 1}
			var data Value
			var err error
			if clustered {
				data, err = cluster.doQueryAtSlot(s.ctx, slot, followRedirects, "XREVRANGE", args...)
			} else {
				data, err = s.conn.exec(s.ctx, "XREVRANGE", args...)
			}
			if err != nil {
				return nil, err
			}
			rows, err := data.MGetT2[string, Value]()
			if err != nil {
				return nil, err
			}
			cursor.ID = "0-0"
			if len(rows) > 0 {
				cursor.ID = rows[0].V0.V0
			}
		}
	}

	args := make([]any, 0, 8+2*len(s.cursors))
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
	for _, cursor := range s.cursors {
		args = append(args, cursor.Key)
	}
	for _, cursor := range s.cursors {
		args = append(args, cursor.ID)
	}

	var reply Value
	var err error
	if clustered {
		reply, err = cluster.doQueryAtSlot(s.ctx, slot, followRedirects, s.cmd, args...)
	} else {
		reply, err = doConn(s.conn.conn, s.ctx, s.cmd, args...)
	}
	if err != nil {
		return nil, err
	}
	items, err := reply.asArray()
	if err == ErrNil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("redix: stream reply list: %w", err)
	}
	batches, err := decodeStreamItems(items, "reply", streamReply)
	if err != nil {
		return nil, err
	}
	for _, batch := range batches {
		if len(batch.Msgs) == 0 {
			continue
		}
		for i := range s.cursors {
			if s.cursors[i].Key == batch.Name && s.cursors[i].ID != ">" {
				s.cursors[i].ID = batch.Msgs[len(batch.Msgs)-1].ID
			}
		}
	}
	return batches, nil
}

// StreamBatch contains the name and messages of one stream.
type StreamBatch struct {
	Name string
	Msgs []StreamMsg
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

// StreamPending summarizes a consumer group's pending entries.
type StreamPending struct {
	Count     int64
	MinId     string
	MaxId     string
	Consumers []T2[string, int64]
}

// StreamPendingEntry describes an entry awaiting acknowledgment.
type StreamPendingEntry struct {
	Id         string
	Consumer   string
	Idle       int64
	Deliveries int64
}

// StreamAutoClaim contains claimed messages and the cursor for the next call.
type StreamAutoClaim struct {
	NextId     string
	Entries    []StreamMsg
	DeletedIds []string
}

// StreamAutoClaimIds contains claimed message IDs when JUSTID is used.
type StreamAutoClaimIds struct {
	NextId     string
	Entries    []string
	DeletedIds []string
}

// StreamInfo describes a stream and its first and last entries.
type StreamInfo struct {
	Length          int64      `json:"length"`
	RadixTreeKeys   int64      `json:"radix-tree-keys"`
	RadixTreeNodes  int64      `json:"radix-tree-nodes"`
	LastGeneratedId string     `json:"last-generated-id"`
	MaxDeletedId    string     `json:"max-deleted-entry-id"`
	EntriesAdded    int64      `json:"entries-added"`
	RecordedFirstId string     `json:"recorded-first-entry-id"`
	Groups          int64      `json:"groups"`
	FirstEntry      *StreamMsg `json:"first-entry"`
	LastEntry       *StreamMsg `json:"last-entry"`
}

// StreamGroupInfo describes a stream's consumer group.
type StreamGroupInfo struct {
	Name            string `json:"name"`
	Consumers       int64  `json:"consumers"`
	Pending         int64  `json:"pending"`
	LastDeliveredId string `json:"last-delivered-id"`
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

// streamReply decodes one [stream name, messages] entry from an XREAD reply.
func streamReply(reply Value) (StreamBatch, error) {
	values, err := reply.asArray()
	if err != nil {
		return StreamBatch{}, err
	}
	if values.Len() != 2 {
		return StreamBatch{}, fmt.Errorf("redix: expected 2 stream fields, got %d", values.Len())
	}
	name, err := values.at(0).toString()
	if err != nil {
		return StreamBatch{}, fmt.Errorf("redix: stream name: %w", err)
	}
	items, err := values.at(1).asArray()
	if err != nil {
		return StreamBatch{}, fmt.Errorf("redix: stream message list: %w", err)
	}
	msgs, err := decodeStreamItems(items, "message", decodeStreamMsg)
	if err != nil {
		return StreamBatch{}, err
	}
	return StreamBatch{Name: name, Msgs: msgs}, nil
}

func decodeStreamItems[T any](values arrayView, item string, decode _ConvFunc[T]) ([]T, error) {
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
	case ErrNil:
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
		if err != nil && err != ErrNil {
			return StreamMsg{}, fmt.Errorf("redix: stream message field %d value: %w", i, err)
		}
		pairs[i] = Field{V0: name, V1: value}
	}
	return StreamMsg{ID: id, Fields: pairs}, nil
}
