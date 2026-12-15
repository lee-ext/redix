package redix

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"
)

// StreamAPI builds stream receivers and provides structured stream operations.
type StreamAPI struct{}

// Stream builds stream receivers and provides structured stream operations.
var Stream StreamAPI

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

// StreamCursor identifies a stream and the starting ID for a read.
type StreamCursor struct {
	Key string
	ID  string
}

// Add appends alternating fields and values and returns the new entry ID.
// Pass "*" to let the server generate the ID.
func (s StreamAPI) Add(ex Executor, key, id string, pairs ...any) (string, error) {
	return s.AddWithCtx(baseCtx(), ex, key, id, pairs...)
}

// AddWithCtx is like Add with cancellation.
func (StreamAPI) AddWithCtx(ctx context.Context, ex Executor, key, id string, pairs ...any) (string, error) {
	reply, err := execCmd(ctx, ex, "XADD", append([]any{key, id}, pairs...)...)
	if err != nil {
		return "", err
	}
	return reply.toString()
}

// Range returns messages in ascending ID order between start and end.
// Use "-" and "+" for the full range and zero count for no limit.
func (s StreamAPI) Range(ex Executor, key, start, end string, count int) ([]StreamMsg, error) {
	return s.RangeWithCtx(baseCtx(), ex, key, start, end, count)
}

// RangeWithCtx is like Range with cancellation.
func (StreamAPI) RangeWithCtx(ctx context.Context, ex Executor, key, start, end string, count int) ([]StreamMsg, error) {
	args := []any{key, start, end}
	if count > 0 {
		args = append(args, "COUNT", count)
	}
	reply, err := execCmd(ctx, ex, "XRANGE", args...)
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
func (s StreamAPI) CreateGroup(ex Executor, key, group, id string, mkStream bool) error {
	return s.CreateGroupWithCtx(baseCtx(), ex, key, group, id, mkStream)
}

// CreateGroupWithCtx is like CreateGroup with cancellation.
func (StreamAPI) CreateGroupWithCtx(ctx context.Context, ex Executor, key, group, id string, mkStream bool) error {
	args := []any{"CREATE", key, group, id}
	if mkStream {
		args = append(args, "MKSTREAM")
	}
	_, err := execCmd(ctx, ex, "XGROUP", args...)
	return err
}

// Read prepares a receiver that reads after each supplied cursor. The receiver
// copies the cursors and advances its own copy after a successful reply.
func (s StreamAPI) Read(conn Conn, count int, block time.Duration, cursors ...StreamCursor) *StreamReceiver {
	return s.ReadWithCtx(baseCtx(), conn, count, block, cursors...)
}

// ReadWithCtx uses ctx for all reads from the receiver.
func (StreamAPI) ReadWithCtx(ctx context.Context, conn Conn, count int, block time.Duration, cursors ...StreamCursor) *StreamReceiver {
	if ctx == nil {
		ctx = baseCtx()
	}
	s := &StreamReceiver{conn: conn, ctx: ctx, cmd: "XREAD", count: count, cursors: slices.Clone(cursors)}
	s.SetBlock(block)
	return s
}

// ReadGroup prepares a consumer group receiver. Use ">" to read new entries.
func (s StreamAPI) ReadGroup(conn Conn, group, consumer string, count int, block time.Duration, cursors ...StreamCursor) *StreamReceiver {
	return s.ReadGroupWithCtx(baseCtx(), conn, group, consumer, count, block, cursors...)
}

// ReadGroupWithCtx uses ctx for all reads from the receiver.
func (StreamAPI) ReadGroupWithCtx(ctx context.Context, conn Conn, group, consumer string, count int, block time.Duration, cursors ...StreamCursor) *StreamReceiver {
	if ctx == nil {
		ctx = baseCtx()
	}
	s := &StreamReceiver{conn: conn, ctx: ctx, cmd: "XREADGROUP", group: group, consumer: consumer, count: count, cursors: slices.Clone(cursors)}
	s.SetBlock(block)
	return s
}

// Ack acknowledges entries and returns the number removed from the pending list.
func (s StreamAPI) Ack(ex Executor, key, group string, ids ...string) (int64, error) {
	return s.AckWithCtx(baseCtx(), ex, key, group, ids...)
}

// AckWithCtx is like Ack with cancellation.
func (StreamAPI) AckWithCtx(ctx context.Context, ex Executor, key, group string, ids ...string) (int64, error) {
	reply, err := Cmd.XAck(key, group, ids...).rawCmd().run(ctx, ex)
	if err != nil {
		return 0, err
	}
	return reply.toInt64()
}

// Pending returns the group's pending count, ID range, and per-consumer counts.
func (s StreamAPI) Pending(ex Executor, key, group string) (StreamPending, error) {
	return s.PendingWithCtx(baseCtx(), ex, key, group)
}

// PendingWithCtx is like Pending with cancellation.
func (StreamAPI) PendingWithCtx(ctx context.Context, ex Executor, key, group string) (StreamPending, error) {
	reply := newBaseRes(execCmd(ctx, ex, "XPENDING", key, group))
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

// PendingEntries lists up to count pending entries. Use "-" and "+" for the
// full range. An empty consumer or nonpositive minIdle omits that filter.
func (s StreamAPI) PendingEntries(ex Executor, key, group, start, end string, count int, minIdle time.Duration, consumer string) ([]StreamPendingEntry, error) {
	return s.PendingEntriesWithCtx(baseCtx(), ex, key, group, start, end, count, minIdle, consumer)
}

// PendingEntriesWithCtx is like PendingEntries with cancellation.
func (StreamAPI) PendingEntriesWithCtx(ctx context.Context, ex Executor, key, group, start, end string, count int, minIdle time.Duration, consumer string) ([]StreamPendingEntry, error) {
	args := []any{key, group}
	if minIdle > 0 {
		args = append(args, "IDLE", streamMillis(minIdle))
	}
	args = append(args, start, end, count)
	if consumer != "" {
		args = append(args, consumer)
	}
	reply, err := execCmd(ctx, ex, "XPENDING", args...)
	if err != nil {
		return nil, err
	}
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

// AutoClaim transfers sufficiently idle messages to consumer. Start at "0-0"
// and pass NextID to continue. A zero count uses the server default.
func (s StreamAPI) AutoClaim(ex Executor, key, group, consumer string, minIdle time.Duration, start string, count int) (StreamAutoClaim, error) {
	return s.AutoClaimWithCtx(baseCtx(), ex, key, group, consumer, minIdle, start, count)
}

// AutoClaimWithCtx is like AutoClaim with cancellation.
func (s StreamAPI) AutoClaimWithCtx(ctx context.Context, ex Executor, key, group, consumer string, minIdle time.Duration, start string, count int) (StreamAutoClaim, error) {
	next, items, deleted, err := s.autoClaim(ctx, ex, key, group, consumer, minIdle, start, count, false)
	if err != nil {
		return StreamAutoClaim{}, err
	}
	entries, err := decodeStreamItems(items, "claimed entry", decodeStreamMsg)
	if err != nil {
		return StreamAutoClaim{}, err
	}
	return StreamAutoClaim{NextID: next, Entries: entries, DeletedIDs: deleted}, nil
}

// AutoClaimIDs is like AutoClaim with JUSTID. It returns IDs and leaves each
// claimed message's delivery count unchanged.
func (s StreamAPI) AutoClaimIDs(ex Executor, key, group, consumer string, minIdle time.Duration, start string, count int) (StreamAutoClaimIDs, error) {
	return s.AutoClaimIDsWithCtx(baseCtx(), ex, key, group, consumer, minIdle, start, count)
}

// AutoClaimIDsWithCtx is like AutoClaimIDs with cancellation.
func (s StreamAPI) AutoClaimIDsWithCtx(ctx context.Context, ex Executor, key, group, consumer string, minIdle time.Duration, start string, count int) (StreamAutoClaimIDs, error) {
	next, items, deleted, err := s.autoClaim(ctx, ex, key, group, consumer, minIdle, start, count, true)
	if err != nil {
		return StreamAutoClaimIDs{}, err
	}
	entries, err := decodeStreamItems(items, "claimed ID", Value.toString)
	if err != nil {
		return StreamAutoClaimIDs{}, err
	}
	return StreamAutoClaimIDs{NextID: next, Entries: entries, DeletedIDs: deleted}, nil
}

func (StreamAPI) autoClaim(ctx context.Context, ex Executor, key, group, consumer string, minIdle time.Duration, start string, count int, justID bool) (string, _ArrayView, []string, error) {
	args := []any{key, group, consumer, streamMillis(minIdle), start}
	if count != 0 {
		args = append(args, "COUNT", count)
	}
	if justID {
		args = append(args, "JUSTID")
	}
	reply, err := execCmd(ctx, ex, "XAUTOCLAIM", args...)
	if err != nil {
		return "", _ArrayView{}, nil, err
	}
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

func streamMillis(duration time.Duration) int64 {
	millis := duration.Milliseconds()
	if duration%time.Millisecond > 0 {
		millis++
	}
	return millis
}

// Info returns the stream's metadata and its first and last entries.
func (s StreamAPI) Info(ex Executor, key string) (StreamInfo, error) {
	return s.InfoWithCtx(baseCtx(), ex, key)
}

// InfoWithCtx is like Info with cancellation.
func (StreamAPI) InfoWithCtx(ctx context.Context, ex Executor, key string) (StreamInfo, error) {
	reply, err := execCmd(ctx, ex, "XINFO", "STREAM", key)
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

// Groups returns metadata for the stream's consumer groups.
func (s StreamAPI) Groups(ex Executor, key string) ([]StreamGroupInfo, error) {
	return s.GroupsWithCtx(baseCtx(), ex, key)
}

// GroupsWithCtx is like Groups with cancellation.
func (StreamAPI) GroupsWithCtx(ctx context.Context, ex Executor, key string) ([]StreamGroupInfo, error) {
	reply, err := execCmd(ctx, ex, "XINFO", "GROUPS", key)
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
			streamInfoField(fields, "last-delivered-id", &info.LastDeliveredID, Value.toString),
			streamInfoField(fields, "entries-read", &info.EntriesRead, optionalStreamInt),
			streamInfoField(fields, "lag", &info.Lag, optionalStreamInt),
		)
		return info, err
	})
}

// Consumers returns metadata for the consumers in a group.
func (s StreamAPI) Consumers(ex Executor, key, group string) ([]StreamConsumerInfo, error) {
	return s.ConsumersWithCtx(baseCtx(), ex, key, group)
}

// ConsumersWithCtx is like Consumers with cancellation.
func (StreamAPI) ConsumersWithCtx(ctx context.Context, ex Executor, key, group string) ([]StreamConsumerInfo, error) {
	reply, err := execCmd(ctx, ex, "XINFO", "CONSUMERS", key, group)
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
		return reply.GetMap[string, Value]()
	}
	return reply.GetMapFlat[string, Value]()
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
	if s.conn == nil {
		return nil, _ErrNoConn
	}
	if err := s.ctx.Err(); err != nil {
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
				data, err = cluster.doQueryAtSlot(s.ctx, slot, followRedirects, &q)
			} else {
				data, err = s.conn.exec(s.ctx, q)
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
		reply, err = cluster.doQueryAtSlot(s.ctx, slot, followRedirects, &q)
	} else {
		reply, err = s.conn.exec(s.ctx, q)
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
func (m StreamMsg) GetFieldJSON[T any](name string, opts ...json.Options) (T, bool, error) {
	var result T
	for _, field := range m.Fields {
		if field.V0 != name {
			continue
		}
		if field.V1 == nil {
			break
		}
		if err := json.Unmarshal(field.V1, &result, opts...); err != nil {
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
