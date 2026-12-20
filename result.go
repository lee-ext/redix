package redix

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
)

// ErrResultRead means a result has been consumed or a Value has no reply left.
var ErrResultRead = errors.New("redix: result already read")

var _ErrStructRequiresRESP3 = errors.New("redix: GetStruct requires RESP3")

// BaseRes holds a command reply. Read-only decoders use value receivers and can
// be called repeatedly, concurrently, or chained directly after Exec, including
// after a conversion error. Take requires exclusive ownership of the result and
// all views of its data.
type BaseRes struct {
	state _ResState
	proto Protocol // Zero when the connection protocol is unknown.
	data  Value
	err   error
}

type _ResState uint8

const (
	_ResUnset _ResState = iota
	_ResPending
	_ResRead
)

// Err returns the original command error without consuming the result, even after Take.
func (r BaseRes) Err() error {
	if r.state == _ResUnset {
		return ErrNoConn
	}
	return r.err
}

func newBaseRes(reply Value, err error) BaseRes {
	if reply.raw == nil && err == nil {
		err = ErrNoConn
	}
	return BaseRes{state: _ResPending, data: reply, err: err}
}

func newConnBaseRes(conn Conn, reply Value, err error) BaseRes {
	res := newBaseRes(reply, err)
	res.proto = connProtocol(conn)
	return res
}

func activeConnProtocol(ac *_ActiveConn) Protocol {
	if ac != nil && ac.pc != nil {
		if c, ok := ac.pc.c.(*_Conn); ok && c != nil {
			return c.protocol
		}
	}
	return 0
}

func connProtocol(conn Conn) Protocol {
	switch c := conn.(type) {
	case *_ActiveConn:
		return activeConnProtocol(c)
	case *_ClusterConn:
		if c != nil {
			c.mu.Lock()
			ac := c.conn
			c.mu.Unlock()
			return activeConnProtocol(ac)
		}
	}
	return 0
}

// reply normalizes _ErrNil to RESP null without transferring ownership.
func (r BaseRes) reply() (Value, error) {
	if r.state == _ResUnset {
		return Value{}, ErrNoConn
	}
	if r.state == _ResRead {
		return Value{}, ErrResultRead
	}
	if errors.Is(r.err, _ErrNil) {
		return _NullValue, nil
	}
	return r.data, r.err
}

// RedisType is a target for converting one Redis reply or one element of a
// collection.
type RedisType interface {
	int | int32 | int64 | uint | uint32 | uint64 | float64 | bool | string | []byte | GeoPos | Value
}

// OwnedType limits Take to types that can own a bulk string payload.
type OwnedType interface {
	string | []byte
}

type _ConvFunc[T any] = func(Value) (T, error)

func convertValue[T RedisType](v Value) (T, error) {
	var result T
	var err error
	switch dst := any(&result).(type) {
	case *int:
		*dst, err = v.toInt()
	case *int32:
		*dst, err = v.toInt32()
	case *int64:
		*dst, err = v.toInt64()
	case *uint:
		*dst, err = v.toUint()
	case *uint32:
		*dst, err = v.toUint32()
	case *uint64:
		*dst, err = v.toUint64()
	case *float64:
		*dst, err = v.toFloat64()
	case *bool:
		*dst, err = v.toBool()
	case *string:
		*dst, err = v.toString()
	case *[]byte:
		*dst, err = v.toBytes()
	case *GeoPos:
		*dst, err = v.toGeoPos()
	case *Value:
		*dst, err = v.toValue()
	default:
		panic("redix: missing RedisType converter")
	}
	return result, err
}

func valueConverter[T RedisType]() _ConvFunc[T] {
	var converter any
	switch any((*T)(nil)).(type) {
	case *int:
		converter = Value.toInt
	case *int32:
		converter = Value.toInt32
	case *int64:
		converter = Value.toInt64
	case *uint:
		converter = Value.toUint
	case *uint32:
		converter = Value.toUint32
	case *uint64:
		converter = Value.toUint64
	case *float64:
		converter = Value.toFloat64
	case *bool:
		converter = Value.toBool
	case *string:
		converter = Value.toString
	case *[]byte:
		converter = Value.toBytes
	case *GeoPos:
		converter = Value.toGeoPos
	case *Value:
		converter = Value.toValue
	default:
		panic("redix: missing RedisType converter")
	}
	return converter.(_ConvFunc[T])
}

func decodeResult[T any](result BaseRes, decode func(Value) (T, error)) (T, error) {
	reply, err := result.reply()
	if err != nil {
		return *new(T), err
	}
	return decode(reply)
}

// Presence is a bool for Get, a slice for MGet and a fixed array or slice for tuples.
func decodeWithPresence[T, Presence any](result BaseRes, decode func(Value) (T, Presence, error)) (T, Presence, error) {
	reply, err := result.reply()
	if err != nil {
		return *new(T), *new(Presence), err
	}
	return decode(reply)
}

// Get decodes without consuming the result. Strings and byte slices are
// independent copies. Get[Value] shares the reply. Null returns present=false.
func (r BaseRes) Get[T RedisType]() (T, bool, error) {
	return decodeWithPresence(r, Value.Get[T])
}

// GetJSON decodes a JSON bulk string into T using encoding/json/v2.
// A null Redis reply returns (zero, false, nil). JSON null is decoded as present.
//
// When a Lua script builds the JSON with cjson.encode, an empty Lua table is
// encoded as {} rather than [], so an empty list fails to decode into a slice
// field. Since Redis 8.4, cjson.encode emits [] for tables whose metatable sets
// __is_cjson_array:
//
//	local ARRAY_MT = { __is_cjson_array = true }
//	local function arr(t)
//	    return setmetatable(t or {}, ARRAY_MT)
//	end
//
//	return cjson.encode({ items = arr(items) }) -- {"items":[]}
//
// To keep [] across a decode/encode round trip on Redis 8.4+, use a separate
// instance: local j = cjson.new(); j.decode_array_with_array_mt(true).
//
// Redis before 8.4 and Valkey (including its unstable branch) ignore the
// metatable and still emit {}. To encode nested empty arrays on those servers,
// substitute a sentinel element and strip it only when needed:
//
//	local EMPTY_ARR = { "\238\128\128EMPTY\238\128\129" }
//	local has_empty = false
//	local function arr(t)
//	    if t and #t > 0 then return t end
//	    has_empty = true
//	    return EMPTY_ARR
//	end
//
//	local json = cjson.encode({ items = arr(items) })
//	return has_empty and (json:gsub('"' .. EMPTY_ARR[1] .. '"', "")) or json
//
// Other portable alternatives:
//   - Return Lua tables directly and decode them with GetStruct, where an empty
//     table decodes as an empty slice and no JSON encoding runs on the server.
//   - Return cjson.null (or omit the field) for an empty list; Go decodes it as
//     a nil slice.
//   - Only when the whole reply is a list, return
//     (#rows > 0) and cjson.encode(rows) or "[]". Do not use this for a nested
//     field: the outer cjson.encode would quote "[]" as a JSON string.
func (r BaseRes) GetJSON[T any](options ...json.Options) (T, bool, error) {
	reply, err := r.reply()
	if err != nil {
		return *new(T), false, err
	}
	return reply.GetJSON[T](options...)
}

// GetStruct decodes a RESP3 map, array, or set (such as HGETALL or a Lua
// script returning {map = ...}) into T using `json` struct tags for field
// mapping. A null reply returns (zero, false, nil).
//
// Redis stores scalars as strings, so GetStruct parses values by the target
// field type: numeric fields accept numeric strings and RESP3 numbers, and bool
// fields accept RESP3 booleans and strings understood by strconv.ParseBool
// ("true", "false", "1", "0", ...).
//
// Decode a hash:
//
//	type User struct {
//	    Name  string  `json:"name"`
//	    Age   int     `json:"age"`
//	    Score float64 `json:"score"`
//	    VIP   bool    `json:"vip"`
//	}
//
//	redix.Cmd.HSet("user:1", "name", "Lee", "age", 20, "score", 99.5, "vip", true).Exec(pool)
//	user, ok, err := redix.Cmd.HGetAll("user:1").Exec(pool).GetStruct[User]()
//
// Decode a nested Lua result. Wrap objects in {map = ...} and pass numbers and
// booleans through tostring: Redis truncates Lua floats to integers and turns
// false into null, which a *bool field reads as absent. An empty Lua table
// decodes as an empty slice:
//
//	script := redix.Script.Lua(`
//	return {map = {
//	    name  = "Lee",
//	    score = tostring(99.5),
//	    vip   = tostring(true),
//	    tags  = {},
//	    info  = {map = {age = tostring(20), level = tostring(10)}},
//	}}
//	`)
//	profile, ok, err := script.EvalSHA().Fallback().Exec(pool).GetStruct[Profile]()
//
// Call redis.setresp(3) only when redis.call results such as HGETALL must
// arrive in the script as maps. Decode a list of rows with GetStruct[[]Row]()
// when the script returns {{map = ...}, {map = ...}}.
//
// Pitfalls:
//   - Requires RESP3; calling GetStruct on a RESP2 connection returns an error.
//   - Numbers and booleans are carried as strings, so they arrive as string
//     when decoding into any or map[string]any. Numeric strings keep full
//     int64/uint64 precision.
//   - Struct field matching is case-sensitive.
//
// This API is experimental.
func (r BaseRes) GetStruct[T any]() (T, bool, error) {
	reply, err := r.reply()
	if err != nil {
		return *new(T), false, err
	}
	if r.proto != RESP3 {
		return *new(T), false, _ErrStructRequiresRESP3
	}
	return reply.GetStruct[T]()
}

// MGetJSON decodes an array of JSON bulk strings into []T using encoding/json/v2.
// Null elements return their zero value with present[i] == false.
func (r BaseRes) MGetJSON[T any](options ...json.Options) ([]T, []bool, error) {
	reply, err := r.reply()
	if err != nil {
		return nil, nil, err
	}
	return reply.MGetJSON[T](options...)
}

// Take consumes the result even on error and transfers a bulk string payload
// when possible. Retire all copies and views before calling Take.
// The returned string or writable byte slice remains valid after connection close.
func (r *BaseRes) Take[T OwnedType]() (T, bool, error) {
	if r == nil {
		return *new(T), false, ErrNoConn
	}
	reply, err := r.reply()
	if r.state == _ResPending {
		r.data = Value{}
		r.state = _ResRead
	}
	if err != nil {
		return *new(T), false, err
	}
	return reply.Take[T]()
}

// MGet returns elements and presence flags for an array, set or map.
// Use MGet[Value] to inspect embedded errors one element at a time.
func (r BaseRes) MGet[T RedisType]() ([]T, []bool, error) {
	return decodeWithPresence(r, Value.MGet[T])
}

// GetMap decodes an RESP map, an array of nested key-value pairs, or a flat
// array of alternating keys and values. Null replies return an empty map.
// Pairs with a null key or value are omitted.
func (r BaseRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return decodeResult(r, Value.GetMap[K, V])
}

// GetT2 decodes one 2-field tuple and its presence flags.
func (r BaseRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return decodeWithPresence(r, Value.GetT2[R0, R1])
}

// MGetT2 decodes an RESP map, nested 2-field tuples, or a flat array of
// alternating pairs in reply order, returning parallel slices of tuples and
// per-field presence flags.
func (r BaseRes) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	return decodeWithPresence(r, Value.MGetT2[R0, R1])
}

// GetT3 decodes one 3-field tuple and its presence flags.
func (r BaseRes) GetT3[R0, R1, R2 RedisType]() (T3[R0, R1, R2], [3]bool, error) {
	return decodeWithPresence(r, Value.GetT3[R0, R1, R2])
}

// MGetT3 decodes nested 3-field tuples and their parallel presence flags.
func (r BaseRes) MGetT3[R0, R1, R2 RedisType]() ([]T3[R0, R1, R2], [][3]bool, error) {
	return decodeWithPresence(r, Value.MGetT3[R0, R1, R2])
}

// GetT4 decodes one 4-field tuple and its presence flags.
func (r BaseRes) GetT4[R0, R1, R2, R3 RedisType]() (T4[R0, R1, R2, R3], [4]bool, error) {
	return decodeWithPresence(r, Value.GetT4[R0, R1, R2, R3])
}

// MGetT4 decodes nested 4-field tuples and their parallel presence flags.
func (r BaseRes) MGetT4[R0, R1, R2, R3 RedisType]() ([]T4[R0, R1, R2, R3], [][4]bool, error) {
	return decodeWithPresence(r, Value.MGetT4[R0, R1, R2, R3])
}

// GetT5 decodes one 5-field tuple and its presence flags.
func (r BaseRes) GetT5[R0, R1, R2, R3, R4 RedisType]() (T5[R0, R1, R2, R3, R4], [5]bool, error) {
	return decodeWithPresence(r, Value.GetT5[R0, R1, R2, R3, R4])
}

// MGetT5 decodes nested 5-field tuples and their parallel presence flags.
func (r BaseRes) MGetT5[R0, R1, R2, R3, R4 RedisType]() ([]T5[R0, R1, R2, R3, R4], [][5]bool, error) {
	return decodeWithPresence(r, Value.MGetT5[R0, R1, R2, R3, R4])
}

// GetT6 decodes one 6-field tuple and its presence flags.
func (r BaseRes) GetT6[R0, R1, R2, R3, R4, R5 RedisType]() (T6[R0, R1, R2, R3, R4, R5], [6]bool, error) {
	return decodeWithPresence(r, Value.GetT6[R0, R1, R2, R3, R4, R5])
}

// MGetT6 decodes nested 6-field tuples and their parallel presence flags.
func (r BaseRes) MGetT6[R0, R1, R2, R3, R4, R5 RedisType]() ([]T6[R0, R1, R2, R3, R4, R5], [][6]bool, error) {
	return decodeWithPresence(r, Value.MGetT6[R0, R1, R2, R3, R4, R5])
}

// GetT7 decodes one 7-field tuple and its presence flags.
func (r BaseRes) GetT7[R0, R1, R2, R3, R4, R5, R6 RedisType]() (T7[R0, R1, R2, R3, R4, R5, R6], [7]bool, error) {
	return decodeWithPresence(r, Value.GetT7[R0, R1, R2, R3, R4, R5, R6])
}

// MGetT7 decodes nested 7-field tuples and their parallel presence flags.
func (r BaseRes) MGetT7[R0, R1, R2, R3, R4, R5, R6 RedisType]() ([]T7[R0, R1, R2, R3, R4, R5, R6], [][7]bool, error) {
	return decodeWithPresence(r, Value.MGetT7[R0, R1, R2, R3, R4, R5, R6])
}

// GetT8 decodes one 8-field tuple and its presence flags.
func (r BaseRes) GetT8[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() (T8[R0, R1, R2, R3, R4, R5, R6, R7], [8]bool, error) {
	return decodeWithPresence(r, Value.GetT8[R0, R1, R2, R3, R4, R5, R6, R7])
}

// MGetT8 decodes nested 8-field tuples and their parallel presence flags.
func (r BaseRes) MGetT8[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() ([]T8[R0, R1, R2, R3, R4, R5, R6, R7], [][8]bool, error) {
	return decodeWithPresence(r, Value.MGetT8[R0, R1, R2, R3, R4, R5, R6, R7])
}

// Get decodes a value without consuming it. Null returns present=false.
// Strings and byte slices are independent copies. Get[Value] shares the reply.
func (v Value) Get[T RedisType]() (T, bool, error) {
	result, err := convertValue[T](v)
	if err == nil {
		return result, true, nil
	}
	if errors.Is(err, _ErrNil) {
		err = nil
	}
	return *new(T), false, err
}

// GetJSON decodes a JSON text value into T using encoding/json/v2.
// A null Redis value returns (zero, false, nil). JSON null is decoded as present.
// See BaseRes.GetJSON for cjson empty-array handling.
func (v Value) GetJSON[T any](options ...json.Options) (T, bool, error) {
	var result T
	if v.Kind() == KindNull {
		return result, false, nil
	}
	payload, err := v.toBytesView()
	if err != nil {
		if errors.Is(err, _ErrNil) {
			return result, false, nil
		}
		return result, false, err
	}
	if err := json.Unmarshal(payload, &result, options...); err != nil {
		return *new(T), false, fmt.Errorf("redix: decode JSON: %w", err)
	}
	return result, true, nil
}

// GetStruct decodes a RESP3 map, array, or set into T using `json` struct tags.
// See BaseRes.GetStruct for caveats. A null value returns (zero, false, nil).
// This API is experimental.
func (v Value) GetStruct[T any]() (T, bool, error) {
	var result T
	v, err := v.withoutAttributes()
	if err != nil {
		return result, false, err
	}
	kind := v.Kind()
	if kind == KindNull {
		return result, false, nil
	}
	if kind != KindMap && kind != KindArray && kind != KindSet {
		return result, false, v.convErr(kind, "struct")
	}
	enc := _StructEncoders.Get().(*_StructEncoder)
	defer enc.release()
	if err := enc.appendValue(v, 0); err != nil {
		return result, false, err
	}
	if err := json.Unmarshal(enc.buf, &result, _StructDecodeOpts); err != nil {
		return *new(T), false, fmt.Errorf("redix: decode struct: %w", err)
	}
	return result, true, nil
}

const (
	_MaxPooledStructBuf    = 64 * 1024
	_MaxPooledStructLevels = 32
)

// Redis stores scalars as strings, so GetStruct encodes RESP3 numbers and
// booleans as JSON strings and parses them by target type.
var _StructDecodeOpts = json.JoinOptions(
	json.StringifyNumbers(true),
	json.WithUnmarshalers(json.UnmarshalFromFunc(unmarshalStructBool)),
)

// unmarshalStructBool accepts JSON booleans and strings understood by
// strconv.ParseBool, such as "true", "false", "1", and "0".
func unmarshalStructBool(dec *jsontext.Decoder, v *bool) error {
	tok, err := dec.ReadToken()
	if err != nil {
		return err
	}
	switch tok.Kind() {
	case 't', 'f':
		*v = tok.Bool()
	case '"':
		b, err := strconv.ParseBool(tok.String())
		if err != nil {
			return fmt.Errorf("redix: invalid bool %q", tok.String())
		}
		*v = b
	case 'n':
		// Null leaves the field unchanged, as for other types.
	default:
		return fmt.Errorf("redix: cannot decode JSON %v into bool", tok.Kind())
	}
	return nil
}

// _StructEncoder rewrites a RESP3 reply as JSON. It reuses one output buffer
// and one offset slice per nesting level across calls.
type _StructEncoder struct {
	buf     []byte
	offsets [][]uint32
}

var _StructEncoders = sync.Pool{New: func() any { return new(_StructEncoder) }}

func (e *_StructEncoder) release() {
	if cap(e.buf) > _MaxPooledStructBuf {
		e.buf = nil
	} else {
		e.buf = e.buf[:0]
	}
	if len(e.offsets) > _MaxPooledStructLevels {
		e.offsets = e.offsets[:_MaxPooledStructLevels]
	}
	for i, offsets := range e.offsets {
		if cap(offsets) > _MaxPooledOffsets {
			e.offsets[i] = nil
		}
	}
	_StructEncoders.Put(e)
}

// index borrows the offset slice for depth. Nested calls use deeper slots, so
// the returned view stays valid until the caller's loop finishes.
func (e *_StructEncoder) index(v Value, kind ValueKind, depth int) (_ArrayView, error) {
	if v.arrayOffsets != nil {
		return v.indexItems(kind)
	}
	for len(e.offsets) <= depth {
		e.offsets = append(e.offsets, nil)
	}
	items, err := v.indexItemsInto(kind, e.offsets[depth])
	e.offsets[depth] = items.offsets
	return items, err
}

// appendQuotedNumber writes a RESP3 number as a quoted JSON number. The
// server's decimal text is kept as-is, so no precision is lost.
func (e *_StructEncoder) appendQuotedNumber(payload []byte) {
	e.buf = append(e.buf, '"')
	e.buf = append(e.buf, payload...)
	e.buf = append(e.buf, '"')
}

func (e *_StructEncoder) appendValue(v Value, depth int) error {
	if depth > _MaxRESPDepth {
		return _ProtocolError("reply nesting is too deep")
	}
	v, err := v.withoutAttributes()
	if err != nil {
		return err
	}
	kind := v.Kind()
	switch kind {
	case KindNull:
		e.buf = append(e.buf, "null"...)
	case KindBool:
		b, err := v.toBool()
		if err != nil {
			return err
		}
		e.buf = append(e.buf, '"')
		e.buf = strconv.AppendBool(e.buf, b)
		e.buf = append(e.buf, '"')
	case KindInt64, KindBigNum:
		payload, err := v.payload(kind)
		if err != nil {
			return err
		}
		e.appendQuotedNumber(payload)
	case KindFloat64:
		payload, err := v.payload(kind)
		if err != nil {
			return err
		}
		f, err := strconv.ParseFloat(stringView(payload), 64)
		if err != nil {
			return err
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("redix: cannot encode %v as JSON number", f)
		}
		e.appendQuotedNumber(payload)
	case KindSimpleStr, KindBulkStr, KindVerbatimStr:
		b, err := v.toBytesView()
		if err != nil {
			return err
		}
		e.buf, err = jsontext.AppendQuote(e.buf, b)
		return err
	case KindArray, KindSet:
		items, err := e.index(v, kind, depth)
		if err != nil {
			return err
		}
		e.buf = append(e.buf, '[')
		for i := range items.Len() {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if err := e.appendValue(items.at(i), depth+1); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, ']')
	case KindMap:
		items, err := e.index(v, kind, depth)
		if err != nil {
			return err
		}
		if items.Len()%2 != 0 {
			return _ProtocolError("RESP map has an unmatched key")
		}
		e.buf = append(e.buf, '{')
		for i := 0; i < items.Len(); i += 2 {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			// Quote the key straight from the reply bytes without a string copy.
			key, err := items.at(i).toBytesView()
			if err != nil {
				return fmt.Errorf("redix: map key %d: %w", i/2, err)
			}
			if e.buf, err = jsontext.AppendQuote(e.buf, key); err != nil {
				return err
			}
			e.buf = append(e.buf, ':')
			if err := e.appendValue(items.at(i+1), depth+1); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, '}')
	default:
		return v.convErr(kind, "struct")
	}
	return nil
}

// MGetJSON decodes an array of JSON text values into []T using encoding/json/v2.
// Null elements have their zero value and present[i] == false.
func (v Value) MGetJSON[T any](options ...json.Options) ([]T, []bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	result := make([]T, values.Len())
	present := make([]bool, values.Len())
	for i := range values.Len() {
		item, ok, err := values.at(i).GetJSON[T](options...)
		if err != nil {
			return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
		}
		result[i] = item
		present[i] = ok
	}
	return result, present, nil
}

// Take consumes v even on error. It transfers a contiguous bulk string without
// copying and falls back to Get for other scalar types. Returned bytes are writable.
// Take requires exclusive access. Stop using copies and parent views of v.
// A nested payload may keep the entire reply alive.
func (v *Value) Take[T OwnedType]() (T, bool, error) {
	var result T
	if v == nil {
		return result, false, ErrResultRead
	}
	reply := *v
	*v = Value{}
	if reply.Kind() != KindBulkStr {
		return reply.Get[T]()
	}
	var err error
	switch dest := any(&result).(type) {
	case *string:
		*dest, err = reply.transferString()
	case *[]byte:
		*dest, err = reply.toBytesView()
	}
	return result, err == nil, err
}

// Null has no offsets. An empty array still has its initial offset.
func (v Value) arrayReply() (_ArrayView, error) {
	array, err := v.asArray()
	if err == _ErrNil {
		return _ArrayView{}, nil
	}
	return array, err
}

func isNestedRows(rows _ArrayView) bool {
	for i := range rows.Len() {
		kind := rows.at(i).Kind()
		if kind == KindNull {
			continue
		}
		return kind == KindArray || kind == KindMap || kind == KindSet || kind == KindPush
	}
	return false
}

const _MaxPooledOffsets = 8192 // 32 KiB of uint32 offsets.

var _MGetOffsets = sync.Pool{New: func() any { return new([]uint32) }}

// MGet returns new slices of elements and presence flags. Null items have
// their zero value. MGet[Value] keeps embedded errors for per-item decoding.
func (v Value) MGet[T RedisType]() ([]T, []bool, error) {
	var values _ArrayView
	var err error
	// Array and set elements retain only reply bytes. Map rows can retain
	// their offsets through Value.arrayOffsets, so index those independently.
	if kind := v.Kind(); v.arrayOffsets == nil && (kind == KindArray || kind == KindSet) {
		offsets := _MGetOffsets.Get().(*[]uint32)
		defer _MGetOffsets.Put(offsets)
		values, err = v.indexItemsInto(kind, *offsets)
		if cap(values.offsets) <= _MaxPooledOffsets {
			*offsets = values.offsets[:0]
		}
	} else {
		values, err = v.arrayReply()
	}
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}

	result := make([]T, values.Len())
	present := make([]bool, values.Len())
	switch dst := any(result).(type) {
	case []Value:
		for i := range dst {
			item := values.at(i)
			if item.Kind() != KindNull {
				dst[i] = item
				present[i] = true
			}
		}
		return result, present, nil
	case []string:
		for i := range dst {
			if dst[i], err = values.at(i).toString(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	case [][]byte:
		for i := range dst {
			if dst[i], err = values.at(i).toBytes(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	case []int:
		for i := range dst {
			if dst[i], err = values.at(i).toInt(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	case []int32:
		for i := range dst {
			if dst[i], err = values.at(i).toInt32(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	case []int64:
		for i := range dst {
			if dst[i], err = values.at(i).toInt64(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	case []uint:
		for i := range dst {
			if dst[i], err = values.at(i).toUint(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	case []uint32:
		for i := range dst {
			if dst[i], err = values.at(i).toUint32(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	case []uint64:
		for i := range dst {
			if dst[i], err = values.at(i).toUint64(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	case []float64:
		for i := range dst {
			if dst[i], err = values.at(i).toFloat64(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	case []bool:
		for i := range dst {
			if dst[i], err = values.at(i).toBool(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	case []GeoPos:
		for i := range dst {
			if dst[i], err = values.at(i).toGeoPos(); err != nil && err != _ErrNil {
				return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
			}
			present[i] = err == nil
		}
	default:
		panic("redix: missing RedisType converter")
	}
	return result, present, nil
}

func tupleFieldErrors(present []bool, fieldErrors []error) error {
	var errs []error
	for i, err := range fieldErrors {
		present[i] = err == nil
		if err != nil && err != _ErrNil {
			errs = append(errs, fmt.Errorf("redix: tuple field %d: %w", i, err))
		}
	}
	return errors.Join(errs...)
}

// GetMap decodes an RESP map or an array of nested key-value pairs. Null
// replies return an empty map. Pairs with a null key or value are omitted.
func (v Value) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	rows, err := v.arrayReply()
	if err != nil {
		return nil, err
	}

	convertKey, convertValue := valueConverter[K](), valueConverter[V]()
	if v.Kind() == KindMap || isNestedRows(rows) {
		result := make(map[K]V, rows.Len())
		for i := range rows.Len() {
			row, err := rows.at(i).asArray()
			if err != nil {
				return nil, fmt.Errorf("redix: map row %d: %w", i, err)
			}
			pair, present, err := getT2(row, convertKey, convertValue)
			if err != nil {
				return nil, fmt.Errorf("redix: map row %d: %w", i, err)
			}
			if present[0] && present[1] {
				result[pair.V0] = pair.V1
			}
		}
		return result, nil
	}
	if rows.Len()%2 != 0 {
		return nil, fmt.Errorf("redix: expected a multiple of 2 tuple elements, got %d", rows.Len())
	}
	count := rows.Len() / 2
	result := make(map[K]V, count)
	for i := range count {
		start := i * 2
		pair, present, err := getT2(rows.slice(start, start+2), convertKey, convertValue)
		if err != nil {
			return nil, fmt.Errorf("redix: map row %d: %w", i, err)
		}
		if present[0] && present[1] {
			result[pair.V0] = pair.V1
		}
	}
	return result, nil
}

// GetT2 decodes one 2-field tuple and its presence flags.
func (v Value) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T2[R0, R1]{}, [2]bool{}, err
	}
	return getT2(values, valueConverter[R0](), valueConverter[R1]())
}

// MGetT2 decodes an RESP map, nested 2-field tuples, or a flat array of
// alternating pairs in reply order, returning parallel slices of tuples and
// per-field presence flags.
func (v Value) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	rows, err := v.arrayReply()
	if err != nil || len(rows.offsets) == 0 {
		return nil, nil, err
	}
	convert0, convert1 := valueConverter[R0](), valueConverter[R1]()
	if v.Kind() == KindMap || isNestedRows(rows) {
		result := make([]T2[R0, R1], rows.Len())
		present := make([][2]bool, rows.Len())
		var errs []error
		for i := range result {
			row, err := rows.at(i).asArray()
			if err == nil {
				result[i], present[i], err = getT2(row, convert0, convert1)
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
			}
		}
		if len(errs) != 0 {
			return nil, nil, errors.Join(errs...)
		}
		return result, present, nil
	}
	if rows.Len()%2 != 0 {
		return nil, nil, fmt.Errorf("redix: expected a multiple of 2 tuple elements, got %d", rows.Len())
	}
	count := rows.Len() / 2
	result := make([]T2[R0, R1], count)
	present := make([][2]bool, count)
	var errs []error
	for i := range result {
		start := i * 2
		result[i], present[i], err = getT2(rows.slice(start, start+2), convert0, convert1)
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, nil, errors.Join(errs...)
	}
	return result, present, nil
}

func getT2[R0, R1 RedisType](row _ArrayView, convert0 _ConvFunc[R0], convert1 _ConvFunc[R1]) (T2[R0, R1], [2]bool, error) {
	var tuple T2[R0, R1]
	var present [2]bool
	if row.Len() != 2 {
		return tuple, present, fmt.Errorf("redix: expected %d tuple fields, got %d", 2, row.Len())
	}

	var errs [2]error
	tuple.V0, errs[0] = convert0(row.at(0))
	tuple.V1, errs[1] = convert1(row.at(1))
	if err := tupleFieldErrors(present[:], errs[:]); err != nil {
		return T2[R0, R1]{}, [2]bool{}, err
	}
	return tuple, present, nil
}

// GetT3 decodes one 3-field tuple and its presence flags.
func (v Value) GetT3[R0, R1, R2 RedisType]() (T3[R0, R1, R2], [3]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T3[R0, R1, R2]{}, [3]bool{}, err
	}
	return getT3(values, valueConverter[R0](), valueConverter[R1](), valueConverter[R2]())
}

// MGetT3 decodes nested 3-field tuples and their parallel presence flags.
func (v Value) MGetT3[R0, R1, R2 RedisType]() ([]T3[R0, R1, R2], [][3]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	result := make([]T3[R0, R1, R2], values.Len())
	present := make([][3]bool, values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).asArray()
		if err == nil {
			result[i], present[i], err = getT3(row, convert0, convert1, convert2)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, nil, errors.Join(errs...)
	}
	return result, present, nil
}

func getT3[R0, R1, R2 RedisType](row _ArrayView, convert0 _ConvFunc[R0], convert1 _ConvFunc[R1], convert2 _ConvFunc[R2]) (T3[R0, R1, R2], [3]bool, error) {
	var tuple T3[R0, R1, R2]
	var present [3]bool
	if row.Len() != 3 {
		return tuple, present, fmt.Errorf("redix: expected %d tuple fields, got %d", 3, row.Len())
	}

	var errs [3]error
	tuple.V0, errs[0] = convert0(row.at(0))
	tuple.V1, errs[1] = convert1(row.at(1))
	tuple.V2, errs[2] = convert2(row.at(2))
	if err := tupleFieldErrors(present[:], errs[:]); err != nil {
		return T3[R0, R1, R2]{}, [3]bool{}, err
	}
	return tuple, present, nil
}

// GetT4 decodes one 4-field tuple and its presence flags.
func (v Value) GetT4[R0, R1, R2, R3 RedisType]() (T4[R0, R1, R2, R3], [4]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T4[R0, R1, R2, R3]{}, [4]bool{}, err
	}
	return getT4(values, valueConverter[R0](), valueConverter[R1](), valueConverter[R2](), valueConverter[R3]())
}

// MGetT4 decodes nested 4-field tuples and their parallel presence flags.
func (v Value) MGetT4[R0, R1, R2, R3 RedisType]() ([]T4[R0, R1, R2, R3], [][4]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	convert3 := valueConverter[R3]()
	result := make([]T4[R0, R1, R2, R3], values.Len())
	present := make([][4]bool, values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).asArray()
		if err == nil {
			result[i], present[i], err = getT4(row, convert0, convert1, convert2, convert3)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, nil, errors.Join(errs...)
	}
	return result, present, nil
}

func getT4[R0, R1, R2, R3 RedisType](
	row _ArrayView,
	convert0 _ConvFunc[R0],
	convert1 _ConvFunc[R1],
	convert2 _ConvFunc[R2],
	convert3 _ConvFunc[R3],
) (T4[R0, R1, R2, R3], [4]bool, error) {
	var tuple T4[R0, R1, R2, R3]
	var present [4]bool
	if row.Len() != 4 {
		return tuple, present, fmt.Errorf("redix: expected %d tuple fields, got %d", 4, row.Len())
	}

	var errs [4]error
	tuple.V0, errs[0] = convert0(row.at(0))
	tuple.V1, errs[1] = convert1(row.at(1))
	tuple.V2, errs[2] = convert2(row.at(2))
	tuple.V3, errs[3] = convert3(row.at(3))
	if err := tupleFieldErrors(present[:], errs[:]); err != nil {
		return T4[R0, R1, R2, R3]{}, [4]bool{}, err
	}
	return tuple, present, nil
}

// GetT5 decodes one 5-field tuple and its presence flags.
func (v Value) GetT5[R0, R1, R2, R3, R4 RedisType]() (T5[R0, R1, R2, R3, R4], [5]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T5[R0, R1, R2, R3, R4]{}, [5]bool{}, err
	}
	return getT5(values, valueConverter[R0](), valueConverter[R1](), valueConverter[R2](), valueConverter[R3](), valueConverter[R4]())
}

// MGetT5 decodes nested 5-field tuples and their parallel presence flags.
func (v Value) MGetT5[R0, R1, R2, R3, R4 RedisType]() ([]T5[R0, R1, R2, R3, R4], [][5]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	convert3 := valueConverter[R3]()
	convert4 := valueConverter[R4]()
	result := make([]T5[R0, R1, R2, R3, R4], values.Len())
	present := make([][5]bool, values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).asArray()
		if err == nil {
			result[i], present[i], err = getT5(row, convert0, convert1, convert2, convert3, convert4)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, nil, errors.Join(errs...)
	}
	return result, present, nil
}

func getT5[R0, R1, R2, R3, R4 RedisType](
	row _ArrayView,
	convert0 _ConvFunc[R0],
	convert1 _ConvFunc[R1],
	convert2 _ConvFunc[R2],
	convert3 _ConvFunc[R3],
	convert4 _ConvFunc[R4],
) (T5[R0, R1, R2, R3, R4], [5]bool, error) {
	type R = T5[R0, R1, R2, R3, R4]
	var tuple R
	var present [5]bool
	if row.Len() != 5 {
		return tuple, present, fmt.Errorf("redix: expected %d tuple fields, got %d", 5, row.Len())
	}

	var errs [5]error
	tuple.V0, errs[0] = convert0(row.at(0))
	tuple.V1, errs[1] = convert1(row.at(1))
	tuple.V2, errs[2] = convert2(row.at(2))
	tuple.V3, errs[3] = convert3(row.at(3))
	tuple.V4, errs[4] = convert4(row.at(4))
	if err := tupleFieldErrors(present[:], errs[:]); err != nil {
		return R{}, [5]bool{}, err
	}
	return tuple, present, nil
}

// GetT6 decodes one 6-field tuple and its presence flags.
func (v Value) GetT6[R0, R1, R2, R3, R4, R5 RedisType]() (T6[R0, R1, R2, R3, R4, R5], [6]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T6[R0, R1, R2, R3, R4, R5]{}, [6]bool{}, err
	}
	return getT6(values, valueConverter[R0](), valueConverter[R1](), valueConverter[R2](), valueConverter[R3](), valueConverter[R4](), valueConverter[R5]())
}

// MGetT6 decodes nested 6-field tuples and their parallel presence flags.
func (v Value) MGetT6[R0, R1, R2, R3, R4, R5 RedisType]() ([]T6[R0, R1, R2, R3, R4, R5], [][6]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	convert3 := valueConverter[R3]()
	convert4 := valueConverter[R4]()
	convert5 := valueConverter[R5]()
	result := make([]T6[R0, R1, R2, R3, R4, R5], values.Len())
	present := make([][6]bool, values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).asArray()
		if err == nil {
			result[i], present[i], err = getT6(row, convert0, convert1, convert2, convert3, convert4, convert5)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, nil, errors.Join(errs...)
	}
	return result, present, nil
}

func getT6[R0, R1, R2, R3, R4, R5 RedisType](
	row _ArrayView,
	convert0 _ConvFunc[R0],
	convert1 _ConvFunc[R1],
	convert2 _ConvFunc[R2],
	convert3 _ConvFunc[R3],
	convert4 _ConvFunc[R4],
	convert5 _ConvFunc[R5],
) (T6[R0, R1, R2, R3, R4, R5], [6]bool, error) {
	type R = T6[R0, R1, R2, R3, R4, R5]
	var tuple R
	var present [6]bool
	if row.Len() != 6 {
		return tuple, present, fmt.Errorf("redix: expected %d tuple fields, got %d", 6, row.Len())
	}

	var errs [6]error
	tuple.V0, errs[0] = convert0(row.at(0))
	tuple.V1, errs[1] = convert1(row.at(1))
	tuple.V2, errs[2] = convert2(row.at(2))
	tuple.V3, errs[3] = convert3(row.at(3))
	tuple.V4, errs[4] = convert4(row.at(4))
	tuple.V5, errs[5] = convert5(row.at(5))
	if err := tupleFieldErrors(present[:], errs[:]); err != nil {
		return R{}, [6]bool{}, err
	}
	return tuple, present, nil
}

// GetT7 decodes one 7-field tuple and its presence flags.
func (v Value) GetT7[R0, R1, R2, R3, R4, R5, R6 RedisType]() (T7[R0, R1, R2, R3, R4, R5, R6], [7]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T7[R0, R1, R2, R3, R4, R5, R6]{}, [7]bool{}, err
	}
	return getT7(values, valueConverter[R0](), valueConverter[R1](), valueConverter[R2](), valueConverter[R3](), valueConverter[R4](), valueConverter[R5](), valueConverter[R6]())
}

// MGetT7 decodes nested 7-field tuples and their parallel presence flags.
func (v Value) MGetT7[R0, R1, R2, R3, R4, R5, R6 RedisType]() ([]T7[R0, R1, R2, R3, R4, R5, R6], [][7]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	convert3 := valueConverter[R3]()
	convert4 := valueConverter[R4]()
	convert5 := valueConverter[R5]()
	convert6 := valueConverter[R6]()
	result := make([]T7[R0, R1, R2, R3, R4, R5, R6], values.Len())
	present := make([][7]bool, values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).asArray()
		if err == nil {
			result[i], present[i], err = getT7(row, convert0, convert1, convert2, convert3, convert4, convert5, convert6)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, nil, errors.Join(errs...)
	}
	return result, present, nil
}

func getT7[R0, R1, R2, R3, R4, R5, R6 RedisType](
	row _ArrayView,
	convert0 _ConvFunc[R0],
	convert1 _ConvFunc[R1],
	convert2 _ConvFunc[R2],
	convert3 _ConvFunc[R3],
	convert4 _ConvFunc[R4],
	convert5 _ConvFunc[R5],
	convert6 _ConvFunc[R6],
) (T7[R0, R1, R2, R3, R4, R5, R6], [7]bool, error) {
	type R = T7[R0, R1, R2, R3, R4, R5, R6]
	var tuple R
	var present [7]bool
	if row.Len() != 7 {
		return tuple, present, fmt.Errorf("redix: expected %d tuple fields, got %d", 7, row.Len())
	}

	var errs [7]error
	tuple.V0, errs[0] = convert0(row.at(0))
	tuple.V1, errs[1] = convert1(row.at(1))
	tuple.V2, errs[2] = convert2(row.at(2))
	tuple.V3, errs[3] = convert3(row.at(3))
	tuple.V4, errs[4] = convert4(row.at(4))
	tuple.V5, errs[5] = convert5(row.at(5))
	tuple.V6, errs[6] = convert6(row.at(6))
	if err := tupleFieldErrors(present[:], errs[:]); err != nil {
		return R{}, [7]bool{}, err
	}
	return tuple, present, nil
}

// GetT8 decodes one 8-field tuple and its presence flags.
func (v Value) GetT8[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() (T8[R0, R1, R2, R3, R4, R5, R6, R7], [8]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T8[R0, R1, R2, R3, R4, R5, R6, R7]{}, [8]bool{}, err
	}
	return getT8(values, valueConverter[R0](), valueConverter[R1](), valueConverter[R2](), valueConverter[R3](), valueConverter[R4](), valueConverter[R5](), valueConverter[R6](), valueConverter[R7]())
}

// MGetT8 decodes nested 8-field tuples and their parallel presence flags.
func (v Value) MGetT8[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() ([]T8[R0, R1, R2, R3, R4, R5, R6, R7], [][8]bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	convert3 := valueConverter[R3]()
	convert4 := valueConverter[R4]()
	convert5 := valueConverter[R5]()
	convert6 := valueConverter[R6]()
	convert7 := valueConverter[R7]()
	result := make([]T8[R0, R1, R2, R3, R4, R5, R6, R7], values.Len())
	present := make([][8]bool, values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).asArray()
		if err == nil {
			result[i], present[i], err = getT8(row, convert0, convert1, convert2, convert3, convert4, convert5, convert6, convert7)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, nil, errors.Join(errs...)
	}
	return result, present, nil
}

func getT8[R0, R1, R2, R3, R4, R5, R6, R7 RedisType](
	row _ArrayView,
	convert0 _ConvFunc[R0],
	convert1 _ConvFunc[R1],
	convert2 _ConvFunc[R2],
	convert3 _ConvFunc[R3],
	convert4 _ConvFunc[R4],
	convert5 _ConvFunc[R5],
	convert6 _ConvFunc[R6],
	convert7 _ConvFunc[R7],
) (T8[R0, R1, R2, R3, R4, R5, R6, R7], [8]bool, error) {
	type R = T8[R0, R1, R2, R3, R4, R5, R6, R7]
	var tuple R
	var present [8]bool
	if row.Len() != 8 {
		return tuple, present, fmt.Errorf("redix: expected %d tuple fields, got %d", 8, row.Len())
	}

	var errs [8]error
	tuple.V0, errs[0] = convert0(row.at(0))
	tuple.V1, errs[1] = convert1(row.at(1))
	tuple.V2, errs[2] = convert2(row.at(2))
	tuple.V3, errs[3] = convert3(row.at(3))
	tuple.V4, errs[4] = convert4(row.at(4))
	tuple.V5, errs[5] = convert5(row.at(5))
	tuple.V6, errs[6] = convert6(row.at(6))
	tuple.V7, errs[7] = convert7(row.at(7))
	if err := tupleFieldErrors(present[:], errs[:]); err != nil {
		return R{}, [8]bool{}, err
	}
	return tuple, present, nil
}

// GeoPos is the longitude and latitude of one geospatial member.
type GeoPos struct {
	Lng float64
	Lat float64
}
