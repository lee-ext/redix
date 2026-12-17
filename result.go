package redix

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"sync"
)

// ErrResultRead means a result has been consumed or a Value has no reply left.
var ErrResultRead = errors.New("redix: result already read")

// BaseRes holds a command reply. Read-only decoders use value receivers and can
// be called repeatedly, concurrently, or chained directly after Exec, including
// after a conversion error. Take requires exclusive ownership of the result and
// all views of its data.
type BaseRes struct {
	state _ResState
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
		return _ErrNoConn
	}
	return r.err
}

func newBaseRes(reply Value, err error) BaseRes {
	if reply.raw == nil && err == nil {
		err = _ErrNoConn
	}
	return BaseRes{state: _ResPending, data: reply, err: err}
}

// reply normalizes _ErrNil to RESP null without transferring ownership.
func (r BaseRes) reply() (Value, error) {
	if r.state == _ResUnset {
		return Value{}, _ErrNoConn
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
func (r BaseRes) GetJSON[T any](opts ...json.Options) (T, bool, error) {
	reply, err := r.reply()
	if err != nil {
		return *new(T), false, err
	}
	return reply.GetJSON[T](opts...)
}

// MGetJSON decodes an array of JSON bulk strings into []T using encoding/json/v2.
// Null elements return their zero value with present[i] == false.
func (r BaseRes) MGetJSON[T any](opts ...json.Options) ([]T, []bool, error) {
	reply, err := r.reply()
	if err != nil {
		return nil, nil, err
	}
	return reply.MGetJSON[T](opts...)
}

// Take consumes the result even on error and transfers a bulk string payload
// when possible. Retire all copies and views before calling Take.
// The returned string or writable byte slice remains valid after connection close.
func (r *BaseRes) Take[T OwnedType]() (T, bool, error) {
	if r == nil {
		return *new(T), false, _ErrNoConn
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

// GetMap decodes an RESP map or an array of nested key-value pairs. Null
// replies return an empty map. Pairs with a null key or value are omitted.
func (r BaseRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return decodeResult(r, Value.GetMap[K, V])
}

// GetMapFlat decodes an array of alternating keys and values into a map.
// Null replies, keys, and values are handled as in GetMap.
func (r BaseRes) GetMapFlat[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return decodeResult(r, Value.GetMapFlat[K, V])
}

// GetT2 decodes one 2-field tuple and its presence flags.
func (r BaseRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return decodeWithPresence(r, Value.GetT2[R0, R1])
}

// MGetT2 decodes an RESP map or nested 2-field tuples in reply order,
// returning parallel slices of tuples and per-field presence flags.
func (r BaseRes) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	return decodeWithPresence(r, Value.MGetT2[R0, R1])
}

// MGetT2Flat groups a flat reply into 2-field tuples with parallel presence flags.
func (r BaseRes) MGetT2Flat[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	return decodeWithPresence(r, Value.MGetT2Flat[R0, R1])
}

// GetT3 decodes one 3-field tuple and its presence flags.
func (r BaseRes) GetT3[R0, R1, R2 RedisType]() (T3[R0, R1, R2], [3]bool, error) {
	return decodeWithPresence(r, Value.GetT3[R0, R1, R2])
}

// MGetT3 decodes nested 3-field tuples and their parallel presence flags.
func (r BaseRes) MGetT3[R0, R1, R2 RedisType]() ([]T3[R0, R1, R2], [][3]bool, error) {
	return decodeWithPresence(r, Value.MGetT3[R0, R1, R2])
}

// MGetT3Flat groups a flat reply into 3-field tuples with parallel presence flags.
func (r BaseRes) MGetT3Flat[R0, R1, R2 RedisType]() ([]T3[R0, R1, R2], [][3]bool, error) {
	return decodeWithPresence(r, Value.MGetT3Flat[R0, R1, R2])
}

// GetT4 decodes one 4-field tuple and its presence flags.
func (r BaseRes) GetT4[R0, R1, R2, R3 RedisType]() (T4[R0, R1, R2, R3], [4]bool, error) {
	return decodeWithPresence(r, Value.GetT4[R0, R1, R2, R3])
}

// MGetT4 decodes nested 4-field tuples and their parallel presence flags.
func (r BaseRes) MGetT4[R0, R1, R2, R3 RedisType]() ([]T4[R0, R1, R2, R3], [][4]bool, error) {
	return decodeWithPresence(r, Value.MGetT4[R0, R1, R2, R3])
}

// MGetT4Flat groups a flat reply into 4-field tuples with parallel presence flags.
func (r BaseRes) MGetT4Flat[R0, R1, R2, R3 RedisType]() ([]T4[R0, R1, R2, R3], [][4]bool, error) {
	return decodeWithPresence(r, Value.MGetT4Flat[R0, R1, R2, R3])
}

// GetT5 decodes one 5-field tuple and its presence flags.
func (r BaseRes) GetT5[R0, R1, R2, R3, R4 RedisType]() (T5[R0, R1, R2, R3, R4], [5]bool, error) {
	return decodeWithPresence(r, Value.GetT5[R0, R1, R2, R3, R4])
}

// MGetT5 decodes nested 5-field tuples and their parallel presence flags.
func (r BaseRes) MGetT5[R0, R1, R2, R3, R4 RedisType]() ([]T5[R0, R1, R2, R3, R4], [][5]bool, error) {
	return decodeWithPresence(r, Value.MGetT5[R0, R1, R2, R3, R4])
}

// MGetT5Flat groups a flat reply into 5-field tuples with parallel presence flags.
func (r BaseRes) MGetT5Flat[R0, R1, R2, R3, R4 RedisType]() ([]T5[R0, R1, R2, R3, R4], [][5]bool, error) {
	return decodeWithPresence(r, Value.MGetT5Flat[R0, R1, R2, R3, R4])
}

// GetT6 decodes one 6-field tuple and its presence flags.
func (r BaseRes) GetT6[R0, R1, R2, R3, R4, R5 RedisType]() (T6[R0, R1, R2, R3, R4, R5], [6]bool, error) {
	return decodeWithPresence(r, Value.GetT6[R0, R1, R2, R3, R4, R5])
}

// MGetT6 decodes nested 6-field tuples and their parallel presence flags.
func (r BaseRes) MGetT6[R0, R1, R2, R3, R4, R5 RedisType]() ([]T6[R0, R1, R2, R3, R4, R5], [][6]bool, error) {
	return decodeWithPresence(r, Value.MGetT6[R0, R1, R2, R3, R4, R5])
}

// MGetT6Flat groups a flat reply into 6-field tuples with parallel presence flags.
func (r BaseRes) MGetT6Flat[R0, R1, R2, R3, R4, R5 RedisType]() ([]T6[R0, R1, R2, R3, R4, R5], [][6]bool, error) {
	return decodeWithPresence(r, Value.MGetT6Flat[R0, R1, R2, R3, R4, R5])
}

// GetT7 decodes one 7-field tuple and its presence flags.
func (r BaseRes) GetT7[R0, R1, R2, R3, R4, R5, R6 RedisType]() (T7[R0, R1, R2, R3, R4, R5, R6], [7]bool, error) {
	return decodeWithPresence(r, Value.GetT7[R0, R1, R2, R3, R4, R5, R6])
}

// MGetT7 decodes nested 7-field tuples and their parallel presence flags.
func (r BaseRes) MGetT7[R0, R1, R2, R3, R4, R5, R6 RedisType]() ([]T7[R0, R1, R2, R3, R4, R5, R6], [][7]bool, error) {
	return decodeWithPresence(r, Value.MGetT7[R0, R1, R2, R3, R4, R5, R6])
}

// MGetT7Flat groups a flat reply into 7-field tuples with parallel presence flags.
func (r BaseRes) MGetT7Flat[R0, R1, R2, R3, R4, R5, R6 RedisType]() ([]T7[R0, R1, R2, R3, R4, R5, R6], [][7]bool, error) {
	return decodeWithPresence(r, Value.MGetT7Flat[R0, R1, R2, R3, R4, R5, R6])
}

// GetT8 decodes one 8-field tuple and its presence flags.
func (r BaseRes) GetT8[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() (T8[R0, R1, R2, R3, R4, R5, R6, R7], [8]bool, error) {
	return decodeWithPresence(r, Value.GetT8[R0, R1, R2, R3, R4, R5, R6, R7])
}

// MGetT8 decodes nested 8-field tuples and their parallel presence flags.
func (r BaseRes) MGetT8[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() ([]T8[R0, R1, R2, R3, R4, R5, R6, R7], [][8]bool, error) {
	return decodeWithPresence(r, Value.MGetT8[R0, R1, R2, R3, R4, R5, R6, R7])
}

// MGetT8Flat groups a flat reply into 8-field tuples with parallel presence flags.
func (r BaseRes) MGetT8Flat[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() ([]T8[R0, R1, R2, R3, R4, R5, R6, R7], [][8]bool, error) {
	return decodeWithPresence(r, Value.MGetT8Flat[R0, R1, R2, R3, R4, R5, R6, R7])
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
func (v Value) GetJSON[T any](opts ...json.Options) (T, bool, error) {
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
	if err := json.Unmarshal(payload, &result, opts...); err != nil {
		return *new(T), false, fmt.Errorf("redix: decode JSON: %w", err)
	}
	return result, true, nil
}

// MGetJSON decodes an array of JSON text values into []T using encoding/json/v2.
// Null elements have their zero value and present[i] == false.
func (v Value) MGetJSON[T any](opts ...json.Options) ([]T, []bool, error) {
	values, err := v.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	result := make([]T, values.Len())
	present := make([]bool, values.Len())
	for i := range values.Len() {
		item, ok, err := values.at(i).GetJSON[T](opts...)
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

func (v Value) flatArrayReply() (_ArrayView, error) {
	if v.Kind() == KindMap {
		return _ArrayView{}, v.convErr(KindMap, "array")
	}
	return v.arrayReply()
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

// GetMapFlat decodes an array of alternating keys and values into a map.
// Null replies, keys, and values are handled as in GetMap.
func (v Value) GetMapFlat[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	values, err := v.flatArrayReply()
	if err != nil {
		return nil, err
	}
	if values.Len()%2 != 0 {
		return nil, fmt.Errorf("redix: expected a multiple of 2 tuple elements, got %d", values.Len())
	}
	count := values.Len() / 2

	convertKey, convertValue := valueConverter[K](), valueConverter[V]()
	result := make(map[K]V, count)
	for i := range count {
		start := i * 2
		pair, present, err := getT2(values.slice(start, start+2), convertKey, convertValue)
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

// MGetT2 decodes an RESP map or nested 2-field tuples in reply order,
// returning parallel slices of tuples and per-field presence flags.
func (v Value) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	rows, err := v.arrayReply()
	if err != nil || len(rows.offsets) == 0 {
		return nil, nil, err
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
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

// MGetT2Flat groups a flat reply into 2-field tuples with parallel presence flags.
func (v Value) MGetT2Flat[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	values, err := v.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	if values.Len()%2 != 0 {
		return nil, nil, fmt.Errorf("redix: expected a multiple of 2 tuple elements, got %d", values.Len())
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	count := values.Len() / 2
	result := make([]T2[R0, R1], count)
	present := make([][2]bool, count)
	var errs []error
	for i := range result {
		start := i * 2
		row := values.slice(start, start+2)
		result[i], present[i], err = getT2(row, convert0, convert1)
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

// MGetT3Flat groups a flat reply into 3-field tuples with parallel presence flags.
func (v Value) MGetT3Flat[R0, R1, R2 RedisType]() ([]T3[R0, R1, R2], [][3]bool, error) {
	values, err := v.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	if values.Len()%3 != 0 {
		return nil, nil, fmt.Errorf("redix: expected a multiple of 3 tuple elements, got %d", values.Len())
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	count := values.Len() / 3
	result := make([]T3[R0, R1, R2], count)
	present := make([][3]bool, count)
	var errs []error
	for i := range result {
		start := i * 3
		row := values.slice(start, start+3)
		result[i], present[i], err = getT3(row, convert0, convert1, convert2)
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

// MGetT4Flat groups a flat reply into 4-field tuples with parallel presence flags.
func (v Value) MGetT4Flat[R0, R1, R2, R3 RedisType]() ([]T4[R0, R1, R2, R3], [][4]bool, error) {
	values, err := v.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	if values.Len()%4 != 0 {
		return nil, nil, fmt.Errorf("redix: expected a multiple of 4 tuple elements, got %d", values.Len())
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	convert3 := valueConverter[R3]()
	count := values.Len() / 4
	result := make([]T4[R0, R1, R2, R3], count)
	present := make([][4]bool, count)
	var errs []error
	for i := range result {
		start := i * 4
		row := values.slice(start, start+4)
		result[i], present[i], err = getT4(row, convert0, convert1, convert2, convert3)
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

// MGetT5Flat groups a flat reply into 5-field tuples with parallel presence flags.
func (v Value) MGetT5Flat[R0, R1, R2, R3, R4 RedisType]() ([]T5[R0, R1, R2, R3, R4], [][5]bool, error) {
	values, err := v.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	if values.Len()%5 != 0 {
		return nil, nil, fmt.Errorf("redix: expected a multiple of 5 tuple elements, got %d", values.Len())
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	convert3 := valueConverter[R3]()
	convert4 := valueConverter[R4]()
	count := values.Len() / 5
	result := make([]T5[R0, R1, R2, R3, R4], count)
	present := make([][5]bool, count)
	var errs []error
	for i := range result {
		start := i * 5
		row := values.slice(start, start+5)
		result[i], present[i], err = getT5(row, convert0, convert1, convert2, convert3, convert4)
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

// MGetT6Flat groups a flat reply into 6-field tuples with parallel presence flags.
func (v Value) MGetT6Flat[R0, R1, R2, R3, R4, R5 RedisType]() ([]T6[R0, R1, R2, R3, R4, R5], [][6]bool, error) {
	values, err := v.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	if values.Len()%6 != 0 {
		return nil, nil, fmt.Errorf("redix: expected a multiple of 6 tuple elements, got %d", values.Len())
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	convert3 := valueConverter[R3]()
	convert4 := valueConverter[R4]()
	convert5 := valueConverter[R5]()
	count := values.Len() / 6
	result := make([]T6[R0, R1, R2, R3, R4, R5], count)
	present := make([][6]bool, count)
	var errs []error
	for i := range result {
		start := i * 6
		row := values.slice(start, start+6)
		result[i], present[i], err = getT6(row, convert0, convert1, convert2, convert3, convert4, convert5)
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

// MGetT7Flat groups a flat reply into 7-field tuples with parallel presence flags.
func (v Value) MGetT7Flat[R0, R1, R2, R3, R4, R5, R6 RedisType]() ([]T7[R0, R1, R2, R3, R4, R5, R6], [][7]bool, error) {
	values, err := v.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	if values.Len()%7 != 0 {
		return nil, nil, fmt.Errorf("redix: expected a multiple of 7 tuple elements, got %d", values.Len())
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	convert3 := valueConverter[R3]()
	convert4 := valueConverter[R4]()
	convert5 := valueConverter[R5]()
	convert6 := valueConverter[R6]()
	count := values.Len() / 7
	result := make([]T7[R0, R1, R2, R3, R4, R5, R6], count)
	present := make([][7]bool, count)
	var errs []error
	for i := range result {
		start := i * 7
		row := values.slice(start, start+7)
		result[i], present[i], err = getT7(row, convert0, convert1, convert2, convert3, convert4, convert5, convert6)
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

// MGetT8Flat groups a flat reply into 8-field tuples with parallel presence flags.
func (v Value) MGetT8Flat[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() ([]T8[R0, R1, R2, R3, R4, R5, R6, R7], [][8]bool, error) {
	values, err := v.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	if values.Len()%8 != 0 {
		return nil, nil, fmt.Errorf("redix: expected a multiple of 8 tuple elements, got %d", values.Len())
	}
	convert0 := valueConverter[R0]()
	convert1 := valueConverter[R1]()
	convert2 := valueConverter[R2]()
	convert3 := valueConverter[R3]()
	convert4 := valueConverter[R4]()
	convert5 := valueConverter[R5]()
	convert6 := valueConverter[R6]()
	convert7 := valueConverter[R7]()
	count := values.Len() / 8
	result := make([]T8[R0, R1, R2, R3, R4, R5, R6, R7], count)
	present := make([][8]bool, count)
	var errs []error
	for i := range result {
		start := i * 8
		row := values.slice(start, start+8)
		result[i], present[i], err = getT8(row, convert0, convert1, convert2, convert3, convert4, convert5, convert6, convert7)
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
