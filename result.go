package redix

import (
	"errors"
	"fmt"
)

// ErrResultRead means a decoding call has already consumed the command result.
var ErrResultRead = errors.New("redix: result already read")

// BaseRes holds a command result that can be decoded once.
// Keep one variable per result and pass its address to helpers to preserve
// exclusive ownership of the reply.
// Use each result from one goroutine at a time.
type BaseRes struct {
	state resState
	replyData
}

type resState uint8

const (
	resUnset resState = iota
	resPending
	resRead
)

type replyData struct {
	data Value
	err  error
}

// Err returns the command error without consuming the result.
func (r *BaseRes) Err() error {
	if r == nil || r.state == resUnset {
		return errNoConn
	}
	return r.err
}

func newReplyData(reply Value, err error) replyData {
	if len(reply.raw) == 0 && err == nil {
		err = errNoConn
	}
	return replyData{data: reply, err: err}
}

// newBaseRes takes ownership of top-level bulk string reply bytes.
func newBaseRes(reply Value, err error) BaseRes {
	return BaseRes{state: resPending, replyData: newReplyData(reply, err)}
}

func receivedRes(reply Value, err error) *BaseRes {
	result := newBaseRes(reply, err)
	return &result
}

// take transfers the reply out of the result and marks it as read.
func (r *BaseRes) take() replyData {
	if r == nil || r.state == resUnset {
		return replyData{err: errNoConn}
	}
	if r.state == resRead {
		return replyData{err: ErrResultRead}
	}
	reply := r.replyData
	r.data = Value{}
	r.state = resRead
	return reply
}

func (r *BaseRes) arrayReply() (ArrayView, error) {
	return r.take().arrayReply()
}

func (r *BaseRes) flatArrayReply() (ArrayView, error) {
	return r.take().flatArrayReply()
}

// arrayReply returns a zero ArrayView for null replies. Empty arrays retain
// their initial offset.
func (r replyData) arrayReply() (ArrayView, error) {
	array, err := ArrayView{}, r.err
	if err == nil {
		array, err = r.data.AsArray()
	}
	if errors.Is(err, ErrNil) {
		return ArrayView{}, nil
	}
	return array, err
}

func (r replyData) flatArrayReply() (ArrayView, error) {
	if kind := r.data.Kind(); kind == KindMap && r.err == nil {
		return ArrayView{}, r.data.convErr(kind, "ArrayView")
	}
	return r.arrayReply()
}

// RedisType is a target for converting one Redis reply or one element of a
// collection.
type RedisType interface {
	int32 | int64 | float64 | bool | string | []byte | GeoPos | Value
}

type _ConvFunc[T any] = func(Value) (T, error)

func getConvFunc[T RedisType]() _ConvFunc[T] {
	var converter any
	switch any(*new(T)).(type) {
	case int32:
		converter = Value.ToInt32
	case int64:
		converter = Value.ToInt64
	case float64:
		converter = Value.ToFloat64
	case bool:
		converter = Value.ToBool
	case string:
		converter = Value.ToString
	case []byte:
		converter = Value.ToBytes
	case GeoPos:
		converter = Value.ToGeoPos
	case Value:
		converter = Value.toValue
	default:
		panic("redix: missing RedisType converter")
	}
	return converter.(_ConvFunc[T])
}

// Get decodes the result to one value of type T.
// A null reply or ErrNil returns the zero value, false, and a nil error.
// For a bulk string result, Get[[]byte] and Get[string] take ownership of its
// payload without copying it. The returned value remains valid after the
// connection closes, and a returned []byte belongs to the caller.
func (r *BaseRes) Get[T RedisType]() (T, bool, error) {
	reply := r.take()
	var value T
	err := reply.err
	if err == nil {
		convert := getConvFunc[T]()
		if reply.data.Kind() == KindBulkStr {
			if bytesView, ok := any(Value.toBytesView).(_ConvFunc[T]); ok {
				convert = bytesView
			} else if stringView, ok := any(Value.transferString).(_ConvFunc[T]); ok {
				convert = stringView
			}
		}
		value, err = convert(reply.data)
	}
	if err != nil {
		var zero T
		if errors.Is(err, ErrNil) {
			return zero, false, nil
		}
		return zero, false, err
	}
	return value, true, nil
}

// MGet decodes an array or set and returns a presence flag for each item.
// A null item leaves the corresponding value at its zero value.
func (r *BaseRes) MGet[T RedisType]() ([]T, []bool, error) {
	return r.take().mget[T]()
}

func (r replyData) mget[T RedisType]() ([]T, []bool, error) {
	var values ArrayView
	var err error
	if r.data.Kind() == KindSet && r.err == nil {
		values, err = r.data.indexItems(KindSet)
	} else {
		values, err = r.arrayReply()
	}
	if err != nil || len(values.offsets) == 0 {
		return nil, nil, err
	}
	convert := getConvFunc[T]()
	result := make([]T, values.Len())
	present := make([]bool, values.Len())
	for i := range values.Len() {
		result[i], err = convert(values.at(i))
		if err != nil && err != ErrNil {
			return nil, nil, fmt.Errorf("redix: array element %d: %w", i, err)
		}
		present[i] = err == nil
	}
	return result, present, nil
}

func tupleFieldErrors(present []bool, fieldErrors []error) error {
	var errs []error
	for i, err := range fieldErrors {
		present[i] = err == nil
		if err != nil && err != ErrNil {
			errs = append(errs, fmt.Errorf("redix: tuple field %d: %w", i, err))
		}
	}
	return errors.Join(errs...)
}

// GetMap decodes an RESP map or an array of nested key-value pairs. Null
// replies return an empty map. Pairs with a null key or value are omitted.
func (r *BaseRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	reply := r.take()
	return reply.getMap[K, V]()
}

func (r replyData) getMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	rows, err := r.arrayReply()
	if err != nil {
		return nil, err
	}

	convertKey, convertValue := getConvFunc[K](), getConvFunc[V]()
	result := make(map[K]V, rows.Len())
	for i := range rows.Len() {
		row, err := rows.at(i).AsArray()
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
func (r *BaseRes) GetMapFlat[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	reply := r.take()
	return reply.getMapFlat[K, V]()
}

func (r replyData) getMapFlat[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	values, err := r.flatArrayReply()
	if err != nil {
		return nil, err
	}
	if values.Len()%2 != 0 {
		return nil, fmt.Errorf("redix: expected a multiple of 2 tuple elements, got %d", values.Len())
	}
	count := values.Len() / 2

	convertKey, convertValue := getConvFunc[K](), getConvFunc[V]()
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
func (r *BaseRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T2[R0, R1]{}, [2]bool{}, err
	}
	return getT2(values, getConvFunc[R0](), getConvFunc[R1]())
}

// MGetT2 decodes an RESP map or nested 2-field tuples in reply order.
// Each returned tuple includes its field presence flags.
func (r *BaseRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	reply := r.take()
	return reply.mgetT2[R0, R1]()
}

func (r replyData) mgetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	rows, err := r.arrayReply()
	if err != nil || len(rows.offsets) == 0 {
		return nil, err
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	result := make([]T2[T2[R0, R1], [2]bool], rows.Len())
	var errs []error
	for i := range result {
		row, err := rows.at(i).AsArray()
		if err == nil {
			result[i].V0, result[i].V1, err = getT2(row, convert0, convert1)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

// MGetT2Flat groups a flat reply into 2-field tuples with presence flags.
func (r *BaseRes) MGetT2Flat[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	reply := r.take()
	return reply.mgetT2Flat[R0, R1]()
}

func (r replyData) mgetT2Flat[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	values, err := r.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	if values.Len()%2 != 0 {
		return nil, fmt.Errorf("redix: expected a multiple of 2 tuple elements, got %d", values.Len())
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	result := make([]T2[T2[R0, R1], [2]bool], values.Len()/2)
	var errs []error
	for i := range result {
		start := i * 2
		row := values.slice(start, start+2)
		result[i].V0, result[i].V1, err = getT2(row, convert0, convert1)
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

func getT2[R0, R1 RedisType](row ArrayView, convert0 _ConvFunc[R0], convert1 _ConvFunc[R1]) (T2[R0, R1], [2]bool, error) {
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
func (r *BaseRes) GetT3[R0, R1, R2 RedisType]() (T3[R0, R1, R2], [3]bool, error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T3[R0, R1, R2]{}, [3]bool{}, err
	}
	return getT3(values, getConvFunc[R0](), getConvFunc[R1](), getConvFunc[R2]())
}

// MGetT3 decodes nested 3-field tuples and their presence flags.
func (r *BaseRes) MGetT3[R0, R1, R2 RedisType]() ([]T2[T3[R0, R1, R2], [3]bool], error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	result := make([]T2[T3[R0, R1, R2], [3]bool], values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).AsArray()
		if err == nil {
			result[i].V0, result[i].V1, err = getT3(row, convert0, convert1, convert2)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

// MGetT3Flat groups a flat reply into 3-field tuples with presence flags.
func (r *BaseRes) MGetT3Flat[R0, R1, R2 RedisType]() ([]T2[T3[R0, R1, R2], [3]bool], error) {
	values, err := r.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	if values.Len()%3 != 0 {
		return nil, fmt.Errorf("redix: expected a multiple of 3 tuple elements, got %d", values.Len())
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	result := make([]T2[T3[R0, R1, R2], [3]bool], values.Len()/3)
	var errs []error
	for i := range result {
		start := i * 3
		row := values.slice(start, start+3)
		result[i].V0, result[i].V1, err = getT3(row, convert0, convert1, convert2)
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

func getT3[R0, R1, R2 RedisType](row ArrayView, convert0 _ConvFunc[R0], convert1 _ConvFunc[R1], convert2 _ConvFunc[R2]) (T3[R0, R1, R2], [3]bool, error) {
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
func (r *BaseRes) GetT4[R0, R1, R2, R3 RedisType]() (T4[R0, R1, R2, R3], [4]bool, error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T4[R0, R1, R2, R3]{}, [4]bool{}, err
	}
	return getT4(values, getConvFunc[R0](), getConvFunc[R1](), getConvFunc[R2](), getConvFunc[R3]())
}

// MGetT4 decodes nested 4-field tuples and their presence flags.
func (r *BaseRes) MGetT4[R0, R1, R2, R3 RedisType]() ([]T2[T4[R0, R1, R2, R3], [4]bool], error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	convert3 := getConvFunc[R3]()
	result := make([]T2[T4[R0, R1, R2, R3], [4]bool], values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).AsArray()
		if err == nil {
			result[i].V0, result[i].V1, err = getT4(row, convert0, convert1, convert2, convert3)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

// MGetT4Flat groups a flat reply into 4-field tuples with presence flags.
func (r *BaseRes) MGetT4Flat[R0, R1, R2, R3 RedisType]() ([]T2[T4[R0, R1, R2, R3], [4]bool], error) {
	values, err := r.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	if values.Len()%4 != 0 {
		return nil, fmt.Errorf("redix: expected a multiple of 4 tuple elements, got %d", values.Len())
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	convert3 := getConvFunc[R3]()
	result := make([]T2[T4[R0, R1, R2, R3], [4]bool], values.Len()/4)
	var errs []error
	for i := range result {
		start := i * 4
		row := values.slice(start, start+4)
		result[i].V0, result[i].V1, err = getT4(row, convert0, convert1, convert2, convert3)
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

func getT4[R0, R1, R2, R3 RedisType](
	row ArrayView,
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
func (r *BaseRes) GetT5[R0, R1, R2, R3, R4 RedisType]() (T5[R0, R1, R2, R3, R4], [5]bool, error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T5[R0, R1, R2, R3, R4]{}, [5]bool{}, err
	}
	return getT5(values, getConvFunc[R0](), getConvFunc[R1](), getConvFunc[R2](), getConvFunc[R3](), getConvFunc[R4]())
}

// MGetT5 decodes nested 5-field tuples and their presence flags.
func (r *BaseRes) MGetT5[R0, R1, R2, R3, R4 RedisType]() ([]T2[T5[R0, R1, R2, R3, R4], [5]bool], error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	convert3 := getConvFunc[R3]()
	convert4 := getConvFunc[R4]()
	result := make([]T2[T5[R0, R1, R2, R3, R4], [5]bool], values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).AsArray()
		if err == nil {
			result[i].V0, result[i].V1, err = getT5(row, convert0, convert1, convert2, convert3, convert4)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

// MGetT5Flat groups a flat reply into 5-field tuples with presence flags.
func (r *BaseRes) MGetT5Flat[R0, R1, R2, R3, R4 RedisType]() ([]T2[T5[R0, R1, R2, R3, R4], [5]bool], error) {
	values, err := r.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	if values.Len()%5 != 0 {
		return nil, fmt.Errorf("redix: expected a multiple of 5 tuple elements, got %d", values.Len())
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	convert3 := getConvFunc[R3]()
	convert4 := getConvFunc[R4]()
	result := make([]T2[T5[R0, R1, R2, R3, R4], [5]bool], values.Len()/5)
	var errs []error
	for i := range result {
		start := i * 5
		row := values.slice(start, start+5)
		result[i].V0, result[i].V1, err = getT5(row, convert0, convert1, convert2, convert3, convert4)
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

func getT5[R0, R1, R2, R3, R4 RedisType](
	row ArrayView,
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
func (r *BaseRes) GetT6[R0, R1, R2, R3, R4, R5 RedisType]() (T6[R0, R1, R2, R3, R4, R5], [6]bool, error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T6[R0, R1, R2, R3, R4, R5]{}, [6]bool{}, err
	}
	return getT6(values, getConvFunc[R0](), getConvFunc[R1](), getConvFunc[R2](), getConvFunc[R3](), getConvFunc[R4](), getConvFunc[R5]())
}

// MGetT6 decodes nested 6-field tuples and their presence flags.
func (r *BaseRes) MGetT6[R0, R1, R2, R3, R4, R5 RedisType]() ([]T2[T6[R0, R1, R2, R3, R4, R5], [6]bool], error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	convert3 := getConvFunc[R3]()
	convert4 := getConvFunc[R4]()
	convert5 := getConvFunc[R5]()
	result := make([]T2[T6[R0, R1, R2, R3, R4, R5], [6]bool], values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).AsArray()
		if err == nil {
			result[i].V0, result[i].V1, err = getT6(row, convert0, convert1, convert2, convert3, convert4, convert5)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

// MGetT6Flat groups a flat reply into 6-field tuples with presence flags.
func (r *BaseRes) MGetT6Flat[R0, R1, R2, R3, R4, R5 RedisType]() ([]T2[T6[R0, R1, R2, R3, R4, R5], [6]bool], error) {
	values, err := r.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	if values.Len()%6 != 0 {
		return nil, fmt.Errorf("redix: expected a multiple of 6 tuple elements, got %d", values.Len())
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	convert3 := getConvFunc[R3]()
	convert4 := getConvFunc[R4]()
	convert5 := getConvFunc[R5]()
	result := make([]T2[T6[R0, R1, R2, R3, R4, R5], [6]bool], values.Len()/6)
	var errs []error
	for i := range result {
		start := i * 6
		row := values.slice(start, start+6)
		result[i].V0, result[i].V1, err = getT6(row, convert0, convert1, convert2, convert3, convert4, convert5)
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

func getT6[R0, R1, R2, R3, R4, R5 RedisType](
	row ArrayView,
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
func (r *BaseRes) GetT7[R0, R1, R2, R3, R4, R5, R6 RedisType]() (T7[R0, R1, R2, R3, R4, R5, R6], [7]bool, error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T7[R0, R1, R2, R3, R4, R5, R6]{}, [7]bool{}, err
	}
	return getT7(values, getConvFunc[R0](), getConvFunc[R1](), getConvFunc[R2](), getConvFunc[R3](), getConvFunc[R4](), getConvFunc[R5](), getConvFunc[R6]())
}

// MGetT7 decodes nested 7-field tuples and their presence flags.
func (r *BaseRes) MGetT7[R0, R1, R2, R3, R4, R5, R6 RedisType]() ([]T2[T7[R0, R1, R2, R3, R4, R5, R6], [7]bool], error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	convert3 := getConvFunc[R3]()
	convert4 := getConvFunc[R4]()
	convert5 := getConvFunc[R5]()
	convert6 := getConvFunc[R6]()
	result := make([]T2[T7[R0, R1, R2, R3, R4, R5, R6], [7]bool], values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).AsArray()
		if err == nil {
			result[i].V0, result[i].V1, err = getT7(row, convert0, convert1, convert2, convert3, convert4, convert5, convert6)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

// MGetT7Flat groups a flat reply into 7-field tuples with presence flags.
func (r *BaseRes) MGetT7Flat[R0, R1, R2, R3, R4, R5, R6 RedisType]() ([]T2[T7[R0, R1, R2, R3, R4, R5, R6], [7]bool], error) {
	values, err := r.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	if values.Len()%7 != 0 {
		return nil, fmt.Errorf("redix: expected a multiple of 7 tuple elements, got %d", values.Len())
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	convert3 := getConvFunc[R3]()
	convert4 := getConvFunc[R4]()
	convert5 := getConvFunc[R5]()
	convert6 := getConvFunc[R6]()
	result := make([]T2[T7[R0, R1, R2, R3, R4, R5, R6], [7]bool], values.Len()/7)
	var errs []error
	for i := range result {
		start := i * 7
		row := values.slice(start, start+7)
		result[i].V0, result[i].V1, err = getT7(row, convert0, convert1, convert2, convert3, convert4, convert5, convert6)
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

func getT7[R0, R1, R2, R3, R4, R5, R6 RedisType](
	row ArrayView,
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
func (r *BaseRes) GetT8[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() (T8[R0, R1, R2, R3, R4, R5, R6, R7], [8]bool, error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return T8[R0, R1, R2, R3, R4, R5, R6, R7]{}, [8]bool{}, err
	}
	return getT8(values, getConvFunc[R0](), getConvFunc[R1](), getConvFunc[R2](), getConvFunc[R3](), getConvFunc[R4](), getConvFunc[R5](), getConvFunc[R6](), getConvFunc[R7]())
}

// MGetT8 decodes nested 8-field tuples and their presence flags.
func (r *BaseRes) MGetT8[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() ([]T2[T8[R0, R1, R2, R3, R4, R5, R6, R7], [8]bool], error) {
	values, err := r.arrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	convert3 := getConvFunc[R3]()
	convert4 := getConvFunc[R4]()
	convert5 := getConvFunc[R5]()
	convert6 := getConvFunc[R6]()
	convert7 := getConvFunc[R7]()
	result := make([]T2[T8[R0, R1, R2, R3, R4, R5, R6, R7], [8]bool], values.Len())
	var errs []error
	for i := range result {
		row, err := values.at(i).AsArray()
		if err == nil {
			result[i].V0, result[i].V1, err = getT8(row, convert0, convert1, convert2, convert3, convert4, convert5, convert6, convert7)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

// MGetT8Flat groups a flat reply into 8-field tuples with presence flags.
func (r *BaseRes) MGetT8Flat[R0, R1, R2, R3, R4, R5, R6, R7 RedisType]() ([]T2[T8[R0, R1, R2, R3, R4, R5, R6, R7], [8]bool], error) {
	values, err := r.flatArrayReply()
	if err != nil || len(values.offsets) == 0 {
		return nil, err
	}
	if values.Len()%8 != 0 {
		return nil, fmt.Errorf("redix: expected a multiple of 8 tuple elements, got %d", values.Len())
	}
	convert0 := getConvFunc[R0]()
	convert1 := getConvFunc[R1]()
	convert2 := getConvFunc[R2]()
	convert3 := getConvFunc[R3]()
	convert4 := getConvFunc[R4]()
	convert5 := getConvFunc[R5]()
	convert6 := getConvFunc[R6]()
	convert7 := getConvFunc[R7]()
	result := make([]T2[T8[R0, R1, R2, R3, R4, R5, R6, R7], [8]bool], values.Len()/8)
	var errs []error
	for i := range result {
		start := i * 8
		row := values.slice(start, start+8)
		result[i].V0, result[i].V1, err = getT8(row, convert0, convert1, convert2, convert3, convert4, convert5, convert6, convert7)
		if err != nil {
			errs = append(errs, fmt.Errorf("redix: tuple row %d: %w", i, err))
		}
	}
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

func getT8[R0, R1, R2, R3, R4, R5, R6, R7 RedisType](
	row ArrayView,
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
