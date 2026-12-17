package redix

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unsafe"
)

// _ErrNil indicates that a reply value is null.
var _ErrNil = errors.New("redix: nil returned")

var (
	_RESPCRLF              = []byte{'\r', '\n'}
	_RESPStreamEnd         = []byte{'.', '\r', '\n'}
	_RESPChunkedBlobHeader = []byte{'$', '?', '\r', '\n'}
	// A distinct address marks an unframed bulk payload without growing Value.
	_BulkPayload [3]uint32
)

// Value is a read-only view of a reply or one nested element. It keeps the
// reply bytes alive after the connection closes. Copies may be read concurrently.
// Use Get, MGet, tuple or map methods repeatedly. Take requires exclusive access.
type Value struct {
	raw          []byte
	arrayOffsets *[3]uint32 // A map entry's boundaries, or &_BulkPayload.
}

// _ArrayView is an indexed view of reply elements.
type _ArrayView struct {
	raw     []byte
	offsets []uint32 // Element boundaries, including the end of the last element.
	mapRows bool
}

// asArray indexes a RESP array or a map. Each map entry becomes a two-element
// array [key, value]. The view shares the reply bytes. A null reply returns ErrNil.
func (v Value) asArray() (_ArrayView, error) {
	kind := v.Kind()
	if kind != KindArray && kind != KindMap {
		return _ArrayView{}, v.convErr(kind, "array")
	}
	array, err := v.indexItems(kind)
	array.mapRows = kind == KindMap
	return array, err
}

func (v Value) indexItems(kind ValueKind) (_ArrayView, error) {
	if v.arrayOffsets != nil {
		return _ArrayView{raw: v.raw, offsets: v.arrayOffsets[:]}, nil
	}
	return v.indexItemsInto(kind, nil)
}

// The view borrows offsets until the caller finishes decoding its elements.
func (v Value) indexItemsInto(kind ValueKind, offsets []uint32) (_ArrayView, error) {
	if uint64(len(v.raw)) > math.MaxUint32 {
		return _ArrayView{}, _ProtocolError("RESP array exceeds index range")
	}
	remaining, count, ok := v.aggregate(kind)
	if !ok {
		return _ArrayView{}, _ProtocolError("invalid RESP array header")
	}
	// Even the shortest element needs a prefix followed by CRLF.
	if count > len(remaining)/3 {
		return _ArrayView{}, _ProtocolError("truncated RESP array")
	}

	if n := max(count, 0) + 1; cap(offsets) < n {
		offsets = make([]uint32, 1, n)
	} else {
		offsets = offsets[:1]
	}
	offsets[0] = uint32(len(v.raw) - len(remaining))
	for i := 0; i < count || count == _RESP3Streamed; i++ {
		if count == _RESP3Streamed && bytes.HasPrefix(remaining, _RESPStreamEnd) {
			if kind == KindMap && i%2 != 0 {
				return _ArrayView{}, _ProtocolError("streamed RESP map has an unmatched key")
			}
			remaining = remaining[len(_RESPStreamEnd):]
			break
		}
		next, err := skipDataValue(remaining, 1)
		if err != nil {
			return _ArrayView{}, fmt.Errorf("redix: array element %d: %w", i, err)
		}
		offsets = append(offsets, uint32(len(v.raw)-len(next)))
		remaining = next
	}
	if len(remaining) != 0 {
		return _ArrayView{}, _ProtocolError("unexpected bytes after RESP array")
	}
	return _ArrayView{raw: v.raw, offsets: offsets}, nil
}

// Len returns the number of elements in the array.
func (a _ArrayView) Len() int {
	count := max(len(a.offsets)-1, 0)
	if a.mapRows {
		return count / 2
	}
	return count
}

// Get returns the element at index as a view of the original bytes.
// An out-of-range index returns the zero Value and false.
func (a _ArrayView) Get(index int) (Value, bool) {
	if index < 0 || index >= a.Len() {
		return Value{}, false
	}
	return a.at(index), true
}

func (a _ArrayView) at(index int) Value {
	if a.mapRows {
		start := index * 2
		return Value{raw: a.raw, arrayOffsets: (*[3]uint32)(a.offsets[start : start+3])}
	}
	start, end := a.offsets[index], a.offsets[index+1]
	return Value{raw: a.raw[start:end:end]}
}

func (a _ArrayView) slice(start, end int) _ArrayView {
	return _ArrayView{raw: a.raw, offsets: a.offsets[start : end+1]}
}

// appendTo restores the RESP header and terminator for a standalone bulk
// string when combining pending replies into an array.
func (v Value) appendTo(frame *_RESPFrame) {
	if v.arrayOffsets != &_BulkPayload {
		frame.append(v.raw)
		return
	}
	var scratch [24]byte
	scratch[0] = '$'
	header := strconv.AppendInt(scratch[:1], int64(len(v.raw)), 10)
	frame.append(append(header, _RESPCRLF...))
	frame.append(v.raw)
	frame.append(_RESPCRLF)
}

// bulkValue takes ownership of a non-nil payload without its RESP framing.
func bulkValue(payload []byte) Value {
	return Value{raw: payload, arrayOffsets: &_BulkPayload}
}

func convertPayload[T RedisType](payload []byte) (T, error) {
	var result T
	var err error
	switch dst := any(&result).(type) {
	case *int:
		*dst, err = narrowInt(parseInt64(payload))
	case *int32:
		*dst, err = narrowInt32(parseInt64(payload))
	case *int64:
		*dst, err = parseInt64(payload)
	case *uint:
		*dst, err = narrowUint(parseUint64(payload))
	case *uint32:
		*dst, err = narrowUint32(parseUint64(payload))
	case *uint64:
		*dst, err = parseUint64(payload)
	case *float64:
		*dst, err = parseFloat64(payload)
	case *bool:
		*dst, err = parseBool(payload)
	case *string:
		*dst = payloadString(payload)
	case *[]byte:
		*dst = append([]byte{}, payload...)
	case *GeoPos:
		err = (Value{}).convErr(KindBulkStr, "array")
	case *Value:
		raw := make([]byte, len(payload))
		copy(raw, payload)
		*dst = bulkValue(raw)
	default:
		panic("redix: missing RedisType converter")
	}
	return result, err
}

func (v Value) toValue() (Value, error) {
	kind := v.Kind()
	if kind == KindNull || kind == KindInvalid || kind == KindSimpleErr || kind == KindBulkErr {
		return Value{}, v.convErr(kind, "Value")
	}
	return v, nil
}

func (v Value) serverError() error {
	kind := v.Kind()
	if kind == KindSimpleErr || kind == KindBulkErr {
		return v.convErr(kind, "reply")
	}
	return nil
}

// ValueKind identifies a RESP value. The constants match the wire prefixes,
// except that RESP2 null representations are normalized to KindNull.
type ValueKind byte

const (
	KindInvalid     ValueKind = 0
	KindSimpleStr   ValueKind = '+'
	KindSimpleErr   ValueKind = '-'
	KindInt64       ValueKind = ':'
	KindBulkStr     ValueKind = '$'
	KindArray       ValueKind = '*'
	KindNull        ValueKind = '_'
	KindBool        ValueKind = '#'
	KindFloat64     ValueKind = ','
	KindBigNum      ValueKind = '('
	KindBulkErr     ValueKind = '!'
	KindVerbatimStr ValueKind = '='
	KindMap         ValueKind = '%'
	KindAttributes  ValueKind = '|'
	KindSet         ValueKind = '~'
	KindPush        ValueKind = '>'
)

func (k ValueKind) String() string {
	switch k {
	case KindSimpleStr:
		return "SimpleStr"
	case KindSimpleErr:
		return "SimpleErr"
	case KindInt64:
		return "Int64"
	case KindBulkStr:
		return "BulkStr"
	case KindArray:
		return "Array"
	case KindNull:
		return "Null"
	case KindBool:
		return "Bool"
	case KindFloat64:
		return "Float64"
	case KindBigNum:
		return "BigNum"
	case KindBulkErr:
		return "BulkErr"
	case KindVerbatimStr:
		return "VerbatimStr"
	case KindMap:
		return "Map"
	case KindAttributes:
		return "Attributes"
	case KindSet:
		return "Set"
	case KindPush:
		return "Push"
	default:
		return "Invalid"
	}
}

// Kind reports the RESP type. The zero Value value has kind KindInvalid.
func (v Value) Kind() ValueKind {
	if v.arrayOffsets != nil {
		if v.arrayOffsets == &_BulkPayload {
			return KindBulkStr
		}
		return KindArray
	}
	if len(v.raw) == 0 {
		return KindInvalid
	}
	kind := ValueKind(v.raw[0])
	switch kind {
	case KindBulkStr, KindArray:
		if stringView(v.raw[1:]) == "-1\r\n" {
			return KindNull
		}
		return kind
	case KindSimpleStr, KindSimpleErr, KindInt64, KindNull, KindBool,
		KindFloat64, KindBigNum, KindBulkErr, KindVerbatimStr, KindMap,
		KindAttributes, KindSet, KindPush:
		return kind
	default:
		return KindInvalid
	}
}

// Len returns the number of immediate children. Each map entry counts as one
// child, and scalar values have no children.
func (v Value) Len() int {
	if v.arrayOffsets != nil && v.arrayOffsets != &_BulkPayload {
		return len(v.arrayOffsets) - 1
	}
	kind := v.Kind()
	remaining, count, ok := v.aggregate(kind)
	if !ok {
		return 0
	}
	if count == _RESP3Streamed {
		_, count, _ = skipDataItems(remaining, kind, count, 1)
	}
	if kind == KindMap {
		return count / 2
	}
	return count
}

func (v Value) aggregate(kind ValueKind) ([]byte, int, bool) {
	switch kind {
	case KindArray, KindMap, KindSet, KindPush, KindAttributes:
		header, remaining, ok := bytes.Cut(v.raw[1:], _RESPCRLF)
		if !ok {
			return nil, 0, false
		}
		count, err := dataItemCount(kind, header)
		return remaining, count, err == nil
	default:
		return nil, 0, false
	}
}

func dataItemCount(kind ValueKind, header []byte) (int, error) {
	allowStreamed := kind == KindArray || kind == KindMap || kind == KindSet
	if allowStreamed && stringView(header) == "?" {
		return _RESP3Streamed, nil
	}
	count, err := parseRESPLength(header)
	if err != nil {
		return 0, err
	}
	if kind == KindMap || kind == KindAttributes {
		if count > math.MaxInt/2 {
			return 0, _ProtocolError("too many RESP key-value pairs")
		}
		count *= 2
		if kind == KindAttributes {
			count++ // Attributes precede their decorated value.
		}
	}
	return count, nil
}

func skipDataItems(raw []byte, kind ValueKind, count, depth int) ([]byte, int, error) {
	for i := 0; i < count || count == _RESP3Streamed; i++ {
		if count == _RESP3Streamed && bytes.HasPrefix(raw, _RESPStreamEnd) {
			if kind == KindMap && i%2 != 0 {
				return nil, 0, _ProtocolError("streamed RESP map has an unmatched key")
			}
			return raw[3:], i, nil
		}
		next, err := skipDataValue(raw, depth)
		if err != nil {
			return nil, 0, err
		}
		raw = next
	}
	return raw, count, nil
}

// skipDataValue consumes one complete value without converting its contents.
func skipDataValue(raw []byte, depth int) ([]byte, error) {
	if depth > _MaxRESPDepth {
		return nil, _ProtocolError("reply nesting is too deep")
	}
	line, remaining, ok := bytes.Cut(raw, _RESPCRLF)
	if !ok || len(line) == 0 {
		return nil, _ProtocolError("invalid RESP header")
	}
	kind, header := ValueKind(line[0]), line[1:]
	switch kind {
	case KindSimpleStr, KindSimpleErr, KindInt64, KindNull, KindBool, KindFloat64, KindBigNum:
		return remaining, nil
	case KindBulkStr, KindBulkErr, KindVerbatimStr:
		if kind == KindBulkStr {
			switch stringView(header) {
			case "-1":
				return remaining, nil
			case "?":
				_, tail, err := readDataChunks(remaining, nil)
				return tail, err
			}
		}
		length, err := parseRESPLength(header)
		if err != nil {
			return nil, err
		}
		_, tail, err := splitDataBlob(remaining, length)
		return tail, err
	case KindArray, KindMap, KindSet, KindPush, KindAttributes:
		if kind == KindArray && stringView(header) == "-1" {
			return remaining, nil
		}
		count, err := dataItemCount(kind, header)
		if err != nil {
			return nil, err
		}
		tail, _, err := skipDataItems(remaining, kind, count, depth+1)
		return tail, err
	default:
		return nil, _ProtocolError("unexpected RESP type")
	}
}

// toInt64 converts integer replies, integer strings, booleans, and exact doubles.
func (v Value) toInt64() (int64, error) {
	kind := v.Kind()
	switch kind {
	case KindInt64, KindBigNum, KindSimpleStr, KindBulkStr, KindVerbatimStr:
		return v.parseInt64(kind)
	case KindBool:
		return v.boolNumber()
	case KindFloat64:
		value, err := v.parseFloat64(kind)
		if err != nil {
			return 0, err
		}
		if math.IsNaN(value) || value < -0x1p63 || value >= 0x1p63 {
			return 0, strconv.ErrRange
		}
		if math.Trunc(value) != value {
			return 0, fmt.Errorf("redix: cannot convert fractional double %g to int64", value)
		}
		return int64(value), nil
	default:
		return 0, v.convErr(kind, "int64")
	}
}

// toUint64 accepts the full range of unsigned SCAN cursors.
func (v Value) toUint64() (uint64, error) {
	kind := v.Kind()
	switch kind {
	case KindInt64, KindBigNum, KindSimpleStr, KindBulkStr, KindVerbatimStr:
		payload, err := v.payload(kind)
		if err != nil {
			return 0, err
		}
		return parseUint64(payload)
	case KindBool:
		number, err := v.boolNumber()
		return uint64(number), err
	case KindFloat64:
		number, err := v.parseFloat64(kind)
		if err != nil {
			return 0, err
		}
		if math.IsNaN(number) || number < 0 || number >= 0x1p64 {
			return 0, strconv.ErrRange
		}
		if math.Trunc(number) != number {
			return 0, fmt.Errorf("redix: cannot convert fractional double %g to uint64", number)
		}
		return uint64(number), nil
	default:
		return 0, v.convErr(kind, "uint64")
	}
}

// toInt follows toInt64 and checks that the result fits in int.
func (v Value) toInt() (int, error) {
	return narrowInt(v.toInt64())
}

func narrowInt(value int64, err error) (int, error) {
	if err != nil {
		return 0, err
	}
	if value < math.MinInt || value > math.MaxInt {
		return 0, strconv.ErrRange
	}
	return int(value), nil
}

// toInt32 follows toInt64 and checks that the result fits in int32.
func (v Value) toInt32() (int32, error) {
	return narrowInt32(v.toInt64())
}

func narrowInt32(value int64, err error) (int32, error) {
	if err != nil {
		return 0, err
	}
	if value < math.MinInt32 || value > math.MaxInt32 {
		return 0, strconv.ErrRange
	}
	return int32(value), nil
}

// toUint accepts the same inputs as toUint64 and checks for overflow.
func (v Value) toUint() (uint, error) {
	return narrowUint(v.toUint64())
}

func narrowUint(value uint64, err error) (uint, error) {
	if err != nil {
		return 0, err
	}
	if value > math.MaxUint {
		return 0, strconv.ErrRange
	}
	return uint(value), nil
}

// toUint32 accepts the same inputs as toUint64 and checks for overflow.
func (v Value) toUint32() (uint32, error) {
	return narrowUint32(v.toUint64())
}

func narrowUint32(value uint64, err error) (uint32, error) {
	if err != nil {
		return 0, err
	}
	if value > math.MaxUint32 {
		return 0, strconv.ErrRange
	}
	return uint32(value), nil
}

// toFloat64 converts numeric replies, numeric strings, and booleans.
func (v Value) toFloat64() (float64, error) {
	kind := v.Kind()
	switch kind {
	case KindInt64:
		value, err := v.parseInt64(kind)
		return float64(value), err
	case KindBool:
		value, err := v.boolNumber()
		return float64(value), err
	case KindFloat64, KindBigNum, KindSimpleStr, KindBulkStr, KindVerbatimStr:
		return v.parseFloat64(kind)
	default:
		return 0, v.convErr(kind, "float64")
	}
}

func (v Value) parseInt64(kind ValueKind) (int64, error) {
	payload, err := v.payload(kind)
	if err != nil {
		return 0, err
	}
	return parseInt64(payload)
}

func parseInt64(payload []byte) (int64, error) {
	return strconv.ParseInt(strings.TrimSpace(stringView(payload)), 10, 64)
}

func parseUint64(payload []byte) (uint64, error) {
	return strconv.ParseUint(strings.TrimSpace(stringView(payload)), 10, 64)
}

func (v Value) parseFloat64(kind ValueKind) (float64, error) {
	payload, err := v.payload(kind)
	if err != nil {
		return 0, err
	}
	return parseFloat64(payload)
}

func parseFloat64(payload []byte) (float64, error) {
	return strconv.ParseFloat(strings.TrimSpace(stringView(payload)), 64)
}

// stringView borrows payload. Callers must keep the bytes immutable while the
// view is live and retain the view only after transferring exclusive ownership.
func stringView(payload []byte) string {
	return unsafe.String(unsafe.SliceData(payload), len(payload))
}

// toBool converts boolean and numeric replies or strings. Nonzero numbers
// are true. NaN cannot be converted to bool.
func (v Value) toBool() (bool, error) {
	kind := v.Kind()
	switch kind {
	case KindBool:
		value, err := v.boolNumber()
		return value != 0, err
	case KindInt64:
		value, err := v.parseInt64(kind)
		return err == nil && value != 0, err
	case KindFloat64, KindBigNum:
		return numberBool(v.parseFloat64(kind))
	case KindSimpleStr, KindBulkStr, KindVerbatimStr:
		payload, err := v.payload(kind)
		if err != nil {
			return false, err
		}
		return parseBool(payload)
	default:
		return false, v.convErr(kind, "bool")
	}
}

func parseBool(payload []byte) (bool, error) {
	text := strings.TrimSpace(stringView(payload))
	if value, err := strconv.ParseBool(text); err == nil {
		return value, nil
	}
	return numberBool(strconv.ParseFloat(text, 64))
}

func numberBool(number float64, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	if math.IsNaN(number) {
		return false, errors.New("redix: cannot convert NaN to bool")
	}
	return number != 0, nil
}

func (v Value) boolNumber() (int64, error) {
	switch stringView(v.raw) {
	case "#t\r\n":
		return 1, nil
	case "#f\r\n":
		return 0, nil
	default:
		return 0, _ProtocolError("invalid RESP boolean")
	}
}

// toString returns a string copy of the contents or of a number or boolean's
// text representation. The returned string does not share the reply buffer.
func (v Value) toString() (string, error) {
	payload, err := v.toBytesView()
	if err != nil {
		return "", err
	}
	return payloadString(payload), nil
}

func payloadString(payload []byte) string {
	switch stringView(payload) {
	case "OK":
		return "OK"
	case "PONG":
		return "PONG"
	default:
		return string(payload)
	}
}

// toBytes returns a caller-owned byte copy of the same contents as toString.
// The caller can modify the returned slice without affecting the reply.
func (v Value) toBytes() ([]byte, error) {
	payload, err := v.toBytesView()
	if err != nil {
		return nil, err
	}
	return v.ownedPayload(payload), nil
}

// transferString takes ownership of the bulk string payload. The caller must
// own the reply exclusively and give up writable access to its bytes.
func (v Value) transferString() (string, error) {
	payload, err := v.toBytesView()
	if err != nil {
		return "", err
	}
	return stringView(payload), nil
}

func (v Value) ownedPayload(payload []byte) []byte {
	if v.arrayOffsets != &_BulkPayload && bytes.HasPrefix(v.raw, _RESPChunkedBlobHeader) {
		return payload // The chunks were already copied into a new buffer.
	}
	return bytes.Clone(payload)
}

// toGeoPos decodes an array of [longitude, latitude].
func (v Value) toGeoPos() (GeoPos, error) {
	array, err := v.asArray()
	if err != nil {
		return GeoPos{}, err
	}
	if array.Len() != 2 {
		return GeoPos{}, fmt.Errorf("redix: expected 2 position fields, got %d", array.Len())
	}
	lng, err := array.at(0).toFloat64()
	if err != nil {
		return GeoPos{}, fmt.Errorf("redix: longitude: %w", err)
	}
	lat, err := array.at(1).toFloat64()
	if err != nil {
		return GeoPos{}, fmt.Errorf("redix: latitude: %w", err)
	}
	return GeoPos{Lng: lng, Lat: lat}, nil
}

// String prints the current value's type and contents for debugging.
// Containers print their size without formatting their children.
func (v Value) String() string {
	kind := v.Kind()
	switch kind {
	case KindInvalid, KindNull:
		return kind.String()
	case KindArray, KindMap, KindAttributes, KindSet, KindPush:
		return fmt.Sprintf("%s(len=%d)", kind, v.Len())
	case KindInt64:
		if value, err := v.parseInt64(kind); err == nil {
			return fmt.Sprintf("%s(%d)", kind, value)
		}
	case KindFloat64:
		if value, err := v.parseFloat64(kind); err == nil {
			return fmt.Sprintf("%s(%g)", kind, value)
		}
	case KindBool:
		if value, err := v.boolNumber(); err == nil {
			return fmt.Sprintf("%s(%t)", kind, value != 0)
		}
	case KindBigNum:
		if payload, err := v.payload(kind); err == nil {
			return fmt.Sprintf("%s(%s)", kind, payload)
		}
	default:
		if payload, err := v.payload(kind); err == nil {
			return fmt.Sprintf("%s(%q)", kind, payload)
		}
	}
	return fmt.Sprintf("%s(invalid)", kind)
}

// toBytesView aliases the reply payload when possible. Only the exclusive
// owner of the reply may modify the returned bytes.
func (v Value) toBytesView() ([]byte, error) {
	kind := v.Kind()
	switch kind {
	case KindSimpleStr, KindBulkStr, KindVerbatimStr, KindInt64, KindFloat64, KindBigNum:
		payload, err := v.payload(kind)
		return payload[:len(payload):len(payload)], err
	case KindBool:
		value, err := v.boolNumber()
		if err != nil {
			return nil, err
		}
		return strconv.AppendBool(nil, value != 0), nil
	default:
		return nil, v.convErr(kind, "string")
	}
}

func (v Value) convErr(kind ValueKind, target string) error {
	if kind == KindInvalid && v.raw == nil {
		return ErrResultRead
	}
	switch kind {
	case KindNull:
		return _ErrNil
	case KindSimpleErr, KindBulkErr:
		payload, err := v.payload(kind)
		if err != nil {
			return err
		}
		return Error(payload)
	default:
		return fmt.Errorf("redix: cannot convert %s to %s", kind, target)
	}
}

// payload returns a scalar's contents, unwrapping its RESP frame if present.
func (v Value) payload(kind ValueKind) ([]byte, error) {
	if v.arrayOffsets == &_BulkPayload {
		return v.raw, nil
	}
	if kind != KindBulkStr && kind != KindBulkErr && kind != KindVerbatimStr {
		line, ok := bytes.CutSuffix(v.raw[1:], _RESPCRLF)
		if !ok {
			return nil, _ProtocolError("bad response line terminator")
		}
		return line, nil
	}

	header, payload, ok := bytes.Cut(v.raw[1:], _RESPCRLF)
	if !ok {
		return nil, _ProtocolError("bad bulk string header")
	}
	if kind == KindBulkStr && stringView(header) == "?" {
		value, rest, err := readDataChunks(payload, []byte{})
		if err != nil {
			return nil, err
		}
		if len(rest) != 0 {
			return nil, _ProtocolError("unexpected bytes after RESP blob chunks")
		}
		return value, nil
	}
	length, err := parseRESPLength(header)
	if err != nil {
		return nil, err
	}
	payload, rest, err := splitDataBlob(payload, length)
	if err != nil || len(rest) != 0 {
		return nil, _ProtocolError("bad bulk string format")
	}
	if kind == KindVerbatimStr {
		const formatLength = 3
		if len(payload) <= formatLength || payload[formatLength] != ':' {
			return nil, _ProtocolError("invalid RESP verbatim string")
		}
		payload = payload[formatLength+1:]
	}
	return payload, nil
}

// readDataChunks collects the contents in dst. A nil dst skips the chunks.
func readDataChunks(raw, dst []byte) (payload, rest []byte, err error) {
	for {
		chunk, rest, err := splitDataChunk(raw)
		if err != nil {
			return nil, nil, err
		}
		if len(chunk) == 0 {
			return dst, rest, nil
		}
		if dst != nil {
			dst = append(dst, chunk...)
		}
		raw = rest
	}
}

func splitDataChunk(raw []byte) (chunk, rest []byte, err error) {
	header, rest, ok := bytes.Cut(raw, _RESPCRLF)
	if !ok || len(header) == 0 || header[0] != ';' {
		return nil, nil, _ProtocolError("invalid RESP blob chunk")
	}
	length, err := parseRESPLength(header[1:])
	if err != nil {
		return nil, nil, err
	}
	if length == 0 {
		return nil, rest, nil
	}
	return splitDataBlob(rest, length)
}

func splitDataBlob(raw []byte, length int) (payload, rest []byte, err error) {
	if length > len(raw)-2 || stringView(raw[length:length+2]) != "\r\n" {
		return nil, nil, _ProtocolError("bad bulk string format")
	}
	return raw[:length], raw[length+2:], nil
}
