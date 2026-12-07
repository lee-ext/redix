//go:build redix_whitebox

package redix

import (
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValueScalars(t *testing.T) {
	bulk := Value{raw: []byte("$2\r\n42\r\n")}
	value, err := bulk.ToInt64()
	require.NoError(t, err)
	require.Equal(t, int64(42), value)
	require.Equal(t, `BulkStr("42")`, bulk.String())

	binary := Value{raw: []byte("$3\r\na\x00b\r\n")}
	raw, err := binary.ToBytes()
	require.NoError(t, err)
	require.Equal(t, []byte{'a', 0, 'b'}, raw)
	raw[0] = 'z'
	text, err := binary.ToString()
	require.NoError(t, err)
	require.Equal(t, "a\x00b", text)

	integer := Value{raw: []byte(":-2147483648\r\n")}
	small, err := integer.ToInt32()
	require.NoError(t, err)
	require.Equal(t, int32(math.MinInt32), small)
	require.Equal(t, "Int64(-2147483648)", integer.String())
	_, err = (Value{raw: []byte(":2147483648\r\n")}).ToInt32()
	require.ErrorIs(t, err, strconv.ErrRange)

	double := Value{raw: []byte(",1.25\r\n")}
	float, err := double.ToFloat64()
	require.NoError(t, err)
	require.Equal(t, 1.25, float)
	require.Equal(t, "Float64(1.25)", double.String())
	boolean := Value{raw: []byte("#t\r\n")}
	truth, err := boolean.ToBool()
	require.NoError(t, err)
	require.True(t, truth)
	require.Equal(t, "Bool(true)", boolean.String())

	for _, wire := range []string{"$-1\r\n", "*-1\r\n", "_\r\n"} {
		null := Value{raw: []byte(wire)}
		require.Equal(t, KindNull, null.Kind())
		require.Equal(t, "Null", null.String())
		_, err := null.ToString()
		require.ErrorIs(t, err, ErrNil)
	}
	require.Equal(t, "Invalid", (Value{}).String())
	_, err = (Value{raw: []byte("-ERR invalid\r\n")}).ToInt64()
	require.ErrorIs(t, err, Error("ERR invalid"))
	_, err = boolean.ToGeoPos()
	require.ErrorContains(t, err, "cannot convert Bool to ArrayView")
	_, err = (Value{raw: []byte("%2\r\n+lng\r\n:1\r\n+lat\r\n:2\r\n")}).ToGeoPos()
	require.Error(t, err)
}

func TestValueScalarConversions(t *testing.T) {
	for _, tt := range []struct {
		wire string
		want float64
	}{
		{",1.25\r\n", 1.25}, {":42\r\n", 42}, {"#t\r\n", 1},
		{"+ 1.25 \r\n", 1.25}, {"$4\r\n2.50\r\n", 2.5}, {"=7\r\ntxt:2.5\r\n", 2.5},
	} {
		value, err := (Value{raw: []byte(tt.wire)}).ToFloat64()
		require.NoError(t, err, "%q", tt.wire)
		require.Equal(t, tt.want, value, "%q", tt.wire)
	}
	for _, wire := range []string{"+42\r\n", "(42\r\n", ",42.0\r\n"} {
		value, err := (Value{raw: []byte(wire)}).ToInt64()
		require.NoError(t, err)
		require.Equal(t, int64(42), value)
	}
	_, err := (Value{raw: []byte(",1.25\r\n")}).ToInt64()
	require.ErrorContains(t, err, "fractional double")
	_, err = (Value{raw: []byte(",9223372036854775808\r\n")}).ToInt64()
	require.ErrorIs(t, err, strconv.ErrRange)
	for _, tt := range []struct {
		wire string
		want bool
	}{
		{"+true\r\n", true}, {",-0.5\r\n", true}, {"$3\r\n0.0\r\n", false},
	} {
		value, err := (Value{raw: []byte(tt.wire)}).ToBool()
		require.NoError(t, err)
		require.Equal(t, tt.want, value)
	}
	for _, wire := range []string{",nan\r\n", "+NaN\r\n"} {
		_, err := (Value{raw: []byte(wire)}).ToBool()
		require.ErrorContains(t, err, "cannot convert NaN to bool")
	}
	_, err = (Value{raw: []byte("+invalid\r\n")}).ToBool()
	require.ErrorIs(t, err, strconv.ErrSyntax)
	text, err := (Value{raw: []byte("#t\r\n")}).ToString()
	require.NoError(t, err)
	require.Equal(t, "true", text)
	value, err := (Value{raw: []byte(",2.5\r\n")}).ToBytes()
	require.NoError(t, err)
	require.Equal(t, []byte("2.5"), value)
}

func TestValueTextOwnership(t *testing.T) {
	raw := []byte("+ invalid \r\n")
	value := Value{raw: raw}
	text, err := value.ToString()
	require.NoError(t, err)
	data, err := value.ToBytes()
	require.NoError(t, err)
	_, intErr := value.ToInt64()
	_, floatErr := value.ToFloat64()
	_, boolErr := value.ToBool()

	copy(raw[2:], "changed")
	require.Equal(t, " invalid ", text)
	require.Equal(t, []byte(" invalid "), data)
	for _, err := range []error{intErr, floatErr, boolErr} {
		var parseErr *strconv.NumError
		require.ErrorAs(t, err, &parseErr)
		require.Equal(t, "invalid", parseErr.Num)
	}
}

func TestResultData(t *testing.T) {
	result := resultFromTestReply([]any{int64(7), nil, []any{float64(1.25), "2.5"}, Error("ERR embedded")}, nil)
	data, present, err := result.Get[Value]()
	require.NoError(t, err)
	require.True(t, present)
	array, err := data.AsArray()
	require.NoError(t, err)
	require.Equal(t, 4, array.Len())
	null, ok := array.Get(1)
	require.True(t, ok)
	require.Equal(t, KindNull, null.Kind())
	position, ok := array.Get(2)
	require.True(t, ok)
	coords, err := position.ToGeoPos()
	require.NoError(t, err)
	require.Equal(t, GeoPos{Lng: 1.25, Lat: 2.5}, coords)
	serverError, ok := array.Get(3)
	require.True(t, ok)
	_, err = serverError.ToString()
	require.ErrorIs(t, err, Error("ERR embedded"))

	values, found, err := resultFromTestReply([]any{data, nil}, nil).MGet[Value]()
	require.NoError(t, err)
	require.Equal(t, []bool{true, false}, found)
	require.Equal(t, data.raw, values[0].raw)
	direct, present, err := receivedRes(data, nil).Get[Value]()
	require.NoError(t, err)
	require.True(t, present)
	require.Same(t, &data.raw[0], &direct.raw[0])
	value, present, err := resultFromTestReply(Value{raw: []byte("+1.25\r\n")}, nil).Get[float64]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, 1.25, value)
}

func TestValueNestedViews(t *testing.T) {
	const prefix = "*2\r\n"
	const longitude = "$4\r\n1.25\r\n"
	const latitude = ",2.5\r\n"
	const position = prefix + longitude + latitude
	const member = "$5\r\nalice\r\n"
	value := Value{raw: []byte(prefix + member + position)}
	require.Equal(t, "Array(len=2)", value.String())
	array, err := value.AsArray()
	require.NoError(t, err)
	coords, ok := array.Get(1)
	require.True(t, ok)
	pos, err := coords.ToGeoPos()
	require.NoError(t, err)
	require.Equal(t, GeoPos{Lng: 1.25, Lat: 2.5}, pos)
	coordinates, err := coords.AsArray()
	require.NoError(t, err)
	lat, ok := coordinates.Get(1)
	require.True(t, ok)
	require.Equal(t, KindFloat64, lat.Kind())
	require.Equal(t, "Float64(2.5)", lat.String())

	const mapHeader = "%1\r\n"
	const score = ":1\r\n"
	mapped := Value{raw: []byte(mapHeader + member + score)}
	require.Equal(t, 1, mapped.Len())
	require.Equal(t, "Map(len=1)", mapped.String())
}

func TestArrayViewNestedFrameBoundaries(t *testing.T) {
	const mapFrame = "%?\r\n+x\r\n*-1\r\n.\r\n"
	const stream = "*?\r\n$?\r\n;3\r\na\r\n\r\n;0\r\n" + mapFrame + ".\r\n"
	const attributed = "|1\r\n+source\r\n+server\r\n#t\r\n"
	value := Value{raw: []byte("*3\r\n" + stream + attributed + ":42\r\n")}
	array, err := value.AsArray()
	require.NoError(t, err)
	first, ok := array.Get(0)
	require.True(t, ok)
	nested, err := first.AsArray()
	require.NoError(t, err)
	require.Equal(t, 2, nested.Len())
	chunked, ok := nested.Get(0)
	require.True(t, ok)
	text, err := chunked.ToString()
	require.NoError(t, err)
	require.Equal(t, "a\r\n", text)
	mapped, ok := nested.Get(1)
	require.True(t, ok)
	require.Equal(t, mapFrame, string(mapped.raw))
	require.Equal(t, "Map(len=1)", mapped.String())
	_, ok = nested.Get(2)
	require.False(t, ok)

	last, ok := array.Get(2)
	require.True(t, ok)
	number, err := last.ToInt64()
	require.NoError(t, err)
	require.Equal(t, int64(42), number)
}

func TestArrayViewGet(t *testing.T) {
	const header = "*3\r\n"
	const nested = "*2\r\n$3\r\na\r\n\r\n#t\r\n"
	const last = ":42\r\n"
	raw := []byte(header + nested + "_\r\n" + last)
	array, err := (Value{raw: raw}).AsArray()
	require.NoError(t, err)
	require.Equal(t, 3, array.Len())
	final, ok := array.Get(2)
	require.True(t, ok)
	require.Same(t, &raw[len(raw)-len(last)], &final.raw[0])
	value, err := final.ToInt64()
	require.NoError(t, err)
	require.Equal(t, int64(42), value)
	null, ok := array.Get(1)
	require.True(t, ok)
	require.Equal(t, KindNull, null.Kind())
	row, ok := array.Get(0)
	require.True(t, ok)
	children, err := row.AsArray()
	require.NoError(t, err)
	require.Equal(t, 2, children.Len())
	field, ok := children.Get(0)
	require.True(t, ok)
	text, err := field.ToString()
	require.NoError(t, err)
	require.Equal(t, "a\r\n", text)

	for _, index := range []int{-1, 3} {
		value, ok := array.Get(index)
		require.False(t, ok)
		require.Equal(t, KindInvalid, value.Kind())
	}
}

func TestArrayViewFrames(t *testing.T) {
	stream, err := (Value{raw: []byte("*?\r\n*?\r\n:1\r\n.\r\n+done\r\n.\r\n")}).AsArray()
	require.NoError(t, err)
	require.Equal(t, 2, stream.Len())
	last, ok := stream.Get(1)
	require.True(t, ok)
	text, err := last.ToString()
	require.NoError(t, err)
	require.Equal(t, "done", text)

	for _, wire := range []string{"*0\r\n", "*?\r\n.\r\n", "%0\r\n", "%?\r\n.\r\n"} {
		array, err := (Value{raw: []byte(wire)}).AsArray()
		require.NoError(t, err)
		require.Zero(t, array.Len())
		_, ok := array.Get(0)
		require.False(t, ok)
	}
	for _, wire := range []string{"*2\r\n:1\r\n", "*1\r\n$3\r\na\r\n", "*0\r\n:1\r\n", "*?\r\n:1\r\n", "*?\r\n.\r\n:1\r\n", "%1\r\n+k\r\n", "%?\r\n+k\r\n.\r\n"} {
		_, err := (Value{raw: []byte(wire)}).AsArray()
		require.Error(t, err, "%q", wire)
	}
	_, err = (Value{raw: []byte("*-1\r\n")}).AsArray()
	require.ErrorIs(t, err, ErrNil)
}

func TestValueStringEncodings(t *testing.T) {
	for _, wire := range []string{
		"+hello\r\n",
		"$5\r\nhello\r\n",
		"=9\r\ntxt:hello\r\n",
		"$?\r\n;2\r\nhe\r\n;3\r\nllo\r\n;0\r\n",
	} {
		value, err := (Value{raw: []byte(wire)}).ToString()
		require.NoError(t, err)
		require.Equal(t, "hello", value)
	}
	empty, err := (Value{raw: []byte("$?\r\n;0\r\n")}).ToBytes()
	require.NoError(t, err)
	require.Equal(t, []byte{}, empty)

	for _, wire := range []string{"$5\r\na\r\n", "$?\r\n;2\r\nhe\r\n", "$?\r\n;0\r\n+extra\r\n", "=5\r\ntxt!a\r\n"} {
		_, err := (Value{raw: []byte(wire)}).ToBytes()
		require.Error(t, err)
	}
	_, err = (Value{raw: []byte("!11\r\nERR invalid\r\n")}).ToString()
	require.ErrorIs(t, err, Error("ERR invalid"))
}
