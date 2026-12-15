//go:build redix_whitebox

package redix

import (
	"math"
	"strconv"
	"testing"

	"github.com/lee-ext/redix/test/check"
)

func TestValueScalars(t *testing.T) {
	bulk := Value{raw: []byte("$2\r\n42\r\n")}
	value, err := bulk.toInt64()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(42), value)
	check.Require.Equal(t, `BulkStr("42")`, bulk.String())

	binary := Value{raw: []byte("$3\r\na\x00b\r\n")}
	raw, err := binary.toBytes()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte{'a', 0, 'b'}, raw)
	raw[0] = 'z'
	text, err := binary.toString()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "a\x00b", text)

	integer := Value{raw: []byte(":-2147483648\r\n")}
	small, err := integer.toInt32()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int32(math.MinInt32), small)
	check.Require.Equal(t, "Int64(-2147483648)", integer.String())
	_, err = (Value{raw: []byte(":2147483648\r\n")}).toInt32()
	check.Require.ErrorIs(t, err, strconv.ErrRange)

	double := Value{raw: []byte(",1.25\r\n")}
	float, err := double.toFloat64()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 1.25, float)
	check.Require.Equal(t, "Float64(1.25)", double.String())
	boolean := Value{raw: []byte("#t\r\n")}
	truth, err := boolean.toBool()
	check.Require.NoError(t, err)
	check.Require.True(t, truth)
	check.Require.Equal(t, "Bool(true)", boolean.String())

	for _, wire := range []string{"$-1\r\n", "*-1\r\n", "_\r\n"} {
		null := Value{raw: []byte(wire)}
		check.Require.Equal(t, KindNull, null.Kind())
		check.Require.Equal(t, "Null", null.String())
		_, err := null.toString()
		check.Require.ErrorIs(t, err, _ErrNil)
	}
	check.Require.Equal(t, "Invalid", (Value{}).String())
	_, err = (Value{raw: []byte("-ERR invalid\r\n")}).toInt64()
	check.Require.ErrorIs(t, err, Error("ERR invalid"))
	_, err = boolean.toGeoPos()
	check.Require.ErrorContains(t, err, "cannot convert Bool to array")
	_, err = (Value{raw: []byte("%2\r\n+lng\r\n:1\r\n+lat\r\n:2\r\n")}).toGeoPos()
	check.Require.Error(t, err)
}

func TestValueUint32(t *testing.T) {
	reply := testData([]any{int64(0), []byte("4294967295"), nil, 42.0, true})
	values, present, err := reply.MGet[uint32]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []uint32{0, math.MaxUint32, 0, 42, 1}, values)
	check.Require.Equal(t, []bool{true, true, false, true, true}, present)

	_, _, err = testData(int64(math.MaxUint32 + 1)).Get[uint32]()
	check.Require.ErrorIs(t, err, strconv.ErrRange)
	for _, invalid := range []any{int64(-1), 1.5, "4294967296"} {
		number, found, err := testData(invalid).Get[uint32]()
		check.Require.Error(t, err)
		check.Require.False(t, found)
		check.Require.Zero(t, number)
	}
}

func TestValueScalarConversions(t *testing.T) {
	for _, tt := range []struct {
		wire string
		want float64
	}{
		{",1.25\r\n", 1.25}, {":42\r\n", 42}, {"#t\r\n", 1},
		{"+ 1.25 \r\n", 1.25}, {"$4\r\n2.50\r\n", 2.5}, {"=7\r\ntxt:2.5\r\n", 2.5},
	} {
		value, err := (Value{raw: []byte(tt.wire)}).toFloat64()
		check.Require.NoError(t, err, "%q", tt.wire)
		check.Require.Equal(t, tt.want, value, "%q", tt.wire)
	}
	for _, wire := range []string{"+42\r\n", "(42\r\n", ",42.0\r\n"} {
		value, err := (Value{raw: []byte(wire)}).toInt64()
		check.Require.NoError(t, err)
		check.Require.Equal(t, int64(42), value)
	}
	_, err := (Value{raw: []byte(",1.25\r\n")}).toInt64()
	check.Require.ErrorContains(t, err, "fractional double")
	_, err = (Value{raw: []byte(",9223372036854775808\r\n")}).toInt64()
	check.Require.ErrorIs(t, err, strconv.ErrRange)
	for _, tt := range []struct {
		wire string
		want bool
	}{
		{"+true\r\n", true}, {",-0.5\r\n", true}, {"$3\r\n0.0\r\n", false},
	} {
		value, err := (Value{raw: []byte(tt.wire)}).toBool()
		check.Require.NoError(t, err)
		check.Require.Equal(t, tt.want, value)
	}
	for _, wire := range []string{",nan\r\n", "+NaN\r\n"} {
		_, err := (Value{raw: []byte(wire)}).toBool()
		check.Require.ErrorContains(t, err, "cannot convert NaN to bool")
	}
	_, err = (Value{raw: []byte("+invalid\r\n")}).toBool()
	check.Require.ErrorIs(t, err, strconv.ErrSyntax)
	text, err := (Value{raw: []byte("#t\r\n")}).toString()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "true", text)
	value, err := (Value{raw: []byte(",2.5\r\n")}).toBytes()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte("2.5"), value)
}

func TestValueTextOwnership(t *testing.T) {
	raw := []byte("+ invalid \r\n")
	value := Value{raw: raw}
	text, err := value.toString()
	check.Require.NoError(t, err)
	data, err := value.toBytes()
	check.Require.NoError(t, err)
	_, intErr := value.toInt64()
	_, floatErr := value.toFloat64()
	_, boolErr := value.toBool()

	copy(raw[2:], "changed")
	check.Require.Equal(t, " invalid ", text)
	check.Require.Equal(t, []byte(" invalid "), data)
	for _, err := range []error{intErr, floatErr, boolErr} {
		var parseErr *strconv.NumError
		check.Require.ErrorAs(t, err, &parseErr)
		check.Require.Equal(t, "invalid", parseErr.Num)
	}
}

func TestResultData(t *testing.T) {
	result := resultFromTestReply([]any{int64(7), nil, []any{float64(1.25), "2.5"}, Error("ERR embedded")}, nil)
	data, present, err := result.Get[Value]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	items, flags, err := data.MGet[Value]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []bool{true, false, true, true}, flags)
	coords, present, err := items[2].Get[GeoPos]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, GeoPos{Lng: 1.25, Lat: 2.5}, coords)
	_, _, err = items[3].Get[string]()
	check.Require.ErrorIs(t, err, Error("ERR embedded"))

	values, found, err := resultFromTestReply([]any{data, nil}, nil).MGet[Value]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []bool{true, false}, found)
	check.Require.Equal(t, data.raw, values[0].raw)
	direct, present, err := newBaseRes(data, nil).Get[Value]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.True(t, &data.raw[0] == &direct.raw[0], "want identical pointers")
	value, present, err := resultFromTestReply(Value{raw: []byte("+1.25\r\n")}, nil).Get[float64]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, 1.25, value)
}

func TestValueNestedViews(t *testing.T) {
	const prefix = "*2\r\n"
	const longitude = "$4\r\n1.25\r\n"
	const latitude = ",2.5\r\n"
	const position = prefix + longitude + latitude
	const member = "$5\r\nalice\r\n"
	value := Value{raw: []byte(prefix + member + position)}
	check.Require.Equal(t, "Array(len=2)", value.String())
	array, err := value.asArray()
	check.Require.NoError(t, err)
	coords, ok := array.Get(1)
	check.Require.True(t, ok)
	pos, err := coords.toGeoPos()
	check.Require.NoError(t, err)
	check.Require.Equal(t, GeoPos{Lng: 1.25, Lat: 2.5}, pos)
	coordinates, err := coords.asArray()
	check.Require.NoError(t, err)
	lat, ok := coordinates.Get(1)
	check.Require.True(t, ok)
	check.Require.Equal(t, KindFloat64, lat.Kind())
	check.Require.Equal(t, "Float64(2.5)", lat.String())

	const mapHeader = "%1\r\n"
	const score = ":1\r\n"
	mapped := Value{raw: []byte(mapHeader + member + score)}
	check.Require.Equal(t, 1, mapped.Len())
	check.Require.Equal(t, "Map(len=1)", mapped.String())
}

func TestArrayViewNestedFrameBoundaries(t *testing.T) {
	const mapFrame = "%?\r\n+x\r\n*-1\r\n.\r\n"
	const stream = "*?\r\n$?\r\n;3\r\na\r\n\r\n;0\r\n" + mapFrame + ".\r\n"
	const attributed = "|1\r\n+source\r\n+server\r\n#t\r\n"
	value := Value{raw: []byte("*3\r\n" + stream + attributed + ":42\r\n")}
	array, err := value.asArray()
	check.Require.NoError(t, err)
	first, ok := array.Get(0)
	check.Require.True(t, ok)
	nested, err := first.asArray()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 2, nested.Len())
	chunked, ok := nested.Get(0)
	check.Require.True(t, ok)
	text, err := chunked.toString()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "a\r\n", text)
	mapped, ok := nested.Get(1)
	check.Require.True(t, ok)
	check.Require.Equal(t, mapFrame, string(mapped.raw))
	check.Require.Equal(t, "Map(len=1)", mapped.String())
	_, ok = nested.Get(2)
	check.Require.False(t, ok)

	last, ok := array.Get(2)
	check.Require.True(t, ok)
	number, err := last.toInt64()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(42), number)
}

func TestArrayViewGet(t *testing.T) {
	const header = "*3\r\n"
	const nested = "*2\r\n$3\r\na\r\n\r\n#t\r\n"
	const last = ":42\r\n"
	raw := []byte(header + nested + "_\r\n" + last)
	array, err := (Value{raw: raw}).asArray()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 3, array.Len())
	final, ok := array.Get(2)
	check.Require.True(t, ok)
	check.Require.True(t, &raw[len(raw)-len(last)] == &final.raw[0], "want identical pointers")
	value, err := final.toInt64()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(42), value)
	null, ok := array.Get(1)
	check.Require.True(t, ok)
	check.Require.Equal(t, KindNull, null.Kind())
	row, ok := array.Get(0)
	check.Require.True(t, ok)
	children, err := row.asArray()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 2, children.Len())
	field, ok := children.Get(0)
	check.Require.True(t, ok)
	text, err := field.toString()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "a\r\n", text)

	for _, index := range []int{-1, 3} {
		value, ok := array.Get(index)
		check.Require.False(t, ok)
		check.Require.Equal(t, KindInvalid, value.Kind())
	}
}

func TestArrayViewFrames(t *testing.T) {
	stream, err := (Value{raw: []byte("*?\r\n*?\r\n:1\r\n.\r\n+done\r\n.\r\n")}).asArray()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 2, stream.Len())
	last, ok := stream.Get(1)
	check.Require.True(t, ok)
	text, err := last.toString()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "done", text)

	for _, wire := range []string{"*0\r\n", "*?\r\n.\r\n", "%0\r\n", "%?\r\n.\r\n"} {
		array, err := (Value{raw: []byte(wire)}).asArray()
		check.Require.NoError(t, err)
		check.Require.Zero(t, array.Len())
		_, ok := array.Get(0)
		check.Require.False(t, ok)
	}
	for _, wire := range []string{"*2\r\n:1\r\n", "*1\r\n$3\r\na\r\n", "*0\r\n:1\r\n", "*?\r\n:1\r\n", "*?\r\n.\r\n:1\r\n", "%1\r\n+k\r\n", "%?\r\n+k\r\n.\r\n"} {
		_, err := (Value{raw: []byte(wire)}).asArray()
		check.Require.Error(t, err, "%q", wire)
	}
	_, err = (Value{raw: []byte("*-1\r\n")}).asArray()
	check.Require.ErrorIs(t, err, _ErrNil)
}

func TestValueStringEncodings(t *testing.T) {
	for _, wire := range []string{
		"+hello\r\n",
		"$5\r\nhello\r\n",
		"=9\r\ntxt:hello\r\n",
		"$?\r\n;2\r\nhe\r\n;3\r\nllo\r\n;0\r\n",
	} {
		value, err := (Value{raw: []byte(wire)}).toString()
		check.Require.NoError(t, err)
		check.Require.Equal(t, "hello", value)
	}
	empty, err := (Value{raw: []byte("$?\r\n;0\r\n")}).toBytes()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte{}, empty)

	for _, wire := range []string{"$5\r\na\r\n", "$?\r\n;2\r\nhe\r\n", "$?\r\n;0\r\n+extra\r\n", "=5\r\ntxt!a\r\n"} {
		_, err := (Value{raw: []byte(wire)}).toBytes()
		check.Require.Error(t, err)
	}
	_, err = (Value{raw: []byte("!11\r\nERR invalid\r\n")}).toString()
	check.Require.ErrorIs(t, err, Error("ERR invalid"))
}
