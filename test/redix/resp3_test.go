//go:build redix_whitebox

package redix

import (
	"bufio"
	"bytes"
	"io"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/lee-ext/redix/test/check"
)

func TestRESP3Values(t *testing.T) {
	for _, tt := range []struct {
		wire string
		kind ValueKind
	}{
		{"+OK\r\n", KindSimpleStr},
		{"-ERR bad command\r\n", KindSimpleErr},
		{":-42\r\n", KindInt64},
		{"$3\r\na\x00b\r\n", KindBulkStr},
		{"$-1\r\n", KindNull},
		{"*-1\r\n", KindNull},
		{"_\r\n", KindNull},
		{"#t\r\n", KindBool},
		{"#f\r\n", KindBool},
		{",1.25e2\r\n", KindFloat64},
		{",-inf\r\n", KindFloat64},
		{"(3492890328409238509324850943850943825024385\r\n", KindBigNum},
		{"!5\r\na\r\n\x00b\r\n", KindBulkErr},
		{"=9\r\ntxt:hello\r\n", KindVerbatimStr},
		{"*2\r\n:1\r\n-ERR array element\r\n", KindArray},
		{"~1\r\n$1\r\nx\r\n", KindSet},
		{"%1\r\n$3\r\nkey\r\n:1\r\n", KindMap},
		{">2\r\n+invalidate\r\n*1\r\n$1\r\nk\r\n", KindPush},
		{"|1\r\n+source\r\n+cache\r\n*1\r\n|0\r\n#t\r\n", KindAttributes},
		{"$?\r\n;2\r\nab\r\n;1\r\nc\r\n;0\r\n", KindBulkStr},
		{"~?\r\n:1\r\n.\r\n", KindSet},
		{"%?\r\n+k\r\n*?\r\n_\r\n.\r\n.\r\n", KindMap},
	} {
		reader := bufio.NewReader(strings.NewReader(tt.wire + "+PONG\r\n"))
		value, err := readRESP3(reader)
		check.Require.NoError(t, err, "%q", tt.wire)
		check.Require.Equal(t, tt.kind, value.Kind())
		check.Require.Equal(t, tt.wire, string(appendTestData(nil, value)))
		value, err = readRESP3(reader)
		check.Require.NoError(t, err)
		text, err := value.toString()
		check.Require.NoError(t, err)
		check.Require.Equal(t, "PONG", text)
	}
	value, err := readRESP3(bufio.NewReader(strings.NewReader(",nan\r\n")))
	check.Require.NoError(t, err)
	double, err := value.toFloat64()
	check.Require.NoError(t, err)
	check.Require.True(t, math.IsNaN(double))

	set := newBaseRes(readRESP3(bufio.NewReader(strings.NewReader("~2\r\n:1\r\n:2\r\n"))))
	items, present, err := set.MGet[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []int64{1, 2}, items)
	check.Require.Equal(t, []bool{true, true}, present)
}

func TestRESP3ScalarFrames(t *testing.T) {
	for _, shared := range []Value{_RESP3NullData, _TrueData, _FalseData} {
		value, err := readRESP3(bufio.NewReader(bytes.NewReader(shared.raw)))
		check.Require.NoError(t, err)
		check.Require.True(t, &shared.raw[0] == &value.raw[0], "want identical pointers")
		_, err = readRESP2(bufio.NewReader(bytes.NewReader(shared.raw)))
		check.Require.Error(t, err)
	}

	const integer = ":0001\r\n"
	reader := bufio.NewReaderSize(strings.NewReader(integer), 16)
	value, err := readRESP3(reader)
	check.Require.NoError(t, err)
	reader.Reset(strings.NewReader(":4567\r\n"))
	_, err = readRESP3(reader)
	check.Require.NoError(t, err)
	check.Require.Equal(t, integer, string(value.raw))
}

func TestRESP3DataFromServer(t *testing.T) {
	connection, err := DialDefaultServer(WithReadTimeout(3 * time.Second))
	check.Require.NoError(t, err)
	t.Cleanup(func() { check.Require.NoError(t, connection.Close()) })

	const key = "resp3:data:hash"
	t.Cleanup(func() {
		_, err := connection.Do("DEL", key)
		check.Require.NoError(t, err)
	})
	check.Require.NoError(t, connection.Send("HSET", key, "name", "Lee"))
	check.Require.NoError(t, connection.Send("HGETALL", key))
	check.Require.NoError(t, connection.Flush())

	_, err = connection.Receive()
	check.Require.NoError(t, err)
	result := newBaseRes(connection.ReceiveWithCtx(t.Context()))
	data, present, err := result.Get[Value]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, KindMap, data.Kind())
	fields, err := newBaseRes(data, nil).GetMap[string, string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, map[string]string{"name": "Lee"}, fields)
	pairs, pairFlags, err := newBaseRes(data, nil).MGetT2[string, string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, [][2]bool{{true, true}}, pairFlags)
	check.Require.Equal(t, []T2[string, string]{
		{V0: "name", V1: "Lee"},
	}, pairs)
}

func TestDialRESP3Handshake(t *testing.T) {
	const hello = "%1\r\n+proto\r\n:3\r\n"
	var written bytes.Buffer
	query, err := borrowTestConn(baseCtx(), "tcp", "", dialTestConn(hello+"+OK\r\n", &written),
		WithAuth("", "test"), WithClientName("redix"), WithDatabase(2))
	check.Require.NoError(t, err)
	t.Cleanup(query.CloseQuiet)
	check.Require.Equal(t,
		"*7\r\n$5\r\nHELLO\r\n$1\r\n3\r\n$4\r\nAUTH\r\n$7\r\ndefault\r\n$4\r\ntest\r\n$7\r\nSETNAME\r\n$5\r\nredix\r\n"+
			"*2\r\n$6\r\nSELECT\r\n$1\r\n2\r\n",
		written.String())

	_, err = borrowTestConn(baseCtx(), "tcp", "", dialTestConn("-WRONGPASS invalid credentials\r\n", io.Discard), WithProtocol(RESP3))
	check.Require.ErrorIs(t, err, Error("WRONGPASS invalid credentials"))
	_, err = borrowTestConn(baseCtx(), "tcp", "", dialTestConn("+OK\r\n", io.Discard))
	check.Require.ErrorContains(t, err, "HELLO 3 did not return a map")
	_, err = borrowTestConn(baseCtx(), "tcp", "", dialTestConn("%1\r\n+proto\r\n:2\r\n", io.Discard), WithProtocol(RESP3))
	check.Require.ErrorContains(t, err, "HELLO did not negotiate RESP3")
}

func TestRESP3CommandRepliesAndPushes(t *testing.T) {
	const hello = "%1\r\n+proto\r\n:3\r\n"
	const push = ">2\r\n+invalidate\r\n*1\r\n+key\r\n"
	const attributed = "|1\r\n+source\r\n+server\r\n:42\r\n"
	query, err := borrowTestConn(t.Context(), "tcp", "", dialTestConn(hello+push+attributed+push+":7\r\n"+push+":8\r\n", io.Discard), WithProtocol(RESP3))
	check.Require.NoError(t, err)
	t.Cleanup(query.CloseQuiet)
	incrRes := Cmd.Raw("INCR", "key").Exec(query)
	number, present, err := incrRes.Get[int64]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.EqualValues(t, 42, number)

	check.Require.NoError(t, query.Send("INCR", "key"))
	check.Require.NoError(t, query.Send("INCR", "key"))
	check.Require.NoError(t, query.Flush())
	event, present, err := query.Receive().Get[Value]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, KindPush, event.Kind())
	values, flags, err := newBaseRes(query.exec(baseCtx(), rawCommand(""))).MGet[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []int64{7, 8}, values)
	check.Require.Equal(t, []bool{true, true}, flags)
}

func TestRESP3PendingBulkReplies(t *testing.T) {
	const wire = "$4\r\nA\r\nB\r\n$0\r\n\r\n$0002\r\n42\r\n$-1\r\n"
	query := newConn(&_TestConn{Reader: strings.NewReader(wire), Writer: io.Discard}, RESP3, 0, 0)
	for range 4 {
		check.Require.NoError(t, query.Send("GET", "key"))
	}
	reply, err := query.Do("")
	check.Require.NoError(t, err)
	check.Require.Equal(t, "*4\r\n"+wire, string(reply.raw))
}

func TestRESP3MapResult(t *testing.T) {
	reader := bufio.NewReader(strings.NewReader("%2\r\n$4\r\nname\r\n$3\r\nLee\r\n$3\r\nage\r\n$2\r\n42\r\n"))
	result := newBaseRes(readRESP3(reader))
	data, present, err := result.Get[Value]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, KindMap, data.Kind())
	rows, err := data.asArray()
	check.Require.NoError(t, err)
	wantRows := [][2]string{{"name", "Lee"}, {"age", "42"}}
	check.Require.Equal(t, len(wantRows), rows.Len())
	for i, want := range wantRows {
		entry, ok := rows.Get(i)
		check.Require.True(t, ok)
		check.Require.Equal(t, KindArray, entry.Kind())
		check.Require.Equal(t, "Array(len=2)", entry.String())
		row, err := entry.asArray()
		check.Require.NoError(t, err)
		check.Require.Equal(t, len(want), row.Len())
		for j, wantField := range want {
			item, ok := row.Get(j)
			check.Require.True(t, ok)
			got, err := item.toString()
			check.Require.NoError(t, err)
			check.Require.Equal(t, wantField, got)
		}
	}

	fields, err := newBaseRes(data, nil).GetMap[string, string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, map[string]string{"name": "Lee", "age": "42"}, fields)
	pairs, pairFlags, err := newBaseRes(data, nil).MGetT2[string, string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, [][2]bool{{true, true}, {true, true}}, pairFlags)
	check.Require.Equal(t, []T2[string, string]{
		{V0: "name", V1: "Lee"},
		{V0: "age", V1: "42"},
	}, pairs)

	_, _, err = newBaseRes(data, nil).MGetT3[string, string, string]()
	check.Require.ErrorContains(t, err, "expected 3 tuple fields, got 2")
	entries, flags, err := newBaseRes(data, nil).MGet[Value]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []bool{true, true}, flags)
	check.Require.Equal(t, KindArray, entries[0].Kind())

	nested, err := readRESP3(bufio.NewReader(strings.NewReader("*2\r\n*2\r\n+name\r\n+Lee\r\n*2\r\n+age\r\n+42\r\n")))
	check.Require.NoError(t, err)
	nestedFields, err := newBaseRes(nested, nil).GetMap[string, string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, fields, nestedFields)
	nestedPairs, nestedFlags, err := newBaseRes(nested, nil).MGetT2[string, string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, pairs, nestedPairs)
	check.Require.Equal(t, pairFlags, nestedFlags)
}

func TestRESP3MapConversions(t *testing.T) {
	const header = "%?\r\n+payload\r\n"
	const payload = "*2\r\n:42\r\n_\r\n"
	const wire = header + payload + "+missing\r\n_\r\n.\r\n"
	reply, err := readRESP3(bufio.NewReader(strings.NewReader(wire)))
	check.Require.NoError(t, err)
	values, err := newBaseRes(reply, nil).GetMap[string, Value]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 1, len(values))
	check.Require.Equal(t, payload, string(values["payload"].raw))
	check.Require.True(t, &reply.raw[len(header)] == &values["payload"].raw[0], "want identical pointers")
	_, found := values["missing"]
	check.Require.False(t, found, "unexpected missing key in %v", values)

	badFields := newBaseRes(readRESP3(bufio.NewReader(strings.NewReader("%1\r\n+key\r\n+value\r\n"))))
	_, err = badFields.GetMap[int64, float64]()
	check.Require.ErrorContains(t, err, "tuple field 0")
	check.Require.ErrorContains(t, err, "tuple field 1")

	nullKey := newBaseRes(readRESP3(bufio.NewReader(strings.NewReader("%1\r\n_\r\n:1\r\n"))))
	fields, err := nullKey.GetMap[string, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, map[string]int64{}, fields)
}

func TestRESP3MapTuplesWithData(t *testing.T) {
	const wire = "%1\r\n*1\r\n:42\r\n_\r\n"
	result := newBaseRes(readRESP3(bufio.NewReader(strings.NewReader(wire))))
	pairs, pairFlags, err := result.MGetT2[Value, Value]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 1, len(pairs))
	check.Require.Equal(t, [2]bool{true, false}, pairFlags[0])
	check.Require.Equal(t, KindArray, pairs[0].V0.Kind())
	check.Require.Equal(t, KindInvalid, pairs[0].V1.Kind())
}

func TestRESP3Malformed(t *testing.T) {
	for _, wire := range []string{
		"_x\r\n", "#1\r\n", ",bad\r\n", "(1.2\r\n", "=4\r\ntext\r\n", "!-1\r\n",
		"%?\r\n+k\r\n.\r\n", "*?\r\n.x\r\n", "$?\r\n+chunk\r\n", ".\r\n",
	} {
		_, err := readRESP3(bufio.NewReader(strings.NewReader(wire)))
		var malformed _ProtocolError
		check.Require.ErrorAs(t, err, &malformed, "%q", wire)
	}
	_, err := readRESP3(bufio.NewReader(strings.NewReader("|0\r\n")))
	check.Require.ErrorIs(t, err, io.EOF)
}

func TestRESP3GetStructEdgeCases(t *testing.T) {
	resp3Res := func(wire string) BaseRes {
		res := newBaseRes(readRESP3(bufio.NewReader(strings.NewReader(wire))))
		res.proto = RESP3
		return res
	}

	// Set decodes into a slice.
	setRes := resp3Res("~2\r\n+a\r\n+b\r\n")
	tags, present, err := setRes.GetStruct[[]string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []string{"a", "b"}, tags)

	// RESP3 booleans decode into bool, and arrive as strings in map[string]any.
	boolRes := resp3Res("%2\r\n+t\r\n#t\r\n+f\r\n#f\r\n")
	flags, _, err := boolRes.GetStruct[struct {
		T bool `json:"t"`
		F bool `json:"f"`
	}]()
	check.Require.NoError(t, err)
	check.Require.True(t, flags.T)
	check.Require.False(t, flags.F)
	anyMap, _, err := boolRes.GetStruct[map[string]any]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, map[string]any{"t": "true", "f": "false"}, anyMap)

	// Null returns present=false.
	nullRes := resp3Res("_\r\n")
	_, present, err = nullRes.GetStruct[map[string]any]()
	check.Require.NoError(t, err)
	check.Require.False(t, present)

	// Scalar is rejected.
	scalarRes := resp3Res("+OK\r\n")
	_, _, err = scalarRes.GetStruct[string]()
	check.Require.ErrorContains(t, err, "cannot convert")

	// NaN float is rejected as invalid JSON number.
	nanRes := resp3Res("%1\r\n+x\r\n,nan\r\n")
	_, _, err = nanRes.GetStruct[map[string]float64]()
	check.Require.ErrorContains(t, err, "JSON number")

	// Non-RESP3 (RESP2 or unknown protocol) BaseRes is rejected.
	unknownRes := newBaseRes(readRESP3(bufio.NewReader(strings.NewReader("%0\r\n"))))
	_, _, err = unknownRes.GetStruct[map[string]any]()
	check.Require.ErrorIs(t, err, _ErrStructRequiresRESP3)
	resp2Res := unknownRes
	resp2Res.proto = RESP2
	_, _, err = resp2Res.GetStruct[map[string]any]()
	check.Require.ErrorIs(t, err, _ErrStructRequiresRESP3)
}
