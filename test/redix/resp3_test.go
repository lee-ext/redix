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

	"github.com/stretchr/testify/require"
)

func TestRESP3Values(t *testing.T) {
	for _, tt := range []struct {
		wire string
		kind DataKind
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
		require.NoError(t, err, "%q", tt.wire)
		require.Equal(t, tt.kind, value.Kind())
		require.Equal(t, tt.wire, string(value.raw))
		value, err = readRESP3(reader)
		require.NoError(t, err)
		text, err := value.ToString()
		require.NoError(t, err)
		require.Equal(t, "PONG", text)
	}
	value, err := readRESP3(bufio.NewReader(strings.NewReader(",nan\r\n")))
	require.NoError(t, err)
	double, err := value.ToFloat64()
	require.NoError(t, err)
	require.True(t, math.IsNaN(double))

	set := receivedRes(readRESP3(bufio.NewReader(strings.NewReader("~2\r\n:1\r\n:2\r\n"))))
	items, present, err := set.MGet[int64]()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, items)
	require.Equal(t, []bool{true, true}, present)
}

func TestRESP3ScalarFrames(t *testing.T) {
	for _, shared := range []Value{resp3NullData, trueData, falseData} {
		value, err := readRESP3(bufio.NewReader(bytes.NewReader(shared.raw)))
		require.NoError(t, err)
		require.Same(t, &shared.raw[0], &value.raw[0])
		_, err = readRESP2(bufio.NewReader(bytes.NewReader(shared.raw)))
		require.Error(t, err)
	}

	const integer = ":0001\r\n"
	reader := bufio.NewReaderSize(strings.NewReader(integer), 16)
	value, err := readRESP3(reader)
	require.NoError(t, err)
	reader.Reset(strings.NewReader(":4567\r\n"))
	_, err = readRESP3(reader)
	require.NoError(t, err)
	require.Equal(t, integer, string(value.raw))
}

func TestRESP3DataFromServer(t *testing.T) {
	connection, err := DialDefaultServer(DialReadTimeout(3 * time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connection.Close()) })

	const key = "resp3:data:hash"
	t.Cleanup(func() {
		_, err := connection.Do("DEL", key)
		require.NoError(t, err)
	})
	require.NoError(t, connection.Send("HSET", key, "name", "Lee"))
	require.NoError(t, connection.Send("HGETALL", key))
	require.NoError(t, connection.Flush())

	_, err = connection.Receive()
	require.NoError(t, err)
	result := receivedRes(connection.ReceiveCtx(t.Context()))
	data, present, err := result.Get[Value]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, KindMap, data.Kind())
	fields, err := receivedRes(data, nil).GetMap[string, string]()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"name": "Lee"}, fields)
	pairs, err := receivedRes(data, nil).MGetT2[string, string]()
	require.NoError(t, err)
	require.Equal(t, []T2[T2[string, string], [2]bool]{
		{V0: T2[string, string]{V0: "name", V1: "Lee"}, V1: [2]bool{true, true}},
	}, pairs)
}

func TestDialRESP3Handshake(t *testing.T) {
	const hello = "%1\r\n+proto\r\n:3\r\n"
	var written bytes.Buffer
	query, err := Dial("tcp", "", dialTestConn(hello+"+OK\r\n", &written),
		DialPassword("test"), DialClientName("redix"), DialDatabase(2))
	require.NoError(t, err)
	t.Cleanup(query.Close)
	require.Equal(t,
		"*7\r\n$5\r\nHELLO\r\n$1\r\n3\r\n$4\r\nAUTH\r\n$7\r\ndefault\r\n$4\r\ntest\r\n$7\r\nSETNAME\r\n$5\r\nredix\r\n"+
			"*2\r\n$6\r\nSELECT\r\n$1\r\n2\r\n",
		written.String())

	_, err = Dial("tcp", "", dialTestConn("-WRONGPASS invalid credentials\r\n", io.Discard), DialProtocol(RESP3))
	require.ErrorIs(t, err, Error("WRONGPASS invalid credentials"))
	_, err = Dial("tcp", "", dialTestConn("+OK\r\n", io.Discard))
	require.ErrorContains(t, err, "HELLO 3 did not return a map")
	_, err = Dial("tcp", "", dialTestConn("%1\r\n+proto\r\n:2\r\n", io.Discard), DialProtocol(RESP3))
	require.ErrorContains(t, err, "HELLO did not negotiate RESP3")
}

func TestRESP3CommandRepliesAndPushes(t *testing.T) {
	const hello = "%1\r\n+proto\r\n:3\r\n"
	const push = ">2\r\n+invalidate\r\n*1\r\n+key\r\n"
	const attributed = "|1\r\n+source\r\n+server\r\n:42\r\n"
	query, err := DialCtx(t.Context(), "tcp", "", dialTestConn(hello+push+attributed+push+":7\r\n"+push+":8\r\n", io.Discard), DialProtocol(RESP3))
	require.NoError(t, err)
	t.Cleanup(query.Close)
	incrRes := Cmd.Raw("INCR", "key").Exec(query)
	number, present, err := incrRes.Get[int64]()
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 42, number)

	require.NoError(t, query.Send("INCR", "key"))
	require.NoError(t, query.Send("INCR", "key"))
	require.NoError(t, query.Flush())
	event, present, err := query.Receive().Get[Value]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, KindPush, event.Kind())
	values, flags, err := receivedRes(query.conn.Do("")).MGet[int64]()
	require.NoError(t, err)
	require.Equal(t, []int64{7, 8}, values)
	require.Equal(t, []bool{true, true}, flags)
}

func TestRESP3MapResult(t *testing.T) {
	reader := bufio.NewReader(strings.NewReader("%2\r\n$4\r\nname\r\n$3\r\nLee\r\n$3\r\nage\r\n$2\r\n42\r\n"))
	result := receivedRes(readRESP3(reader))
	data, present, err := result.Get[Value]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, KindMap, data.Kind())
	rows, err := data.AsArray()
	require.NoError(t, err)
	wantRows := [][2]string{{"name", "Lee"}, {"age", "42"}}
	require.Equal(t, len(wantRows), rows.Len())
	for i, want := range wantRows {
		entry, ok := rows.Get(i)
		require.True(t, ok)
		require.Equal(t, KindArray, entry.Kind())
		require.Equal(t, "Array(len=2)", entry.String())
		row, err := entry.AsArray()
		require.NoError(t, err)
		require.Equal(t, len(want), row.Len())
		for j, wantField := range want {
			item, ok := row.Get(j)
			require.True(t, ok)
			got, err := item.ToString()
			require.NoError(t, err)
			require.Equal(t, wantField, got)
		}
	}

	fields, err := receivedRes(data, nil).GetMap[string, string]()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"name": "Lee", "age": "42"}, fields)
	pairs, err := receivedRes(data, nil).MGetT2[string, string]()
	require.NoError(t, err)
	require.Equal(t, []T2[T2[string, string], [2]bool]{
		{V0: T2[string, string]{V0: "name", V1: "Lee"}, V1: [2]bool{true, true}},
		{V0: T2[string, string]{V0: "age", V1: "42"}, V1: [2]bool{true, true}},
	}, pairs)

	_, err = receivedRes(data, nil).GetMapFlat[string, string]()
	require.ErrorContains(t, err, "cannot convert Map to ArrayView")
	_, err = receivedRes(data, nil).MGetT2Flat[string, string]()
	require.ErrorContains(t, err, "cannot convert Map to ArrayView")
	_, err = receivedRes(data, nil).MGetT3[string, string, string]()
	require.ErrorContains(t, err, "expected 3 tuple fields, got 2")
	entries, flags, err := receivedRes(data, nil).MGet[Value]()
	require.NoError(t, err)
	require.Equal(t, []bool{true, true}, flags)
	require.Equal(t, KindArray, entries[0].Kind())

	nested, err := readRESP3(bufio.NewReader(strings.NewReader("*2\r\n*2\r\n+name\r\n+Lee\r\n*2\r\n+age\r\n+42\r\n")))
	require.NoError(t, err)
	nestedFields, err := receivedRes(nested, nil).GetMap[string, string]()
	require.NoError(t, err)
	require.Equal(t, fields, nestedFields)
	nestedPairs, err := receivedRes(nested, nil).MGetT2[string, string]()
	require.NoError(t, err)
	require.Equal(t, pairs, nestedPairs)
}

func TestRESP3MapConversions(t *testing.T) {
	const header = "%?\r\n+payload\r\n"
	const payload = "*2\r\n:42\r\n_\r\n"
	const wire = header + payload + "+missing\r\n_\r\n.\r\n"
	reply, err := readRESP3(bufio.NewReader(strings.NewReader(wire)))
	require.NoError(t, err)
	values, err := receivedRes(reply, nil).GetMap[string, Value]()
	require.NoError(t, err)
	require.Len(t, values, 1)
	require.Equal(t, payload, string(values["payload"].raw))
	require.Same(t, &reply.raw[len(header)], &values["payload"].raw[0])
	require.NotContains(t, values, "missing")

	badFields := receivedRes(readRESP3(bufio.NewReader(strings.NewReader("%1\r\n+key\r\n+value\r\n"))))
	_, err = badFields.GetMap[int64, float64]()
	require.ErrorContains(t, err, "tuple field 0")
	require.ErrorContains(t, err, "tuple field 1")

	nullKey := receivedRes(readRESP3(bufio.NewReader(strings.NewReader("%1\r\n_\r\n:1\r\n"))))
	fields, err := nullKey.GetMap[string, int64]()
	require.NoError(t, err)
	require.Equal(t, map[string]int64{}, fields)
}

func TestRESP3MapTuplesWithData(t *testing.T) {
	const wire = "%1\r\n*1\r\n:42\r\n_\r\n"
	result := receivedRes(readRESP3(bufio.NewReader(strings.NewReader(wire))))
	pairs, err := result.MGetT2[Value, Value]()
	require.NoError(t, err)
	require.Len(t, pairs, 1)
	require.Equal(t, [2]bool{true, false}, pairs[0].V1)
	require.Equal(t, KindArray, pairs[0].V0.V0.Kind())
	require.Equal(t, KindInvalid, pairs[0].V0.V1.Kind())
}

func TestRESP3Malformed(t *testing.T) {
	for _, wire := range []string{
		"_x\r\n", "#1\r\n", ",bad\r\n", "(1.2\r\n", "=4\r\ntext\r\n", "!-1\r\n",
		"%?\r\n+k\r\n.\r\n", "*?\r\n.x\r\n", "$?\r\n+chunk\r\n", ".\r\n",
	} {
		_, err := readRESP3(bufio.NewReader(strings.NewReader(wire)))
		var malformed protocolError
		require.ErrorAs(t, err, &malformed, "%q", wire)
	}
	_, err := readRESP3(bufio.NewReader(strings.NewReader("|0\r\n")))
	require.ErrorIs(t, err, io.EOF)
}
