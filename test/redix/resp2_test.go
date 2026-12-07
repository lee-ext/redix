//go:build redix_whitebox

package redix

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDialProtocol(t *testing.T) {
	const ping = "*1\r\n$4\r\nPING\r\n"
	for _, tc := range []struct {
		name    string
		options []DialOption
		replies string
		want    string
	}{
		{"default RESP3", nil, "%1\r\n+proto\r\n:3\r\n+PONG\r\n", "*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n" + ping},
		{"explicit RESP2", []DialOption{DialProtocol(RESP2)}, "+PONG\r\n", ping},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var written bytes.Buffer
			query, err := Dial("tcp", "", append(tc.options, dialTestConn(tc.replies, &written))...)
			require.NoError(t, err)
			t.Cleanup(query.Close)
			pingRes := Cmd.Raw("PING").Exec(query)
			pong, present, err := pingRes.Get[string]()
			require.NoError(t, err)
			require.True(t, present)
			require.Equal(t, "PONG", pong)
			require.Equal(t, tc.want, written.String())
		})
	}

	called := false
	dial := DialNetDial(func(_, _ string) (net.Conn, error) {
		called = true
		return nil, errors.New("unexpected network dial")
	})
	_, err := Dial("tcp", "", dial, DialProtocol(4))
	require.ErrorContains(t, err, "invalid RESP version 4")
	require.False(t, called)
}

func TestRESPCachedIntegers(t *testing.T) {
	for _, read := range []func(*bufio.Reader) (Value, error){readRESP2, readRESP3} {
		reader := bufio.NewReader(strings.NewReader(":0\r\n:1\r\n:-1\r\n"))
		for _, shared := range []Value{zeroIntData, oneIntData, negOneIntData} {
			value, err := read(reader)
			require.NoError(t, err)
			require.Same(t, &shared.raw[0], &value.raw[0])
		}
	}
}

func TestRESP2Bounds(t *testing.T) {
	reader := bufio.NewReader(strings.NewReader(":-9223372036854775808\r\n:9223372036854775807\r\n:9223372036854775808\r\n:abc\r\n"))
	for _, want := range []int64{math.MinInt64, math.MaxInt64} {
		value, err := readRESP2(reader)
		require.NoError(t, err)
		number, err := value.ToInt64()
		require.NoError(t, err)
		require.Equal(t, want, number)
	}
	for _, wantErr := range []error{strconv.ErrRange, strconv.ErrSyntax} {
		result := receivedRes(readRESP2(reader))
		require.NoError(t, result.Err())
		_, _, err := result.Get[int64]()
		require.ErrorIs(t, err, wantErr)
	}
	for _, wire := range []string{
		"$999999999999999999999\r\n",
		"$1000000000\r\nx",
		"*1000000000\r\n:1\r\n",
		strings.Repeat("*1\r\n", maxRESPDepth+1) + ":1\r\n",
		"#t\r\n",
	} {
		_, err := readRESP2(bufio.NewReader(strings.NewReader(wire)))
		require.Error(t, err)
	}
}

func TestRESP2ResultPreservesWireBytes(t *testing.T) {
	const first = "*3\r\n:00042\r\n$5\r\na\r\nbc\r\n$-1\r\n"
	c, err := Dial("tcp", "", DialProtocol(RESP2), dialTestConn(first+"+PONG\r\n", io.Discard))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	result := Cmd.Raw("MGET", "x", "y", "z").Exec(c)
	value, present, err := result.Get[Value]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, first, string(value.raw))
	array, err := value.AsArray()
	require.NoError(t, err)
	text, err := array.at(1).ToString()
	require.NoError(t, err)
	require.Equal(t, "a\r\nbc", text)
	pingRes := Cmd.Raw("PING").Exec(c)
	text, present, err = pingRes.Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "PONG", text)
}

func TestRESPDirectBulkReply(t *testing.T) {
	const first = "$0004\r\nA\r\nB\r\n"
	const empty = "$0\r\n\r\n"
	reader := bufio.NewReaderSize(strings.NewReader(first+empty+"+PONG\r\n"), 16)
	value, err := readRESP2(reader)
	require.NoError(t, err)
	body, err := value.ToBytes()
	require.NoError(t, err)
	require.Equal(t, []byte("A\r\nB"), body)
	body[0] = 'X'

	next, err := readRESP3(reader)
	require.NoError(t, err)
	require.Equal(t, empty, string(next.raw))
	next, err = readRESP3(reader)
	require.NoError(t, err)
	require.Equal(t, pongData, next)
	require.Equal(t, first, string(value.raw))
}

func TestRESPDirectBulkErrors(t *testing.T) {
	_, err := readRESP2(bufio.NewReader(strings.NewReader("$4\r\nAB")))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = readRESP2(bufio.NewReader(strings.NewReader("$4\r\nABCD\r")))
	require.ErrorIs(t, err, io.EOF)
	_, err = readRESP3(bufio.NewReader(strings.NewReader("$4\r\nABCDxx")))
	require.ErrorContains(t, err, "bad bulk string format")
}

func TestRESPAggregateBufferOwnership(t *testing.T) {
	payload := strings.Repeat("x", 17*respBlockSize)
	blob := "$" + strconv.Itoa(len(payload)) + "\r\n" + payload + "\r\n"
	for _, tc := range []struct {
		name  string
		read  func(*bufio.Reader) (Value, error)
		first string
		large string
		last  string
	}{
		{"RESP2", readRESP2, "*1\r\n+before\r\n", "*1\r\n" + blob, "*1\r\n+after\r\n"},
		{"RESP3", readRESP3, "%1\r\n+key\r\n+before\r\n", "%1\r\n+key\r\n" + blob, "%?\r\n+key\r\n+after\r\n.\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := bufio.NewReaderSize(strings.NewReader(tc.first+tc.large+tc.last), 16)
			var replies [3]Value
			for i := range replies {
				value, err := tc.read(reader)
				require.NoError(t, err)
				replies[i] = value
			}
			require.Equal(t, tc.first, string(replies[0].raw))
			require.Equal(t, tc.large, string(replies[1].raw))
			require.Equal(t, tc.last, string(replies[2].raw))
			_, err := tc.read(reader)
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

func TestRESPFrameBlockBoundaries(t *testing.T) {
	blob := func(n int) string {
		return "$" + strconv.Itoa(n) + "\r\n" + strings.Repeat("x", n) + "\r\n"
	}
	for _, tc := range []struct {
		name string
		wire string
	}{
		{"exact block", "*1\r\n" + blob(respBlockSize-13)},
		{"split terminator", "*1\r\n" + blob(respBlockSize-12)},
		{"split bulk header", "*2\r\n" + blob(respBlockSize-14) + blob(3)},
		{"split verbatim prefix", "*2\r\n" + blob(respBlockSize-20) + "=9\r\ntxt:hello\r\n"},
		{"long simple string", "+" + strings.Repeat("x", 3*respBlockSize) + "\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := bufio.NewReaderSize(strings.NewReader(tc.wire+"+PONG\r\n"), 16)
			value, err := readRESP3(reader)
			require.NoError(t, err)
			require.Equal(t, tc.wire, string(value.raw))
			next, err := readRESP3(reader)
			require.NoError(t, err)
			require.Equal(t, pongData, next)
		})
	}
}
