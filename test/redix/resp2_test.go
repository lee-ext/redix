//go:build redix_whitebox

package redix

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"testing"

	"github.com/lee-ext/redix/test/check"
)

func TestWithProtocol(t *testing.T) {
	const ping = "*1\r\n$4\r\nPING\r\n"
	for _, tc := range []struct {
		name    string
		options []Option
		replies string
		want    string
	}{
		{"default RESP3", nil, "%1\r\n+proto\r\n:3\r\n+PONG\r\n", "*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n" + ping},
		{"explicit RESP2", []Option{WithProtocol(RESP2)}, "+PONG\r\n", ping},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var written bytes.Buffer
			query, err := borrowTestConn(baseCtx(), "tcp", "", append(tc.options, dialTestConn(tc.replies, &written))...)
			check.Require.NoError(t, err)
			t.Cleanup(query.CloseQuiet)
			pingRes := Cmd.Raw("PING").Exec(query)
			pong, present, err := pingRes.Get[string]()
			check.Require.NoError(t, err)
			check.Require.True(t, present)
			check.Require.Equal(t, "PONG", pong)
			check.Require.Equal(t, tc.want, written.String())
		})
	}

	called := false
	dial := WithDialFunc(func(context.Context, string, string) (net.Conn, error) {
		called = true
		return nil, errors.New("unexpected network dial")
	})
	_, err := borrowTestConn(baseCtx(), "tcp", "", dial, WithProtocol(4))
	check.Require.ErrorContains(t, err, "invalid RESP version 4")
	check.Require.False(t, called)
}

func TestRESPCachedIntegers(t *testing.T) {
	for _, read := range []func(*bufio.Reader) (Value, error){readRESP2, readRESP3} {
		reader := bufio.NewReader(strings.NewReader(":0\r\n:1\r\n:-1\r\n"))
		for _, shared := range []Value{_ZeroIntData, _OneIntData, _NegOneIntData} {
			value, err := read(reader)
			check.Require.NoError(t, err)
			check.Require.True(t, &shared.raw[0] == &value.raw[0], "want identical pointers")
		}
	}
}

func TestRESP2Bounds(t *testing.T) {
	reader := bufio.NewReader(strings.NewReader(":-9223372036854775808\r\n:9223372036854775807\r\n:9223372036854775808\r\n:abc\r\n"))
	for _, want := range []int64{math.MinInt64, math.MaxInt64} {
		value, err := readRESP2(reader)
		check.Require.NoError(t, err)
		number, err := value.toInt64()
		check.Require.NoError(t, err)
		check.Require.Equal(t, want, number)
	}
	for _, wantErr := range []error{strconv.ErrRange, strconv.ErrSyntax} {
		result := newBaseRes(readRESP2(reader))
		check.Require.NoError(t, result.Err())
		_, _, err := result.Get[int64]()
		check.Require.ErrorIs(t, err, wantErr)
	}
	for _, wire := range []string{
		"$999999999999999999999\r\n",
		"$1000000000\r\nx",
		"*1000000000\r\n:1\r\n",
		strings.Repeat("*1\r\n", _MaxRESPDepth+1) + ":1\r\n",
		"#t\r\n",
	} {
		_, err := readRESP2(bufio.NewReader(strings.NewReader(wire)))
		check.Require.Error(t, err)
	}
}

func TestRESP2ResultPreservesWireBytes(t *testing.T) {
	const first = "*3\r\n:00042\r\n$5\r\na\r\nbc\r\n$-1\r\n"
	c, err := borrowTestConn(baseCtx(), "tcp", "", WithProtocol(RESP2), dialTestConn(first+"+PONG\r\n", io.Discard))
	check.Require.NoError(t, err)
	t.Cleanup(c.CloseQuiet)
	result := Cmd.Raw("MGET", "x", "y", "z").Exec(c)
	value, present, err := result.Get[Value]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, first, string(value.raw))
	array, err := value.asArray()
	check.Require.NoError(t, err)
	text, err := array.at(1).toString()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "a\r\nbc", text)
	pingRes := Cmd.Raw("PING").Exec(c)
	text, present, err = pingRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "PONG", text)
}

func TestRESPDirectBulkReply(t *testing.T) {
	const first = "$0004\r\nA\r\nB\r\n"
	const empty = "$0\r\n\r\n"
	reader := bufio.NewReaderSize(strings.NewReader(first+empty+"+PONG\r\n"), 16)
	value, err := readRESP2(reader)
	check.Require.NoError(t, err)
	body, err := value.toBytes()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte("A\r\nB"), body)
	body[0] = 'X'

	next, err := readRESP3(reader)
	check.Require.NoError(t, err)
	check.Require.Equal(t, empty, string(appendTestData(nil, next)))
	next, err = readRESP3(reader)
	check.Require.NoError(t, err)
	check.Require.Equal(t, _PongData, next)
	check.Require.Equal(t, first, string(value.raw))
}

func TestRESPDirectBulkPayload(t *testing.T) {
	for _, read := range []func(*bufio.Reader) (Value, error){readRESP2, readRESP3} {
		for _, body := range []string{"", "$-1\r\n", "$?\r\n;0\r\n", strings.Repeat("x", 16*1024)} {
			wire := "$" + strconv.Itoa(len(body)) + "\r\n" + body + "\r\n"
			reader := bufio.NewReaderSize(strings.NewReader(wire+"+PONG\r\n"), 16)
			value, err := read(reader)
			check.Require.NoError(t, err)
			check.Require.Equal(t, KindBulkStr, value.Kind())
			check.Require.Zero(t, value.Len())
			check.Require.Equal(t, len(body), cap(value.raw))
			next, err := read(reader)
			check.Require.NoError(t, err)
			check.Require.Equal(t, _PongData, next)
			data, present, err := value.Get[[]byte]()
			check.Require.NoError(t, err)
			check.Require.True(t, present)
			check.Require.Equal(t, []byte(body), data)
			if len(data) != 0 {
				data[0] ^= 1
			}
			check.Require.Equal(t, body, string(value.raw))
		}
	}
}

func TestRESPDirectBulkErrors(t *testing.T) {
	_, err := readRESP2(bufio.NewReader(strings.NewReader("$4\r\nAB")))
	check.Require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = readRESP2(bufio.NewReader(strings.NewReader("$4\r\nABCD\r")))
	check.Require.ErrorIs(t, err, io.EOF)
	_, err = readRESP3(bufio.NewReader(strings.NewReader("$4\r\nABCDxx")))
	check.Require.ErrorContains(t, err, "bad bulk string format")
}

func BenchmarkRESPDirectBulk(b *testing.B) {
	for _, size := range []int{64, 4096, 16384} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			wire := "$" + strconv.Itoa(size) + "\r\n" + strings.Repeat("x", size) + "\r\n"
			var source strings.Reader
			reader := bufio.NewReader(&source)
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				source.Reset(wire)
				reader.Reset(&source)
				if _, err := readRESP3(reader); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRESPAggregateBufferOwnership(t *testing.T) {
	payload := strings.Repeat("x", 17*_RESPBlockSize)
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
				check.Require.NoError(t, err)
				replies[i] = value
			}
			check.Require.Equal(t, tc.first, string(replies[0].raw))
			check.Require.Equal(t, tc.large, string(replies[1].raw))
			check.Require.Equal(t, tc.last, string(replies[2].raw))
			_, err := tc.read(reader)
			check.Require.ErrorIs(t, err, io.EOF)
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
		{"exact block", "*1\r\n" + blob(_RESPBlockSize-13)},
		{"split terminator", "*1\r\n" + blob(_RESPBlockSize-12)},
		{"split bulk header", "*2\r\n" + blob(_RESPBlockSize-14) + blob(3)},
		{"split verbatim prefix", "*2\r\n" + blob(_RESPBlockSize-20) + "=9\r\ntxt:hello\r\n"},
		{"long simple string", "+" + strings.Repeat("x", 3*_RESPBlockSize) + "\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := bufio.NewReaderSize(strings.NewReader(tc.wire+"+PONG\r\n"), 16)
			value, err := readRESP3(reader)
			check.Require.NoError(t, err)
			check.Require.Equal(t, tc.wire, string(value.raw))
			next, err := readRESP3(reader)
			check.Require.NoError(t, err)
			check.Require.Equal(t, _PongData, next)
		})
	}
}

func TestRESPBlobBoundsReservationBeforeReading(t *testing.T) {
	var frame _RESPFrame
	defer frame.release()
	frame.append([]byte("$" + strconv.Itoa(math.MaxInt) + "\r\n"))
	err := readRESPBlob(bufio.NewReader(strings.NewReader("")), &frame, math.MaxInt)
	check.Require.ErrorIs(t, err, io.EOF)
	check.Require.Zero(t, len(frame.more), "no additional data blocks were borrowed")
	check.Require.True(t, cap(frame.more) > 0 && cap(frame.more) <= 256, "bounded pointer reservation")
}
