//go:build redix_whitebox

// Copyright 2012 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package redix

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"math"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/lee-ext/redix/test/check"
)

type _TestConn struct {
	io.Reader
	io.Writer
	readDeadline  time.Time
	writeDeadline time.Time
}

func (*_TestConn) Close() error         { return nil }
func (*_TestConn) LocalAddr() net.Addr  { return nil }
func (*_TestConn) RemoteAddr() net.Addr { return nil }
func (c *_TestConn) SetDeadline(t time.Time) error {
	c.readDeadline = t
	c.writeDeadline = t
	return nil
}
func (c *_TestConn) SetReadDeadline(t time.Time) error  { c.readDeadline = t; return nil }
func (c *_TestConn) SetWriteDeadline(t time.Time) error { c.writeDeadline = t; return nil }

func dialTestConn(r string, w io.Writer) Option {
	return WithDialFunc(func(_ context.Context, _, _ string) (net.Conn, error) {
		return &_TestConn{Reader: strings.NewReader(r), Writer: w}, nil
	})
}

func TestResultReplies(t *testing.T) {
	_, _, err := (&BaseRes{}).Get[string]()
	check.Require.ErrorContains(t, err, "redix: no connection")

	raw, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn("+OK\r\n$-1\r\n-ERR invalid command\r\n", io.Discard))
	check.Require.NoError(t, err)
	conn := pooledTestConn(raw)
	t.Cleanup(conn.CloseQuiet)

	setRes := Cmd.Raw("SET", "key", "value").Exec(conn)
	value, present, err := setRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "OK", value)

	check.Require.NoError(t, conn.Send("GET", "missing"))
	check.Require.NoError(t, conn.Flush())
	value, present, err = conn.Receive().Get[string]()
	check.Require.NoError(t, err)
	check.Require.False(t, present)
	check.Require.Equal(t, 0, len(value))

	invalidRes := Cmd.Raw("INVALID").Exec(conn)
	check.Require.ErrorIs(t, invalidRes.Err(), Error("ERR invalid command"))
	check.Require.NoError(t, conn.Err())
	conn.Close()
	check.Require.Error(t, conn.Err())
}

func TestRawCommandExec(t *testing.T) {
	var wire bytes.Buffer
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	conn, err := borrowTestConn(ctx, "tcp", "", WithProtocol(RESP2), dialTestConn("+first\r\n+second\r\n", &wire))
	check.Require.NoError(t, err)
	defer conn.Close()

	args := []any{"original"}
	cmd := Cmd.Raw("ECHO", args...)
	args[0] = "changed"
	check.Require.Equal(t, 0, len(wire.String()))

	const request = "*2\r\n$4\r\nECHO\r\n$8\r\noriginal\r\n"
	reply := cmd.Exec(conn)
	text, present, err := reply.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "first", text)
	text, _, err = reply.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "first", text)
	check.Require.Equal(t, request, wire.String())

	cmdRes := cmd.Exec(conn)
	text, present, err = cmdRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "second", text)
	check.Require.Equal(t, request+request, wire.String())

	cancel()
	cmdRes2 := cmd.ExecWithCtx(ctx, conn)
	check.Require.ErrorIs(t, cmdRes2.Err(), context.Canceled)
	check.Require.Equal(t, request+request, wire.String())
}

func TestTakeBulkBytes(t *testing.T) {
	const payload = "a\r\n\x00\xff"
	const bulk = "$5\r\n" + payload + "\r\n"
	conn, err := borrowTestConn(baseCtx(), "tcp", "", WithProtocol(RESP2), dialTestConn(bulk+bulk+bulk+"$0\r\n\r\n$-1\r\n+PONG\r\n"+bulk+bulk, io.Discard))
	check.Require.NoError(t, err)
	t.Cleanup(conn.CloseQuiet)

	result := Cmd.Get("key").Exec(conn)
	owned := result.base.data.raw
	value, present, err := result.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte(payload), value)
	check.Require.True(t, &owned[0] == &value[0], "want identical pointers")
	check.Require.Equal(t, len(value), cap(value))
	_, _, err = result.Get[[]byte]()
	check.Require.ErrorIs(t, err, ErrResultRead)
	value[0] = 'b'

	raw := Cmd.Raw("get", "key").ExecWithCtx(t.Context(), conn)
	owned = raw.data.raw
	value, present, err = raw.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte(payload), value)
	check.Require.True(t, &owned[0] == &value[0], "want identical pointers")
	check.Require.Equal(t, _ResRead, raw.state)

	other := Cmd.GetDel("key").Exec(conn)
	owned = other.base.data.raw
	value, _, err = other.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte(payload), value)
	check.Require.True(t, &owned[0] == &value[0], "want identical pointers")

	getRes := Cmd.Get("empty").Exec(conn)
	value, present, err = getRes.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.NotNil(t, value)
	check.Require.Equal(t, 0, len(value))

	getRes2 := Cmd.Get("missing").Exec(conn)
	value, present, err = getRes2.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.False(t, present)
	check.Require.Nil(t, value)

	getRes3 := Cmd.Get("key").Exec(conn)
	value, _, err = getRes3.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte("PONG"), value)
	check.Require.True(t, &_PongData.raw[1] != &value[0], "want distinct pointers")

	pipe, err := Pipe.Batch(Cmd.JSONGet("key", "$"), Cmd.Raw("ECHO", "message")).Send(conn)
	check.Require.NoError(t, err)
	first := pipe.Receive()
	owned = first.data.raw
	value, present, err = first.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte(payload), value)
	check.Require.True(t, &owned[0] == &value[0], "want identical pointers")
	value[0] = 'b'
	second := pipe.Receive()
	secondValue, present, err := second.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte(payload), secondValue)
	conn.Close()
	check.Require.Equal(t, byte('b'), value[0])
}

func TestTakeBulkString(t *testing.T) {
	const payload = "a\r\n\x00\xff"
	const bulk = "$5\r\n" + payload + "\r\n"
	conn, err := borrowTestConn(baseCtx(), "tcp", "", dialTestConn("%1\r\n+proto\r\n:3\r\n"+bulk+bulk+"$0\r\n\r\n_\r\n", io.Discard))
	check.Require.NoError(t, err)

	result := Cmd.Get("key").Exec(conn)
	owned := result.base.data.raw
	text, present, err := result.Take[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, payload, text)
	check.Require.True(t, &owned[0] == unsafe.StringData(text), "want identical pointers")
	_, _, err = result.Get[[]byte]()
	check.Require.ErrorIs(t, err, ErrResultRead)

	other := Cmd.GetDel("key").Exec(conn)
	owned = other.base.data.raw
	otherText, present, err := other.Take[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, payload, otherText)
	check.Require.True(t, &owned[0] == unsafe.StringData(otherText), "want identical pointers")

	getRes := Cmd.Get("empty").Exec(conn)
	empty, present, err := getRes.Take[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, 0, len(empty))

	getRes2 := Cmd.Get("missing").Exec(conn)
	missing, present, err := getRes2.Take[string]()
	check.Require.NoError(t, err)
	check.Require.False(t, present)
	check.Require.Equal(t, 0, len(missing))

	conn.Close()
	check.Require.Equal(t, payload, text)
}

func TestPreparedCommandExecution(t *testing.T) {
	var wire bytes.Buffer
	conn, err := borrowTestConn(baseCtx(), "tcp", "", WithProtocol(RESP2), dialTestConn("+OK\r\n+old\r\n*2\r\n$5\r\nvalue\r\n$-1\r\n+PONG\r\n", &wire))
	check.Require.NoError(t, err)
	t.Cleanup(conn.CloseQuiet)

	set := Cmd.Set("key", "value").NX().PX(10000)
	other := set.XX().EX(20).Get()
	check.Require.Equal(t, 0, len(wire.String()))
	ctx, cancel := context.WithCancel(t.Context())
	canceled, err := borrowTestConn(ctx, "tcp", "", WithProtocol(RESP2), dialTestConn("", &wire))
	check.Require.NoError(t, err)
	t.Cleanup(canceled.CloseQuiet)
	cancel()
	setRes := Cmd.Set("key", "canceled").ExecWithCtx(ctx, canceled)
	_, _, err = setRes.Get[string]()
	check.Require.ErrorIs(t, err, context.Canceled)
	check.Require.Equal(t, 0, len(wire.String()))

	result := set.Exec(conn)
	status, present, err := result.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "OK", status)
	check.Require.Equal(t, "*6\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$2\r\nNX\r\n$2\r\nPX\r\n$5\r\n10000\r\n", wire.String())

	wire.Reset()
	otherRes := other.Exec(conn)
	old, present, err := otherRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "old", old)
	check.Require.Equal(t, "*7\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$2\r\nXX\r\n$3\r\nGET\r\n$2\r\nEX\r\n$2\r\n20\r\n", wire.String())

	keys := []string{"key", "missing"}
	mget := Cmd.MGet(keys...)
	keys[0] = "modified"
	wire.Reset()
	mgetRes := mget.Exec(conn)
	values, found, err := mgetRes.MGet[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []string{"value", ""}, values)
	check.Require.Equal(t, []bool{true, false}, found)
	check.Require.Equal(t, "*3\r\n$4\r\nMGET\r\n$3\r\nkey\r\n$7\r\nmissing\r\n", wire.String())

	pingRes := Cmd.Ping().Exec(conn)
	pong, present, err := pingRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "PONG", pong)
}

type _TLSTestConn struct {
	net.Conn
	done chan struct{}
}

func (c *_TLSTestConn) Close() error {
	c.Conn.Close()
	<-c.done
	return nil
}

func dialTestConnTLS(r string, w io.Writer) Option {
	return WithDialFunc(func(_ context.Context, _, _ string) (net.Conn, error) {
		client, server := net.Pipe()
		tlsServer := tls.Server(server, &_ServerTLSConfig)
		go io.Copy(tlsServer, strings.NewReader(r)) // nolint: errcheck
		done := make(chan struct{})
		go func() {
			io.Copy(w, tlsServer) // nolint: errcheck
			close(done)
		}()
		return &_TLSTestConn{Conn: client, done: done}, nil
	})
}

type _DurationArg struct {
	time.Duration
}

func (t _DurationArg) AppendRedisArg(dst []byte) ([]byte, error) {
	return strconv.AppendFloat(dst, t.Seconds(), 'g', -1, 64), nil
}

type _RecursiveArg int

func (v _RecursiveArg) AppendRedisArg(dst []byte) ([]byte, error) {
	return strconv.AppendInt(dst, int64(v), 10), nil
}

var _WriteTests = []struct {
	args     []any
	expected string
}{
	{
		[]any{"SET", "key", "value"},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n",
	},
	{
		[]any{"SET", "key", byte(100)},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$3\r\n100\r\n",
	},
	{
		[]any{"SET", "key", 100},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$3\r\n100\r\n",
	},
	{
		[]any{"SET", "key", int64(math.MinInt64)},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$20\r\n-9223372036854775808\r\n",
	},
	{
		[]any{"SET", "key", float64(1349673917.939762)},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$21\r\n1.349673917939762e+09\r\n",
	},
	{
		[]any{"SET", "key", ""},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$0\r\n\r\n",
	},
	{
		[]any{"SET", "key", nil},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$0\r\n\r\n",
	},
	{
		[]any{"SET", "key", _DurationArg{time.Minute}},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$2\r\n60\r\n",
	},
	{
		[]any{"SET", "key", _RecursiveArg(123)},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$3\r\n123\r\n",
	},
	{
		[]any{"ECHO", true, false},
		"*3\r\n$4\r\nECHO\r\n$1\r\n1\r\n$1\r\n0\r\n",
	},
}

func TestWrite(t *testing.T) {
	for _, tt := range _WriteTests {
		var buf bytes.Buffer
		c, _ := dial("", "", WithProtocol(RESP2), dialTestConn("", &buf))
		err := c.Send(tt.args[0].(string), tt.args[1:]...)
		if err != nil {
			t.Errorf("Send(%v) returned error %v", tt.args, err)
			continue
		}
		c.Flush()
		actual := buf.String()
		if actual != tt.expected {
			t.Errorf("Send(%v) = %q, want %q", tt.args, actual, tt.expected)
		}
	}
}

var _ErrorSentinel = &struct{}{}

var _ReadTests = []struct {
	reply    string
	expected any
}{
	{
		"+OK\r\n",
		"OK",
	},
	{
		"+PONG\r\n",
		"PONG",
	},
	{
		"+OK\n\n", // no \r
		_ErrorSentinel,
	},
	{
		"@OK\r\n",
		_ErrorSentinel,
	},
	{
		"$6\r\nfoobar\r\n",
		[]byte("foobar"),
	},
	{
		"$-1\r\n",
		nil,
	},
	{
		":1\r\n",
		int64(1),
	},
	{
		":-2\r\n",
		int64(-2),
	},
	{
		"*0\r\n",
		[]any{},
	},
	{
		"*-1\r\n",
		nil,
	},
	{
		"*4\r\n$3\r\nfoo\r\n$3\r\nbar\r\n$5\r\nHello\r\n$5\r\nWorld\r\n",
		[]any{[]byte("foo"), []byte("bar"), []byte("Hello"), []byte("World")},
	},
	{
		"*3\r\n$3\r\nfoo\r\n$-1\r\n$3\r\nbar\r\n",
		[]any{[]byte("foo"), nil, []byte("bar")},
	},

	{
		// "" is not a valid length
		"$\r\nfoobar\r\n",
		_ErrorSentinel,
	},
	{
		// "x" is not a valid length
		"$x\r\nfoobar\r\n",
		_ErrorSentinel,
	},
	{
		// -2 is not a valid length
		"$-2\r\n",
		_ErrorSentinel,
	},
	{
		// ""  is not a valid integer
		":\r\n",
		_ErrorSentinel,
	},
	{
		// "x"  is not a valid integer
		":x\r\n",
		_ErrorSentinel,
	},
	{
		// missing \r\n following value
		"$6\r\nfoobar",
		_ErrorSentinel,
	},
	{
		// short value
		"$6\r\nxx",
		_ErrorSentinel,
	},
	{
		// long value
		"$6\r\nfoobarx\r\n",
		_ErrorSentinel,
	},
}

func TestRead(t *testing.T) {
	for _, tt := range _ReadTests {
		c, _ := dial("", "", WithProtocol(RESP2), dialTestConn(tt.reply, nil))
		actual, err := decodedTestReply(c.Receive())
		if tt.expected == _ErrorSentinel {
			if err == nil {
				t.Errorf("Receive(%q) did not return expected error", tt.reply)
			}
		} else {
			if err != nil {
				t.Errorf("Receive(%q) returned error %v", tt.reply, err)
				continue
			}
			if !reflect.DeepEqual(actual, tt.expected) {
				t.Errorf("Receive(%q) = %v, want %v", tt.reply, actual, tt.expected)
			}
		}
	}
}

func TestReadString(t *testing.T) {
	// n is value of bufio.defaultBufSize
	const n = 4096

	// Test read string lengths near bufio.Reader buffer boundaries.
	testRanges := [][2]int{{0, 64}, {n - 64, n + 64}, {2*n - 64, 2*n + 64}}

	p := make([]byte, 2*n+64)
	for i := range p {
		p[i] = byte('a' + i%26)
	}
	s := string(p)

	for _, r := range testRanges {
		for i := r[0]; i < r[1]; i++ {
			c, _ := dial("", "", WithProtocol(RESP2), dialTestConn("+"+s[:i]+"\r\n", nil))
			actual, err := decodedTestReply(c.Receive())
			if err != nil || actual != s[:i] {
				t.Fatalf("Receive(string len %d) -> err=%v, equal=%v", i, err, actual != s[:i])
			}
		}
	}
}

var _TestCommands = []struct {
	args     []any
	expected any
}{
	{
		[]any{"PING"},
		"PONG",
	},
	{
		[]any{"SET", "foo", "bar"},
		"OK",
	},
	{
		[]any{"GET", "foo"},
		[]byte("bar"),
	},
	{
		[]any{"GET", "nokey"},
		nil,
	},
	{
		[]any{"MGET", "nokey", "foo"},
		[]any{nil, []byte("bar")},
	},
	{
		[]any{"INCR", "mycounter"},
		int64(1),
	},
	{
		[]any{"LPUSH", "mylist", "foo"},
		int64(1),
	},
	{
		[]any{"LPUSH", "mylist", "bar"},
		int64(2),
	},
	{
		[]any{"LRANGE", "mylist", 0, -1},
		[]any{[]byte("bar"), []byte("foo")},
	},
	{
		[]any{"MULTI"},
		"OK",
	},
	{
		[]any{"LRANGE", "mylist", 0, -1},
		"QUEUED",
	},
	{
		[]any{"PING"},
		"QUEUED",
	},
	{
		[]any{"EXEC"},
		[]any{
			[]any{[]byte("bar"), []byte("foo")},
			"PONG",
		},
	},
}

func cleanTestCommandKeys(t *testing.T, c _ConnWithCtx) {
	t.Helper()
	if _, err := c.Do("DEL", "foo", "nokey", "mycounter", "mylist"); err != nil {
		t.Fatalf("DEL test keys returned error %v", err)
	}
}

func TestDoCommands(t *testing.T) {
	c, err := DialDefaultServer()
	if err != nil {
		t.Fatalf("error connection to database, %v", err)
	}
	defer c.Close()
	cleanTestCommandKeys(t, c)
	defer cleanTestCommandKeys(t, c)

	for _, cmd := range _TestCommands {
		actual, err := decodedTestReply(c.Do(cmd.args[0].(string), cmd.args[1:]...))
		if err != nil {
			t.Errorf("Do(%v) returned error %v", cmd.args, err)
			continue
		}
		if !reflect.DeepEqual(actual, cmd.expected) {
			t.Errorf("Do(%v) = %v, want %v", cmd.args, actual, cmd.expected)
		}
	}
}

func TestPipelineCommands(t *testing.T) {
	c, err := DialDefaultServer()
	if err != nil {
		t.Fatalf("error connection to database, %v", err)
	}
	defer c.Close()
	cleanTestCommandKeys(t, c)
	defer cleanTestCommandKeys(t, c)

	for _, cmd := range _TestCommands {
		if err := c.Send(cmd.args[0].(string), cmd.args[1:]...); err != nil {
			t.Fatalf("Send(%v) returned error %v", cmd.args, err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Errorf("Flush() returned error %v", err)
	}
	for _, cmd := range _TestCommands {
		actual, err := decodedTestReply(c.Receive())
		if err != nil {
			t.Fatalf("Receive(%v) returned error %v", cmd.args, err)
		}
		if !reflect.DeepEqual(actual, cmd.expected) {
			t.Errorf("Receive(%v) = %v, want %v", cmd.args, actual, cmd.expected)
		}
	}
}

func TestBlankCommand(t *testing.T) {
	c, err := DialDefaultServer()
	if err != nil {
		t.Fatalf("error connection to database, %v", err)
	}
	defer c.Close()
	cleanTestCommandKeys(t, c)
	defer cleanTestCommandKeys(t, c)

	for _, cmd := range _TestCommands {
		if err := c.Send(cmd.args[0].(string), cmd.args[1:]...); err != nil {
			t.Fatalf("Send(%v) returned error %v", cmd.args, err)
		}
	}
	raw, err := c.Do("")
	if err != nil {
		t.Fatalf("Do() returned error %v", err)
	}
	reply, err := valuesReply(raw)
	check.Require.NoError(t, err)
	if len(reply) != len(_TestCommands) {
		t.Fatalf("len(reply)=%d, want %d", len(reply), len(_TestCommands))
	}
	for i, cmd := range _TestCommands {
		actual := reply[i]
		if !reflect.DeepEqual(actual, cmd.expected) {
			t.Errorf("Receive(%v) = %v, want %v", cmd.args, actual, cmd.expected)
		}
	}
}

func TestRecvBeforeSend(t *testing.T) {
	c, err := DialDefaultServer()
	if err != nil {
		t.Fatalf("error connection to database, %v", err)
	}
	defer c.Close()
	done := make(chan struct{})
	go func() {
		c.Receive() // nolint: errcheck
		close(done)
	}()
	time.Sleep(time.Millisecond)
	check.Require.NoError(t, c.Send("PING"))
	check.Require.NoError(t, c.Flush())
	<-done
	_, err = c.Do("")
	if err != nil {
		t.Fatalf("error=%v", err)
	}
}

func TestError(t *testing.T) {
	c, err := DialDefaultServer()
	if err != nil {
		t.Fatalf("error connection to database, %v", err)
	}
	defer c.Close()

	_, err = c.Do("SET", "key", "val")
	check.Require.NoError(t, err)
	_, err = c.Do("HSET", "key", "fld", "val")
	if err == nil {
		t.Errorf("Expected err for HSET on string key.")
	}
	if c.Err() != nil {
		t.Errorf("connection has Err()=%v, expect nil", c.Err())
	}
	_, err = c.Do("SET", "key", "val")
	if err != nil {
		t.Errorf("Do(SET, key, val) returned error %v, expected nil.", err)
	}
}

func TestReadTimeout(t *testing.T) {
	done := make(chan struct{})
	errs := make(chan error, 2)
	defer func() {
		close(done)
		for err := range errs {
			check.Require.NoError(t, err)
		}
	}()

	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		close(errs)
	}()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen returned %v", err)
	}
	defer l.Close()

	wg.Add(1)
	go func() {
		defer wg.Done()

		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()

				to := time.NewTimer(time.Second)
				defer to.Stop()
				select {
				case <-to.C:
				case <-done:
					return
				}
				_, err := c.Write([]byte("+OK\r\n"))
				errs <- err
				c.Close()
			}()
		}
	}()

	// Do

	c1, err := dial(l.Addr().Network(), l.Addr().String(), WithProtocol(RESP2), WithReadTimeout(time.Millisecond))
	if err != nil {
		t.Fatalf("Dial returned %v", err)
	}
	defer c1.Close()

	_, err = c1.Do("PING")
	if err == nil {
		t.Fatalf("c1.Do() returned nil, expect error")
	}
	if c1.Err() == nil {
		t.Fatalf("c1.Err() = nil, expect error")
	}

	// Send/Flush/Receive

	c2, err := dial(l.Addr().Network(), l.Addr().String(), WithProtocol(RESP2), WithReadTimeout(time.Millisecond))
	if err != nil {
		t.Fatalf("Dial returned %v", err)
	}
	defer c2.Close()

	check.Require.NoError(t, c2.Send("PING"))
	check.Require.NoError(t, c2.Flush())
	_, err = c2.Receive()
	if err == nil {
		t.Fatalf("c2.Receive() returned nil, expect error")
	}
	if c2.Err() == nil {
		t.Fatalf("c2.Err() = nil, expect error")
	}
}

func TestWithDialFunc(t *testing.T) {
	var isPassed bool
	f := func(ctx context.Context, network, addr string) (net.Conn, error) {
		isPassed = true
		return &_TestConn{}, nil
	}

	_, err := dialWithCtx(baseCtx(), "", "", WithProtocol(RESP2), WithDialFunc(f))
	if err != nil {
		t.Fatalf("dialWithCtx returned %v", err)
	}

	if !isPassed {
		t.Fatal("DialFuncWithCtx not passed")
	}
}

func TestDialWithCanceledContext(t *testing.T) {
	addr, err := DefaultServerAddr()
	if err != nil {
		t.Fatalf("DefaultServerAddr returned %v", err)
	}

	ctx, cancel := context.WithCancel(baseCtx())
	cancel()

	if _, err = dialWithCtx(ctx, "tcp", addr); err == nil {
		t.Fatalf("dialWithCtx returned nil, expect error")
	}
}

func checkPingPong(t *testing.T, buf *bytes.Buffer, c _ConnWithCtx) {
	resp, err := c.Do("PING")
	if err != nil {
		t.Fatal("ping error:", err)
	}
	// Close connection to ensure that writes to buf are complete.
	c.Close()
	expected := "*1\r\n$4\r\nPING\r\n"
	actual := buf.String()
	if actual != expected {
		t.Errorf("commands = %q, want %q", actual, expected)
	}
	if testReplyValue(resp) != "PONG" {
		t.Errorf("resp = %v, want %v", resp, "PONG")
	}
}

const _PingResponse = "+PONG\r\n"

func TestDialUseTLS(t *testing.T) {
	var buf bytes.Buffer
	c, err := dial("tcp", "example.com:6379",
		WithTLSConfig(&_ClientTLSConfig),
		WithProtocol(RESP2),
		dialTestConnTLS(_PingResponse, &buf))
	if err != nil {
		t.Fatal("dial error:", err)
	}
	checkPingPong(t, &buf, c)
}

func TestWithTLSHandshakeTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		_, err := borrowTestConn(baseCtx(), "tcp", "example.com:6379", WithTLSConfig(&tls.Config{}),
			WithTLSHandshakeTimeout(time.Millisecond),
			WithDialFunc(func(_ context.Context, _, _ string) (net.Conn, error) { return client, nil }))
		check.Require.ErrorIs(t, err, _TLSTimeoutErr{})
	})
}

func TestDialTLSHandshakeContextDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		_, err := borrowTestConn(ctx, "tcp", "example.com:6379", WithTLSConfig(&tls.Config{}),
			WithTLSHandshakeTimeout(time.Minute),
			WithDialFunc(func(_ context.Context, _, _ string) (net.Conn, error) { return client, nil }))
		check.Require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

type _BlockedRedisArgument struct {
	started chan struct{}
	release chan struct{}
}

func (a _BlockedRedisArgument) AppendRedisArg(dst []byte) ([]byte, error) {
	close(a.started)
	<-a.release
	return append(dst, "value"...), nil
}

func TestExecWithCtxWaitsForArgumentOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		conn := pooledTestConn(newConn(client, RESP2, 0, 0))
		defer conn.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		arg := _BlockedRedisArgument{started: make(chan struct{}), release: make(chan struct{})}
		done := make(chan error, 1)
		go func() {
			res := Cmd.Raw("SET", "key", arg).ExecWithCtx(ctx, conn)
			done <- res.Err()
		}()
		<-arg.started
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			close(arg.release)
			t.Fatalf("returned %v before releasing RedisArg", err)
		default:
			close(arg.release)
		}
		check.Require.ErrorIs(t, <-done, context.Canceled)
	})
}

func TestDialTLSSkipVerify(t *testing.T) {
	var buf bytes.Buffer
	c, err := dial("tcp", "example.com:6379",
		WithProtocol(RESP2),
		dialTestConnTLS(_PingResponse, &buf),
		WithTLSConfig(&tls.Config{InsecureSkipVerify: true}))
	if err != nil {
		t.Fatal("dial error:", err)
	}
	checkPingPong(t, &buf, c)
}

func TestDialUseACL(t *testing.T) {
	var buf bytes.Buffer
	_, err := dial("tcp", "localhost:6379",
		WithAuth("user", "password"),
		WithProtocol(RESP2), dialTestConn(_PingResponse, &buf))
	if err != nil {
		t.Fatal("dial error:", err)
	}
	expected := "*3\r\n$4\r\nAUTH\r\n$4\r\nuser\r\n$8\r\npassword\r\n"
	if w := buf.String(); w != expected {
		t.Errorf("got %q, want %q", w, expected)
	}
}

func TestWithClientName(t *testing.T) {
	var buf bytes.Buffer
	_, err := dial("tcp", ":6379",
		WithProtocol(RESP2), dialTestConn(_PingResponse, &buf),
		WithClientName("redis-connection"),
	)
	if err != nil {
		t.Fatal("dial error:", err)
	}
	expected := "*3\r\n$6\r\nCLIENT\r\n$7\r\nSETNAME\r\n$16\r\nredis-connection\r\n"
	if w := buf.String(); w != expected {
		t.Errorf("got %q, want %q", w, expected)
	}

	// testing against a real server
	connectionName := "test-connection"
	c, err := DialDefaultServer(WithClientName(connectionName))
	if err != nil {
		t.Fatalf("error connection to database, %v", err)
	}
	defer c.Close()

	v, err := c.Do("CLIENT", "GETNAME")
	if err != nil {
		t.Fatalf("CLIENT GETNAME returned error %v", err)
	}

	vs, err := stringReply(v)
	if err != nil {
		t.Fatalf("stringReply(v) returned error %v", err)
	}

	if vs != connectionName {
		t.Fatalf("wrong connection name. Got '%s', expected '%s'", vs, connectionName)
	}
}

// TestExecError tests handling of errors in a transaction. See
// http://redis.io/topics/transactions for information on how Redis handles
// errors in a transaction.
func TestExecError(t *testing.T) {
	c, err := DialDefaultServer()
	if err != nil {
		t.Fatalf("error connection to database, %v", err)
	}
	defer c.Close()

	// Execute commands that fail before EXEC is called.

	_, err = c.Do("DEL", "k0")
	check.Require.NoError(t, err)
	_, err = c.Do("ZADD", "k0", 0, 0)
	check.Require.NoError(t, err)
	check.Require.NoError(t, c.Send("MULTI"))
	check.Require.NoError(t, c.Send("NOTACOMMAND", "k0", 0, 0))
	check.Require.NoError(t, c.Send("ZINCRBY", "k0", 0, 0))
	v, err := c.Do("EXEC")
	if err == nil {
		t.Fatalf("EXEC returned values %v, expected error", v)
	}

	// Execute commands that fail after EXEC is called. The first command
	// returns an error.

	_, err = c.Do("DEL", "k1")
	check.Require.NoError(t, err)
	_, err = c.Do("ZADD", "k1", 0, 0)
	check.Require.NoError(t, err)
	check.Require.NoError(t, c.Send("MULTI"))
	check.Require.NoError(t, c.Send("HSET", "k1", 0, 0))
	check.Require.NoError(t, c.Send("ZINCRBY", "k1", 0, 0))
	v, err = c.Do("EXEC")
	if err != nil {
		t.Fatalf("EXEC returned error %v", err)
	}

	vs, err := v.asArray()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 2, vs.Len())
	check.Require.Error(t, vs.at(0).serverError())
	score, err := vs.at(1).toFloat64()
	check.Require.NoError(t, err)
	check.Require.Zero(t, score)

	// Execute commands that fail after EXEC is called. The second command
	// returns an error.

	_, err = c.Do("ZADD", "k2", 0, 0)
	check.Require.NoError(t, err)
	check.Require.NoError(t, c.Send("MULTI"))
	check.Require.NoError(t, c.Send("ZINCRBY", "k2", 0, 0))
	check.Require.NoError(t, c.Send("HSET", "k2", 0, 0))
	v, err = c.Do("EXEC")
	if err != nil {
		t.Fatalf("EXEC returned error %v", err)
	}

	vs, err = v.asArray()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 2, vs.Len())
	score, err = vs.at(0).toFloat64()
	check.Require.NoError(t, err)
	check.Require.Zero(t, score)
	check.Require.Error(t, vs.at(1).serverError())
}

func BenchmarkDoEmpty(b *testing.B) {

	c, err := DialDefaultServer()
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()

	for b.Loop() {
		if _, err := c.Do(""); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDoPing(b *testing.B) {
	c, err := DialDefaultServer()
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()

	for b.Loop() {
		if _, err := c.Do("PING"); err != nil {
			b.Fatal(err)
		}
	}
}

var _ClientTLSConfig, _ServerTLSConfig tls.Config

func init() {
	// The certificate and key for testing TLS dial options was created
	// using the command
	//
	//   go run GOROOT/src/crypto/tls/generate_cert.go  \
	//      --rsa-bits 1024 \
	//      --host 127.0.0.1,::1,example.com --ca \
	//      --start-date "Jan 1 00:00:00 1970" \
	//      --duration=1000000h
	//
	// where GOROOT is the value of GOROOT reported by go env.
	localhostCert := []byte(`
-----BEGIN CERTIFICATE-----
MIICFDCCAX2gAwIBAgIRAJfBL4CUxkXcdlFurb3K+iowDQYJKoZIhvcNAQELBQAw
EjEQMA4GA1UEChMHQWNtZSBDbzAgFw03MDAxMDEwMDAwMDBaGA8yMDg0MDEyOTE2
MDAwMFowEjEQMA4GA1UEChMHQWNtZSBDbzCBnzANBgkqhkiG9w0BAQEFAAOBjQAw
gYkCgYEArizw8WxMUQ3bGHLeuJ4fDrEpy+L2pqrbYRlKk1DasJ/VkB8bImzIpe6+
LGjiYIxvnDCOJ3f3QplcQuiuMyl6f2irJlJsbFT8Lo/3obnuTKAIaqUdJUqBg6y+
JaL8Auk97FvunfKFv8U1AIhgiLzAfQ/3Eaq1yi87Ra6pMjGbTtcCAwEAAaNoMGYw
DgYDVR0PAQH/BAQDAgKkMBMGA1UdJQQMMAoGCCsGAQUFBwMBMA8GA1UdEwEB/wQF
MAMBAf8wLgYDVR0RBCcwJYILZXhhbXBsZS5jb22HBH8AAAGHEAAAAAAAAAAAAAAA
AAAAAAEwDQYJKoZIhvcNAQELBQADgYEAdZ8daIVkyhVwflt5I19m0oq1TycbGO1+
ach7T6cZiBQeNR/SJtxr/wKPEpmvUgbv2BfFrKJ8QoIHYsbNSURTWSEa02pfw4k9
6RQhij3ZkG79Ituj5OYRORV6Z0HUW32r670BtcuHuAhq7YA6Nxy4FtSt7bAlVdRt
rrKgNsltzMk=
-----END CERTIFICATE-----`)

	localhostKey := []byte(`
-----BEGIN RSA PRIVATE KEY-----
MIICXAIBAAKBgQCuLPDxbExRDdsYct64nh8OsSnL4vamqtthGUqTUNqwn9WQHxsi
bMil7r4saOJgjG+cMI4nd/dCmVxC6K4zKXp/aKsmUmxsVPwuj/ehue5MoAhqpR0l
SoGDrL4lovwC6T3sW+6d8oW/xTUAiGCIvMB9D/cRqrXKLztFrqkyMZtO1wIDAQAB
AoGACrc5G6FOEK6JjDeE/Fa+EmlT6PdNtXNNi+vCas3Opo8u1G8VfEi1D4BgstrB
Eq+RLkrOdB8tVyuYQYWPMhabMqF+hhKJN72j0OwfuPlVvTInwb/cKjo/zbH1IA+Y
HenHNK4ywv7/p/9/MvQPJ3I32cQBCgGUW5chVSH5M1sj5gECQQDabQAI1X0uDqCm
KbX9gXVkAgxkFddrt6LBHt57xujFcqEKFE7nwKhDh7DweVs/VEJ+kpid4z+UnLOw
KjtP9JolAkEAzCNBphQ//IsbH5rNs10wIUw3Ks/Oepicvr6kUFbIv+neRzi1iJHa
m6H7EayK3PWgax6BAsR/t0Jc9XV7r2muSwJAVzN09BHnK+ADGtNEKLTqXMbEk6B0
pDhn7ZmZUOkUPN+Kky+QYM11X6Bob1jDqQDGmymDbGUxGO+GfSofC8inUQJAGfci
Eo3g1a6b9JksMPRZeuLG4ZstGErxJRH6tH1Va5PDwitka8qhk8o2tTjNMO3NSdLH
diKoXBcE2/Pll5pJoQJBAIMiiMIzXJhnN4mX8may44J/HvMlMf2xuVH2gNMwmZuc
Bjqn3yoLHaoZVvbWOi0C2TCN4FjXjaLNZGifQPbIcaA=
-----END RSA PRIVATE KEY-----`)

	cert, err := tls.X509KeyPair(localhostCert, localhostKey)
	if err != nil {
		panic(fmt.Sprintf("error creating key pair: %v", err))
	}
	_ServerTLSConfig.Certificates = []tls.Certificate{cert}

	certificate, err := x509.ParseCertificate(_ServerTLSConfig.Certificates[0].Certificate[0])
	if err != nil {
		panic(fmt.Sprintf("error parsing x509 certificate: %v", err))
	}

	_ClientTLSConfig.RootCAs = x509.NewCertPool()
	_ClientTLSConfig.RootCAs.AddCert(certificate)
}

func TestReadDeadline(t *testing.T) {
	for _, tc := range []struct {
		name        string
		dialTimeout time.Duration
		ctxTimeout  time.Duration
		want        time.Duration
	}{
		{name: "no deadline"},
		{name: "dial timeout", dialTimeout: time.Minute, want: time.Minute},
		{name: "context only", ctxTimeout: time.Minute, want: time.Minute},
		{name: "shorter context", dialTimeout: time.Minute, ctxTimeout: 30 * time.Second, want: 30 * time.Second},
		{name: "longer context", dialTimeout: time.Minute, ctxTimeout: 2 * time.Minute, want: time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, receive := range []bool{false, true} {
				raw := &_TestConn{Reader: strings.NewReader("%1\r\n+proto\r\n:3\r\n+OK\r\n"), Writer: io.Discard}
				start := time.Now()
				ctx := context.WithoutCancel(t.Context())
				if tc.ctxTimeout != 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(t.Context(), tc.ctxTimeout)
					defer cancel()
				}
				conn, err := borrowTestConn(ctx, "tcp", "", WithReadTimeout(tc.dialTimeout),
					WithDialFunc(func(context.Context, string, string) (net.Conn, error) { return raw, nil }))
				check.Require.NoError(t, err)
				t.Cleanup(conn.CloseQuiet)

				if receive {
					result := conn.ReceiveWithCtx(ctx)
					err = result.Err()
				} else {
					result := Cmd.Raw("PING").ExecWithCtx(ctx, conn)
					err = result.Err()
				}
				check.Require.NoError(t, err)

				if tc.want == 0 {
					check.Require.True(t, raw.readDeadline.IsZero())
				} else {
					earliest, latest := start.Add(tc.want), time.Now().Add(tc.want)
					deadline := raw.readDeadline
					check.Require.True(t, !deadline.Before(earliest) && !deadline.After(latest),
						"deadline %v outside [%v, %v]", deadline, earliest, latest)
				}
			}
		})
	}
}

func TestWithBufferSize(t *testing.T) {
	raw, err := dial("tcp", "", WithProtocol(RESP2), WithBufferSize(16*1024, 32*1024), dialTestConn("+PONG\r\n", io.Discard))
	check.Require.NoError(t, err)
	c := raw.(*_Conn)
	check.Require.Equal(t, 16*1024, c.br.Size())
	check.Require.Equal(t, 32*1024, c.bw.Size())
	check.Require.NoError(t, c.Close())

	_, err = dial("tcp", "", WithProtocol(RESP2), WithBufferSize(-1, 0), dialTestConn("", io.Discard))
	check.Require.ErrorContains(t, err, "negative buffer size")
}

func TestDefaultOptionsAndOverrides(t *testing.T) {
	o := buildOptions(nil)
	check.Require.Equal(t, 5*time.Second, o.dialer.Timeout)
	check.Require.Equal(t, 3*time.Second, o.readTimeout)
	check.Require.Equal(t, 3*time.Second, o.writeTimeout)

	p := newDialPool("127.0.0.1:6379")
	check.Require.True(t, p.maxActive > 0 && p.maxActive <= 128)
	check.Require.True(t, p.wait)
	check.Require.Equal(t, 1, p.maxRetries)

	pNoWait := newDialPool("127.0.0.1:6379", WithWait(false), WithMaxRetries(0))
	check.Require.False(t, pNoWait.wait)
	check.Require.Zero(t, pNoWait.maxRetries)

	// Zero explicitly disables limits and timeouts.
	oZero := buildOptions([]Option{WithReadTimeout(0), WithWriteTimeout(0), WithMaxActive(0)})
	check.Require.Zero(t, oZero.readTimeout)
	check.Require.Zero(t, oZero.writeTimeout)
	pZero := newDialPool("127.0.0.1:6379", WithMaxActive(0))
	check.Require.Zero(t, pZero.maxActive)
}
