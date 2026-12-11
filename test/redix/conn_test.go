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
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/lee-ext/redix/test/check"
)

type testConn struct {
	io.Reader
	io.Writer
	readDeadline  time.Time
	writeDeadline time.Time
}

func (*testConn) Close() error         { return nil }
func (*testConn) LocalAddr() net.Addr  { return nil }
func (*testConn) RemoteAddr() net.Addr { return nil }
func (c *testConn) SetDeadline(t time.Time) error {
	c.readDeadline = t
	c.writeDeadline = t
	return nil
}
func (c *testConn) SetReadDeadline(t time.Time) error  { c.readDeadline = t; return nil }
func (c *testConn) SetWriteDeadline(t time.Time) error { c.writeDeadline = t; return nil }

func dialTestConn(r string, w io.Writer) DialOption {
	return DialNetDial(func(network, addr string) (net.Conn, error) {
		return &testConn{Reader: strings.NewReader(r), Writer: w}, nil
	})
}

func TestResultReplies(t *testing.T) {
	_, _, err := (&BaseRes{}).Get[string]()
	check.Require.ErrorContains(t, err, "redix: no connection")

	raw, err := dial("tcp", "", DialProtocol(RESP2), dialTestConn("+OK\r\n$-1\r\n-ERR invalid command\r\n", io.Discard))
	check.Require.NoError(t, err)
	conn := Conn{conn: raw}
	t.Cleanup(conn.Close)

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
	conn, err := DialCtx(ctx, "tcp", "", DialProtocol(RESP2), dialTestConn("+first\r\n+second\r\n", &wire))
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
	_, _, err = reply.Get[string]()
	check.Require.ErrorIs(t, err, ErrResultRead)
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

func TestGetTransfersBulkBytes(t *testing.T) {
	const payload = "a\r\n\x00\xff"
	const bulk = "$5\r\n" + payload + "\r\n"
	conn, err := Dial("tcp", "", DialProtocol(RESP2), dialTestConn(bulk+bulk+bulk+"$0\r\n\r\n$-1\r\n+PONG\r\n"+bulk+bulk, io.Discard))
	check.Require.NoError(t, err)
	t.Cleanup(conn.Close)

	result := Cmd.Get("key").Exec(conn)
	frame := result.base.data.raw
	value, present, err := result.Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte(payload), value)
	check.Require.True(t, &frame[len("$5\r\n")] == &value[0], "want identical pointers")
	check.Require.Equal(t, len(value), cap(value))
	_, _, err = result.Get[[]byte]()
	check.Require.ErrorIs(t, err, ErrResultRead)
	value[0] = 'b'

	raw := Cmd.Raw("get", "key").ExecWithCtx(t.Context(), conn)
	frame = raw.data.raw
	value, present, err = raw.Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte(payload), value)
	check.Require.True(t, &frame[len("$5\r\n")] == &value[0], "want identical pointers")
	check.Require.Equal(t, resRead, raw.state)

	other := Cmd.GetDel("key").Exec(conn)
	frame = other.base.data.raw
	value, _, err = other.Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte(payload), value)
	check.Require.True(t, &frame[len("$5\r\n")] == &value[0], "want identical pointers")

	getRes := Cmd.Get("empty").Exec(conn)
	value, present, err = getRes.Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.NotNil(t, value)
	check.Require.Equal(t, 0, len(value))

	getRes2 := Cmd.Get("missing").Exec(conn)
	value, present, err = getRes2.Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.False(t, present)
	check.Require.Nil(t, value)

	getRes3 := Cmd.Get("key").Exec(conn)
	value, _, err = getRes3.Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte("PONG"), value)
	check.Require.True(t, &pongData.raw[1] != &value[0], "want distinct pointers")

	pipe, err := Pipe.Batch(Cmd.JSONGet("key", "$"), Cmd.Echo("message")).Send(conn)
	check.Require.NoError(t, err)
	first := pipe.Receive()
	frame = first.data.raw
	value, present, err = first.Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte(payload), value)
	check.Require.True(t, &frame[len("$5\r\n")] == &value[0], "want identical pointers")
	value[0] = 'b'
	second := pipe.Receive()
	secondValue, present, err := second.Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []byte(payload), secondValue)
	conn.Close()
	check.Require.Equal(t, byte('b'), value[0])
}

func TestGetTransfersBulkString(t *testing.T) {
	const payload = "a\r\n\x00\xff"
	const header = "$5\r\n"
	const bulk = header + payload + "\r\n"
	conn, err := Dial("tcp", "", dialTestConn("%1\r\n+proto\r\n:3\r\n"+bulk+bulk+"$0\r\n\r\n_\r\n", io.Discard))
	check.Require.NoError(t, err)

	result := Cmd.Get("key").Exec(conn)
	frame := result.base.data.raw
	text, present, err := result.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, payload, text)
	check.Require.True(t, &frame[len(header)] == unsafe.StringData(text), "want identical pointers")
	_, _, err = result.Get[[]byte]()
	check.Require.ErrorIs(t, err, ErrResultRead)

	other := Cmd.GetDel("key").Exec(conn)
	frame = other.base.data.raw
	otherText, present, err := other.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, payload, otherText)
	check.Require.True(t, &frame[len(header)] == unsafe.StringData(otherText), "want identical pointers")

	getRes := Cmd.Get("empty").Exec(conn)
	empty, present, err := getRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, 0, len(empty))

	getRes2 := Cmd.Get("missing").Exec(conn)
	missing, present, err := getRes2.Get[string]()
	check.Require.NoError(t, err)
	check.Require.False(t, present)
	check.Require.Equal(t, 0, len(missing))

	conn.Close()
	check.Require.Equal(t, payload, text)
}

func TestPreparedCommandExecution(t *testing.T) {
	var wire bytes.Buffer
	conn, err := Dial("tcp", "", DialProtocol(RESP2), dialTestConn("+OK\r\n+old\r\n*2\r\n$5\r\nvalue\r\n$-1\r\n+PONG\r\n", &wire))
	check.Require.NoError(t, err)
	t.Cleanup(conn.Close)

	set := Cmd.Set("key", "value").NX().PX(10000)
	other := set.XX().EX(20).Get()
	check.Require.Equal(t, 0, len(wire.String()))
	ctx, cancel := context.WithCancel(t.Context())
	canceled, err := DialCtx(ctx, "tcp", "", DialProtocol(RESP2), dialTestConn("", &wire))
	check.Require.NoError(t, err)
	t.Cleanup(canceled.Close)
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

type tlsTestConn struct {
	net.Conn
	done chan struct{}
}

func (c *tlsTestConn) Close() error {
	c.Conn.Close()
	<-c.done
	return nil
}

func dialTestConnTLS(r string, w io.Writer) DialOption {
	return DialNetDial(func(network, addr string) (net.Conn, error) {
		client, server := net.Pipe()
		tlsServer := tls.Server(server, &serverTLSConfig)
		go io.Copy(tlsServer, strings.NewReader(r)) // nolint: errcheck
		done := make(chan struct{})
		go func() {
			io.Copy(w, tlsServer) // nolint: errcheck
			close(done)
		}()
		return &tlsTestConn{Conn: client, done: done}, nil
	})
}

type durationArg struct {
	time.Duration
}

func (t durationArg) RedisArg() any {
	return t.Seconds()
}

type recursiveArg int

func (v recursiveArg) RedisArg() any { return v }

var writeTests = []struct {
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
		[]any{"SET", "key", durationArg{time.Minute}},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$2\r\n60\r\n",
	},
	{
		[]any{"SET", "key", recursiveArg(123)},
		"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$3\r\n123\r\n",
	},
	{
		[]any{"ECHO", true, false},
		"*3\r\n$4\r\nECHO\r\n$1\r\n1\r\n$1\r\n0\r\n",
	},
}

func TestWrite(t *testing.T) {
	for _, tt := range writeTests {
		var buf bytes.Buffer
		c, _ := dial("", "", DialProtocol(RESP2), dialTestConn("", &buf))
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

var errorSentinel = &struct{}{}

var readTests = []struct {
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
		errorSentinel,
	},
	{
		"@OK\r\n",
		errorSentinel,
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
		errorSentinel,
	},
	{
		// "x" is not a valid length
		"$x\r\nfoobar\r\n",
		errorSentinel,
	},
	{
		// -2 is not a valid length
		"$-2\r\n",
		errorSentinel,
	},
	{
		// ""  is not a valid integer
		":\r\n",
		errorSentinel,
	},
	{
		// "x"  is not a valid integer
		":x\r\n",
		errorSentinel,
	},
	{
		// missing \r\n following value
		"$6\r\nfoobar",
		errorSentinel,
	},
	{
		// short value
		"$6\r\nxx",
		errorSentinel,
	},
	{
		// long value
		"$6\r\nfoobarx\r\n",
		errorSentinel,
	},
}

func TestRead(t *testing.T) {
	for _, tt := range readTests {
		c, _ := dial("", "", DialProtocol(RESP2), dialTestConn(tt.reply, nil))
		actual, err := decodedTestReply(c.Receive())
		if tt.expected == errorSentinel {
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
			c, _ := dial("", "", DialProtocol(RESP2), dialTestConn("+"+s[:i]+"\r\n", nil))
			actual, err := decodedTestReply(c.Receive())
			if err != nil || actual != s[:i] {
				t.Fatalf("Receive(string len %d) -> err=%v, equal=%v", i, err, actual != s[:i])
			}
		}
	}
}

var testCommands = []struct {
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

func TestDoCommands(t *testing.T) {
	c, err := DialDefaultServer()
	if err != nil {
		t.Fatalf("error connection to database, %v", err)
	}
	defer c.Close()

	for _, cmd := range testCommands {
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

	for _, cmd := range testCommands {
		if err := c.Send(cmd.args[0].(string), cmd.args[1:]...); err != nil {
			t.Fatalf("Send(%v) returned error %v", cmd.args, err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Errorf("Flush() returned error %v", err)
	}
	for _, cmd := range testCommands {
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

	for _, cmd := range testCommands {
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
	if len(reply) != len(testCommands) {
		t.Fatalf("len(reply)=%d, want %d", len(reply), len(testCommands))
	}
	for i, cmd := range testCommands {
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

	c1, err := dial(l.Addr().Network(), l.Addr().String(), DialProtocol(RESP2), DialReadTimeout(time.Millisecond))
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

	c2, err := dial(l.Addr().Network(), l.Addr().String(), DialProtocol(RESP2), DialReadTimeout(time.Millisecond))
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

func TestDialCtxFunc(t *testing.T) {
	var isPassed bool
	f := func(ctx context.Context, network, addr string) (net.Conn, error) {
		isPassed = true
		return &testConn{}, nil
	}

	_, err := dialCtx(baseCtx(), "", "", DialProtocol(RESP2), DialCtxFunc(f))
	if err != nil {
		t.Fatalf("DialCtx returned %v", err)
	}

	if !isPassed {
		t.Fatal("DialCtxFunc not passed")
	}
}

func TestDialCtx_CanceledCtx(t *testing.T) {
	addr, err := DefaultServerAddr()
	if err != nil {
		t.Fatalf("DefaultServerAddr returned %v", err)
	}

	ctx, cancel := context.WithCancel(baseCtx())
	cancel()

	if _, err = dialCtx(ctx, "tcp", addr); err == nil {
		t.Fatalf("DialCtx returned nil, expect error")
	}
}

var dialErrors = []struct {
	rawurl        string
	expectedError string
}{
	{
		"localhost",
		"invalid redis URL scheme",
	},
	// The error message for invalid hosts is different in different
	// versions of Go, so just check that there is an error message.
	{
		"redis://weird url",
		"",
	},
	{
		"redis://foo:bar:baz",
		"",
	},
	{
		"http://www.google.com",
		"invalid redis URL scheme: http",
	},
	{
		"redis://localhost:6379/abc123",
		"invalid database: abc123",
	},
	{
		"redis:foo//localhost:6379",
		"invalid redis URL, url is opaque: redis:foo//localhost:6379",
	},
	{
		"valkey://localhost:6379/abc123",
		"invalid database: abc123",
	},
	{
		"valkeys://localhost:6379/abc123",
		"invalid database: abc123",
	},
	{
		"valkey:foo//localhost:6379",
		"invalid redis URL, url is opaque: valkey:foo//localhost:6379",
	},
	{
		"valkeys:foo//localhost:6379",
		"invalid redis URL, url is opaque: valkeys:foo//localhost:6379",
	},
}

func TestDialURLErrors(t *testing.T) {
	for _, d := range dialErrors {
		_, err := dialURL(d.rawurl)
		if err == nil || !strings.Contains(err.Error(), d.expectedError) {
			t.Errorf("DialURL did not return expected error (expected %v to contain %s)", err, d.expectedError)
		}
	}
}

func TestDialURLPort(t *testing.T) {
	checkPort := func(network, address string) (net.Conn, error) {
		if address != "localhost:6379" {
			t.Errorf("DialURL did not set port to 6379 by default (got %v)", address)
		}
		return nil, nil
	}
	_, err := dialURL("redis://localhost", DialProtocol(RESP2), DialNetDial(checkPort))
	if err != nil {
		t.Error("dial error:", err)
	}
}

func TestDialURLIPv6(t *testing.T) {
	var address string
	_, err := DialURL("redis://[::1]", DialProtocol(RESP2), DialNetDial(func(_, addr string) (net.Conn, error) {
		address = addr
		return nil, io.EOF
	}))
	check.Require.ErrorIs(t, err, io.EOF)
	check.Require.Equal(t, "[::1]:6379", address)
}

func TestDialURLHost(t *testing.T) {
	checkHost := func(network, address string) (net.Conn, error) {
		if address != "localhost:6379" {
			t.Errorf("DialURL did not set host to localhost by default (got %v)", address)
		}
		return nil, nil
	}
	_, err := dialURL("redis://:6379", DialProtocol(RESP2), DialNetDial(checkHost))
	if err != nil {
		t.Error("dial error:", err)
	}
}

var dialURLTests = []struct {
	description string
	url         string
	r           string
	w           string
}{
	{"password", "redis://:abc123@localhost", "+OK\r\n", "*2\r\n$4\r\nAUTH\r\n$6\r\nabc123\r\n"},
	{"password redis-cli compat", "redis://abc123@localhost", "+OK\r\n", "*2\r\n$4\r\nAUTH\r\n$6\r\nabc123\r\n"},
	{"password db1", "redis://:abc123@localhost/1", "+OK\r\n+OK\r\n", "*2\r\n$4\r\nAUTH\r\n$6\r\nabc123\r\n*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n"},
	{"password db1 redis-cli compat", "redis://abc123@localhost/1", "+OK\r\n+OK\r\n", "*2\r\n$4\r\nAUTH\r\n$6\r\nabc123\r\n*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n"},
	{"password no host db0", "redis://:abc123@/0", "+OK\r\n+OK\r\n", "*2\r\n$4\r\nAUTH\r\n$6\r\nabc123\r\n"},
	{"password no host db0 redis-cli compat", "redis://abc123@/0", "+OK\r\n+OK\r\n", "*2\r\n$4\r\nAUTH\r\n$6\r\nabc123\r\n"},
	{"password no host db1", "redis://:abc123@/1", "+OK\r\n+OK\r\n", "*2\r\n$4\r\nAUTH\r\n$6\r\nabc123\r\n*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n"},
	{"password no host db1 redis-cli compat", "redis://abc123@/1", "+OK\r\n+OK\r\n", "*2\r\n$4\r\nAUTH\r\n$6\r\nabc123\r\n*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n"},
	{"username and password", "redis://user:password@localhost", "+OK\r\n", "*3\r\n$4\r\nAUTH\r\n$4\r\nuser\r\n$8\r\npassword\r\n"},
	{"username", "redis://x:@localhost", "+OK\r\n", ""},
	{"database 3", "redis://localhost/3", "+OK\r\n", "*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n"},
	{"database 99", "redis://localhost/99", "+OK\r\n", "*2\r\n$6\r\nSELECT\r\n$2\r\n99\r\n"},
	{"no database", "redis://localhost/", "+OK\r\n", ""},
}

func TestDialURL(t *testing.T) {
	for _, tt := range dialURLTests {
		t.Run(tt.description, func(t *testing.T) {
			var buf bytes.Buffer
			// UseTLS should be ignored in all of these tests.
			_, err := dialURL(tt.url, DialProtocol(RESP2), dialTestConn(tt.r, &buf), DialUseTLS(true))
			if err != nil {
				t.Errorf("%s dial error: %v, buf: %v", tt.description, err, buf.String())
				return
			}
			if w := buf.String(); w != tt.w {
				t.Errorf("%s commands = %q, want %q", tt.description, w, tt.w)
			}
		})
	}
}

func checkPingPong(t *testing.T, buf *bytes.Buffer, c connWithCtx) {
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

const pingResponse = "+PONG\r\n"

func TestDialURLTLS(t *testing.T) {
	var buf bytes.Buffer
	c, err := dialURL("rediss://example.com/",
		DialTLSConfig(&clientTLSConfig),
		DialProtocol(RESP2),
		dialTestConnTLS(pingResponse, &buf))
	if err != nil {
		t.Fatal("dial error:", err)
	}
	checkPingPong(t, &buf, c)
}

func TestDialUseTLS(t *testing.T) {
	var buf bytes.Buffer
	c, err := dial("tcp", "example.com:6379",
		DialTLSConfig(&clientTLSConfig),
		DialProtocol(RESP2),
		dialTestConnTLS(pingResponse, &buf),
		DialUseTLS(true))
	if err != nil {
		t.Fatal("dial error:", err)
	}
	checkPingPong(t, &buf, c)
}

func TestDialTLSHandshakeTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		_, err := Dial("tcp", "example.com:6379", DialUseTLS(true),
			DialTLSHandshakeTimeout(time.Millisecond),
			DialNetDial(func(_, _ string) (net.Conn, error) { return client, nil }))
		check.Require.ErrorIs(t, err, tlsHandshakeTimeoutError{})
	})
}

func TestDialTLSHandshakeContextDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		_, err := DialCtx(ctx, "tcp", "example.com:6379", DialUseTLS(true),
			DialTLSHandshakeTimeout(time.Minute),
			DialNetDial(func(_, _ string) (net.Conn, error) { return client, nil }))
		check.Require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

type blockedRedisArgument struct {
	started chan struct{}
	release chan struct{}
}

func (a blockedRedisArgument) RedisArg() any {
	close(a.started)
	<-a.release
	return "value"
}

func TestExecWithCtxWaitsForArgumentOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		conn := Conn{conn: newConn(client, RESP2, 0, 0)}
		defer conn.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		arg := blockedRedisArgument{started: make(chan struct{}), release: make(chan struct{})}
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

func TestDialTLSSKipVerify(t *testing.T) {
	var buf bytes.Buffer
	c, err := dial("tcp", "example.com:6379",
		DialProtocol(RESP2),
		dialTestConnTLS(pingResponse, &buf),
		DialTLSSkipVerify(true),
		DialUseTLS(true))
	if err != nil {
		t.Fatal("dial error:", err)
	}
	checkPingPong(t, &buf, c)
}

func TestDialUseACL(t *testing.T) {
	var buf bytes.Buffer
	_, err := dial("tcp", "localhost:6379",
		DialUsername("user"),
		DialPassword("password"),
		DialProtocol(RESP2), dialTestConn(pingResponse, &buf))
	if err != nil {
		t.Fatal("dial error:", err)
	}
	expected := "*3\r\n$4\r\nAUTH\r\n$4\r\nuser\r\n$8\r\npassword\r\n"
	if w := buf.String(); w != expected {
		t.Errorf("got %q, want %q", w, expected)
	}
}

// Connect to an Redis instance using the Redis ACL system
func ExampleDial_acl() {
	c, err := dial("tcp", "localhost:6379",
		DialUsername("username"),
		DialPassword("password"),
	)
	if err != nil {
		// handle error
	}
	defer c.Close()
}

func TestDialClientName(t *testing.T) {
	var buf bytes.Buffer
	_, err := dial("tcp", ":6379",
		DialProtocol(RESP2), dialTestConn(pingResponse, &buf),
		DialClientName("redis-connection"),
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
	c, err := DialDefaultServer(DialClientName(connectionName))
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

// Connect to local instance of Redis running on the default port.
func ExampleDial() {
	c, err := dial("tcp", ":6379")
	if err != nil {
		// handle error
	}
	defer c.Close()
}

// Connect to local instance of Redis running on the default port using the provided context.
func ExampleDialCtx() {
	ctx := baseCtx()
	c, err := dialCtx(ctx, "tcp", ":6379")
	if err != nil {
		// handle error
	}
	defer c.Close()
}

// Connect to remote instance of Redis using a URL.
func ExampleDialURL() {
	c, err := dialURL(os.Getenv("REDIS_URL"))
	if err != nil {
		// handle connection error
	}
	defer c.Close()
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

	vs, err := v.AsArray()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 2, vs.Len())
	check.Require.Error(t, vs.at(0).serverError())
	score, err := vs.at(1).ToFloat64()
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

	vs, err = v.AsArray()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 2, vs.Len())
	score, err = vs.at(0).ToFloat64()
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

var clientTLSConfig, serverTLSConfig tls.Config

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
	serverTLSConfig.Certificates = []tls.Certificate{cert}

	certificate, err := x509.ParseCertificate(serverTLSConfig.Certificates[0].Certificate[0])
	if err != nil {
		panic(fmt.Sprintf("error parsing x509 certificate: %v", err))
	}

	clientTLSConfig.RootCAs = x509.NewCertPool()
	clientTLSConfig.RootCAs.AddCert(certificate)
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
				raw := &testConn{Reader: strings.NewReader("%1\r\n+proto\r\n:3\r\n+OK\r\n"), Writer: io.Discard}
				start := time.Now()
				ctx := context.WithoutCancel(t.Context())
				if tc.ctxTimeout != 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(t.Context(), tc.ctxTimeout)
					defer cancel()
				}
				conn, err := DialCtx(ctx, "tcp", "", DialReadTimeout(tc.dialTimeout),
					DialNetDial(func(string, string) (net.Conn, error) { return raw, nil }))
				check.Require.NoError(t, err)
				t.Cleanup(conn.Close)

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
