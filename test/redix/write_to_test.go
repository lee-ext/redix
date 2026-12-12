//go:build redix_whitebox

package redix

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/lee-ext/redix/test/check"
)

func TestWriteToReplies(t *testing.T) {
	const replies = "$4\r\nskip\r\n" +
		"|0\r\n>2\r\n+invalidate\r\n*1\r\n$1\r\nk\r\n" +
		"|1\r\n+source\r\n+cache\r\n$?\r\n;2\r\na\x00\r\n;3\r\n\r\nb\r\n;0\r\n" +
		"$0\r\n\r\n_\r\n-ERR bad key\r\n*1\r\n$1\r\nx\r\n+PONG\r\n"
	raw := newConn(&_TestConn{Reader: strings.NewReader(replies), Writer: io.Discard}, RESP3, 0, 0)
	conn := pooledTestConn(raw)
	defer conn.Close()

	check.Require.NoError(t, conn.Send("GET", "pending"))
	var dst strings.Builder
	n, present, err := Cmd.Get("k").WriteTo(conn, &dst)
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, int64(5), n)
	check.Require.Equal(t, "a\x00\r\nb", dst.String())

	n, present, err = Cmd.GetRange("k", 1, 2).WriteTo(conn, &dst)
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Zero(t, n)
	n, present, err = Cmd.HGet("k", "missing").WriteToWithCtx(t.Context(), conn, &dst)
	check.Require.NoError(t, err)
	check.Require.False(t, present)
	check.Require.Zero(t, n)
	_, _, err = Cmd.JSONGet("k").WriteTo(conn, &dst)
	check.Require.ErrorIs(t, err, Error("ERR bad key"))
	_, _, err = Cmd.Raw("MGET", "k").WriteTo(conn, &dst)
	check.Require.ErrorContains(t, err, "Array")
	check.Require.Equal(t, "a\x00\r\nb", dst.String())
	ping := Cmd.Ping().Exec(conn)
	pong, _, err := ping.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "PONG", pong)
}

type _WriteFunc func([]byte) (int, error)

func (f _WriteFunc) Write(p []byte) (int, error) { return f(p) }

func TestWriteToIncremental(t *testing.T) {
	var dst strings.Builder
	// The server releases the remaining bytes only after the first Write.
	source := strings.NewReader("$5\r\nab")
	raw := newConn(&_TestConn{Reader: source, Writer: io.Discard}, RESP2, 0, 0)
	conn := pooledTestConn(raw)
	defer conn.Close()
	n, present, err := Cmd.Get("k").WriteTo(conn, _WriteFunc(func(p []byte) (int, error) {
		if dst.Len() == 0 {
			check.Require.Equal(t, "ab", string(p))
			source.Reset("cde\r\n")
		}
		return dst.Write(p)
	}))
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, int64(5), n)
	check.Require.Equal(t, "abcde", dst.String())
}

func TestWriteToPendingError(t *testing.T) {
	const wire = "-ERR earlier\r\n$4\r\nskip\r\n$2\r\nok\r\n"
	conn, err := borrowTestConn(t.Context(), "tcp", "", DialProtocol(RESP2), dialTestConn(wire, io.Discard))
	check.Require.NoError(t, err)
	defer conn.Close()
	check.Require.NoError(t, conn.Send("BAD"))
	var dst strings.Builder
	_, _, err = Cmd.Get("k").WriteTo(conn, &dst)
	check.Require.ErrorIs(t, err, Error("ERR earlier"))
	_, _, err = Cmd.Raw("DUMP", "k").WriteToWithCtx(t.Context(), conn, &dst)
	check.Require.NoError(t, err)
	check.Require.Equal(t, "ok", dst.String())
}

func TestWriteToInterrupted(t *testing.T) {
	for _, tc := range []struct {
		wire string
		w    io.Writer
		n    int64
		err  error
	}{
		{"$4\r\nAB", io.Discard, 2, io.ErrUnexpectedEOF},
		{"$4\r\nABCDxx", io.Discard, 4, _ProtocolError("bad bulk string format")},
		{"$4\r\nABCD\r\n", _WriteFunc(func([]byte) (int, error) { return 1, io.ErrClosedPipe }), 1, io.ErrClosedPipe},
		{"$4\r\nABCD\r\n", _WriteFunc(func([]byte) (int, error) { return 2, nil }), 2, io.ErrShortWrite},
	} {
		pool := newDialPool("tcp", "", DialProtocol(RESP2), dialTestConn(tc.wire, io.Discard))
		t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
		n, present, err := Cmd.Get("k").WriteTo(pool, tc.w)
		check.Require.ErrorIs(t, err, tc.err)
		check.Require.True(t, present)
		check.Require.Equal(t, tc.n, n)
		check.Require.Zero(t, pool.ActiveCount())
	}
}

func TestWriteToCanceled(t *testing.T) {
	pool := hotPool(t, "$-1\r\n")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := Cmd.GetDel("k").WriteToWithCtx(ctx, pool, io.Discard)
	check.Require.ErrorIs(t, err, context.Canceled)
	_, _, err = Cmd.GetDel("k").WriteTo(pool, nil)
	check.Require.Error(t, err)
	n, present, err := Cmd.GetEx("k").WriteTo(pool, io.Discard)
	check.Require.NoError(t, err)
	check.Require.False(t, present)
	check.Require.Zero(t, n)

	// Cancel after the first write, while the remaining chunks are buffered.
	raw := newConn(&_TestConn{Reader: strings.NewReader("$?\r\n;1\r\na\r\n;1\r\nb\r\n;0\r\n"), Writer: io.Discard}, RESP3, 0, 0)
	conn := pooledTestConn(raw)
	defer conn.Close()
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	n, present, err = Cmd.Get("k").WriteToWithCtx(ctx, conn, _WriteFunc(func(p []byte) (int, error) {
		cancel()
		return len(p), nil
	}))
	check.Require.ErrorIs(t, err, context.Canceled)
	check.Require.True(t, present)
	check.Require.Equal(t, int64(1), n)
	check.Require.Error(t, conn.Err())
}

func TestWriteToWriterPanic(t *testing.T) {
	pool := hotPool(t, "$2\r\nok\r\n")
	defer func() {
		check.Require.Equal(t, "writer panic", recover())
		check.Require.Zero(t, pool.ActiveCount())
	}()
	_, _, _ = Cmd.Get("k").WriteToWithCtx(t.Context(), pool, _WriteFunc(func([]byte) (int, error) {
		panic("writer panic")
	}))
}
