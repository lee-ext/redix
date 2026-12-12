//go:build redix_whitebox

package redix

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/lee-ext/redix/test/check"
)

func TestTxWire(t *testing.T) {
	const wire = "%1\r\n+proto\r\n:3\r\n" +
		"+OK\r\n>2\r\n+invalidate\r\n*0\r\n+QUEUED\r\n*1\r\n:42\r\n+PONG\r\n"
	var writes []string
	writer := _WriteFunc(func(p []byte) (int, error) {
		writes = append(writes, string(p))
		return len(p), nil
	})
	pool, err := DialPool("tcp", "", dialTestConn(wire, writer))
	check.Require.NoError(t, err)
	defer pool.Close()
	writes = nil // Ignore HELLO.
	values, _, err := Tx.Batch(Cmd.Incr("k")).Exec(pool).MGet[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []int64{42}, values)
	check.Require.Equal(t, []string{"*1\r\n$5\r\nMULTI\r\n*2\r\n$4\r\nINCR\r\n$1\r\nk\r\n*1\r\n$4\r\nEXEC\r\n"}, writes)
	check.Require.NoError(t, Cmd.Ping().Exec(pool).Err())
}

func TestTxRejectsUnexpectedReplies(t *testing.T) {
	for _, tc := range []struct{ reply, want string }{
		{"-NOPERM MULTI\r\n", "NOPERM"},
		{"+PONG\r\n", "expected OK"},
		{"+OK\r\n+OK\r\n", "expected QUEUED"},
		{"+OK\r\n+QUEUED\r\n-ERR EXEC failed\r\n", "EXEC failed"},
		{"+OK\r\n+QUEUED\r\n+OK\r\n", "unexpected EXEC"},
		{"+OK\r\n+QUEUED\r\n*0\r\n", "unexpected EXEC"},
		{"+OK\r\n+QUEUED\r\n", "EOF"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			p, err := DialPool("tcp", "", DialProtocol(RESP2), dialTestConn(tc.reply, io.Discard))
			check.Require.NoError(t, err)
			defer p.Close()
			check.Require.ErrorContains(t, Tx.Batch(Cmd.Ping()).Exec(p).Err(), tc.want)
			check.Require.Zero(t, p.ActiveCount())
		})
	}
}

func TestTxSendFailure(t *testing.T) {
	writer := _WriteFunc(func([]byte) (int, error) { return 0, io.ErrClosedPipe })
	p, err := DialPool("tcp", "", DialProtocol(RESP2), dialTestConn("", writer))
	check.Require.NoError(t, err)
	defer p.Close()
	// Force the buffered writer to fail while sending the second command.
	tx := Tx.Batch(Cmd.Incr("k"), Cmd.Set("k", strings.Repeat("x", 8192)))
	err = tx.Exec(p).Err()
	check.Require.ErrorIs(t, err, io.ErrClosedPipe)
	check.Require.ErrorContains(t, err, "tx command 2 (SET)")
	check.Require.Zero(t, p.ActiveCount())
}

func TestTxCancelDuringExec(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		defer server.Close()
		conn := pooledTestConn(newConn(client, RESP2, 0, 0))
		defer conn.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- Tx.Batch(Cmd.Ping()).ExecWithCtx(ctx, conn).Err() }()
		var request [256]byte
		n, err := server.Read(request[:])
		check.Require.NoError(t, err)
		check.Require.True(t, strings.HasSuffix(string(request[:n]), "EXEC\r\n"))
		_, err = io.WriteString(server, "+OK\r\n+QUEUED\r\n")
		check.Require.NoError(t, err)
		synctest.Wait()
		cancel()
		check.Require.ErrorIs(t, <-done, context.Canceled)
		check.Require.ErrorIs(t, conn.Err(), context.Canceled)
	})
}
