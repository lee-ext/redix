//go:build redix_whitebox

package redix

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"

	"github.com/lee-ext/redix/test/check"
)

func TestPipeRejectsTypedNilCommand(t *testing.T) {
	var cmd *CmdRaw
	receiver, err := Pipe.Batch(Cmd.Ping(), cmd).Send(nil)
	check.Require.Nil(t, receiver)
	check.Require.ErrorContains(t, err, "pipe command 2: nil command")
}

func TestPipeSkipsRESP3Push(t *testing.T) {
	const wire = "%1\r\n+proto\r\n:3\r\n" +
		">2\r\n+invalidate\r\n*1\r\n+key\r\n+PONG\r\n"
	conn, err := borrowTestConn(baseCtx(), "tcp", "", WithProtocol(RESP3), dialTestConn(wire, io.Discard))
	check.Require.NoError(t, err)
	defer conn.Close()

	recv, err := Pipe.Batch(Cmd.Ping()).Send(conn)
	check.Require.NoError(t, err)
	reply, present, err := recv.Receive().Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "PONG", reply)
	check.Require.Zero(t, recv.Remaining())
}

func TestPipeCancelsBlockedFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		conn := pooledTestConn(newConn(client, RESP2, 0, 0))
		defer conn.Close()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		var recv *PipeReceiver
		var err error
		go func() {
			defer close(done)
			recv, err = Pipe.Batch(Cmd.Ping(), Cmd.Ping()).SendWithCtx(ctx, conn)
		}()
		synctest.Wait()
		cancel()
		<-done

		check.Require.Nil(t, recv)
		check.Require.ErrorIs(t, err, context.Canceled)
		check.Require.ErrorIs(t, conn.Err(), context.Canceled)
	})
}

func TestPipeCancelsBlockedReceive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		conn := pooledTestConn(newConn(client, RESP2, 0, 0))
		defer conn.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _, _ = io.Copy(io.Discard, peer) }()
		recv, err := Pipe.Batch(Cmd.Ping(), Cmd.Ping()).SendWithCtx(ctx, conn)
		check.Require.NoError(t, err)
		done := make(chan error, 1)
		go func() { done <- recv.Receive().Err() }()
		synctest.Wait()
		cancel()
		check.Require.ErrorIs(t, <-done, context.Canceled)
		check.Require.Zero(t, recv.Remaining())
		check.Require.ErrorIs(t, conn.Err(), context.Canceled)
	})
}

func TestPipeExec(t *testing.T) {
	pool := hotPool(t, "$3\r\nAda\r\n-WRONGTYPE wrong kind\r\n:42\r\n")
	results, err := Pipe.Batch(
		Cmd.Get("user:1"),
		Cmd.Raw("BAD"),
		Cmd.Incr("count"),
	).ExecWithCtx(t.Context(), pool)
	check.Require.NoError(t, err)
	check.Require.Equal(t, 3, len(results))
	check.Require.Equal(t, 1, pool.IdleCount())

	name, present, err := results[0].Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "Ada", name)

	check.Require.ErrorIs(t, results[1].Err(), Error("WRONGTYPE wrong kind"))

	n, present, err := results[2].Get[int]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, 42, n)

	// Empty batch returns empty slice without error.
	empty, err := Pipe.Batch().Exec(pool)
	check.Require.NoError(t, err)
	check.Require.Equal(t, 0, len(empty))

	// Session commands require a borrowed Conn.
	_, err = Pipe.Batch(Cmd.Watch("k")).Exec(pool)
	check.Require.ErrorIs(t, err, _ErrNeedsConn)
}
