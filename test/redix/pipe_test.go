//go:build redix_whitebox

package redix

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

func TestPipeSkipsRESP3Push(t *testing.T) {
	const wire = "%1\r\n+proto\r\n:3\r\n" +
		">2\r\n+invalidate\r\n*1\r\n+key\r\n+PONG\r\n"
	conn, err := Dial("tcp", "", DialProtocol(RESP3), dialTestConn(wire, io.Discard))
	require.NoError(t, err)
	defer conn.Close()

	recv, err := Pipe.Batch(Cmd.Ping()).Send(conn)
	require.NoError(t, err)
	reply, present, err := recv.Receive().Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "PONG", reply)
	require.Zero(t, recv.Remaining())
}

func TestPipeCancelsBlockedFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		conn := Conn{conn: newConn(client, RESP2, 0, 0)}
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

		require.Nil(t, recv)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, conn.Err(), context.Canceled)
	})
}
