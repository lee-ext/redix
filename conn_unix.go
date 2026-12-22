//go:build unix

package redix

import (
	"errors"
	"io"
	"net"
	"syscall"
)

var _ErrUnexpectedRead = errors.New("redix: unexpected data on idle connection")

// checkConnAlive performs a non-blocking peek on an idle Unix socket to detect
// peer closes (FIN/RST) or unexpected unread bytes without a network round-trip.
func checkConnAlive(nc net.Conn) error {
	if nc == nil {
		return nil
	}
	if unwrapper, ok := nc.(interface{ NetConn() net.Conn }); ok {
		nc = unwrapper.NetConn()
	}
	sc, ok := nc.(syscall.Conn)
	if !ok {
		return nil
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return err
	}
	var sysErr error
	ctrlErr := rc.Control(func(fd uintptr) {
		var buf [1]byte
		n, _, err := syscall.Recvfrom(int(fd), buf[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
		switch {
		case n == 0 && err == nil:
			sysErr = io.EOF
		case n > 0:
			sysErr = _ErrUnexpectedRead
		case err == syscall.EAGAIN || err == syscall.EWOULDBLOCK:
			sysErr = nil
		default:
			sysErr = err
		}
	})
	if ctrlErr != nil {
		return ctrlErr
	}
	return sysErr
}
