//go:build !unix

package redix

import "net"

func checkConnAlive(net.Conn) error {
	return nil
}
