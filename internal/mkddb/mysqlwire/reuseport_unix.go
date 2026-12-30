//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package mysqlwire

import (
	"context"
	"net"
	"syscall"
)

func listenTCPWithOptions(addr string, reusePort bool) (net.Listener, error) {
	if !reusePort {
		return net.Listen("tcp", addr)
	}
	lc := net.ListenConfig{
		Control: func(network, address string, c syscall.RawConn) error {
			var cerr error
			if err := c.Control(func(fd uintptr) {
				_ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
				cerr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, soReusePort, 1)
			}); err != nil {
				return err
			}
			return cerr
		},
	}
	return lc.Listen(context.Background(), "tcp", addr)
}
