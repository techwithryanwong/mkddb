//go:build !(linux || darwin || freebsd || openbsd || netbsd || dragonfly)

package mysqlwire

import "net"

func listenTCPWithOptions(addr string, reusePort bool) (net.Listener, error) {
	return net.Listen("tcp", addr)
}
