//go:build darwin || linux || freebsd || netbsd || openbsd || dragonfly

package protocol

import (
	"runtime"
	"syscall"
)

func supportsReusePort() bool { return true }

func reusePortControl(network, address string, c syscall.RawConn) error {
	var soErr error
	err := c.Control(func(fd uintptr) {
		var opt int
		switch runtime.GOOS {
		case "linux":
			opt = 15 // SO_REUSEPORT
		case "freebsd", "netbsd", "openbsd", "dragonfly":
			opt = 0x200
		default: // darwin
			opt = 0x0200
		}
		soErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, opt, 1)
	})
	if err != nil {
		return err
	}
	return soErr
}
