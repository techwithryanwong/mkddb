//go:build !(darwin || linux || freebsd || netbsd || openbsd || dragonfly)

package protocol

import "syscall"

func supportsReusePort() bool { return false }

func reusePortControl(network, address string, c syscall.RawConn) error { return nil }
