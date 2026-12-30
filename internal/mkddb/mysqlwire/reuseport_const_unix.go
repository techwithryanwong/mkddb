//go:build darwin || freebsd || openbsd || netbsd || dragonfly

package mysqlwire

import "syscall"

const soReusePort = syscall.SO_REUSEPORT
