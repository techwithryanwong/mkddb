//go:build linux

package mysqlwire

// SO_REUSEPORT on Linux (asm-generic/socket.h); not exported by the syscall package.
const soReusePort = 0x0f
