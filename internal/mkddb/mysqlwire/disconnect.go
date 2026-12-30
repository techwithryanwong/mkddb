package mysqlwire

import (
	"net"
	"syscall"
	"time"
)

// watchConnClose polls a TCP connection with a non-blocking MSG_PEEK recv to
// detect peer disconnect while a query is running. It calls cancel once EOF
// or a connection reset is observed, causing scan loops to stop at their next
// cancellation checkpoint.
func watchConnClose(conn net.Conn, cancel func(), stop <-chan struct{}) {
	sc, ok := conn.(interface {
		SyscallConn() (syscall.RawConn, error)
	})
	if !ok {
		return
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			closed := false
			_ = raw.Control(func(fd uintptr) {
				var buf [1]byte
				n, _, rerr := syscall.Recvfrom(int(fd), buf[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
				if rerr == nil && n == 0 {
					closed = true
					return
				}
				if rerr == syscall.ECONNRESET || rerr == syscall.ENOTCONN || rerr == syscall.EBADF {
					closed = true
				}
			})
			if closed {
				cancel()
				return
			}
		}
	}
}
