//go:build unix

package rtc

import (
	"syscall"

	"golang.org/x/sys/unix"
)

const canSharePort = true

// sharePort lets several sockets bind the same UDP port. The option's
// number comes from x/sys rather than the standard library's syscall
// package, which is frozen and has no SO_REUSEPORT on linux/amd64: with
// syscall the node built on an ARM machine and not on the servers it is
// meant for.
func sharePort(_, _ string, c syscall.RawConn) error {
	var opt error
	err := c.Control(func(fd uintptr) {
		opt = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEPORT, 1)
	})
	if err != nil {
		return err
	}
	return opt
}
