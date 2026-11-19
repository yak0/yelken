//go:build unix

package rtc

import "syscall"

const canSharePort = true

// sharePort lets several sockets bind the same UDP port.
func sharePort(_, _ string, c syscall.RawConn) error {
	var opt error
	err := c.Control(func(fd uintptr) {
		opt = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEPORT, 1)
	})
	if err != nil {
		return err
	}
	return opt
}
