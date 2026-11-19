//go:build !unix

package rtc

import "syscall"

const canSharePort = false

func sharePort(_, _ string, _ syscall.RawConn) error { return nil }
