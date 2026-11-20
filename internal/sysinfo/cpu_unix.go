//go:build unix

// Package sysinfo reads the few numbers about the running process that the
// standard library does not offer portably.
package sysinfo

import (
	"syscall"
	"time"
)

// CPUSeconds is the CPU time this process has used, user and system.
func CPUSeconds() float64 {
	var ru syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &ru) != nil {
		return 0
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano()).Seconds()
}
