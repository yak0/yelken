//go:build !unix

package sysinfo

// CPUSeconds is not available on this platform.
func CPUSeconds() float64 { return 0 }
