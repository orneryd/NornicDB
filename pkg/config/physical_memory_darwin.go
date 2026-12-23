//go:build darwin

package config

import (
	"math"

	"golang.org/x/sys/unix"
)

func detectPhysicalMemory() int64 {
	bytes, err := unix.SysctlUint64("hw.memsize")
	if err != nil || bytes == 0 || bytes > math.MaxInt64 {
		return 0
	}
	return int64(bytes)
}
