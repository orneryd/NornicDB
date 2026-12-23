//go:build !darwin && !linux && !windows

package config

// An unknown platform leaves auto sizing unchanged; startup must not fail.
func detectPhysicalMemory() int64 { return 0 }
