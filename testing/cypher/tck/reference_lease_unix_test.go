//go:build unix

package tck

import (
	"os"

	"golang.org/x/sys/unix"
)

func tryReferenceLease(f *os.File) (bool, error) {
	err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if err == unix.EWOULDBLOCK {
		return false, nil
	}
	return err == nil, err
}
