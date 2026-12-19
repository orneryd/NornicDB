//go:build unix && !aix && !solaris

package nornicdb

import (
	"fmt"
	"golang.org/x/sys/unix"
	"os"
)

func checkManifestOwner(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("Another process is using this Badger database: %w", err)
	}
	return nil
}
