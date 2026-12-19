//go:build !unix || aix || solaris

package nornicdb

import (
	"fmt"
	"os"
	"path/filepath"
)

func checkManifestOwner(dir string) error {
	if _, err := os.Lstat(filepath.Join(dir, "LOCK")); !os.IsNotExist(err) {
		return fmt.Errorf("Another process is using this Badger database or the lock cannot be verified")
	}
	return nil
}
