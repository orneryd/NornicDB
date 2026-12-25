//go:build !unix

package audit

import "os"

// chownLike has nothing to do: a new file inherits its access rights.
func chownLike(string, os.FileInfo) error { return nil }
