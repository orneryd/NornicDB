package audit

import (
	"errors"
	"io/fs"
	"os"
)

// errNoAtomicMove says that the system or the file system cannot refuse to replace
// a file when it renames one.
var errNoAtomicMove = errors.New("the file system has no rename that never replaces a file")

// moveNew gives the file at from the name to, in one step and only if nothing has
// that name; otherwise it returns an error that is fs.ErrExist. The file has one
// name at every moment. Nothing else is created or removed.
func moveNew(from, to string) error {
	err := renameNew(from, to)
	if !errors.Is(err, errNoAtomicMove) {
		return err
	}
	return renameUnseen(from, to)
}

// renameUnseen is for file systems without such a rename, for example some network
// file systems. It looks before it renames, so only a file that takes exactly this
// name in between would be replaced.
func renameUnseen(from, to string) error {
	if _, err := os.Lstat(to); err == nil {
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: fs.ErrExist}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.Rename(from, to)
}
