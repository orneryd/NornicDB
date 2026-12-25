package audit

import (
	"os"

	"golang.org/x/sys/windows"
)

func renameNew(from, to string) error {
	source, err := windows.UTF16PtrFromString(from)
	if err != nil {
		return err
	}
	target, err := windows.UTF16PtrFromString(to)
	if err != nil {
		return err
	}
	if err := windows.MoveFileEx(source, target, 0); err != nil { // without MOVEFILE_REPLACE_EXISTING
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
	}
	return nil
}
