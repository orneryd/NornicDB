//go:build linux && !nommap

package search

import (
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

// vectorPageInMemory asks the system whether the page of a mapped file that has the
// byte at is in memory. The page is not read.
var vectorPageInMemory = func(data []byte, at int) bool {
	var state byte
	page := uintptr(unsafe.Pointer(&data[at])) &^ uintptr(os.Getpagesize()-1)
	_, _, failed := unix.Syscall(unix.SYS_MINCORE, page, 1, uintptr(unsafe.Pointer(&state)))
	return failed != 0 || state&1 != 0
}
