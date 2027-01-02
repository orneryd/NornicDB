//go:build linux && !nommap

package search

import (
	"unsafe"

	"golang.org/x/sys/unix"
)

const passesReadCodes = true

// pagesInMemory asks the system which of the pages of a mapped file from start on are in
// memory: the lowest bit of each. The pages are not read. A system that does not tell
// counts as if they are. Tests replace it.
var pagesInMemory = func(pages []byte, start uintptr) {
	if _, _, failed := unix.Syscall(unix.SYS_MINCORE, start, uintptr(len(pages)*pageSize), uintptr(unsafe.Pointer(&pages[0]))); failed != 0 {
		tellInMemory(pages)
	}
}
