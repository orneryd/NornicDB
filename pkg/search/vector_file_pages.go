package search

import (
	"os"
	"unsafe"
)

// A pass and the reads of its hits take from the mapping of the vector file what is in
// memory, and read the rest in pieces: a page that is not in memory comes through a mapping
// alone, which takes ten times as long. This file is where that is decided.

// pagesTogether is how far the rows of one question to the system are apart at most: it
// looks at each page between them too, which soon takes longer than another question.
const pagesTogether = 32 << 10

var pageSize = os.Getpagesize()

// mappedLocked returns a part of the file as it lies in its mapping, nil when that does not
// go so far. The caller has the read lock.
func (v *VectorFileStore) mappedLocked(from, to int64) []byte {
	if v.queryReadMap == nil || to > int64(len(v.queryReadMap.data)) {
		return nil
	}
	return v.queryReadMap.data[from:to]
}

// pagesOf returns for each page that has a byte of data whether it is in memory, and where
// in its page data begins.
func pagesOf(scratch *vfsScoreScratch, data []byte) (pages []byte, begins int) {
	first := uintptr(unsafe.Pointer(&data[0]))
	begins = int(first & uintptr(pageSize-1))
	count := (begins + len(data) + pageSize - 1) / pageSize
	if cap(scratch.pages) < count {
		scratch.pages = make([]byte, count)
	}
	scratch.pages = scratch.pages[:count]
	pagesInMemory(scratch.pages, first-uintptr(begins))
	return scratch.pages, begins
}

func tellInMemory(pages []byte) {
	for i := range pages {
		pages[i] = 1
	}
}

func allInMemory(pages []byte) bool {
	for _, page := range pages {
		if page&1 == 0 {
			return false
		}
	}
	return true
}

// inMemoryLocked reports whether a block is in memory, by its first page and its last, which a
// file that was cut does not have. When others are missing, they come in one by one.
func (v *VectorFileStore) inMemoryLocked(scratch *vfsScoreScratch, from, to int64) bool {
	data := v.mappedLocked(from, to)
	if data == nil {
		return false
	}
	for _, at := range [2]int{0, len(data) - 1} {
		if pages, _ := pagesOf(scratch, data[at:at+1]); !allInMemory(pages) {
			return false
		}
	}
	return true
}

// rowsInMemoryLocked finds out which rows of offsets, which are in the order of the file,
// are in memory. It asks once for all that lie near each other.
func (v *VectorFileStore) rowsInMemoryLocked(scratch *vfsScoreScratch, offsets []vfsCandidateOffset) {
	stride := int64(v.rows.stride())
	for len(offsets) > 0 {
		first, to, count := offsets[0].vecOff, offsets[0].vecOff+stride, 1
		for count < min(len(offsets), exactBlock) && offsets[count].vecOff-to < pagesTogether && v.mappedLocked(first, offsets[count].vecOff+stride) != nil {
			to = offsets[count].vecOff + stride
			count++
		}
		var pages []byte
		begins := 0
		if data := v.mappedLocked(first, to); data != nil {
			pages, begins = pagesOf(scratch, data)
		}
		for i := range offsets[:count] {
			from := int(offsets[i].vecOff-first) + begins
			offsets[i].inMemory = pages != nil && allInMemory(pages[from/pageSize:(from+int(stride)-1)/pageSize+1])
		}
		offsets = offsets[count:]
	}
}
