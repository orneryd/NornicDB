//go:build !linux || nommap

package search

// passesReadCodes: where the system maps files and cannot tell what of them is in memory, a
// pass takes all vectors from the mapping, and codes would be made for nothing.
const passesReadCodes = !vectorFileMappingSupported

// pagesInMemory cannot tell here, which counts as in memory.
var pagesInMemory = func(pages []byte, _ uintptr) { tellInMemory(pages) }
