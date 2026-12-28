//go:build linux && !nommap

package search

import (
	"fmt"
	"runtime"
	"slices"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// A shortage of memory that is over leaves nothing behind: when the vector file loses pages
// after there are codes, and there is room for them, some searches later all its pages are
// back, and with them the searches over the vectors themselves.
func TestLostPagesOfTheVectorFileComeBack(t *testing.T) {
	needRowCodes(t)
	const parts, dims = 12, 256
	nodes := codePopulation(true, parts*exactBlock, dims)
	svc, _ := newCodeService(t, dims, nodes)
	store := svc.vectorFileStore
	// The first two parts hold only vectors that were replaced since: no search reads them.
	for _, key := range slices.Clone(store.rowKeys[:2*exactBlock]) {
		vec, ok := store.GetVector(key.entryKeyString())
		require.True(t, ok)
		require.NoError(t, store.Add(key.entryKeyString(), slices.Clone(vec)))
	}
	require.True(t, store.rowDead[0])
	question := codeQuestions(t, svc, nodes, 1)[0]
	want := answer(t, svc, question)
	makeCodesBySearching(t, svc)
	shortOfMemory(store, false)
	store.mu.Lock()
	store.pageInMemory = vectorPageInMemory
	require.NoError(t, store.file.Sync()) // only pages that are written can leave the memory
	store.mu.Unlock()
	answer(t, svc, question) // maps the file

	// away counts the pages of rows in use that are not in memory, and sends some out before.
	away := func(send func(pages int) (from, to int)) (missing int) {
		store.mu.RLock()
		defer store.mu.RUnlock()
		require.NotNil(t, store.queryReadMap)
		data := store.queryReadMap.data
		pages := len(data) / 4096
		if send != nil {
			from, to := send(pages)
			touched := byte(0) // only pages that this mapping has seen are sent out
			for page := from; page < to; page++ {
				touched += data[page*4096]
			}
			runtime.KeepAlive(touched)
			_ = unix.Madvise(data[from*4096:to*4096], unix.MADV_PAGEOUT)
		}
		state := make([]byte, pages)
		_, _, failed := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&data[0])), uintptr(pages*4096), uintptr(unsafe.Pointer(&state[0])))
		require.Zero(t, failed)
		for page := range state {
			row := max(0, (int64(page)*4096-store.rows.offset(0))/int64(store.rows.stride()))
			if state[page]&1 == 0 && row < int64(len(store.rowDead)) && !store.rowDead[row] {
				missing++
			}
		}
		return missing
	}
	for _, share := range []int{100, 10, 2, 1} { // one page in so many leaves, in one piece
		lost := away(func(pages int) (int, int) {
			if share == 1 {
				return 0, pages // the replaced vectors too
			}
			return pages / 3, pages/3 + max(1, pages*2/3/share)
		})
		if lost == 0 {
			t.Skip("the pages of this file system do not leave the memory")
		}
		name := fmt.Sprintf("%d pages lost", lost)
		searches := 0
		for ; away(nil) > 0 && searches < 100; searches++ {
			require.True(t, sameAnswer(want, answer(t, svc, question)), name)
		}
		require.Zero(t, away(nil), "%s: not back after %d searches", name, searches)
	}
}
