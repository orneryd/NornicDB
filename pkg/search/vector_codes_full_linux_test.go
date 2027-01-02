package search

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/rowcodes"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// takesNoMore has every write to an open file fail, as on a full disk.
func takesNoMore(t *testing.T, path string) {
	t.Helper()
	readOnly, err := os.Open(path)
	require.NoError(t, err)
	defer readOnly.Close()
	open, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	found := 0
	for _, entry := range open {
		number, err := strconv.Atoi(entry.Name())
		if at, linkErr := os.Readlink(filepath.Join("/proc/self/fd", entry.Name())); err != nil || linkErr != nil || at != path || number == int(readOnly.Fd()) {
			continue
		}
		require.NoError(t, unix.Dup3(int(readOnly.Fd()), number, unix.O_CLOEXEC))
		found++
	}
	require.Equal(t, 1, found)
}

// When the codes cannot be completed, those that were made go too: they give the disk
// back, and searches read the vectors.
func TestRowCodesGoAfterAFailure(t *testing.T) {
	needsCodes(t)
	nodes := codePopulation(true, 2*exactBlock, 32)
	svc, spy := newCodeService(t, 32, nodes[:exactBlock])
	store := svc.vectorFileStore
	makeCodesBySearching(t, svc)
	logged := &bytes.Buffer{}
	slot := &atomic.Pointer[slog.Logger]{}
	slot.Store(slog.New(slog.NewTextHandler(logged, nil)))
	store.logSlot = slot
	// The same file, but it takes no more.
	takesNoMore(t, store.vecPath+rowcodes.Suffix)
	for _, node := range nodes[exactBlock:] {
		_, err := spy.CreateNode(t.Context(), node)
		require.NoError(t, err)
		require.NoError(t, svc.IndexNode(node))
	}
	memory := ownVectorService(t, spy, 32)
	memory.FixVectorDimensions()
	require.NoError(t, memory.BuildIndexes(t.Context()))
	for i, asked := range codeQuestions(t, memory, nodes, 2) {
		require.True(t, sameAnswer(answer(t, memory, asked), answer(t, svc, asked)), "question %d", i)
		require.Eventually(t, func() bool { return !makerBusy(store) }, 10*time.Second, time.Millisecond)
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	require.Nil(t, store.codes)
	require.False(t, store.maker.Begin())
	require.NoFileExists(t, store.vecPath+rowcodes.Suffix)
	require.Equal(t, 1, strings.Count(logged.String(), "making codes"))
}
