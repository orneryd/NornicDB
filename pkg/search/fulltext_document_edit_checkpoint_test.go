package search

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestFulltextCheckpointWithConcurrentReplacements(t *testing.T) {
	s := NewService(newNamespacedMemoryEngine(t), 2, nil)
	defer s.Close()
	s.SetIndexFlags(true, false)
	s.SetFulltextProperties([]string{"head", "middle", "tail"})
	idx := s.fulltext().(*FulltextIndexV2)
	head := strings.Repeat("harbor ", 760)
	tail := strings.Repeat(" ship", 840)
	node := func(v string) *storage.Node {
		return &storage.Node{ID: "one", Properties: map[string]any{"head": head, "middle": v, "tail": tail}}
	}
	require.NoError(t, s.IndexNode(node("light")))
	require.NoError(t, s.IndexNode(node("dark")))
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	errc := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ctx.Err() == nil; i++ {
			v := "light"
			if i%2 == 0 {
				v = "dark"
			}
			if err := s.IndexNode(node(v)); err != nil {
				errc <- err
				return
			}
		}
	}()
	defer func() {
		cancel()
		wg.Wait()
		select {
		case err := <-errc:
			t.Error(err)
		default:
		}
	}()
	dir := t.TempDir()
	for i := range 8 {
		path := filepath.Join(dir, fmt.Sprint(i))
		save := idx.SaveNoCopy
		if i%2 == 0 {
			save = idx.Save
		}
		require.NoError(t, save(path))
		opened := NewFulltextIndexV2WithAnalyzer(nil)
		require.NoError(t, opened.Load(path))
		text, ok := indexedWords(opened, "one")
		require.True(t, ok)
		rev := "light"
		other := "dark"
		if text == sortedWords(head+" dark "+tail) {
			rev, other = other, rev
		}
		require.Equal(t, sortedWords(head+" "+rev+" "+tail), text)
		require.Len(t, opened.Search(rev, 1), 1)
		require.Empty(t, opened.Search(other, 1))
		require.NoError(t, ctx.Err())
	}
}
