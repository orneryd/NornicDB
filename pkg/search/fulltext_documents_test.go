// Author: Codex implementation lane, 2026-10-26 (NOR-148).
package search

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Every representation of a view reaches the one cancellable visitation, and a
// body-frequency count agrees through it.
func TestFulltextDocumentsEveryRepresentationSharesVisitation(t *testing.T) {
	first, second := &FulltextDocument{Text: "hotel"}, &FulltextDocument{Text: "motel"}
	retained := func() map[string]*FulltextDocument { return map[string]*FulltextDocument{"1": first, "2": second} }
	retainedView := func(order []string, dirty bool) *fulltextDocumentView {
		view := &fulltextDocumentView{}
		view.resetDocuments(0, true)
		require.NoError(t, view.replace(t.Context(), "1", first))
		require.NoError(t, view.replace(t.Context(), "2", second))
		view.order, view.orderDirty = order, dirty
		return view
	}
	for name, view := range map[string]*fulltextDocumentView{
		"temporary rows":     {rows: []*FulltextDocument{first, second}, order: []string{"1", "2"}},
		"original order":     retainedView([]string{"1", "removed", "2"}, false),
		"after an increment": retainedView(nil, true),
	} {
		t.Run(name, func(t *testing.T) {
			visited := map[string]*FulltextDocument{}
			require.NoError(t, FulltextDocuments{view: view}.Each(t.Context(), func(id string, doc *FulltextDocument) error {
				visited[id] = doc
				return nil
			}))
			require.Equal(t, retained(), visited)

			cancelled, cancel := context.WithCancel(context.Background())
			cancel()
			require.ErrorIs(t, FulltextDocuments{view: view}.Each(cancelled, func(string, *FulltextDocument) error {
				t.Fatal("visited after cancellation")
				return nil
			}), context.Canceled)

			docs := FulltextDocuments{view: view}
			frequencies, err := docs.BodyDocumentFrequencies(t.Context(), []string{"o", "hot"})
			require.NoError(t, err)
			require.Equal(t, map[string]int{"o": 2, "hot": 1}, frequencies, "a term shorter than any index unit keeps the substring count")
		})
	}
}

// A body-frequency count is exact strings.Contains per document, and a
// document replacement changes it: the corpus the counts described is gone.
func TestFulltextBodyDocumentFrequenciesFollowDocumentChanges(t *testing.T) {
	store := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	svc := NewService(store, DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	_, err := store.CreateNode(t.Context(), &storage.Node{ID: "postings:one", Properties: map[string]any{"text": "hotel services"}})
	require.NoError(t, err)
	scope := FulltextDocumentScope{Name: "test", Definition: "text"}
	build := func(node *storage.Node, _ *storage.Edge) *FulltextDocument {
		text := node.Properties["text"].(string)
		return &FulltextDocument{Text: text, Tokens: len(strings.Fields(text))}
	}
	read := func(check func(context.Context, FulltextDocuments)) {
		for deadline := time.Now().Add(10 * time.Second); !storage.EventNotificationsSettled(store); {
			require.True(t, time.Now().Before(deadline))
			time.Sleep(time.Millisecond)
		}
		require.NoError(t, svc.ReadFulltextDocuments(context.Background(), store, scope, build, func(ctx context.Context, corpus FulltextDocuments) error {
			check(ctx, corpus)
			return nil
		}))
	}
	read(func(ctx context.Context, corpus FulltextDocuments) {
		frequencies, err := corpus.BodyDocumentFrequencies(ctx, []string{"hotel", "motel"})
		require.NoError(t, err)
		require.Equal(t, map[string]int{"hotel": 1, "motel": 0}, frequencies)
	})
	// The reuse of an unchanged corpus answers the same counts.
	read(func(ctx context.Context, corpus FulltextDocuments) {
		frequencies, err := corpus.BodyDocumentFrequencies(ctx, []string{"motel", "hotel"})
		require.NoError(t, err)
		require.Equal(t, map[string]int{"hotel": 1, "motel": 0}, frequencies, "an unchanged corpus keeps exact counts, in any term order")
	})
	_, err = store.CreateNode(t.Context(), &storage.Node{ID: "postings:two", Properties: map[string]any{"text": "motel services"}})
	require.NoError(t, err)
	read(func(ctx context.Context, corpus FulltextDocuments) {
		frequencies, err := corpus.BodyDocumentFrequencies(ctx, []string{"motel", "services"})
		require.NoError(t, err)
		require.Equal(t, map[string]int{"motel": 1, "services": 2}, frequencies)
	})
}

func TestFulltextDocumentsMaintainsWritesOfAQuietReader(t *testing.T) {
	store := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	svc := NewService(store, DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	_, err := store.CreateNode(t.Context(), &storage.Node{ID: "history:kept", Properties: map[string]any{"text": "hotel services"}})
	require.NoError(t, err)
	scope := FulltextDocumentScope{Name: "test", Definition: "text"}
	build := func(node *storage.Node, _ *storage.Edge) *FulltextDocument {
		text, _ := node.Properties["text"].(string)
		return &FulltextDocument{Text: text, Tokens: len(strings.Fields(text))}
	}
	read := func() error {
		return svc.ReadFulltextDocuments(context.Background(), store, scope, build, func(ctx context.Context, d FulltextDocuments) error {
			require.Equal(t, 1, d.Count())
			frequencies, err := d.BodyDocumentFrequencies(ctx, []string{"hotel"})
			require.NoError(t, err)
			require.Equal(t, 1, frequencies["hotel"])
			return nil
		})
	}
	require.NoError(t, read())
	// A quiet reader sees a thousand different IDs arrive and leave.
	for i := 0; i < 1000; i++ {
		id := storage.NodeID(fmt.Sprintf("history:temporary-%d", i))
		_, err = store.CreateNode(t.Context(), &storage.Node{ID: id, Properties: map[string]any{"text": "hotel temporary"}})
		require.NoError(t, err)
		require.NoError(t, store.DeleteNode(t.Context(), id))
	}
	require.NoError(t, read())
}

func TestFulltextDocumentsConcurrentWritesAndReaders(t *testing.T) {
	store := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	svc := NewService(store, DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	_, err := store.CreateNode(t.Context(), &storage.Node{ID: "concurrent:one", Properties: map[string]any{"text": "hotel"}})
	require.NoError(t, err)
	scope := FulltextDocumentScope{Name: "test", Definition: "text"}
	build := func(node *storage.Node, _ *storage.Edge) *FulltextDocument {
		text, _ := node.Properties["text"].(string)
		return &FulltextDocument{Text: text, Tokens: 1}
	}
	read := func() error {
		return svc.ReadFulltextDocuments(context.Background(), store, scope, build, func(_ context.Context, d FulltextDocuments) error {
			if d.Count() != 1 {
				return fmt.Errorf("lost document: %d", d.Count())
			}
			return nil
		})
	}
	require.NoError(t, read())
	var workers sync.WaitGroup
	failures := make(chan error, 4)
	for worker := 0; worker < 4; worker++ {
		workers.Add(1)
		go func(writer bool) {
			defer workers.Done()
			for i := 0; i < 60; i++ {
				var err error
				if writer {
					err = store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: "concurrent:one", Properties: map[string]any{"text": fmt.Sprintf("hotel %d", i)}}})
				} else {
					err = read()
				}
				if err != nil {
					failures <- err
					return
				}
			}
		}(worker == 0)
	}
	workers.Wait()
	close(failures)
	for failure := range failures {
		require.NoError(t, failure)
	}
	require.NoError(t, svc.ReadFulltextDocuments(context.Background(), store, scope, build, func(ctx context.Context, d FulltextDocuments) error {
		frequencies, err := d.BodyDocumentFrequencies(ctx, []string{"hotel 59", "hotel 58"})
		require.NoError(t, err)
		require.Equal(t, 1, frequencies["hotel 59"])
		require.Zero(t, frequencies["hotel 58"])
		return nil
	}))
}

// Fresh statistics are request-scoped: they consume the canonical builder and
// the exact body-frequency predicate, and retain no counts after the read.
func TestFulltextDocumentsFreshConstruction(t *testing.T) {
	store := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	for id, text := range map[storage.NodeID]string{"fresh:a": "hotel alpha", "fresh:b": "routine"} {
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: id, Properties: map[string]any{"text": text}})
		require.NoError(t, err)
	}
	svc := NewService(store, DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	built := 0
	for call := 0; call < 2; call++ {
		err := svc.ReadFulltextDocuments(context.Background(), store, FulltextDocumentScope{Name: "fresh", Definition: "text", Fresh: true}, func(node *storage.Node, _ *storage.Edge) *FulltextDocument {
			built++
			text := node.Properties["text"].(string)
			return &FulltextDocument{Text: text, Tokens: len(strings.Fields(text))}
		}, func(ctx context.Context, corpus FulltextDocuments) error {
			require.Nil(t, corpus.view.documents)
			require.Len(t, corpus.view.rows, 2)
			require.Equal(t, 2, corpus.Count())
			frequencies, err := corpus.BodyDocumentFrequencies(ctx, []string{"hotel", "rou", "o"})
			require.NoError(t, err)
			require.Equal(t, map[string]int{"hotel": 1, "rou": 1, "o": 2}, frequencies)
			require.Nil(t, corpus.view.frequencies, "a request-scoped view retains no counts")
			var ids []string
			require.NoError(t, corpus.Each(ctx, func(id string, _ *FulltextDocument) error {
				ids = append(ids, id)
				return nil
			}))
			require.ElementsMatch(t, []string{"fresh:a", "fresh:b"}, ids)
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, 2*(call+1), built)
	}
}
