package storage

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEmbeddingReadSelectsPropertiesFromOneRevision(t *testing.T) {
	for name, open := range map[string]func(*testing.T) *BadgerEngine{"ordinary": newSidecarTestBadger, "projected": newProjectedBodyCacheTestEngine} {
		t.Run(name, func(t *testing.T) {
			b := open(t)
			now := time.Now().UTC().Truncate(time.Millisecond)
			node := sidecarTestNode(t, b, "project", map[string]any{"title": "alpha", "id": "structured-id", "blob": strings.Repeat("p", 32<<10)}, now)
			payload := embeddingWriteback(t, b, node.ID, [][]float32{{1, 2, 3}}, map[string]any{"chunk_count": 1, "has_embedding": true}, now)
			require.NoError(t, b.UpdateNodeEmbeddingSidecar(t.Context(), payload))
			engine := NewNamespacedEngine(b, "test")
			for _, selection := range []struct{ include, exclude []string }{
				{[]string{"id", "title", "blob"}, []string{"blob"}},
				{nil, []string{"blob"}},
			} {
				got, err := ReadNodeForEmbedding(t.Context(), engine, "project", selection.include, selection.exclude)
				require.NoError(t, err)
				require.Equal(t, NodeID("project"), got.ID)
				require.Equal(t, map[string]any{"id": "structured-id", "title": "alpha"}, got.Properties)
				require.Equal(t, true, got.EmbedMeta["has_embedding"])
				require.Empty(t, got.ChunkEmbeddings)
				require.False(t, got.EmbeddingRevision().isZero())
				got.Properties["title"] = "private"
			}
			whole, err := ReadNodeForEmbedding(t.Context(), engine, "project", nil, nil)
			require.NoError(t, err)
			require.Equal(t, "alpha", whole.Properties["title"])
			require.Len(t, whole.Properties["blob"], 32<<10)
			require.Equal(t, [][]float32{{1, 2, 3}}, whole.ChunkEmbeddings)
		})
	}
}

// A relationship is what was read until somebody writes it, also if it moves from the
// write-behind buffer to disk meanwhile. Each write of what was read is seen, whatever a text of
// it says.
func TestEmbeddingEdgeNow(t *testing.T) {
	b := newWriteBehindTestEngine(t, time.Hour)
	engine := NewNamespacedEngine(b, "test")
	selection := EmbeddingTextPolicy{Exclude: []string{"seen"}}
	written := time.Now()
	bufferedWrite(t, b, func(tx *BadgerTransaction) error {
		for _, id := range []NodeID{"test:a", "test:z"} {
			if _, err := tx.CreateNode(t.Context(), &Node{ID: id}); err != nil {
				return err
			}
		}
		return tx.CreateEdge(t.Context(), &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:z", Type: "CITES", CreatedAt: written, UpdatedAt: written, Properties: map[string]any{
			"list": []any{"Alex Brown", "Lee"}, "mixed": []any{1, "a", 2.5}, "number": 1, "nan": math.NaN(), "at": written, "map": map[string]any{"k": []string{"v"}}, "seen": 1,
		}})
	})
	require.Positive(t, b.writeBehind.PendingOps())
	read := func(selection EmbeddingTextPolicy) *Edge {
		edge, err := ReadEdgeForEmbedding(t.Context(), engine, "r", selection)
		require.NoError(t, err)
		return edge
	}
	part, all := read(selection), read(EmbeddingTextPolicy{})
	unwritten := func(when string) {
		require.NoError(t, EmbeddingEdgeNow(t.Context(), engine, part, selection), when)
		require.NoError(t, EmbeddingEdgeNow(t.Context(), engine, all, EmbeddingTextPolicy{}), when)
	}
	unwritten("in the buffer")
	require.NoError(t, b.FlushWriteBehind(t.Context()))
	unwritten("on disk")

	write := func(key string, value any, at time.Time) {
		stored, err := engine.GetEdge(t.Context(), "r")
		require.NoError(t, err)
		stored.Properties[key], stored.UpdatedAt = value, at
		require.NoError(t, engine.UpdateEdge(t.Context(), EdgeUpdateRequest{After: stored}))
	}
	write("seen", 2, written)
	require.NoError(t, EmbeddingEdgeNow(t.Context(), engine, part, selection), "it was not read")
	require.ErrorIs(t, EmbeddingEdgeNow(t.Context(), engine, all, EmbeddingTextPolicy{}), ErrEmbeddingSourceChanged)
	for i, change := range []struct {
		key   string
		value any
		at    time.Time
	}{
		{"list", []any{"Alex", "Brown Lee"}, written},
		{"list", "Alex Brown Lee", written},
		{"number", 2, written},
		{"number", 2.0, written.Add(time.Second)}, // the same value: the time tells
		{"new", nil, written.Add(2 * time.Second)},
	} {
		part = read(selection)
		write(change.key, change.value, change.at)
		require.ErrorIs(t, EmbeddingEdgeNow(t.Context(), engine, part, selection), ErrEmbeddingSourceChanged, "change %d", i)
	}
	part = read(selection)
	require.NoError(t, engine.DeleteEdge(t.Context(), "r"))
	require.ErrorIs(t, EmbeddingEdgeNow(t.Context(), engine, part, selection), ErrNotFound)
}

func TestWriteNoticesScopeIDsAndReportEmbeddingOutcomes(t *testing.T) {
	b := newSidecarTestBadger(t)
	e := NewNamespacedEngine(b, "test")
	var nodes []NodeWriteNotice
	var edges []EdgeID
	require.NoError(t, e.SubscribeEvents(EventHandlers{NodeWritten: func(n NodeWriteNotice) { nodes = append(nodes, n) }, EdgeWritten: func(id EdgeID) { edges = append(edges, id) }}))
	b.deliverNodeEvent(&Node{ID: "other:one"}, false, false)
	b.deliverNodeEvent(&Node{ID: "test:one"}, false, false)
	outcome := &Node{ID: "test:one"}
	outcome.SetEmbeddingAttempt(&EmbeddingAttempt{})
	b.deliverNodeEvent(outcome, true, false)
	b.dispatchEdgeCreated(&Edge{ID: "other:two"})
	b.dispatchEdgeCreated(&Edge{ID: "test:two"})
	b.dispatchEdgeUpdated(&Edge{ID: "test:two"})
	require.Equal(t, []NodeWriteNotice{{ID: "one"}, {ID: "one", EmbeddingOutcome: true}}, nodes)
	require.Equal(t, []EdgeID{"two", "two"}, edges)
}
