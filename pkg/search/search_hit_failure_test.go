package search

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type failingHitReader struct {
	*storage.NamespacedEngine
	batch   bool
	failure error
	reads   int
}

func (r *failingHitReader) BatchGetNodesWithoutEmbeddingsSupported() bool { return r.batch }

func (r *failingHitReader) failOnce() error {
	r.reads++
	err := r.failure
	r.failure = nil
	return err
}

func (r *failingHitReader) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	if err := r.failOnce(); err != nil {
		return nil, err
	}
	return r.NamespacedEngine.BatchGetNodesWithoutEmbeddings(ctx, ids)
}

func (r *failingHitReader) GetNodeWithoutEmbeddings(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if err := r.failOnce(); err != nil {
		return nil, err
	}
	return r.NamespacedEngine.GetNodeWithoutEmbeddings(ctx, id)
}

func TestSearchHitReadFailureIsNotCached(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		vector      []float32
		batch       bool
	}{
		{"keyword batch", "common", nil, true},
		{"keyword point", "common", nil, false},
		{"vector", "", []float32{1, 0}, true},
		{"hybrid", "common", []float32{1, 0}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			reader := &failingHitReader{NamespacedEngine: storage.NewNamespacedEngine(continuationTestEngine(t), "docs"), batch: tc.batch}
			svc := NewService(reader, 2, nil)
			t.Cleanup(func() { require.NoError(t, svc.Close()) })
			svc.SetSearchResultCachePolicy(10, time.Minute)
			_, err := reader.CreateNode(ctx, &storage.Node{ID: "doc", Labels: []string{"Doc"}, Properties: map[string]any{"text": "common"}, ChunkEmbeddings: [][]float32{{1, 0}}})
			require.NoError(t, err)
			require.NoError(t, svc.BuildIndexes(ctx))
			opts := DefaultSearchOptions()
			opts.MinRRFScore = 0
			failure := errors.New("transient hit read failure")
			reader.failure = failure
			first, err := svc.Search(ctx, tc.query, tc.vector, opts)
			require.ErrorIs(t, err, failure)
			require.Nil(t, first)
			reads := reader.reads
			retry, err := svc.Search(ctx, tc.query, tc.vector, opts)
			require.NoError(t, err)
			require.Greater(t, reader.reads, reads)
			require.Len(t, retry.Results, 1)
			require.Equal(t, storage.NodeID("doc"), retry.Results[0].NodeID)
		})
	}
}
