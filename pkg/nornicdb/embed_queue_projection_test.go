package nornicdb

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEmbeddingClaimProjectsProviderProperties(t *testing.T) {
	for _, tc := range []struct {
		name             string
		include, exclude []string
		allowed          []string
	}{
		{"include", []string{"text", "id", "private"}, []string{"private"}, []string{"text", "id"}},
		{"exclude", nil, []string{"private", "_embedding_content"}, []string{"text", "id"}},
		{"full", nil, nil, []string{"text", "id", "private", "_embedding_content"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			worker, queue, _ := nodeSaveRetryFixture(t, "whole", 1, 0)
			node, err := queue.GetNode(t.Context(), "node-000")
			require.NoError(t, err)
			node.Properties["id"] = "external"
			node.Properties["private"] = "separately scoped"
			require.NoError(t, queue.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
			worker.config.PropertiesInclude = tc.include
			worker.config.PropertiesExclude = tc.exclude
			p := &structuredDocumentEmbedder{}
			worker.SetEmbedder(p)
			require.True(t, worker.processNextBatch())
			expected := make(map[string]any)
			for _, key := range tc.allowed {
				expected[key] = node.Properties[key]
			}
			require.Equal(t, expected, p.properties)
			stored, err := queue.GetNode(t.Context(), node.ID)
			require.NoError(t, err)
			require.Equal(t, node.Properties, stored.Properties)
			require.Equal(t, [][]float32{{1, 0}}, stored.ChunkEmbeddings)
			// An excluded edit leaves a scoped result usable; a full result consumes it.
			require.True(t, storage.EmbeddingSourceMatches(stored, stored, storage.EmbeddingTextPolicy{}))
			stored.Properties["private"] = "changed"
			before := *stored
			before.Properties = node.Properties
			require.Equal(t, tc.name != "full", storage.EmbeddingSourceMatches(&before, stored, storage.EmbeddingTextPolicy{}))
		})
	}
}

type embeddingClaimAuthority struct{ check func([]*storage.Node) error }

func (a embeddingClaimAuthority) RevalidateEmbeddingJob(_ context.Context, nodes []*storage.Node) error {
	return a.check(nodes)
}

func TestEmbeddingClaimKeepsAuthorityFieldsPrivate(t *testing.T) {
	worker, queue, _ := nodeSaveRetryFixture(t, "whole", 1, 0)
	id := storage.NodeID("node-000")
	node, err := queue.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties["policy_key"] = "allows"
	require.NoError(t, queue.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
	worker.config.PropertiesInclude = []string{"text"}
	p := &structuredDocumentEmbedder{}
	worker.SetEmbedder(p)
	var checks int
	worker.claimMu.Lock()
	worker.recordCallerAuthorityLocked(string(id), &callerEmbeddingJob{authority: embeddingClaimAuthority{check: func(nodes []*storage.Node) error {
		require.Len(t, nodes, 1)
		require.Equal(t, "allows", nodes[0].Properties["policy_key"])
		checks++
		return nil
	}}})
	worker.claimMu.Unlock()
	require.True(t, worker.processNextBatch())
	require.Equal(t, 2, checks)
	require.Equal(t, map[string]any{"text": node.Properties["text"]}, p.properties)
}
