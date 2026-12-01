package cypher

import (
	"context"
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// indexedDecodeFailure keeps the real index and scan behavior while making
// hydration of one indexed candidate fail as a damaged on-disk body would.
type indexedDecodeFailure struct {
	storage.Engine
	id  storage.NodeID
	err error
}

func (s *indexedDecodeFailure) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if id == s.id {
		return nil, s.err
	}
	return s.Engine.GetNode(ctx, id)
}

func TestN152324IndexedCandidateReadReportsBodyError(t *testing.T) {
	base := newTestMemoryEngine(t)
	for _, id := range []storage.NodeID{"test:damaged", "test:healthy"} {
		_, err := base.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Record"}, Properties: map[string]any{"key": string(id)}})
		require.NoError(t, err)
	}
	decodeErr := errors.New("decode node body")
	store := &indexedDecodeFailure{Engine: base, id: "test:damaged", err: decodeErr}
	executor := NewStorageExecutor(store, QueryCachePolicy{})
	for _, parser := range []struct {
		name         string
		selectParser func() func()
	}{
		{"nornic", config.WithNornicParser},
		{"antlr", config.WithANTLRParser},
	} {
		t.Run(parser.name, func(t *testing.T) {
			restore := parser.selectParser()
			defer restore()
			for _, query := range []string{
				"MATCH (n:Record) WHERE id(n) = 'test:damaged' RETURN count(n)",
				"MATCH (n:Record) WHERE id(n) = 'test:damaged' RETURN n.key",
			} {
				result, err := executor.Execute(t.Context(), query, nil)
				require.ErrorIs(t, err, decodeErr, query)
				require.ErrorContains(t, err, "test:damaged", query)
				require.Nil(t, result, "a failed candidate read must not return a partial result: %s", query)
			}
			result, err := executor.Execute(t.Context(), "MATCH (n:Record) WHERE id(n) = 'test:healthy' RETURN n.key", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"test:healthy"}}, result.Rows)
		})
	}
	for _, policy := range []nodeCandidateReadPolicy{
		nodeCandidateReadIdentity, nodeCandidateReadSeek,
		nodeCandidateReadIndexedProperty, nodeCandidateReadInline,
	} {
		nodes, err := executor.readNodeCandidates(t.Context(), store, nodeCandidateRead{
			ids:    []storage.NodeID{"test:damaged"},
			policy: policy,
		})
		require.ErrorIs(t, err, decodeErr, "candidate policy %d", policy)
		require.Nil(t, nodes, "candidate policy %d must not return a partial result", policy)
	}
	nodes, err := executor.readNodeCandidates(t.Context(), store, nodeCandidateRead{
		ids:    []storage.NodeID{"test:healthy", "test:damaged"},
		policy: nodeCandidateReadIdentity,
	})
	require.ErrorIs(t, err, decodeErr)
	require.Nil(t, nodes, "an earlier healthy candidate must not escape a later failed read")
	store.err = storage.ErrNotFound
	nodes, err = executor.readNodeCandidates(t.Context(), store, nodeCandidateRead{
		ids:    []storage.NodeID{"test:damaged", "test:healthy"},
		policy: nodeCandidateReadIdentity,
	})
	require.NoError(t, err, "a genuinely stale index candidate remains skippable")
	require.Len(t, nodes, 1)
	require.Equal(t, storage.NodeID("test:healthy"), nodes[0].ID)
}
