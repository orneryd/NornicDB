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

func TestTraversalReportsUnreadableEndpoint(t *testing.T) {
	base := newTestMemoryEngine(t)
	ids := []storage.NodeID{"test:a", "test:b", "test:c"}
	for i, id := range ids {
		_, err := base.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"k": int64(i + 1)}})
		require.NoError(t, err)
		if i > 0 {
			require.NoError(t, base.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(id), StartNode: ids[i-1], EndNode: id, Type: "LINK"}))
		}
	}
	const bound = "MATCH (a),(c) WHERE id(a)='a' AND id(c)='c' MATCH p = "
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			previous := config.GetParserType()
			config.SetParserType(parser)
			t.Cleanup(func() { config.SetParserType(previous) })
			for _, q := range []string{
				"MATCH (a)-[:LINK]->(b) WHERE id(a)='a' RETURN b.k",
				"MATCH (a)-[:LINK]->(b) WHERE id(a)='a' RETURN count(*)",
				"MATCH (a) WHERE id(a)='a' OPTIONAL MATCH (a)-[:LINK]->(b) RETURN b.k",
				"MATCH (a)-[:LINK*1..3]->(b) WHERE id(a)='a' RETURN b.k",
				"MATCH p = ANY SHORTEST (a)-[:LINK*]->(b) WHERE id(a)='a' RETURN count(p)",
				bound + "shortestPath((a)-[:LINK*]->(c)) RETURN length(p)",
				bound + "allShortestPaths((a)-[:LINK*]->(c)) RETURN length(p)",
				bound + "ANY SHORTEST (a)-[:LINK*]->(c) RETURN count(p)",
			} {
				t.Run(q, func(t *testing.T) {
					failure := errors.New("endpoint body decode failed")
					store := &indexedDecodeFailure{Engine: base, id: ids[1], err: failure}
					// The two-ended walk first tries a batch read. When it fails,
					// the per-node search must expose the same unreadable body.
					exec := NewStorageExecutor(storage.NewNamespacedEngine(&failingBatchEngine{Engine: store}, "test"), QueryCachePolicy{})
					store.id = ""
					good, err := exec.Execute(t.Context(), q, nil)
					require.NoError(t, err)
					require.NotEmpty(t, good.Rows)
					require.NotEqual(t, int64(0), good.Rows[0][0], q)
					require.NotNil(t, good.Rows[0][0])
					store.id = ids[1]
					got, err := exec.Execute(t.Context(), q, nil)
					require.ErrorIs(t, err, failure)
					if got != nil {
						require.Empty(t, got.Rows)
					}
					store.id = ""
					got, err = exec.Execute(t.Context(), q, nil)
					require.NoError(t, err)
					require.Equal(t, good.Rows, got.Rows)
				})
			}
			missing := &indexedDecodeFailure{Engine: base, id: ids[1], err: storage.ErrNotFound}
			rows, err := NewStorageExecutor(storage.NewNamespacedEngine(missing, "test"), QueryCachePolicy{}).Execute(t.Context(), "MATCH (a)-[:LINK]->(b) WHERE id(a)='a' RETURN b.k", nil)
			require.NoError(t, err)
			require.Empty(t, rows.Rows)
		})
	}
}
