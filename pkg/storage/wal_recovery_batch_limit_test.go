package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// limitedRecoveryBulkEngine models the transaction-size rejection of a
// write-behind destination without requiring a large snapshot fixture.
type limitedRecoveryBulkEngine struct {
	Engine
	maxBytes int64
}

func (e *limitedRecoveryBulkEngine) BulkCreateNodes(ctx context.Context, nodes []*Node) error {
	var bytes int64
	for _, node := range nodes {
		bytes += estimateRetainedNodeBytes(node, nil)
	}
	if bytes > e.maxBytes {
		return badger.ErrTxnTooBig
	}
	return e.Engine.BulkCreateNodes(ctx, nodes)
}

func (e *limitedRecoveryBulkEngine) BulkCreateEdges(ctx context.Context, edges []*Edge) error {
	var bytes int64
	for _, edge := range edges {
		bytes += estimateRetainedEdgeBytes(edge)
	}
	if bytes > e.maxBytes {
		return badger.ErrTxnTooBig
	}
	return e.Engine.BulkCreateEdges(ctx, edges)
}

func TestRecoverIntoEngineSplitsOversizedSnapshotBatches(t *testing.T) {
	for _, format := range []string{"framed", "legacy"} {
		t.Run(format, func(t *testing.T) {
			payload := strings.Repeat("x", 384<<10)
			snapshot := &Snapshot{}
			for i := 0; i < 8; i++ {
				snapshot.Nodes = append(snapshot.Nodes, &Node{
					ID:         NodeID(fmt.Sprintf("test:n%d", i)),
					Labels:     []string{"Recovered"},
					Properties: map[string]any{"payload": payload},
				})
				snapshot.Edges = append(snapshot.Edges, &Edge{
					ID:         EdgeID(fmt.Sprintf("test:e%d", i)),
					StartNode:  "test:n0",
					EndNode:    NodeID(fmt.Sprintf("test:n%d", i)),
					Type:       "RECOVERED",
					Properties: map[string]any{"payload": payload},
				})
			}
			path := filepath.Join(t.TempDir(), "snapshot")
			if format == "framed" {
				require.NoError(t, SaveSnapshot(snapshot, path))
			} else {
				raw, err := json.Marshal(snapshot)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(path, raw, 0o600))
			}

			base := openLargeCommitTestEngine(t, t.TempDir())
			destination := &limitedRecoveryBulkEngine{Engine: base, maxBytes: 1 << 20}
			result, status, err := RecoverIntoEngine(t.Context(), destination, t.TempDir(), path)
			require.NoError(t, err)
			require.Zero(t, result.Failed)
			require.Equal(t, uint64(8), status.SnapshotNodes)
			require.Equal(t, uint64(8), status.SnapshotEdges)
			for i := 0; i < 8; i++ {
				node, err := base.GetNode(t.Context(), NodeID(fmt.Sprintf("test:n%d", i)))
				require.NoError(t, err)
				require.Equal(t, payload, node.Properties["payload"])
				edge, err := base.GetEdge(t.Context(), EdgeID(fmt.Sprintf("test:e%d", i)))
				require.NoError(t, err)
				require.Equal(t, payload, edge.Properties["payload"])
			}
		})
	}
}
