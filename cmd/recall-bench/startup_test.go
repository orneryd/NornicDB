package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/eval/ir"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/stretchr/testify/require"
)

func TestRunRetrievalIncludesFirstQueryAfterReopen(t *testing.T) {
	root := t.TempDir()
	cfg := benchmarkConfig()
	cfg.Database.EncryptionMode = "plaintext"
	cfg.Database.AsyncWritesEnabled = false
	cfg.DeferSearchWarmup = true
	db, err := nornicdb.Open(filepath.Join(root, "store"), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.CreateNodeWithID(context.Background(), benchmarkNodeID("doc-1"), []string{"BEIRDocument"}, map[string]any{"beir_id": "doc-1", "title": "quasar", "text": "quasar"})
	require.NoError(t, err)
	require.NoError(t, db.Close())
	queries := filepath.Join(root, "queries.jsonl")
	require.NoError(t, os.WriteFile(queries, []byte("{\"_id\":\"q1\",\"text\":\"quasar\"}\n"), 0600))
	manifest, err := ir.NewQueryManifest("test", "test", []ir.Query{{ID: "q1", Text: "quasar"}}, 1, 42)
	require.NoError(t, err)
	encoded, err := json.Marshal(manifest)
	require.NoError(t, err)
	manifestPath := filepath.Join(root, "manifest.json")
	require.NoError(t, os.WriteFile(manifestPath, encoded, 0600))
	output := filepath.Join(root, "run.trec")
	runRetrieval([]string{"--mode", "bm25", "--data-dir", filepath.Join(root, "store"), "--queries", queries, "--manifest", manifestPath, "--output", output})
	got, err := os.ReadFile(output)
	require.NoError(t, err)
	require.Contains(t, string(got), "q1 Q0 doc-1 1 ", "the first query must see the stored document, not an empty startup index")
}
