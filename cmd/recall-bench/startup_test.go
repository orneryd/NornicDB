package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/eval/ir"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { os.Exit(fixtureowner.Run(m, "main")) }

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
	// Keep the real CLI's os.Exit error paths inside a child process so a
	// regression cannot terminate unrelated tests or bypass parent cleanup.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	args := []string{"-test.run=^TestRunRetrievalChild$", "--", "--mode", "bm25", "--data-dir", filepath.Join(root, "store"), "--queries", queries, "--manifest", manifestPath, "--output", output}
	child := exec.CommandContext(ctx, os.Args[0], args...)
	child.Env = append(os.Environ(), "NORNIC_RECALL_BENCH_TEST_CHILD=1")
	logs, err := child.CombinedOutput()
	require.NoError(t, err, "retrieval child: %s", logs)
	got, err := os.ReadFile(output)
	require.NoError(t, err)
	require.Contains(t, string(got), "q1 Q0 doc-1 1 ", "the first query must see the stored document, not an empty startup index")
}

// TestRunRetrievalChild invokes the public CLI runner only in the isolated
// child used above; an ordinary package run does no child work here.
func TestRunRetrievalChild(t *testing.T) {
	if os.Getenv("NORNIC_RECALL_BENCH_TEST_CHILD") != "1" {
		return
	}
	separator := slices.Index(os.Args, "--")
	require.GreaterOrEqual(t, separator, 0)
	runRetrieval(os.Args[separator+1:])
}
