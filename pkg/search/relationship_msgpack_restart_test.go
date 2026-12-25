package search

import (
	"bytes"
	"context"
	"encoding/gob"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/embeddingutil"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// Converted historical snapshots must reach the real search worker on restart;
// re-embedding the same relationships is not an equivalent migration.
func TestRelationshipSnapshotUpgradeReusesVectorsOnRestart(t *testing.T) {
	engine := relationshipTestEngine(t)
	path := filepath.Join(t.TempDir(), "bm25")
	seed := NewService(engine, 3, nil)
	t.Cleanup(func() { _ = seed.Close() })
	seed.EnableRelationshipSearch(nil)
	want := relationshipVectorsFile{Format: relationshipVectorsFormat, Entries: make(map[string]*relationshipEntry)}
	for index, id := range []string{"r1", "r2"} {
		edge, err := engine.GetEdge(t.Context(), storage.EdgeID(id))
		require.NoError(t, err)
		want.Entries[id] = &relationshipEntry{
			Source:  seed.relationshipSearch().source(edge),
			Vectors: [][]float32{{float32(index), 1, 0}},
			Spans:   []embeddingutil.ChunkSpan{{Chunk: 0, Property: "reason", Start: index, End: index + 5}},
		}
	}
	var old bytes.Buffer
	require.NoError(t, gob.NewEncoder(&old).Encode(want))
	file := path + relationshipVectorsFileSuffix
	require.NoError(t, os.WriteFile(file, old.Bytes(), 0o600))
	require.NoError(t, UpgradeRelationshipSnapshot(file, true, nil))
	converted, err := os.ReadFile(file)
	require.NoError(t, err)
	var got relationshipVectorsFile
	require.NoError(t, msgpack.Unmarshal(converted, &got))
	require.Equal(t, want, got)

	embed := &countingEmbed{}
	restarted := startRelationshipService(t, engine, embed.embed, func(s *Service) {
		s.SetPersistenceEnabled(true)
		s.SetFulltextIndexPath(path)
	})
	select {
	case <-restarted.relationshipSearch().loaded.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("relationship search did not become ready")
	}
	require.Equal(t, len(want.Entries), restarted.RelationshipEmbeddingCount())
	rs := restarted.relationshipSearch()
	rs.mu.RLock()
	actual := make(map[string]*relationshipEntry, len(rs.entries))
	for id, entry := range rs.entries {
		actual[id] = entry
	}
	rs.mu.RUnlock()
	for id, expected := range want.Entries {
		// What the file holds; the rest of an entry is state of the running service.
		require.NotNil(t, actual[id])
		require.Equal(t, expected.Source, actual[id].Source)
		require.Equal(t, expected.Vectors, actual[id].Vectors)
		require.Equal(t, expected.Spans, actual[id].Spans)
		require.Equal(t, expected.model, actual[id].model)
	}
	require.NoError(t, restarted.Close())
	require.Zero(t, embed.calls.Load(), "restart must not regenerate migrated vectors")
}

// A direct Service consumer cannot discard or overwrite an intact historical
// file if its caller did not complete the one-time upgrade first. A file that
// cannot be read holds nothing to keep: its vectors are made again.
func TestRelationshipSnapshotWithoutUpgradeDoesNotOverwrite(t *testing.T) {
	var old bytes.Buffer
	require.NoError(t, gob.NewEncoder(&old).Encode(relationshipVectorsFile{Format: relationshipVectorsFormat, Entries: map[string]*relationshipEntry{"r1": {Source: 1, Vectors: [][]float32{{1, 0, 0}}}}}))
	for _, tc := range []struct {
		name       string
		data       []byte
		upgradeErr bool
	}{{"historical", old.Bytes(), true}, {"corrupt", []byte("invalid snapshot"), false}, {"cut historical", old.Bytes()[:old.Len()-5], false}} {
		t.Run(tc.name, func(t *testing.T) {
			engine := relationshipTestEngine(t)
			path := filepath.Join(t.TempDir(), "bm25")
			file := path + relationshipVectorsFileSuffix
			require.NoError(t, os.WriteFile(file, tc.data, 0o600))
			embed := &countingEmbed{}
			svc := startRelationshipService(t, engine, embed.embed, func(s *Service) {
				s.SetPersistenceEnabled(true)
				s.SetFulltextIndexPath(path)
			})
			if !tc.upgradeErr {
				waitRelationshipVectors(t, svc, 2)
				require.NoError(t, svc.Close())
				raw, err := os.Open(file)
				require.NoError(t, err)
				defer raw.Close()
				stored, err := readRelationshipFile(raw, file, nil)
				require.NoError(t, err)
				require.Len(t, stored.Entries, 2)
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := svc.SearchRelationships(ctx, "", nil, nil)
			require.ErrorIs(t, err, ErrRelationshipSnapshotUpgradeRequired)
			require.ErrorIs(t, svc.Close(), ErrRelationshipSnapshotUpgradeRequired)
			require.Zero(t, embed.calls.Load())
			again, err := os.ReadFile(file)
			require.NoError(t, err)
			require.Equal(t, tc.data, again)
		})
	}
}
