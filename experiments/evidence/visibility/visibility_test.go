// Package visibility probes what a client can retrieve when old data fades.
// It runs only on a disposable database seeded with synthetic markers.
package visibility

import (
	"fmt"
	"testing"
	"time"

	nd "github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestPolicyVisibility(t *testing.T) {
	ctx := t.Context()
	cfg := nd.DefaultConfig()
	cfg.Database.AsyncWritesEnabled = false
	cfg.Database.EncryptionMode = "plaintext"
	cfg.Memory.DecayEnabled = true
	db, e := nd.Open(t.TempDir(), cfg)
	require.NoError(t, e)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	_, e = db.ExecuteCypher(ctx, `CREATE DECAY PROFILE fading_note FOR (n:FadingNote)
 APPLY { DECAY PROFILE 'memory_episode_retention' DECAY VISIBILITY THRESHOLD 0.10 }`, nil)
	require.NoError(t, e)
	now := time.Now()
	ages := []int64{0, 3, 4, 7, 23, 24, 365}
	for _, label := range []string{"KnowledgeFact", "WisdomDirective", "MemoryEpisode", "FadingNote"} {
		for _, age := range ages {
			stamp := now.Add(-time.Duration(age) * 24 * time.Hour)
			_, e := db.GetStorage().CreateNode(ctx, &storage.Node{ID: storage.NodeID(fmt.Sprintf("%s-%d", label, age)), Labels: []string{label}, CreatedAt: stamp, UpdatedAt: stamp, Properties: map[string]any{
				"sessionId": fmt.Sprint(age), "age": age, "content": "durablemarker", "ephemeralContext": "temporarymarker",
			}})
			require.NoError(t, e)
		}
	}
	require.NoError(t, db.BuildSearchIndexes(ctx))
	for _, label := range []string{"KnowledgeFact", "WisdomDirective", "MemoryEpisode", "FadingNote"} {
		t.Run(label, func(t *testing.T) {
			want := ages
			if label == "FadingNote" {
				want = ages[:5]
			}
			rows, err := db.Cypher(ctx, "MATCH (n:"+label+") RETURN n.age AS age, decayScore(n) AS score, n.ephemeralContext AS detail", nil)
			require.NoError(t, err)
			var visible []int64
			for _, row := range rows {
				age := row["age"].(int64)
				visible = append(visible, age)
				score := row["score"].(float64)
				if label == "KnowledgeFact" || label == "WisdomDirective" {
					require.Equal(t, 1.0, score)
				}
				if label == "MemoryEpisode" || label == "FadingNote" {
					if age == 7 {
						require.InDelta(t, 0.5, score, 0.001)
					}
				}
				if label == "MemoryEpisode" && age >= 4 {
					require.Nil(t, row["detail"])
				} else {
					require.Equal(t, "temporarymarker", row["detail"])
				}
			}
			require.ElementsMatch(t, want, visible)
			recovered, err := db.Cypher(ctx, "MATCH (n:"+label+") RETURN reveal(n).age AS age, reveal(n).ephemeralContext AS detail", nil)
			require.NoError(t, err)
			var stored []int64
			for _, row := range recovered {
				stored = append(stored, row["age"].(int64))
				require.Equal(t, "temporarymarker", row["detail"])
			}
			require.ElementsMatch(t, ages, stored)
			for _, term := range []string{"durablemarker", "temporarymarker"} {
				hits, err := db.Search(ctx, term, []string{label}, 40)
				require.NoError(t, err)
				var matched []int64
				for _, hit := range hits {
					props := hit.Node.Properties
					age := props["age"].(int64)
					matched = append(matched, age)
					if label == "MemoryEpisode" && age >= 4 {
						require.NotContains(t, props, "ephemeralContext")
					}
				}
				require.ElementsMatch(t, want, matched)
				t.Logf("term=%s stored=%d visible=%d hits=%d", term, len(stored), len(visible), len(matched))
			}
		})
	}
}
