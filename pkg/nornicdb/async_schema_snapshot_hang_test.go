package nornicdb

import (
	"context"
	"fmt"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// TestAsyncSchemaSnapshotHang reproduces S58: with asynchronous writes and
// automatic snapshots both on, an auto-commit index or constraint statement
// that overlaps a snapshot never returns.
//
// The two remaining variants are the controls that separate the causal unit:
// with automatic snapshots off, or with asynchronous writes off (no
// write-behind to flush), the same workload completes.
func TestAsyncSchemaSnapshotHang(t *testing.T) {
	for _, variant := range []struct {
		name      string
		async     bool
		snapshots bool
		encrypted bool
	}{
		{name: "async+snapshot", async: true, snapshots: true},
		{name: "async+snapshot+encrypted", async: true, snapshots: true, encrypted: true},
		{name: "async+no-snapshot", async: true, snapshots: false},
		{name: "sync+snapshot", async: false, snapshots: true},
	} {
		t.Run(variant.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.Database.EncryptionMode = "plaintext"
			cfg.Memory.EmbeddingEnabled = false
			cfg.Memory.AutoLinksEnabled = false
			cfg.Database.AsyncWritesEnabled = variant.async
			cfg.Database.WALAutoCompactionEnabled = variant.snapshots
			cfg.Database.WALSnapshotInterval = 2 * time.Millisecond
			if variant.encrypted {
				cfg.Database.EncryptionEnabled = true
				cfg.Database.EncryptionMode = "encrypted"
				cfg.Database.EncryptionPassword = "s58-test-password"
			}
			dir := t.TempDir()
			fixtureowner.KeepSnapshotsDue(t, dir)
			db, err := Open(dir, cfg)
			require.NoError(t, err)
			// Close explicitly after the assertions: a broken snapshot can also
			// block Close, so a failing test must let the test process release
			// this temp store.
			ctx := context.Background()
			_, err = db.ExecuteCypher(ctx, "UNWIND range(1, 200) AS k CREATE (:Item {k: k})", nil)
			require.NoError(t, err)
			for i := 0; i < 40; i++ {
				createSchema := fmt.Sprintf("CREATE INDEX idx_%d IF NOT EXISTS FOR (n:Item) ON (n.k)", i)
				dropSchema := fmt.Sprintf("DROP INDEX idx_%d IF EXISTS", i)
				if i%2 != 0 {
					createSchema = fmt.Sprintf("CREATE CONSTRAINT unique_%d IF NOT EXISTS FOR (n:Item) REQUIRE n.k IS UNIQUE", i)
					dropSchema = fmt.Sprintf("DROP CONSTRAINT unique_%d IF EXISTS", i)
				}
				statements := []string{
					createSchema,
					fmt.Sprintf("CREATE (:Item {k: %d})", 1000+i),
					dropSchema,
				}
				for _, statement := range statements {
					statementCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
					_, err := db.ExecuteCypher(statementCtx, statement, nil)
					cancel()
					require.NoError(t, err, "iteration %d statement %q", i, statement)
				}
			}
			require.NoError(t, db.Close())
			reopened, err := Open(dir, cfg)
			require.NoError(t, err)
			count, err := reopened.ExecuteCypher(ctx, "MATCH (n:Item) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(240)}}, count.Rows,
				"the snapshot and WAL recovery must retain every acknowledged node")
			require.NoError(t, reopened.Close())
		})
	}
}
