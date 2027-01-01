package nornicdb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// asAfterAKill takes the mark of the orderly stop away from the stores of a closed database,
// so its next start is one after a kill.
func asAfterAKill(t *testing.T, dir string) {
	t.Helper()
	stores, err := filepath.Glob(filepath.Join(dir, "prepared-databases", "*"))
	require.NoError(t, err)
	for _, store := range append(stores, dir) {
		if _, err := os.Stat(filepath.Join(store, "MANIFEST")); err != nil {
			continue
		}
		engine, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(store))
		require.NoError(t, err)
		require.NoError(t, engine.Close())
	}
}

// With history switched on, every kept state of a node and of a relationship can be asked
// for after an orderly stop, after a kill, after two and after a restore, by the server or
// by the admin program (N152-1239). The first start after a kill or a restore used to set the
// version heads back, and what had been changed lost its earlier states.
func TestKeptHistoryOutlivesAKill(t *testing.T) {
	ctx := context.Background()
	config := func() *Config {
		c := plaintextTestConfig()
		c.Memory.EmbeddingEnabled, c.Memory.AutoLinksEnabled, c.Memory.DecayEnabled = false, false, false
		c.Database.MVCCRetentionMaxVersions = 100
		return c
	}
	open := func(dir string) *DB {
		db, err := Open(dir, config())
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	dir := t.TempDir()
	db := open(dir)
	run := func(query string) {
		_, err := db.ExecuteCypher(ctx, query, nil)
		require.NoError(t, err)
	}
	var times []time.Time
	// The time asked for lies between two commits.
	mark := func() {
		time.Sleep(5 * time.Millisecond)
		times = append(times, time.Now().UTC())
		time.Sleep(5 * time.Millisecond)
	}
	run("CREATE (:Account {accountId:'acct-42', balance:100})-[:OWES {amount:1}]->(:Account {accountId:'acct-43', balance:1})")
	mark()
	for i := 2; i <= 4; i++ {
		run(fmt.Sprintf("MATCH (a:Account {accountId:'acct-42'})-[r:OWES]->() SET a.balance=%d, r.amount=%d", i*100, i))
		mark()
	}
	requireHistory := func(when string) {
		t.Helper()
		for i, at := range times {
			for query, want := range map[string]int{
				"MATCH (a:Account) WHERE a.accountId = 'acct-42' RETURN a.balance AS v":    (i + 1) * 100,
				"MATCH (:Account {accountId:'acct-42'})-[r:OWES]->() RETURN r.amount AS v": i + 1,
			} {
				result, err := db.ExecuteCypher(ctx, "CALL db.temporal.asOf($at, $q) YIELD row RETURN row.v AS v", map[string]any{"at": at.Format(time.RFC3339Nano), "q": query})
				require.NoError(t, err, "%s, state %d: %s", when, i+1, query)
				require.Len(t, result.Rows, 1, "%s, state %d: %s", when, i+1, query)
				require.EqualValues(t, want, result.Rows[0][0], "%s, state %d: %s", when, i+1, query)
			}
		}
	}
	requireHistory("written")
	backup := filepath.Join(t.TempDir(), "backup")
	require.NoError(t, db.Backup(ctx, backup))
	require.NoError(t, db.Close())
	for _, when := range []string{"after a kill", "after a second kill"} {
		asAfterAKill(t, dir)
		db = open(dir)
		requireHistory(when)
		require.NoError(t, db.Close())
	}
	db = open(dir)
	requireHistory("after an orderly stop")
	require.NoError(t, db.Close())

	db = open(t.TempDir())
	require.NoError(t, db.Restore(ctx, backup))
	requireHistory("after a restore")
	require.NoError(t, db.Close())

	restored := filepath.Join(t.TempDir(), "restored")
	require.NoError(t, multidb.RestoreDatabaseBackup(ctx, backup, restored)) // nornicdb-admin database restore
	for _, when := range []string{"after a restore with the admin program", "and after another start"} {
		db = open(restored)
		requireHistory(when)
		require.NoError(t, db.Close())
	}
}
