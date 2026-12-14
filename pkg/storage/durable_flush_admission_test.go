package storage

import (
	"fmt"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// A known SST failure must not turn a refused operation into replayable
// intent in the outer WAL. Induce the flush failure without filling the disk.
func TestNativeWALRefusesKnownFlushFailure(t *testing.T) {
	dir := t.TempDir()
	raw, err := fixtureowner.TrackResult[*badger.DB](t, nil)(badger.Open(badger.DefaultOptions(dir).WithLogger(nil).
		WithMemTableSize(1 << 20).WithValueThreshold(64 << 10).
		WithNumCompactors(0).WithCompactL0OnClose(false)))
	require.NoError(t, err)
	defer raw.Close()
	for i := 1; i <= 64; i++ {
		require.NoError(t, os.Mkdir(filepath.Join(dir, fmt.Sprintf("%06d.sst", i)), 0700))
	}
	value := make([]byte, 32<<10)
	for i := 0; i < 48; i++ {
		err = raw.Update(func(tx *badger.Txn) error {
			return tx.Set([]byte(fmt.Sprint(i)), value)
		})
		if err != nil {
			require.ErrorContains(t, err, ".sst")
			break
		}
	}
	require.Eventually(t, func() bool { return raw.FlushError() != nil }, 10*time.Second, time.Millisecond)
	wal, err := NewWAL(t.TempDir(), nil)
	require.NoError(t, err)
	defer wal.Close()
	db := &managedBadgerDB{DB: raw}
	journal := &commitWriter{db: db, entityWAL: wal, prefixJournal: "nornic:"}
	seq := wal.Sequence()
	called := false
	err = db.durableAction(1, cacheWriteScope{}, t.Context(), journal, func() error {
		called = true
		return nil
	})
	require.ErrorContains(t, err, ".sst")
	require.False(t, called)
	require.False(t, journal.entityJournalAccepted)
	require.Equal(t, seq, wal.Sequence())
}
