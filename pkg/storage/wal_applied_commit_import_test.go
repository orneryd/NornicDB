package storage

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRecoveryValidFrameInvalidBody(t *testing.T) {
	for _, tc := range []struct {
		name      string
		authority walPropertyAuthority
		receipt   bool
	}{
		{"imported with existing local receipt", walForeignImport, true},
		{"local with no receipt", walOwnDirectoryAtOpen, false},
		{"imported with no receipt", walForeignImport, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine, wal := largeRecordEngine(t, t.TempDir(), WALRecordsLarge)
			valid, err := EncodeEntityTransaction(EntityTransactionRequest{Namespace: "test", LogicalID: "original", Mode: CommitModeDirect, Operations: []Operation{{Type: OpCreateNode, Node: &Node{ID: "test:a", Labels: []string{"Doc"}}}}})
			require.NoError(t, err)
			if tc.receipt {
				largeRecordJournal(t, wal, valid)
				n, err := RecoverBufferedCommitsAtOpen(engine, wal)
				require.NoError(t, err)
				require.Equal(t, 1, n)
			}
			invalid := bytes.Replace(valid, []byte("test:a"), []byte("evil:a"), 1)
			require.NotEqual(t, valid, invalid)
			// The framing and checksum are valid. Only semantic validation sees the namespace mismatch.
			largeRecordJournal(t, wal, invalid)
			var n int
			if tc.authority == walForeignImport {
				n, err = RecoverBufferedCommits(engine, wal)
			} else {
				n, err = RecoverBufferedCommitsAtOpen(engine, wal)
			}
			require.ErrorIs(t, err, ErrCrossNamespaceTransaction)
			require.Zero(t, n)
			_, err = engine.GetNode(t.Context(), "evil:a")
			require.ErrorIs(t, err, ErrNotFound)
		})
	}
}
