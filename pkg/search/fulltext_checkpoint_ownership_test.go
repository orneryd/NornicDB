package search

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// The registered encoder observes the lock at the instant the snapshot
// consumes a live posting. A subprocess isolates MessagePack's type registry.
func TestSaveNoCopyProtectsLivePostings(t *testing.T) {
	const probe = "NORNIC_TEST_BM25_POSTING_LEASE"
	if os.Getenv(probe) != "1" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSaveNoCopyProtectsLivePostings$", "-test.count=1")
		cmd.Env = append(os.Environ(), probe+"=1")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
		return
	}
	idx := NewFulltextIndexV2WithAnalyzer(nil)
	idx.Index("doc", "alpha", nil, nil, false)
	sentinel := errors.New("test posting encoder stopped")
	observed := false
	msgpack.Register((*bm25TermState)(nil), func(_ *msgpack.Encoder, _ reflect.Value) error {
		observed = true
		if idx.mu.TryLock() {
			idx.mu.Unlock()
			t.Error("snapshot encoder can race a posting mutation")
		}
		return sentinel
	}, nil)
	require.ErrorIs(t, idx.SaveNoCopy(filepath.Join(t.TempDir(), "bm25")), sentinel)
	require.True(t, observed)
	require.True(t, idx.IsDirty())
	require.True(t, idx.mu.TryLock(), "failed encoding must release the read lock")
	idx.mu.Unlock()
}
