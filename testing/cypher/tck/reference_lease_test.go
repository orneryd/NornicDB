package tck

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// leasedReferenceURI serializes destructive TCK fixtures sharing a local Bolt
// endpoint, including separate go test processes. A crash releases the lock.
// Keep the empty file so queued and new openers always lock the same inode.
// Hosts without a shared lock directory need their own reference containers.
func leasedReferenceURI(t *testing.T) string {
	t.Helper()
	uri := os.Getenv("NORNICDB_NEO4J_REFERENCE_URI")
	if uri == "" {
		return ""
	}
	root, err := os.UserCacheDir()
	require.NoError(t, err)
	dir := filepath.Join(root, "nornicdb", "tck")
	require.NoError(t, os.MkdirAll(dir, 0700))
	path := filepath.Join(dir, fmt.Sprintf("%x.lock", sha256.Sum256([]byte(uri))))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, f.Close()) })
	for {
		acquired, err := tryReferenceLease(f)
		require.NoError(t, err)
		if acquired {
			return uri
		}
		if deadline, ok := t.Deadline(); ok && time.Until(deadline) < time.Second {
			t.Fatal("timed out waiting for the pinned Neo4j reference")
		}
		select {
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestReferenceLeaseLifetime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reference.lock")
	open := func(t *testing.T) *os.File {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, f.Close()) })
		return f
	}
	waiter := open(t)
	check := func(t *testing.T, f *os.File, want bool) {
		t.Helper()
		acquired, err := tryReferenceLease(f)
		require.NoError(t, err)
		require.Equal(t, want, acquired)
	}
	t.Run("occupied", func(t *testing.T) {
		check(t, open(t), true)
		check(t, waiter, false)
	})
	check(t, waiter, true)
}
