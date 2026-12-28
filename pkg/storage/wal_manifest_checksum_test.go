package storage

import (
	"bytes"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// v1.5.6 and older read the manifest without its last line and write it without
// one. The new reader takes both. A changed number is refused by the file's name.
func TestManifestChecksumIsOneLineThatOlderVersionsLeaveOut(t *testing.T) {
	dir := t.TempDir()
	want := &WALManifest{RetiredThrough: 41, SnapshotCoveredThrough: 57, ManagedVectorSnapshotName: "snapshot.json"}
	_, err := accessWALManifest(dir, walPublishManifest, want)
	require.NoError(t, err)
	document, err := os.ReadFile(walManifestPath(dir))
	require.NoError(t, err)
	at := bytes.Index(document, []byte(walManifestChecksum))
	require.Positive(t, at)
	require.Equal(t, 1, bytes.Count(document[at+2:], []byte("\n"))-1, "one line and the closing bracket: %s", document)

	read := func(document []byte) (*WALManifest, error) {
		require.NoError(t, os.WriteFile(walManifestPath(dir), document, 0o600))
		return accessWALManifest(dir, walReadManifest, nil)
	}
	for _, content := range [][]byte{document, append(bytes.Clone(document[:at]), "\n}\n"...)} {
		got, err := read(content)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	_, err = read(bytes.Replace(document, []byte("57"), []byte("58"), 1))
	require.ErrorIs(t, err, ErrWALCorrupted)
	require.ErrorContains(t, err, walManifestPath(dir))
}
