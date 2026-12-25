package storage

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSearchRecordCipherBindsARecordToItsPlace(t *testing.T) {
	for _, suite := range []snapshotEnvelopeSuite{snapshotEnvelopeSuiteAES256GCM, snapshotEnvelopeSuiteXChaCha20Poly1305} {
		root := &SearchCheckpointCipher{key: bytes.Repeat([]byte{7}, 32), suite: suite}
		header := bytes.Repeat([]byte{1}, 64)
		records, err := root.Records(header)
		require.NoError(t, err)
		content := []byte("sixteen bytes ok")
		sealed, err := records.Seal(nil, content, 5)
		require.NoError(t, err)
		require.Len(t, sealed, len(content)+root.RecordOverhead())
		require.False(t, bytes.Contains(sealed, content))
		again, err := records.Seal(nil, content, 5)
		require.NoError(t, err)
		require.NotEqual(t, sealed, again, "the nonce is new for every record")

		into := make([]byte, 0, len(content))
		opened, err := records.Open(into, sealed, 5)
		require.NoError(t, err)
		require.Equal(t, content, opened)
		require.Same(t, &into[:1][0], &opened[0], "opened into the caller's buffer")

		_, err = records.Open(nil, sealed, 6)
		require.ErrorIs(t, err, ErrSearchRecord)
		for i := range sealed {
			changed := bytes.Clone(sealed)
			changed[i] ^= 1
			_, err = records.Open(nil, changed, 5)
			require.ErrorIs(t, err, ErrSearchRecord)
			_, err = records.Open(nil, sealed[:i], 5)
			require.ErrorIs(t, err, ErrSearchRecord)
		}
		for i := range header {
			changed := bytes.Clone(header)
			changed[i] ^= 1
			other, err := root.Records(changed)
			require.NoError(t, err)
			_, err = other.Open(nil, sealed, 5)
			require.ErrorIs(t, err, ErrSearchRecord, "header byte %d", i)
		}
		elsewhere, err := root.For("another place").Records(header)
		require.NoError(t, err)
		_, err = elsewhere.Open(nil, sealed, 5)
		require.ErrorIs(t, err, ErrSearchRecord)

		for _, ordinal := range []int64{-1, 1 << 32} {
			_, err = records.Seal(nil, content, ordinal)
			require.Error(t, err)
		}
	}
}

func TestSearchCheckpointCipherOfAClosedStoreRefuses(t *testing.T) {
	var plaintext *SearchCheckpointCipher
	require.Nil(t, plaintext.For("place"))
	require.Zero(t, plaintext.RecordOverhead())
	closed := (&SearchCheckpointCipher{}).For("place")
	require.NotNil(t, closed)
	require.ErrorIs(t, closed.Seal(&bytes.Buffer{}, nil), ErrSnapshotEncryptionKeyInvalid)
	_, err := closed.Records(make([]byte, 64))
	require.ErrorIs(t, err, ErrSnapshotEncryptionKeyInvalid)
}
