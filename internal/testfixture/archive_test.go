package testfixture

import (
	"archive/zip"
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExtractZipMemberErrors(t *testing.T) {
	const child = "NORNIC_TEST_CORRUPT_ZIP"
	if path := os.Getenv(child); path != "" {
		ExtractZip(t, path, "fixture/")
		return
	}
	var buf bytes.Buffer
	writer := zip.NewWriter(&buf)
	member, err := writer.Create("fixture/dir/message")
	require.NoError(t, err)
	_, err = member.Write([]byte("hello"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	path := filepath.Join(t.TempDir(), "fixture.zip")
	require.NoError(t, os.WriteFile(path, buf.Bytes(), 0600))
	got, err := os.ReadFile(filepath.Join(ExtractZip(t, path, "fixture/"), "dir", "message"))
	require.NoError(t, err)
	require.Equal(t, "hello", string(got))

	// A reserved deflate block type fails both Read and Close on this member.
	archive, err := zip.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	offset, err := archive.File[0].DataOffset()
	require.NoError(t, err)
	buf.Bytes()[offset] |= 6
	require.NoError(t, os.WriteFile(path, buf.Bytes(), 0600))
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestExtractZipMemberErrors$", "-test.count=1")
	cmd.Env = append(os.Environ(), child+"="+path)
	out, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(out), "flate: corrupt input")
	require.Contains(t, string(out), "close fixture/dir/message: flate: corrupt input")
}
