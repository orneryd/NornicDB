package server

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAdminRestoreRejectsBadNativeBackupAndKeepsServing(t *testing.T) {
	base := t.TempDir()
	backup := verifyH9SourceBackup(t, base, "")
	data, err := os.ReadFile(backup)
	require.NoError(t, err)
	require.Greater(t, len(data), 100)
	targetDir := filepath.Join(base, "target")
	target, err := verifyH9Open(t, targetDir, true)
	require.NoError(t, err)
	target.exec("CREATE (:PreserveOnFailedRestore {id: 1})")
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{name: "truncated", data: data[:len(data)/2]},
		{name: "malformed-length", data: []byte{255, 255, 255, 255, 255, 255, 255, 255}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badPath := filepath.Join(base, tc.name+".backup")
			require.NoError(t, os.WriteFile(badPath, tc.data, 0600))
			require.Equal(t, http.StatusInternalServerError, target.admin(http.MethodPost, "/admin/restore", map[string]any{"path": badPath}))
			require.Equal(t, int64(1), target.count("PreserveOnFailedRestore"))
		})
	}
	target.close()
	reopened, err := verifyH9Open(t, targetDir, false)
	require.NoError(t, err)
	require.Equal(t, int64(1), reopened.count("PreserveOnFailedRestore"))
}
