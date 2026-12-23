package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTopLevelEncryptionIntentFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
	}{
		{"legacy enabled and password", "encryption:\n  enabled: true\n  password: secret-sentinel\n"},
		{"legacy disabled", "encryption:\n  enabled: false\n"},
		{"password only", "encryption:\n  password: secret-sentinel\n"},
		{"scalar", "encryption: aes-256\n"},
		{"sequence", "encryption: [aes-256]\n"},
		{"empty map", "encryption: {}\n"},
		{"null", "encryption: null\n"},
		{"quoted key", "'encryption':\n  enabled: true\n"},
		{"spaced key", "' encryption ':\n  enabled: true\n"},
		{"case variant", "Encryption:\n  enabled: true\n"},
		{"merged legacy block", "legacy: &legacy\n  encryption:\n    enabled: true\n<<: *legacy\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "nornicdb.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0600))
			_, err := LoadFromFile(path)
			require.ErrorContains(t, err, "unsupported top-level encryption")
			require.ErrorContains(t, err, "database.encryption")
			require.NotContains(t, err.Error(), "secret-sentinel")
		})
	}
}
