package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/stretchr/testify/require"
	"golang.org/x/text/language"
)

func TestInitProducesLoadableConfigurationAndStartInstruction(t *testing.T) {
	for _, key := range []string{
		"NORNICDB_DATA_DIR", "NORNICDB_HTTP_PORT", "NORNICDB_BOLT_PORT",
		"NORNICDB_EMBEDDING_PROVIDER", "NORNICDB_EMBEDDING_MODEL",
		"NORNICDB_EMBEDDING_DIMENSIONS", "NORNICDB_EMBEDDING_API_URL",
		"NORNICDB_DECAY_ENABLED", "NORNICDB_AUTO_LINKS_ENABLED",
		"NORNICDB_AUTO_LINKS_SIMILARITY_THRESHOLD",
	} {
		t.Setenv(key, "")
	}
	manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
	require.NoError(t, err)
	root := newTestServerRoot(manager)
	var output bytes.Buffer
	root.SetOut(&output)
	root.SetErr(&output)
	dataDir := filepath.Join(t.TempDir(), "store's data")
	root.SetArgs([]string{"init", "--data-dir", dataDir})
	require.NoError(t, root.Execute())
	path := filepath.Join(dataDir, "nornicdb.yaml")
	require.FileExists(t, path)
	settings, err := config.LoadFromFile(path)
	require.NoError(t, err)
	require.Equal(t, dataDir, settings.Database.DataDir)
	require.Equal(t, 7474, settings.Server.HTTPPort)
	require.Equal(t, 7687, settings.Server.BoltPort)
	require.Equal(t, "bge-m3", settings.Memory.EmbeddingModel)
	require.True(t, settings.Memory.DecayEnabled)
	require.True(t, settings.Memory.AutoLinksEnabled)
	require.Contains(t, output.String(), "nornicdb serve --config")
	require.Contains(t, output.String(), path, "printed start command should name the generated file")
	require.Contains(t, output.String(), "'\\''", "printed start command should quote apostrophes in the path")

	// Values edited in the file must reach the loader, not merely match defaults.
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	edited := string(content)
	for oldValue, newValue := range map[string]string{
		"bolt_port: 7687":                       "bolt_port: 17687",
		"http_port: 7474":                       "http_port: 17474",
		"provider: local":                       "provider: openai",
		"url: http://localhost:11434":           "url: http://127.0.0.1:12345",
		"model: bge-m3":                         "model: another-model",
		"dimensions: 1024":                      "dimensions: 256",
		"auto_links_similarity_threshold: 0.82": "auto_links_similarity_threshold: 0.51",
	} {
		require.Contains(t, edited, oldValue)
		edited = strings.Replace(edited, oldValue, newValue, 1)
	}
	require.NoError(t, os.WriteFile(path, []byte(edited), 0600))
	settings, err = config.LoadFromFile(path)
	require.NoError(t, err)
	require.Equal(t, 17687, settings.Server.BoltPort)
	require.Equal(t, 17474, settings.Server.HTTPPort)
	require.Equal(t, "openai", settings.Memory.EmbeddingProvider)
	require.Equal(t, "http://127.0.0.1:12345", settings.Memory.EmbeddingAPIURL)
	require.Equal(t, "another-model", settings.Memory.EmbeddingModel)
	require.Equal(t, 256, settings.Memory.EmbeddingDimensions)
	require.Equal(t, 0.51, settings.Memory.AutoLinksSimilarityThreshold)
}
