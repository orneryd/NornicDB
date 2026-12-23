package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/stretchr/testify/require"
	"golang.org/x/text/language"
)

func TestRuntimeMemoryLimitOutputNamesTheDetectedCeiling(t *testing.T) {
	const gib = int64(1) << 30
	manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name       string
		limit      int64
		resolution config.RuntimeLimitResolution
		contains   string
		excludes   string
	}{
		{"physical auto", 16 * gib / 100 * config.RuntimeLimitCgroupPercent, config.RuntimeLimitResolution{PhysicalLimit: 16 * gib, Ceiling: 16 * gib, Derived: true}, "Memory limit:", "container limit"},
		{"physical clamp", 16 * gib / 100 * config.RuntimeLimitCgroupPercent, config.RuntimeLimitResolution{PhysicalLimit: 16 * gib, Ceiling: 16 * gib, Clamped: true, Configured: 20 * gib}, "detected memory ceiling", "container's memory limit"},
		{"cgroup auto", 6 * gib / 100 * config.RuntimeLimitCgroupPercent, config.RuntimeLimitResolution{CgroupLimit: 6 * gib, PhysicalLimit: 16 * gib, Ceiling: 6 * gib, Derived: true}, "container limit", "detected memory ceiling"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := newTestServerRoot(manager)
			var out bytes.Buffer
			cmd.SetOut(&out)
			printRuntimeMemoryLimit(cmd, config.MemoryConfig{RuntimeLimit: tc.limit}, tc.resolution)
			require.Contains(t, out.String(), tc.contains)
			require.NotContains(t, out.String(), tc.excludes)
		})
	}
}

func TestServeStopsBeforeOpeningStoreWhenCgroupLimitCannotBeRead(t *testing.T) {
	manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
	require.NoError(t, err)
	root := newTestServerRoot(manager)
	serve, _, err := root.Find([]string{"serve"})
	require.NoError(t, err)
	serve.SetContext(root.Context())
	configPath := filepath.Join(t.TempDir(), "nornicdb.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("{}\n"), 0o600))
	require.NoError(t, root.PersistentFlags().Set("config", configPath))
	dbDir := filepath.Join(t.TempDir(), "db")
	require.NoError(t, serve.Flags().Set("data-dir", dbDir))
	require.NoError(t, serve.Flags().Set("no-auth", "true"))
	sentinel := errors.New("active cgroup memory.max is unreadable")
	err = runServeWithMemoryResolver(serve, nil, func(*config.MemoryConfig) (config.RuntimeLimitResolution, error) {
		return config.RuntimeLimitResolution{}, sentinel
	})
	require.ErrorIs(t, err, sentinel)
	require.ErrorContains(t, err, "resolve server memory limit")
	require.NoDirExists(t, dbDir)
}
