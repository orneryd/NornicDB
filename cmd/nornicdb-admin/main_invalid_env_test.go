package main

import (
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func TestAdminInvalidEnvironmentReturnsConfigurationError(t *testing.T) {
	t.Setenv("NORNICDB_TRANSACTION_TIMEOUT", "not-a-duration")
	t.Setenv("NORNICDB_CONFIG", "")
	t.Setenv("HOME", t.TempDir())
	t.Chdir(t.TempDir())
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String("config", "", "")
	defer func() {
		if recovered := recover(); recovered != nil {
			t.Errorf("invalid environment caused a panic: %v", recovered)
		}
	}()
	_, err := adminStorageConfig(cmd)
	if err == nil || !strings.Contains(err.Error(), "NORNICDB_TRANSACTION_TIMEOUT") {
		t.Fatalf("expected a named configuration error, got %v", err)
	}
}

func TestAdminCommandReportsInvalidEnvironmentWithoutPanic(t *testing.T) {
	t.Setenv("NORNICDB_TRANSACTION_TIMEOUT", "not-a-duration")
	t.Setenv("NORNICDB_CONFIG", "")
	t.Setenv("HOME", t.TempDir())
	t.Chdir(t.TempDir())
	manager, err := newCommandLocalizer()
	if err != nil {
		t.Fatal(err)
	}
	root := newTestAdminRoot(manager)
	root.SetArgs([]string{"database", "restore", "missing.backup"})
	defer func() {
		if recovered := recover(); recovered != nil {
			t.Errorf("admin command panicked: %v", recovered)
		}
	}()
	err = root.ExecuteContext(t.Context())
	if err == nil || !strings.Contains(err.Error(), "NORNICDB_TRANSACTION_TIMEOUT") {
		t.Fatalf("expected a named startup error, got %v", err)
	}
}
