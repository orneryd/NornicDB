package main

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/localization"
	"golang.org/x/text/language"
)

func TestServeCommandReportsInvalidEnvironmentWithoutPanic(t *testing.T) {
	t.Setenv("NORNICDB_TRANSACTION_TIMEOUT", "not-a-duration")
	manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
	if err != nil {
		t.Fatal(err)
	}
	root := newTestServerRoot(manager)
	root.SetArgs([]string{"serve", "--config=" + filepath.Join(t.TempDir(), "missing.yaml")})
	defer func() {
		if recovered := recover(); recovered != nil {
			t.Errorf("serve command panicked: %v", recovered)
		}
	}()
	err = root.ExecuteContext(t.Context())
	if err == nil || !strings.Contains(err.Error(), "NORNICDB_TRANSACTION_TIMEOUT") {
		t.Fatalf("expected a named startup error, got %v", err)
	}
}

func TestServeInvalidEnvironmentReturnsConfigurationError(t *testing.T) {
	t.Setenv("NORNICDB_TRANSACTION_TIMEOUT", "not-a-duration")
	for _, path := range []string{"", filepath.Join(t.TempDir(), "missing.yaml")} {
		t.Run(path, func(t *testing.T) {
			defer func() {
				if recovered := recover(); recovered != nil {
					t.Errorf("invalid environment caused a panic: %v", recovered)
				}
			}()
			_, _, _, err := loadServeConfig(path)
			if err == nil || !strings.Contains(err.Error(), "NORNICDB_TRANSACTION_TIMEOUT") {
				t.Fatalf("expected a named configuration error, got %v", err)
			}
		})
	}
}
