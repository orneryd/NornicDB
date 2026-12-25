package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/spf13/cobra"
)

func TestResolveBindAddress(t *testing.T) {
	t.Run("uses_cli_address_when_flag_changed", func(t *testing.T) {
		cfg := config.LoadDefaults()
		cfg.Server.BoltAddress = "0.0.0.0"
		cfg.Server.HTTPAddress = "0.0.0.0"

		cmd := &cobra.Command{Use: "test"}
		cmd.Flags().String("address", "127.0.0.1", "")
		if err := cmd.Flags().Set("address", "127.0.0.1"); err != nil {
			t.Fatalf("set address flag: %v", err)
		}

		resolved, _ := resolveBindAddresses(cmd, cfg, "127.0.0.1", false)
		if resolved != "127.0.0.1" {
			t.Fatalf("expected CLI address to win, got %q", resolved)
		}
	})

	t.Run("uses_loaded_server_address_when_config_file_sets_host", func(t *testing.T) {
		cfg := config.LoadDefaults()
		cfg.Server.BoltAddress = "127.0.0.2"
		cfg.Server.HTTPAddress = "127.0.0.2"

		cmd := &cobra.Command{Use: "test"}
		cmd.Flags().String("address", "127.0.0.1", "")

		resolved, _ := resolveBindAddresses(cmd, cfg, "127.0.0.1", true)
		if resolved != "127.0.0.2" {
			t.Fatalf("expected loaded config address, got %q", resolved)
		}
	})

	t.Run("keeps_secure_default_when_no_explicit_config_exists", func(t *testing.T) {
		cfg := config.LoadDefaults()

		cmd := &cobra.Command{Use: "test"}
		cmd.Flags().String("address", "127.0.0.1", "")

		resolved, _ := resolveBindAddresses(cmd, cfg, "127.0.0.1", false)
		if resolved != "127.0.0.1" {
			t.Fatalf("expected loopback CLI default, got %q", resolved)
		}
	})

	t.Run("falls_back_to_protocol_address_when_env_explicitly_sets_it", func(t *testing.T) {
		cfg := config.LoadDefaults()
		cfg.Server.HTTPAddress = ""
		cfg.Server.BoltAddress = "127.0.0.2"
		t.Setenv("NORNICDB_BOLT_ADDRESS", "127.0.0.2")

		cmd := &cobra.Command{Use: "test"}
		cmd.Flags().String("address", "127.0.0.1", "")

		httpAddress, boltAddress := resolveBindAddresses(cmd, cfg, "127.0.0.1", false)
		if httpAddress != "127.0.0.1" || boltAddress != "127.0.0.2" {
			t.Fatalf("expected independent HTTP and Bolt addresses, got %q and %q", httpAddress, boltAddress)
		}
	})

	t.Run("defaults_to_loopback_when_empty", func(t *testing.T) {
		cmd := &cobra.Command{Use: "test"}
		cmd.Flags().String("address", "", "")

		resolved, _ := resolveBindAddresses(cmd, nil, "", false)
		if resolved != "127.0.0.1" {
			t.Fatalf("expected loopback default, got %q", resolved)
		}
	})
}

func TestMissingConfigFileKeepsTheLoopbackAddress(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	cfg, loaded, _, err := loadServeConfig(missing)
	if err != nil {
		t.Fatal(err)
	}
	if loaded {
		t.Fatal("missing file counted as loaded")
	}
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String("address", "127.0.0.1", "")
	if got, _ := resolveBindAddresses(cmd, cfg, "127.0.0.1", loaded); got != "127.0.0.1" {
		t.Fatalf("missing config exposed default listener: %q", got)
	}
}

func TestInvalidDiscoveredConfigFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nornicdb.yaml")
	if err := os.WriteFile(path, []byte("database:\n  encryption: invalid-cipher\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := loadServeConfig(path); err == nil {
		t.Fatal("invalid discovered configuration was ignored")
	}
}

func TestLegacyEncryptionDiscoveredConfigFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nornicdb.yaml")
	if err := os.WriteFile(path, []byte("encryption:\n  enabled: true\n  password: secret-sentinel\n"), 0600); err != nil {
		t.Fatal(err)
	}
	_, loaded, _, err := loadServeConfig(path)
	if err == nil || !strings.Contains(err.Error(), "database.encryption") {
		t.Fatalf("legacy encryption request did not fail with migration guidance: %v", err)
	}
	if loaded || strings.Contains(err.Error(), "secret-sentinel") {
		t.Fatalf("legacy encryption request was accepted or exposed its secret: loaded=%t err=%v", loaded, err)
	}
}

func TestAddressOfTheEnvironmentWithAFile(t *testing.T) {
	t.Setenv("NORNICDB_ADDRESS", "127.0.0.1")
	cfg := config.LoadDefaults()
	cfg.Server.HTTPAddress = "0.0.0.0"
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String("address", "127.0.0.1", "")
	if got, _ := resolveBindAddresses(cmd, cfg, "127.0.0.1", true); got != "127.0.0.1" {
		t.Fatalf("environment loopback was ignored: %q", got)
	}
}

func TestBoltAddressVariableDoesNotOpenHTTP(t *testing.T) {
	t.Setenv("NORNICDB_BOLT_ADDRESS", "127.0.0.1")
	cfg := config.LoadDefaults()
	cfg.Server.BoltAddress = "127.0.0.1"
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String("address", "127.0.0.1", "")
	if got, _ := resolveBindAddresses(cmd, cfg, "127.0.0.1", false); got != "127.0.0.1" {
		t.Fatalf("Bolt-only variable exposed HTTP: %q", got)
	}
}

func TestConfigFileWithoutHostBind(t *testing.T) {
	for name, contents := range map[string]string{
		"empty":             "",
		"comment":           "# no bind address\n",
		"logging":           "logging:\n  level: info\n",
		"explicit_loopback": "server:\n  host: 127.0.0.1\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.LoadFromFile(path)
			if err != nil {
				t.Fatal(err)
			}
			cmd := &cobra.Command{Use: "serve"}
			cmd.Flags().String("address", "127.0.0.1", "")
			if got, _ := resolveBindAddresses(cmd, cfg, "127.0.0.1", true); got != "127.0.0.1" {
				t.Fatalf("unconfigured file changed secure bind to %q", got)
			}
			cfg.Server.HTTPAddress, cfg.Server.BoltAddress = resolveBindAddresses(cmd, cfg, "127.0.0.1", true)
			if err := config.ValidateSecurityConfiguration(cfg); err != nil {
				t.Fatalf("ordinary config file prevents secure startup: %v", err)
			}
		})
	}
}

func TestConfigFileExplicitWildcardBind(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("server:\n  host: 0.0.0.0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadFromFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cmd := &cobra.Command{Use: "serve"}
	cmd.Flags().String("address", "127.0.0.1", "")
	if got, _ := resolveBindAddresses(cmd, cfg, "127.0.0.1", true); got != "0.0.0.0" {
		t.Fatalf("explicit bind changed to %q", got)
	}
}
