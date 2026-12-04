package nornicdb_test

import "github.com/orneryd/nornicdb/pkg/nornicdb"

func plaintextTestConfig() *nornicdb.Config {
	cfg := nornicdb.DefaultConfig()
	cfg.Database.EncryptionMode = "plaintext"
	return cfg
}
