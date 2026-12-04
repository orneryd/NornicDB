package nornicdb

// plaintextTestConfig makes legacy fixtures' unencrypted storage choice
// explicit. Production defaults continue to require encryption for new stores.
func plaintextTestConfig() *Config {
	cfg := DefaultConfig()
	cfg.Database.EncryptionMode = "plaintext"
	return cfg
}
