package nornicdb

// plaintextTestConfig makes legacy fixtures' unencrypted storage choice
// explicit even when a test supplies additional configuration.
func plaintextTestConfig() *Config {
	cfg := DefaultConfig()
	cfg.Database.EncryptionMode = "plaintext"
	return cfg
}
