package nornicdb

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestIsolatedKMSKeyReferenceSelectsProviderKey(t *testing.T) {
	for _, tc := range []struct {
		name, provider, reference string
		check                     func(*testing.T, *Config)
	}{
		{"AWS", "aws-kms", "arn:aws:kms:us-east-1:123456789012:key/isolated", func(t *testing.T, cfg *Config) {
			require.Equal(t, "arn:aws:kms:us-east-1:123456789012:key/isolated", cfg.Database.EncryptionAWSKMSKeyID)
		}},
		{"Azure", "azure-keyvault", "https://isolated.vault.azure.net/keys/tenant-key", func(t *testing.T, cfg *Config) {
			require.Equal(t, "isolated", cfg.Database.EncryptionAzureVaultName)
			require.Equal(t, "tenant-key", cfg.Database.EncryptionAzureKeyName)
		}},
		{"GCP", "gcp-cloudkms", "projects/tenant/locations/us/keyRings/graph/cryptoKeys/isolated", func(t *testing.T, cfg *Config) {
			require.Equal(t, "tenant", cfg.Database.EncryptionGCPProject)
			require.Equal(t, "us", cfg.Database.EncryptionGCPLocation)
			require.Equal(t, "graph", cfg.Database.EncryptionGCPKeyRing)
			require.Equal(t, "isolated", cfg.Database.EncryptionGCPKeyName)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := DefaultConfig()
			options := map[string]string{
				multidb.OptionEncryption:         multidb.EncryptionAES256,
				multidb.OptionEncryptionProvider: tc.provider,
				multidb.OptionEncryptionKeyURI:   tc.reference,
			}
			resolved, err := isolatedEncryptionConfig(base, options)
			require.NoError(t, err)
			tc.check(t, resolved)
			require.NotEqual(t, tc.reference, sharedKeyReference(base), "isolated selection must not change the root key")
		})
	}
}

func TestIsolatedKMSKeyReferenceRejectsIgnoredOrSecretURI(t *testing.T) {
	for _, tc := range []struct{ provider, reference string }{
		{"azure-keyvault", "https://vault.vault.azure.net/keys/key/version"},
		{"azure-keyvault", "https://user:password@vault.vault.azure.net/keys/key"},
		{"gcp-cloudkms", "projects/p/locations/l/keyRings/r/cryptoKeys/k/cryptoKeyVersions/1"},
		{"aws-kms", "arn:aws:kms:us-east-1:123456789012:key/k?secret=1"},
	} {
		options := map[string]string{
			multidb.OptionEncryption:         multidb.EncryptionAES256,
			multidb.OptionEncryptionProvider: tc.provider,
			multidb.OptionEncryptionKeyURI:   tc.reference,
		}
		owner := &DB{config: DefaultConfig()}
		require.ErrorIs(t, owner.validateDatabaseEncryptionOptions(options, true), storage.ErrInvalidData)
	}
}

func TestIsolatedCredentialReferenceUsesOperatorAllowlist(t *testing.T) {
	base := DefaultConfig()
	base.Database.EncryptionCredentialRefs = map[string]string{
		"tenant_password": "external-password-only-for-tenant-0001",
		"tenant_local":    "raw:example-test-key-do-not-use-0002",
	}
	password, err := isolatedEncryptionConfig(base, map[string]string{
		multidb.OptionEncryptionProvider:      "password",
		multidb.OptionEncryptionCredentialRef: "tenant_password",
	})
	require.NoError(t, err)
	require.Equal(t, base.Database.EncryptionCredentialRefs["tenant_password"], password.Database.EncryptionPassword)
	require.Empty(t, base.Database.EncryptionPassword)
	local, err := isolatedEncryptionConfig(base, map[string]string{
		multidb.OptionEncryptionProvider:      "local",
		multidb.OptionEncryptionCredentialRef: "tenant_local",
	})
	require.NoError(t, err)
	require.Equal(t, base.Database.EncryptionCredentialRefs["tenant_local"], local.Database.EncryptionMasterKey)
	require.NoError(t, (&DB{config: base}).validateDatabaseEncryptionOptions(map[string]string{
		multidb.OptionEncryption:              multidb.EncryptionAES256,
		multidb.OptionEncryptionProvider:      "local",
		multidb.OptionEncryptionCredentialRef: "tenant_local",
	}, true))
	_, err = isolatedEncryptionConfig(base, map[string]string{multidb.OptionEncryptionCredentialRef: "missing"})
	require.ErrorIs(t, err, storage.ErrInvalidData)
}

func TestSharedEncryptionOptionsNormalizeDefaultProviderAndSnapshotSuite(t *testing.T) {
	root := DefaultConfig()
	root.Database.EncryptionProvider = ""
	root.Database.RecoverySnapshotEncryptionSuite = ""
	owner := &DB{config: root, encryptionEnabled: true}
	require.NoError(t, owner.validateDatabaseEncryptionOptions(map[string]string{
		multidb.OptionEncryption:                      multidb.EncryptionAES256,
		multidb.OptionEncryptionProvider:              "password",
		multidb.OptionRecoverySnapshotEncryptionSuite: "aes-256-gcm",
	}, false))
	require.ErrorIs(t, owner.validateDatabaseEncryptionOptions(map[string]string{
		multidb.OptionEncryption:                      multidb.EncryptionAES256,
		multidb.OptionRecoverySnapshotEncryptionSuite: "xchacha20-poly1305",
	}, false), storage.ErrInvalidData)
}
