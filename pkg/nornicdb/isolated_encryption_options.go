package nornicdb

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
)

func isolatedEncryptionConfig(base *Config, options map[string]string) (*Config, error) {
	cfg := *base
	cfg.Database.EncryptionEnabled = true
	cfg.Database.EncryptionMode = "encrypted"
	cfg.Database.EncryptionSuite = options[multidb.OptionEncryption]
	if provider := options[multidb.OptionEncryptionProvider]; provider != "" {
		cfg.Database.EncryptionProvider = provider
	}
	if suite := options[multidb.OptionRecoverySnapshotEncryptionSuite]; suite != "" {
		cfg.Database.RecoverySnapshotEncryptionSuite = suite
	}
	if reference := options[multidb.OptionEncryptionCredentialRef]; reference != "" {
		credential, ok := base.Database.EncryptionCredentialRefs[reference]
		if !ok || credential == "" {
			return nil, fmt.Errorf("unknown external encryption credential reference: %w", storage.ErrInvalidData)
		}
		switch cfg.Database.EncryptionProvider {
		case "", "password":
			cfg.Database.EncryptionPassword = credential
		case "local":
			cfg.Database.EncryptionMasterKey = credential
		default:
			return nil, fmt.Errorf("encryption credential reference requires a password or local key provider: %w", storage.ErrInvalidData)
		}
	}
	if keyURI := options[multidb.OptionEncryptionKeyURI]; keyURI != "" {
		parsed, err := url.Parse(keyURI)
		if err != nil || len(keyURI) > 2048 || strings.TrimSpace(keyURI) != keyURI ||
			parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
			return nil, fmt.Errorf("invalid encryption key reference: %w", storage.ErrInvalidData)
		}
		cfg.Database.EncryptionKeyURI = keyURI
		switch cfg.Database.EncryptionProvider {
		case "", "password":
			return nil, fmt.Errorf("password encryption does not use a key URI: %w", storage.ErrInvalidData)
		case "local":
			// LocalProvider consumes FactoryConfig.KeyURI directly.
		case "aws-kms":
			// AWS adapter consumes KeyID, not FactoryConfig.KeyURI.
			cfg.Database.EncryptionAWSKMSKeyID = keyURI
		case "azure-keyvault":
			if parsed.Scheme != "https" || parsed.Port() != "" {
				return nil, fmt.Errorf("invalid Azure key URI: %w", storage.ErrInvalidData)
			}
			const suffix = ".vault.azure.net"
			if !strings.HasSuffix(parsed.Hostname(), suffix) {
				return nil, fmt.Errorf("invalid Azure key vault host: %w", storage.ErrInvalidData)
			}
			vault := strings.TrimSuffix(parsed.Hostname(), suffix)
			parts := strings.Split(strings.Trim(parsed.Path, "/"), "/")
			if vault == "" || len(parts) != 2 || parts[0] != "keys" || parts[1] == "" {
				return nil, fmt.Errorf("Azure key URI must identify one vault and unversioned key: %w", storage.ErrInvalidData)
			}
			cfg.Database.EncryptionAzureVaultName, cfg.Database.EncryptionAzureKeyName = vault, parts[1]
		case "gcp-cloudkms":
			parts := strings.Split(keyURI, "/")
			if len(parts) != 8 || parts[0] != "projects" || parts[2] != "locations" || parts[4] != "keyRings" || parts[6] != "cryptoKeys" {
				return nil, fmt.Errorf("invalid GCP KMS key resource: %w", storage.ErrInvalidData)
			}
			for _, i := range []int{1, 3, 5, 7} {
				if parts[i] == "" {
					return nil, fmt.Errorf("incomplete GCP KMS key resource: %w", storage.ErrInvalidData)
				}
			}
			cfg.Database.EncryptionGCPProject = parts[1]
			cfg.Database.EncryptionGCPLocation = parts[3]
			cfg.Database.EncryptionGCPKeyRing = parts[5]
			cfg.Database.EncryptionGCPKeyName = parts[7]
		default:
			return nil, fmt.Errorf("unsupported encryption provider: %w", storage.ErrInvalidData)
		}
	}
	return &cfg, nil
}

func sharedKeyReference(cfg *Config) string {
	switch cfg.Database.EncryptionProvider {
	case "aws-kms":
		return cfg.Database.EncryptionAWSKMSKeyID
	case "azure-keyvault":
		return "https://" + cfg.Database.EncryptionAzureVaultName + ".vault.azure.net/keys/" + cfg.Database.EncryptionAzureKeyName
	case "gcp-cloudkms":
		return "projects/" + cfg.Database.EncryptionGCPProject + "/locations/" + cfg.Database.EncryptionGCPLocation +
			"/keyRings/" + cfg.Database.EncryptionGCPKeyRing + "/cryptoKeys/" + cfg.Database.EncryptionGCPKeyName
	default:
		return cfg.Database.EncryptionKeyURI
	}
}
