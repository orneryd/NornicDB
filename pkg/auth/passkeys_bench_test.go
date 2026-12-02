package auth

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-webauthn/webauthn/webauthn"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// passkeyBenchmarkAccounts is the named user-handle lookup workload: 10,000
// stored accounts, every second one holding an enrolled credential.
const passkeyBenchmarkAccounts = 10000

// passkeyBenchmarkDirectory publishes that workload through the canonical
// user-record writer, so the benchmarks measure the production directory and
// its derived index rather than a test stub. It returns the authenticator and
// the user handle of an account that holds a credential.
func passkeyBenchmarkDirectory(b *testing.B) (*Authenticator, string) {
	b.Helper()
	config := AuthConfig{
		SecurityEnabled: true,
		JWTSecret:       []byte("benchmark-secret-at-least-32-bytes!"),
		WebAuthnOrigin:  "http://localhost:7474",
	}
	memoryStorage := fixtureowner.Own(b, fixtureowner.Track(b, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	authenticator, err := NewAuthenticator(config, memoryStorage)
	if err != nil {
		b.Fatalf("NewAuthenticator() error = %v", err)
	}
	now := time.Now()
	users := make(map[string]*User, passkeyBenchmarkAccounts)
	for i := 0; i < passkeyBenchmarkAccounts; i++ {
		username := fmt.Sprintf("account-%05d", i)
		user := &User{
			ID:        fmt.Sprintf("account-id-%05d", i),
			Username:  username,
			Email:     username + "@localhost",
			Roles:     []Role{RoleViewer},
			Metadata:  map[string]string{},
			CreatedAt: now,
			UpdatedAt: now,
		}
		if i%2 == 0 {
			user.passkeys = []storedPasskey{{Credential: webauthn.Credential{ID: []byte(username + "-credential")}, CreatedAt: now}}
		}
		users[username] = user
	}
	authenticator.mu.Lock()
	authenticator.replaceStoredUsers(users)
	authenticator.mu.Unlock()
	// The workload's last account with an enrolled credential.
	return authenticator, users[fmt.Sprintf("account-%05d", passkeyBenchmarkAccounts-2)].ID
}

// legacyPasskeyDirectoryScan is the implementation FinishPasskeyLogin used
// before the index existed: one comparison per stored account, so it is the
// before-measurement on the same workload.
func legacyPasskeyDirectoryScan(a *Authenticator, userHandle string) (string, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	for name, user := range a.users {
		if user.ID == userHandle {
			return name, true
		}
	}
	return "", false
}

// BenchmarkPasskeyUserHandleLookup reports the account lookup an
// unauthenticated login finish performs before signature validation. The
// workload is the 10,000-account directory built by
// passkeyBenchmarkDirectory.
func BenchmarkPasskeyUserHandleLookup(b *testing.B) {
	authenticator, handle := passkeyBenchmarkDirectory(b)
	if username, ok := authenticator.passkeyUsername(handle); !ok || username != fmt.Sprintf("account-%05d", passkeyBenchmarkAccounts-2) {
		b.Fatalf("index did not resolve the benchmark handle: %q %v", username, ok)
	}

	b.Run("index", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok := authenticator.passkeyUsername(handle); !ok {
				b.Fatal("index missed a stored account")
			}
		}
	})

	b.Run("index_after_directory_replacement", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			// A reload rebases a loaded index; simulate the worst case where the
			// index has to be built from scratch.
			authenticator.mu.Lock()
			authenticator.passkeyUsers.clear()
			authenticator.mu.Unlock()
			if _, ok := authenticator.passkeyUsername(handle); !ok {
				b.Fatal("index missed a stored account")
			}
		}
	})

	b.Run("legacy_directory_scan", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok := legacyPasskeyDirectoryScan(authenticator, handle); !ok {
				b.Fatal("scan missed a stored account")
			}
		}
	})
}

// BenchmarkPasskeyLoginFinishUnknownHandle measures the public unauthenticated
// finish path for a handle no account owns: begin a discoverable challenge, then
// submit an assertion that parses but cannot verify. This is the request an
// attacker can issue freely.
func BenchmarkPasskeyLoginFinishUnknownHandle(b *testing.B) {
	authenticator, _ := passkeyBenchmarkDirectory(b)
	credential := passkeyAssertionCredential(b, []byte("unknown-account-id"), []byte("credential-one"))
	const peer = "203.0.113.5:41000"
	ctx := context.Background()
	if _, _, err := authenticator.BeginPasskeyLoginForPeer(peer); err != nil {
		b.Fatalf("BeginPasskeyLoginForPeer() error = %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id, _, err := authenticator.BeginPasskeyLoginForPeer(peer)
		if err != nil {
			b.Fatalf("BeginPasskeyLoginForPeer() error = %v", err)
		}
		if _, err := authenticator.FinishPasskeyLogin(ctx, id, credential, "", ""); !errors.Is(err, ErrInvalidPasskey) {
			b.Fatalf("FinishPasskeyLogin() error = %v", err)
		}
	}
}
