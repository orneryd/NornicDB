package server

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/stretchr/testify/require"
)

func TestFineGrainedAccountSecurityEntitlements(t *testing.T) {
	ctx := t.Context()
	server, _ := setupTestServer(t)
	system, err := server.dbManager.GetStorage("system")
	require.NoError(t, err)
	config := auth.DefaultAuthConfig()
	config.JWTSecret = []byte("synthetic-auth-entitlement-test-key")
	config.WebAuthnOrigin = "http://localhost:7474"
	users, err := auth.NewAuthenticator(config, system)
	require.NoError(t, err)
	server.auth = users
	require.NoError(t, server.initializeFineGrainedRuntime(ctx))
	router := server.buildRouter()
	admin := getAuthToken(t, users, "admin")
	reader := getAuthToken(t, users, "reader")

	request := func(method, path, token string, body any) *httptest.ResponseRecorder {
		t.Helper()
		var payload []byte
		if body != nil {
			var err error
			payload, err = json.Marshal(body)
			require.NoError(t, err)
		}
		req := httptest.NewRequest(method, path, bytes.NewReader(payload))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		return response
	}
	ok := func(method, path, token string, body any, status int) *httptest.ResponseRecorder {
		t.Helper()
		response := request(method, path, token, body)
		require.Equal(t, status, response.Code, response.Body.String())
		return response
	}

	read := ok("GET", "/auth/fgac/catalog", admin, nil, http.StatusOK)
	var document fineGrainedCatalogResponse
	require.NoError(t, json.Unmarshal(read.Body.Bytes(), &document))
	for _, id := range []string{"dbms.user.jwt.read", "dbms.user.jwt.set", "dbms.user.jwt.rotate", "dbms.user.revocation.read"} {
		require.Contains(t, document.Actions, auth.FineGrainedAction{ID: id, ResourceKind: auth.FineGrainedDBMS, Property: true})
	}
	for _, id := range []string{
		"dbms.user.self.jwt.read", "dbms.user.self.jwt.set", "dbms.user.self.jwt.rotate", "dbms.user.self.revocation.read",
		"dbms.user.self.passkeys.read", "dbms.user.self.passkeys.manage",
	} {
		require.Contains(t, document.Actions, auth.FineGrainedAction{ID: id, ResourceKind: auth.FineGrainedDBMS})
	}

	me := ok("GET", "/auth/me", reader, nil, http.StatusOK)
	require.Contains(t, me.Body.String(), "jwt_key_id")
	ok("GET", "/auth/passkeys", reader, nil, http.StatusOK)
	ok("POST", "/auth/passkeys/register/begin", reader, map[string]string{"password": "password123"}, http.StatusOK)
	receiptToken := getAuthToken(t, users, "reader")
	first := ok("POST", "/auth/logout", receiptToken, nil, http.StatusOK)
	require.Contains(t, first.Body.String(), "receipt")
	repeated := ok("POST", "/auth/logout", receiptToken, nil, http.StatusOK)
	require.JSONEq(t, first.Body.String(), repeated.Body.String())

	for _, rule := range []auth.FineGrainedEntitlement{
		{ID: "general-user-alter", Action: "dbms.user.alter", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS}},
		{ID: "general-user-create", Action: "dbms.user.create", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS}},
		{ID: "set-issuer-key", Action: "dbms.user.jwt.set", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS, Properties: []string{"issuer"}}},
		{ID: "read-issuer-key", Action: "dbms.user.jwt.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS, Properties: []string{"issuer"}}},
		{ID: "rotate-worker-only", Action: "dbms.user.jwt.rotate", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS, Properties: []string{"worker"}}},
		{ID: "hide-my-jwt", Action: "dbms.user.self.jwt.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS}, Deny: true},
		{ID: "deny-my-key-replacement", Action: "dbms.user.self.jwt.set", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS}, Deny: true},
		{ID: "hide-my-receipt", Action: "dbms.user.self.revocation.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS}, Deny: true},
		{ID: "hide-my-passkeys", Action: "dbms.user.self.passkeys.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS}, Deny: true},
		{ID: "deny-my-passkey-edit", Action: "dbms.user.self.passkeys.manage", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS}, Deny: true},
	} {
		document.Catalog.Definitions = append(document.Catalog.Definitions, rule)
		document.Catalog.Assignments["viewer"] = append(document.Catalog.Assignments["viewer"], rule.ID)
	}
	ok("PUT", "/auth/fgac/catalog", admin, map[string]any{"catalog": document.Catalog, "revision": document.Revision}, http.StatusNoContent)
	me = ok("GET", "/auth/me", reader, nil, http.StatusOK)
	require.NotContains(t, me.Body.String(), "jwt_key_id")
	require.NotContains(t, me.Body.String(), "passkeys_enabled")
	ok("GET", "/auth/passkeys", reader, nil, http.StatusForbidden)
	ok("POST", "/auth/passkeys/register/begin", reader, map[string]string{"password": "password123"}, http.StatusForbidden)
	ok("POST", "/auth/passkeys/register/finish", reader, nil, http.StatusForbidden)
	ok("DELETE", "/auth/passkeys", reader, nil, http.StatusForbidden)

	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	publicKey := base64.RawURLEncoding.EncodeToString(pub)
	ok("POST", "/auth/users", reader, map[string]string{"username": "worker", "password": "password123", "jwt_public_key": publicKey}, http.StatusForbidden)
	issuer := ok("POST", "/auth/users", reader, map[string]string{"username": "issuer", "password": "password123", "jwt_public_key": publicKey}, http.StatusCreated)
	require.Contains(t, issuer.Body.String(), "jwt_key_id")
	require.NotContains(t, issuer.Body.String(), "jwt_public_key")
	require.NotContains(t, issuer.Body.String(), "revoked_tokens")
	created := ok("POST", "/auth/users", reader, map[string]string{"username": "worker", "password": "password123"}, http.StatusCreated)
	require.NotContains(t, created.Body.String(), "jwt_key_id")
	ok("POST", "/auth/users/admin/token/rotate", reader, nil, http.StatusForbidden)
	ok("POST", "/auth/users/worker/token/rotate", reader, map[string]string{"jwt_public_key": publicKey}, http.StatusForbidden)
	worker := getAuthToken(t, users, "worker")
	rotated := ok("POST", "/auth/users/worker/token/rotate", reader, nil, http.StatusOK)
	require.NotContains(t, rotated.Body.String(), "jwt_key_id")
	require.NotContains(t, rotated.Body.String(), "receipt")
	ok("GET", "/auth/me", worker, nil, http.StatusUnauthorized)
	ok("GET", "/auth/me", admin, nil, http.StatusOK)

	ok("POST", "/auth/token/rotate", reader, map[string]string{"jwt_public_key": publicKey, "password": "password123"}, http.StatusForbidden)
	loggedOut := ok("POST", "/auth/logout", reader, nil, http.StatusOK)
	require.NotContains(t, loggedOut.Body.String(), "receipt")
	ok("GET", "/auth/me", reader, nil, http.StatusUnauthorized)
}
