package server

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/stretchr/testify/require"
)

// startOAuthPeople configures an identity provider with several people; the
// authorization code of a sign-in names the person.
func startOAuthPeople(t *testing.T, people map[string]string) string {
	t.Helper()
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/oauth2/v1/token" {
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "token-of-" + r.FormValue("code"), "token_type": "Bearer", "expires_in": 3600})
			return
		}
		_, _ = w.Write([]byte(people[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer token-of-")]))
	}))
	t.Cleanup(provider.Close)
	for key, value := range map[string]string{
		"NORNICDB_AUTH_PROVIDER": "oauth", "NORNICDB_OAUTH_ISSUER": provider.URL, "NORNICDB_OAUTH_CLIENT_ID": "accounts-test",
		"NORNICDB_OAUTH_CLIENT_SECRET": "provider-client-secret", "NORNICDB_OAUTH_CALLBACK_URL": "http://127.0.0.1:7474/auth/oauth/callback",
		"NORNICDB_FGAC_REQUIRE_LOCAL_USER": "false",
	} {
		t.Setenv(key, value)
	}
	return provider.URL
}

// Four people of an identity provider sign in: two under the names of native
// accounts, two under one new name. Nobody gets an account that is not linked
// to them; the answer and one log line say so, and an administrator links the
// account with what that line names.
func TestOAuthSignInOpensOnlyTheLinkedAccount(t *testing.T) {
	issuer := startOAuthPeople(t, map[string]string{
		"1": `{"sub":"idp-1","preferred_username":"admin","email":"one@example.invalid","roles":[]}`,
		"2": `{"sub":"idp-2","preferred_username":"alice","email":"two@example.invalid","roles":["viewer"]}`,
		"3": `{"sub":"idp-3","preferred_username":"carol","email":"three@example.invalid","roles":[]}`,
		"4": `{"sub":"idp-4","preferred_username":"carol","email":"four@example.invalid","roles":["admin"]}`,
	})
	var logged synchronizedLogBuffer
	server, users := setupTestServerWithConfig(t, func(config *Config) { config.Logger = slog.New(slog.NewJSONHandler(&logged, nil)) })
	router := server.buildRouter()
	_, err := users.CreateUser(t.Context(), "alice", "password123", []auth.Role{auth.RoleEditor})
	require.NoError(t, err)
	admin := "Bearer " + getAuthToken(t, users, "admin")

	type account struct {
		Username     string            `json:"username"`
		Roles        []string          `json:"roles"`
		OAuthSubject string            `json:"oauth_subject"`
		Metadata     map[string]string `json:"metadata"`
	}
	refused := func(code, username string) {
		t.Helper()
		before := len(logged.Bytes())
		callback := oauthCallback(t, router, code)
		require.Equal(t, http.StatusForbidden, callback.Code, callback.Body.String())
		require.Contains(t, callback.Body.String(), "'"+username+"' belongs to an account of this server that is not linked to your sign-in")
		require.Empty(t, oauthSessionCookie(callback))
		lines := strings.Split(strings.TrimSpace(string(logged.Bytes()[before:])), "\n")
		var warnings []map[string]any
		for _, line := range lines {
			var entry map[string]any
			require.NoError(t, json.Unmarshal([]byte(line), &entry))
			if entry["level"] == "WARN" {
				warnings = append(warnings, entry)
			}
		}
		require.Len(t, warnings, 1, "one line for a refused sign-in")
		require.Equal(t, "server.oauth.account_not_linked", warnings[0]["event_id"])
		require.Equal(t, username, warnings[0]["username"])
		require.Equal(t, issuer, warnings[0]["issuer"])
		require.Equal(t, "idp-"+code, warnings[0]["oauth_subject"])
		require.NotContains(t, strings.Join(lines, "\n"), "example.invalid")
	}
	signedIn := func(code string) account {
		t.Helper()
		callback := oauthCallback(t, router, code)
		require.Equal(t, http.StatusFound, callback.Code, callback.Body.String())
		return decodeBody[account](t, server, http.MethodGet, "/auth/me", nil, "Bearer "+oauthSessionCookie(callback), http.StatusOK)
	}
	link := func(username string, body map[string]any, status int) {
		t.Helper()
		response := makeRequest(t, server, http.MethodPut, "/auth/users/"+username, body, admin)
		require.Equal(t, status, response.Code, response.Body.String())
	}

	refused("1", "admin")
	refused("2", "alice")
	require.Equal(t, "carol", signedIn("3").Username)
	refused("4", "carol")

	listed := map[string]account{}
	for _, user := range decodeBody[[]account](t, server, http.MethodGet, "/auth/users", nil, admin, http.StatusOK) {
		listed[user.Username] = user
	}
	require.Equal(t, "idp-3", listed["carol"].OAuthSubject)
	for _, native := range []string{"admin", "alice"} {
		require.Empty(t, listed[native].OAuthSubject)
		require.Empty(t, listed[native].Metadata, "no sign-in touched the native account")
	}
	require.Equal(t, http.StatusOK, makeRequest(t, server, http.MethodGet, "/auth/me", nil, admin).Code)

	// The administrator knows that person 2 and the native alice are one.
	link("alice", map[string]any{"oauth_subject": "idp-3"}, http.StatusBadRequest)
	link("alice", map[string]any{"oauth_subject": "idp-2", "roles": []string{"viewer"}}, http.StatusOK)
	shown := decodeBody[account](t, server, http.MethodGet, "/auth/users/alice", nil, admin, http.StatusOK)
	require.Equal(t, "idp-2", shown.OAuthSubject)
	alice := signedIn("2")
	require.Equal(t, "alice", alice.Username)
	require.Equal(t, []string{"viewer"}, alice.Roles)

	link("alice", map[string]any{"oauth_subject": ""}, http.StatusOK)
	refused("2", "alice")
	shown = decodeBody[account](t, server, http.MethodGet, "/auth/users/alice", nil, admin, http.StatusOK)
	require.Empty(t, shown.OAuthSubject)
	require.Empty(t, shown.Metadata)
}

// Under fine-grained access control linking an account needs the privilege of
// SET AUTH besides those of the request's other parts.
func TestOAuthLinkNeedsTheSetAuthPrivilege(t *testing.T) {
	startOAuthPeople(t, nil)
	server, users := setupTestServer(t)
	require.NoError(t, server.initializeFineGrainedRuntime(t.Context()))
	admin, reader := "Bearer "+getAuthToken(t, users, "admin"), "Bearer "+getAuthToken(t, users, "reader")
	grant := func(actions ...string) {
		t.Helper()
		document := decodeBody[fineGrainedCatalogResponse](t, server, http.MethodGet, "/auth/fgac/catalog", nil, admin, http.StatusOK)
		for _, action := range actions {
			rule := auth.FineGrainedEntitlement{ID: "test-" + action, Action: action, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS}}
			document.Catalog.Definitions = append(document.Catalog.Definitions, rule)
			document.Catalog.Assignments["viewer"] = append(document.Catalog.Assignments["viewer"], rule.ID)
		}
		response := makeRequest(t, server, http.MethodPut, "/auth/fgac/catalog", map[string]any{"catalog": document.Catalog, "revision": document.Revision}, admin)
		require.Equal(t, http.StatusNoContent, response.Code, response.Body.String())
	}
	link := func() int {
		return makeRequest(t, server, http.MethodPut, "/auth/users/reader", map[string]any{"oauth_subject": "idp-1"}, reader).Code
	}
	require.Equal(t, http.StatusForbidden, link())
	grant("dbms.user.alter", "dbms.role.assign", "dbms.role.remove")
	require.Equal(t, http.StatusForbidden, link())
	subject, err := users.OAuthSubject(t.Context(), "reader")
	require.NoError(t, err)
	require.Empty(t, subject)
	grant("dbms.user.auth.set")
	require.Equal(t, http.StatusOK, link())
}
