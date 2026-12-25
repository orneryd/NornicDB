package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/pkg/auth"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// account is what the user administration shows of one account.
type account struct {
	Username string             `json:"username"`
	Roles    []string           `json:"roles"`
	Links    []auth.AccountLink `json:"links"`
	Metadata map[string]string  `json:"metadata"`
}

// startOAuthPeople configures an identity provider with several people; the
// authorization code of a sign-in names the person.
func startOAuthPeople(t *testing.T, people map[string]string) string {
	t.Helper()
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A provider knows only the access tokens it has issued itself.
		issued := "@http://" + r.Host
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/oauth2/v1/token" {
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "token-of-" + r.FormValue("code") + issued, "token_type": "Bearer", "expires_in": 3600})
			return
		}
		person, own := strings.CutSuffix(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer token-of-"), issued)
		if !own {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(people[person]))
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
	require.Equal(t, []auth.AccountLink{{Provider: issuer, Subject: "idp-3"}}, listed["carol"].Links)
	for _, native := range []string{"admin", "alice"} {
		require.Empty(t, listed[native].Links)
		require.Empty(t, listed[native].Metadata, "no sign-in touched the native account")
	}
	require.Equal(t, http.StatusOK, makeRequest(t, server, http.MethodGet, "/auth/me", nil, admin).Code)

	// The administrator knows that person 2 and the native alice are one.
	link("alice", map[string]any{"oauth_subject": "idp-3"}, http.StatusBadRequest)
	link("alice", map[string]any{"oauth_subject": "idp-2", "roles": []string{"viewer"}}, http.StatusOK)
	shown := decodeBody[account](t, server, http.MethodGet, "/auth/users/alice", nil, admin, http.StatusOK)
	require.Equal(t, []auth.AccountLink{{Provider: issuer, Subject: "idp-2"}}, shown.Links)
	alice := signedIn("2")
	require.Equal(t, "alice", alice.Username)
	require.Equal(t, []string{"viewer"}, alice.Roles)

	link("alice", map[string]any{"oauth_subject": ""}, http.StatusOK)
	refused("2", "alice")
	shown = decodeBody[account](t, server, http.MethodGet, "/auth/users/alice", nil, admin, http.StatusOK)
	require.Empty(t, shown.Links)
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
	links, err := users.AccountLinks(t.Context(), "reader")
	require.NoError(t, err)
	require.Empty(t, links)
	grant("dbms.user.auth.set")
	require.Equal(t, http.StatusOK, link())
}

// accountOwners is a server on which people of a provider sign in to the
// account carol, and an administrator changes whose it is.
type accountOwners struct {
	*databaseRoutes
	fineGrained bool
	issuer      string
	admin       string
}

func (o *accountOwners) signIn(t *testing.T, code string) string {
	t.Helper()
	callback := oauthCallback(t, o.server.buildRouter(), code)
	require.Equal(t, http.StatusFound, callback.Code, callback.Body.String())
	return oauthSessionCookie(callback)
}

// run executes administration statements on the system database.
func (o *accountOwners) run(statements ...string) func(*testing.T) {
	return func(t *testing.T) {
		t.Helper()
		for _, statement := range statements {
			statement = strings.ReplaceAll(statement, "$issuer", o.issuer)
			response := makeRequest(t, o.server, http.MethodPost, "/db/system/tx/commit", map[string]any{"statements": []map[string]any{{"statement": statement}}}, o.admin)
			require.Contains(t, response.Body.String(), `"errors":[]`, "%s: %s", statement, response.Body.String())
		}
	}
}

func (o *accountOwners) request(t *testing.T, method, username string, body map[string]any) {
	t.Helper()
	response := makeRequest(t, o.server, method, "/auth/users/"+username, body, o.admin)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
}

func (o *accountOwners) link(t *testing.T, subject string) {
	t.Helper()
	o.request(t, http.MethodPut, "carol", map[string]any{"oauth_subject": subject})
}

// accepts presents the token on every way in and reports who takes it.
func (o *accountOwners) accepts(t *testing.T, token string) map[string]bool {
	t.Helper()
	ways := map[string]bool{}
	router := o.server.buildRouter()
	for way, set := range map[string]func(*http.Request){
		"HTTP":   func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+token) },
		"cookie": func(r *http.Request) { r.AddCookie(&http.Cookie{Name: "nornicdb_token", Value: token}) },
	} {
		request, response := httptest.NewRequest(http.MethodGet, "/auth/me", nil), httptest.NewRecorder()
		set(request)
		router.ServeHTTP(response, request)
		if ways[way] = response.Code == http.StatusOK; !ways[way] {
			require.Equal(t, http.StatusUnauthorized, response.Code, response.Body.String())
		}
	}
	_, err := o.boltRows(t, token, "nornic", "RETURN 1")
	if ways["Bolt"] = err == nil; err != nil {
		require.ErrorContains(t, err, "Unauthorized")
	}
	_, err = qpb.NewCollectionsClient(o.grpc).List(metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+token)), &qpb.ListCollectionsRequest{})
	if ways["gRPC"] = err == nil; err != nil {
		require.Equal(t, codes.Unauthenticated, status.Code(err), "%v", err)
	}
	return ways
}

var everyWayIn = map[string]bool{"HTTP": true, "cookie": true, "Bolt": true, "gRPC": true}

// openBoltSession keeps one Bolt connection open and reports whether it still
// runs statements.
func (o *accountOwners) openBoltSession(t *testing.T, token string) func() error {
	t.Helper()
	driver, err := neo4j.NewDriverWithContext(o.bolt, neo4j.BearerAuth(token), func(c *neo4j.Config) { c.MaxTransactionRetryTime = time.Millisecond })
	require.NoError(t, err)
	t.Cleanup(func() { _ = driver.Close(context.Background()) })
	session := driver.NewSession(t.Context(), neo4j.SessionConfig{DatabaseName: "nornic"})
	t.Cleanup(func() { _ = session.Close(context.Background()) })
	return func() error {
		result, err := session.Run(t.Context(), "RETURN 1", nil)
		if err == nil {
			_, err = result.Consume(t.Context())
		}
		return err
	}
}

// A token belongs to the person who signed in. Every event that changes who an
// account belongs to ends the tokens from before for good: on every way in,
// with the API tokens made in those sessions and the Bolt connections open at
// that moment, whoever signs in afterwards, and after a restart.
func TestNoTokenOutlivesAChangeOfTheAccountsOwner(t *testing.T) {
	person := func(subject string) string {
		return `{"sub":"` + subject + `","preferred_username":"carol","roles":["viewer"]}`
	}
	people := map[string]string{"1": person("idp-1"), "2": person("idp-2")}
	linkedByStatement := func(t *testing.T, o *accountOwners) {
		o.run("CREATE USER carol SET AUTH 'oidc-work' { SET ID 'idp-1' }", "GRANT ROLE viewer TO carol")(t)
	}
	for _, event := range []struct {
		name        string
		fineGrained bool
		strict      bool // NORNICDB_FGAC_REQUIRE_LOCAL_USER
		prepare     func(*testing.T, *accountOwners)
		before      func(*testing.T, *accountOwners) string // the token from before; a sign-in of person 1 without it
		change      func(*testing.T, *accountOwners)
		next        string // who signs in to the account afterwards
		// The account stays that of the provider's name. What changes who it
		// belongs to is the next sign-in, by a person of the other issuer.
		atSignIn bool
	}{
		{name: "link given to another person by request", next: "2",
			change: func(t *testing.T, o *accountOwners) { o.link(t, "idp-2") }},
		{name: "link given to another person and back", next: "1",
			change: func(t *testing.T, o *accountOwners) { o.link(t, "idp-2"); o.link(t, "idp-1") }},
		{name: "link removed, then set for another person", next: "2",
			change: func(t *testing.T, o *accountOwners) { o.link(t, ""); o.link(t, "idp-2") }},
		{name: "link set on a native account", next: "2",
			prepare: func(t *testing.T, o *accountOwners) {
				_, err := o.users.CreateUser(t.Context(), "carol", "password123", []auth.Role{auth.RoleViewer})
				require.NoError(t, err)
			},
			before: func(t *testing.T, o *accountOwners) string { return getAuthToken(t, o.users, "carol") },
			change: func(t *testing.T, o *accountOwners) { o.link(t, "idp-2") }},
		{name: "password login into an account taken over before accounts were linked", next: "2",
			prepare: func(t *testing.T, o *accountOwners) {
				_, err := o.users.CreateUser(t.Context(), "carol", "password123", []auth.Role{auth.RoleViewer})
				require.NoError(t, err)
			},
			before: func(t *testing.T, o *accountOwners) string {
				// What an earlier version left: the marks of person 1 and no link.
				token := getAuthToken(t, o.users, "carol")
				require.NoError(t, o.users.UpdateUser(t.Context(), "carol", "", map[string]string{
					"auth_method": "oauth", "oauth_access_token": "token-of-1@" + o.issuer, "oauth_token_expiry": time.Now().Add(time.Hour).Format(time.RFC3339),
				}))
				return token
			},
			change: func(t *testing.T, o *accountOwners) {
				require.Equal(t, everyWayIn, o.accepts(t, getAuthToken(t, o.users, "carol")), "the owner's login")
				o.link(t, "idp-2")
			}},
		{name: "account deleted and created again by the next person", next: "2",
			change: func(t *testing.T, o *accountOwners) { o.request(t, http.MethodDelete, "carol", nil) }},
		{name: "account deleted and created again by the same person", next: "1",
			change: func(t *testing.T, o *accountOwners) { o.request(t, http.MethodDelete, "carol", nil) }},

		{name: "SET AUTH for another person", fineGrained: true, next: "2", prepare: linkedByStatement,
			change: func(t *testing.T, o *accountOwners) {
				o.run("ALTER USER carol SET AUTH 'oidc-work' { SET ID 'idp-2' }")(t)
			}},
		{name: "SET AUTH for another person and back", fineGrained: true, next: "1", prepare: linkedByStatement,
			change: func(t *testing.T, o *accountOwners) {
				o.run("ALTER USER carol SET AUTH 'oidc-work' { SET ID 'idp-2' }", "ALTER USER carol SET AUTH 'oidc-work' { SET ID 'idp-1' }")(t)
			}},
		{name: "SET AUTH beside the link of the first sign-in", fineGrained: true, next: "2",
			change: func(t *testing.T, o *accountOwners) {
				o.run("ALTER USER carol SET AUTH 'oidc-work' { SET ID 'idp-2' }")(t)
			}},
		{name: "REMOVE AUTH of the first sign-in", fineGrained: true, next: "2",
			change: func(t *testing.T, o *accountOwners) {
				o.run("ALTER USER carol REMOVE AUTH '$issuer'", "ALTER USER carol SET AUTH 'oidc-work' { SET ID 'idp-2' }")(t)
			}},
		{name: "REMOVE ALL AUTH", fineGrained: true, next: "2",
			change: func(t *testing.T, o *accountOwners) {
				o.run("ALTER USER carol REMOVE ALL AUTH SET AUTH 'oidc-work' { SET ID 'idp-2' }")(t)
			}},
		{name: "REMOVE AUTH 'native'", fineGrained: true, next: "1",
			prepare: func(t *testing.T, o *accountOwners) {
				o.run("CREATE USER carol SET PASSWORD 'password123' CHANGE NOT REQUIRED SET AUTH 'oidc-work' { SET ID 'idp-1' }", "GRANT ROLE viewer TO carol")(t)
			},
			before: func(t *testing.T, o *accountOwners) string { return getAuthToken(t, o.users, "carol") },
			change: func(t *testing.T, o *accountOwners) { o.run("ALTER USER carol REMOVE AUTH 'native'")(t) }},
		{name: "request under fine-grained access control", fineGrained: true, next: "2",
			change: func(t *testing.T, o *accountOwners) { o.link(t, "idp-2") }},
		{name: "account renamed and named back", fineGrained: true, next: "1",
			change: func(t *testing.T, o *accountOwners) {
				o.run("RENAME USER carol TO other", "RENAME USER other TO carol")(t)
			}},
		{name: "account renamed, its name given to a new account", fineGrained: true, next: "2",
			change: func(t *testing.T, o *accountOwners) { o.run("RENAME USER carol TO other")(t) }},
		{name: "account dropped and created again for another person", fineGrained: true, next: "2", prepare: linkedByStatement,
			change: func(t *testing.T, o *accountOwners) {
				o.run("DROP USER carol", "CREATE USER carol SET AUTH 'oidc-work' { SET ID 'idp-2' }", "GRANT ROLE viewer TO carol")(t)
			}},
		{name: "the provider's name means another issuer", fineGrained: true, next: "1", atSignIn: true, prepare: linkedByStatement,
			change: func(t *testing.T, _ *accountOwners) { startOAuthPeople(t, people) }},
		{name: "SET AUTH for another person, local users only", fineGrained: true, strict: true, next: "2", prepare: linkedByStatement,
			change: func(t *testing.T, o *accountOwners) {
				o.run("ALTER USER carol SET AUTH 'oidc-work' { SET ID 'idp-2' }")(t)
			}},
		{name: "SET AUTH for another person and back, local users only", fineGrained: true, strict: true, next: "1", prepare: linkedByStatement,
			change: func(t *testing.T, o *accountOwners) {
				o.run("ALTER USER carol SET AUTH 'oidc-work' { SET ID 'idp-2' }", "ALTER USER carol SET AUTH 'oidc-work' { SET ID 'idp-1' }")(t)
			}},
		{name: "the provider's name means another issuer, local users only", fineGrained: true, strict: true, next: "1", atSignIn: true, prepare: linkedByStatement,
			change: func(t *testing.T, _ *accountOwners) { startOAuthPeople(t, people); requireLocalUsers(t) }},
	} {
		t.Run(event.name, func(t *testing.T) {
			issuer := startOAuthPeople(t, people)
			t.Setenv("NORNICDB_FGAC_OIDC_PROVIDER", "oidc-work")
			if event.strict {
				requireLocalUsers(t)
			}
			server, users := setupTestServer(t)
			if event.fineGrained {
				require.NoError(t, server.initializeFineGrainedRuntime(t.Context()))
			}
			o := &accountOwners{databaseRoutes: startDatabaseRoutes(t, server, users), fineGrained: event.fineGrained, issuer: issuer, admin: basicAuthorization("admin")}
			if event.prepare != nil {
				event.prepare(t, o)
			}
			var token string
			before := map[string]string{}
			if event.before != nil {
				token = event.before(t, o)
			} else {
				token = o.signIn(t, "1")
				response := makeRequest(t, server, http.MethodPost, "/auth/api-token", map[string]any{"subject": "tool", "expires_in": "never"}, "Bearer "+token)
				require.Equal(t, http.StatusOK, response.Code, response.Body.String())
				var made struct {
					Token string `json:"token"`
				}
				require.NoError(t, json.Unmarshal(response.Body.Bytes(), &made))
				before["API token"] = made.Token
				require.Equal(t, everyWayIn, o.accepts(t, made.Token))
				require.Equal(t, everyWayIn, o.accepts(t, token))
			}
			before["session"] = token
			var open func() error
			if event.before == nil {
				open = o.openBoltSession(t, token)
				require.NoError(t, open())
			}

			ended := func(when string) {
				t.Helper()
				for kind, token := range before {
					for way, accepted := range o.accepts(t, token) {
						require.False(t, accepted, "%s: %s accepts the %s from before", when, way, kind)
					}
				}
			}
			goesOn := func(when string) {
				t.Helper()
				if open != nil {
					require.Error(t, open(), "%s: a Bolt connection from before goes on", when)
				}
			}
			event.change(t, o)
			if !event.atSignIn {
				goesOn("after the change")
				ended("after the change")
			}
			next := o.signIn(t, event.next)
			goesOn("after the next sign-in")
			require.Equal(t, everyWayIn, o.accepts(t, next), "the next sign-in")
			ended("after the next sign-in")

			// A restart: everything is read from the store again.
			config := auth.DefaultAuthConfig()
			config.JWTSecret = []byte("test-secret-key-for-testing-only-32b")
			reopened, err := auth.NewAuthenticator(config, mustSystemStorage(t, server))
			require.NoError(t, err)
			auth.NewOAuthManager(reopened)
			if event.fineGrained {
				runtime := auth.NewFineGrainedRuntime(auth.NewRoleStore(mustSystemStorage(t, server)), fineGrainedCatalogActions(), nil, nil)
				runtime.SetSecurityDirectory(reopened, auth.RoleMutationStores{Users: reopened})
			}
			_, err = reopened.ValidateToken(next)
			require.NoError(t, err)
			for kind, token := range before {
				_, err = reopened.ValidateToken(token)
				require.Error(t, err, "a restarted server accepts the %s from before", kind)
			}
		})
	}
}

// A request that links or unlinks an account is refused as a whole while a link
// that SET AUTH wrote opens the account too: the person of that link would still
// get in. The answer names the statement that removes it, and the account shows
// every link.
func TestLinkRequestIsRefusedWhileANamedLinkOpensTheAccount(t *testing.T) {
	issuer := startOAuthPeople(t, map[string]string{
		"1": `{"sub":"idp-1","preferred_username":"one"}`, "2": `{"sub":"idp-2","preferred_username":"two"}`,
	})
	t.Setenv("NORNICDB_FGAC_OIDC_PROVIDER", "oidc-work")
	server, users := setupTestServer(t)
	require.NoError(t, server.initializeFineGrainedRuntime(t.Context()))
	o := &accountOwners{databaseRoutes: startDatabaseRoutes(t, server, users), issuer: issuer, admin: basicAuthorization("admin")}
	o.run("CREATE USER carol SET PASSWORD 'password123' CHANGE NOT REQUIRED SET AUTH 'oidc-work' { SET ID 'idp-1' }", "GRANT ROLE viewer TO carol")(t)
	first := o.signIn(t, "1")
	show := func() account {
		t.Helper()
		one := decodeBody[account](t, server, http.MethodGet, "/auth/users/carol", nil, o.admin, http.StatusOK)
		for _, listed := range decodeBody[[]account](t, server, http.MethodGet, "/auth/users", nil, o.admin, http.StatusOK) {
			if listed.Username == "carol" {
				require.Equal(t, one, listed)
			}
		}
		return one
	}
	before := show()
	require.Equal(t, []auth.AccountLink{{Provider: "oidc-work", Subject: "idp-1"}}, before.Links)

	const remove = "ALTER USER `carol` REMOVE AUTH 'oidc-work'"
	for _, body := range []map[string]any{
		{"oauth_subject": ""}, {"oauth_subject": "idp-2"}, {"oauth_subject": "idp-2", "roles": []string{"admin"}, "disabled": true},
	} {
		response := makeRequest(t, server, http.MethodPut, "/auth/users/carol", body, o.admin)
		require.Equal(t, http.StatusConflict, response.Code, response.Body.String())
		var answer struct {
			Message string `json:"message"`
		}
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &answer))
		require.Contains(t, answer.Message, "'oidc-work'")
		require.Contains(t, answer.Message, remove)
		require.Equal(t, before, show())
		require.Equal(t, everyWayIn, o.accepts(t, first), "nothing was changed")
	}

	o.run(remove)(t)
	o.link(t, "idp-2")
	require.Equal(t, []auth.AccountLink{{Provider: issuer, Subject: "idp-2"}}, show().Links)
	for way, accepted := range o.accepts(t, first) {
		require.False(t, accepted, way)
	}
	require.Equal(t, everyWayIn, o.accepts(t, o.signIn(t, "2")))
	require.Equal(t, "one", decodeBody[account](t, server, http.MethodGet, "/auth/me", nil, "Bearer "+o.signIn(t, "1"), http.StatusOK).Username)
	// SET AUTH adds a link beside the other one, and both are shown.
	o.run("ALTER USER carol SET AUTH 'oidc-work' { SET ID 'idp-3' }")(t)
	require.ElementsMatch(t, []auth.AccountLink{{Provider: issuer, Subject: "idp-2"}, {Provider: "oidc-work", Subject: "idp-3"}}, show().Links)
}

func requireLocalUsers(t *testing.T) { t.Setenv("NORNICDB_FGAC_REQUIRE_LOCAL_USER", "true") }
