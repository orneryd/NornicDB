package server

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/stretchr/testify/require"
)

// passkeyPerSourceQuota mirrors pkg/auth's per-source challenge quota. The
// public login path must stop one peer there instead of letting it reach the
// global store, so the regression pins the observable limit.
const passkeyPerSourceQuota = 128

// newPasskeyRouter builds the production router over an authenticator whose
// browser origin is configured, as the public passkey routes require.
func newPasskeyRouter(t *testing.T) http.Handler {
	t.Helper()
	server, _ := setupTestServer(t)
	system, err := server.dbManager.GetStorage("system")
	require.NoError(t, err)
	config := auth.DefaultAuthConfig()
	config.JWTSecret = []byte("synthetic-passkey-route-test-key")
	config.BcryptCost = 4
	config.WebAuthnOrigin = "http://localhost:7474"
	users, err := auth.NewAuthenticator(config, system)
	require.NoError(t, err)
	server.auth = users
	require.NoError(t, server.initializeFineGrainedRuntime(t.Context()))
	return server.buildRouter()
}

// passkeyBeginRequest issues the public login-begin request for one peer.
func passkeyBeginRequest(router http.Handler, remoteAddr string, headers map[string]string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, "/auth/passkeys/login/begin", nil)
	request.RemoteAddr = remoteAddr
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	return response
}

// passkeyChallengeID reads the challenge identifier a begin response issues.
func passkeyChallengeID(t *testing.T, response *httptest.ResponseRecorder) string {
	t.Helper()
	var document struct {
		ID      string `json:"id"`
		Options struct {
			PublicKey struct {
				Challenge string `json:"challenge"`
				RPID      string `json:"rpId"`
			} `json:"publicKey"`
		} `json:"options"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &document))
	require.NotEmpty(t, document.Options.PublicKey.Challenge)
	require.Equal(t, "localhost", document.Options.PublicKey.RPID)
	return document.ID
}

// passkeyAssertionCredential builds a well formed assertion body. It parses but
// cannot verify, which is enough to reach the account resolution the public
// finish performs before signature validation.
func passkeyAssertionCredential(t *testing.T, userHandle, credentialID []byte) json.RawMessage {
	t.Helper()
	clientData, err := json.Marshal(map[string]string{
		"type":      "webauthn.get",
		"challenge": base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
		"origin":    "http://localhost:7474",
	})
	require.NoError(t, err)
	authenticatorData := make([]byte, 37)
	authenticatorData[32] = 0x01 // user present
	encode := base64.RawURLEncoding.EncodeToString
	payload, err := json.Marshal(map[string]any{
		"id":    encode(credentialID),
		"rawId": encode(credentialID),
		"type":  "public-key",
		"response": map[string]string{
			"clientDataJSON":    encode(clientData),
			"authenticatorData": encode(authenticatorData),
			"signature":         encode([]byte("synthetic-signature")),
			"userHandle":        encode(userHandle),
		},
	})
	require.NoError(t, err)
	return payload
}

// submitPasskeyFinish submits one finished ceremony for a peer.
func submitPasskeyFinish(t *testing.T, router http.Handler, remoteAddr, id string, credential json.RawMessage) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(map[string]any{"id": id, "credential": credential})
	require.NoError(t, err)
	return submitPasskeyBody(t, router, remoteAddr, body)
}

// submitPasskeyBody submits one raw finish body for a peer.
func submitPasskeyBody(t *testing.T, router http.Handler, remoteAddr string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/auth/passkeys/login/finish", bytes.NewReader(body))
	request.RemoteAddr = remoteAddr
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	return response
}

func TestPasskeyLoginBeginChallengesAreQuotaedPerPeer(t *testing.T) {
	router := newPasskeyRouter(t)
	const peer = "203.0.113.5:41000"

	accepted := 0
	for {
		response := passkeyBeginRequest(router, peer, nil)
		if response.Code == http.StatusTooManyRequests {
			break
		}
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
		require.NotEmpty(t, passkeyChallengeID(t, response))
		accepted++
		require.Less(t, accepted, 2048, "the peer reached the global cap instead of its own quota")
	}
	// The peer occupies its own quota, not the global challenge store.
	require.Equal(t, passkeyPerSourceQuota, accepted)

	// Forwarding headers are caller controlled: they cannot widen this peer's
	// quota after it is spent ...
	spoofed := passkeyBeginRequest(router, peer, map[string]string{
		"X-Forwarded-For": "198.51.100.7",
		"X-Real-IP":       "198.51.100.7",
	})
	require.Equal(t, http.StatusTooManyRequests, spoofed.Code, spoofed.Body.String())

	// ... and they cannot spend another peer's quota either.
	other := passkeyBeginRequest(router, "198.51.100.7:41000", map[string]string{
		"X-Forwarded-For": "203.0.113.5",
		"X-Real-IP":       "203.0.113.5",
	})
	require.Equal(t, http.StatusOK, other.Code, other.Body.String())
	require.NotEmpty(t, passkeyChallengeID(t, other))

	// A second source port is the same peer address.
	samePeer := passkeyBeginRequest(router, "203.0.113.5:42000", nil)
	require.Equal(t, http.StatusTooManyRequests, samePeer.Code, samePeer.Body.String())
}

func TestPasskeyLoginFinishRejectsUnknownUserHandle(t *testing.T) {
	router := newPasskeyRouter(t)
	const peer = "203.0.113.5:41000"

	begin := passkeyBeginRequest(router, peer, nil)
	require.Equal(t, http.StatusOK, begin.Code, begin.Body.String())
	id := passkeyChallengeID(t, begin)

	finish := submitPasskeyFinish(t, router, peer, id, passkeyAssertionCredential(t, []byte("unknown-account-id"), []byte("credential-one")))
	require.Equal(t, http.StatusUnauthorized, finish.Code, finish.Body.String())

	// The rejected attempt consumed its own challenge and nothing else.
	replay := submitPasskeyFinish(t, router, peer, id, passkeyAssertionCredential(t, []byte("unknown-account-id"), []byte("credential-one")))
	require.Equal(t, http.StatusUnauthorized, replay.Code, replay.Body.String())

	// A challenge identifier the server never issued is refused without any
	// credential work.
	unissued := submitPasskeyFinish(t, router, peer, "not-a-challenge", passkeyAssertionCredential(t, []byte("unknown-account-id"), []byte("credential-one")))
	require.Equal(t, http.StatusUnauthorized, unissued.Code, unissued.Body.String())

	// A malformed envelope is still refused at the body boundary, not by the
	// account lookup.
	malformedID := passkeyChallengeID(t, beginForPeer(t, router, peer))
	malformed := submitPasskeyBody(t, router, peer, []byte(`{"id":"`+malformedID+`","credential":{"id":"`))
	require.Equal(t, http.StatusBadRequest, malformed.Code, malformed.Body.String())
}

// beginForPeer issues one begin request for a peer and requires acceptance.
func beginForPeer(t *testing.T, router http.Handler, peer string) *httptest.ResponseRecorder {
	t.Helper()
	response := passkeyBeginRequest(router, peer, nil)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	return response
}
