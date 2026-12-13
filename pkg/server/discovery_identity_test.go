package server

import (
	"encoding/json"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDiscoveryIdentity(t *testing.T) {
	s, users := setupTestServer(t)
	router := s.buildRouter()
	token := getAuthToken(t, users, "reader")
	for _, mode := range []string{"anonymous", "invalid", "bearer", "cookie", "basic"} {
		t.Run(mode, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "http://internal.example/", nil)
			r.Header.Set("Accept", "application/json")
			switch mode {
			case "invalid":
				r.Header.Set("Authorization", "Bearer invalid")
			case "basic":
				r.SetBasicAuth("reader", "password123")
			case "bearer":
				r.Header.Set("Authorization", "Bearer "+token)
			case "cookie":
				r.AddCookie(sessionTokenCookie(r, token, 3600))
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			if mode == "invalid" {
				require.Equal(t, http.StatusUnauthorized, w.Code)
				require.NotContains(t, w.Body.String(), "internal.example")
				return
			}
			require.Equal(t, http.StatusOK, w.Code)
			var payload map[string]any
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &payload))
			require.Contains(t, payload, "neo4j_version")
			for _, key := range []string{"transaction", "bolt_direct", "bolt_routing"} {
				if mode == "anonymous" {
					require.NotContains(t, payload, key)
				} else {
					require.Contains(t, payload[key], "internal.example")
				}
			}
			require.Contains(t, w.Header().Get("Cache-Control"), "no-store")
		})
	}
}

func TestLoginConfigurationDescribesPasswordAuth(t *testing.T) {
	s, _ := setupTestServer(t)
	for _, enabled := range []bool{true, false} {
		if !enabled {
			s.auth = nil
		}
		w := httptest.NewRecorder()
		s.handleAuthConfig(w, httptest.NewRequest(http.MethodGet, "/auth/config", nil))
		require.Equal(t, http.StatusOK, w.Code)
		var cfg map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &cfg))
		require.Equal(t, enabled, cfg["securityEnabled"])
		require.Equal(t, enabled, cfg["passwordLoginEnabled"])
		require.Equal(t, false, cfg["devLoginEnabled"])
	}
}
