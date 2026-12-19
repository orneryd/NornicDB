package server

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestProductionHTTPSecuritySettingsReachRequestMiddleware(t *testing.T) {
	process := config.LoadFromEnv()
	process.Server.Environment = "production"
	process.Server.AllowHTTP = false
	s, _ := setupTestServerWithConfig(t, func(serverConfig *Config) {
		serverConfig.ProcessConfig = process
		serverConfig.TrustedProxies = []string{"127.0.0.1/32"}
	})
	handler := s.wrapWithMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	for _, test := range []struct {
		name   string
		url    string
		secure bool
		want   int
	}{
		{"plaintext request", "http://example.test/health", false, http.StatusForbidden},
		{"localhost callback", "https://example.test/health?callback=https://localhost/hook", true, http.StatusBadRequest},
		{"plain HTTP callback", "https://example.test/health?callback=http://example.com/hook", true, http.StatusBadRequest},
		{"secure public callback", "https://example.test/health?callback=https://example.com/hook", true, http.StatusNoContent},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, test.url, nil)
			if test.secure {
				request.TLS = &tls.ConnectionState{}
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			require.Equal(t, test.want, response.Code, response.Body.String())
		})
	}
	trusted := httptest.NewRequest(http.MethodGet, "http://example.test/health", nil)
	trusted.RemoteAddr = "127.0.0.1:48000"
	trusted.Header.Set("X-Forwarded-Proto", "https")
	trustedResponse := httptest.NewRecorder()
	handler.ServeHTTP(trustedResponse, trusted)
	require.Equal(t, http.StatusNoContent, trustedResponse.Code)

	untrusted := httptest.NewRequest(http.MethodGet, "http://example.test/health", nil)
	untrusted.RemoteAddr = "192.0.2.10:48000"
	untrusted.Header.Set("X-Forwarded-Proto", "https")
	untrustedResponse := httptest.NewRecorder()
	handler.ServeHTTP(untrustedResponse, untrusted)
	require.Equal(t, http.StatusForbidden, untrustedResponse.Code)
}
