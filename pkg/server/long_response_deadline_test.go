package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLongResponseRoutesResetWriteBudgetAtResponse(t *testing.T) {
	s, authenticator := setupTestServer(t)
	s.config.WriteTimeout = 25 * time.Millisecond
	token := "Bearer " + getAuthToken(t, authenticator, "admin")
	for _, tc := range []struct {
		name, path, body string
		status           int
	}{
		{"backup", "/admin/backup", `{"path":"` + filepath.Join(t.TempDir(), "backup.nornic") + `"}`, http.StatusOK},
		{"transaction", "/db/nornic/tx/commit", `{"statements":[{"statement":"RETURN 1"}]}`, http.StatusOK},
		{"query-api", "/db/nornic/query/v2", `{"statement":"RETURN 1"}`, http.StatusAccepted},
		{"query-api-transaction", "/db/nornic/query/v2/tx", `{"statement":"RETURN 1"}`, http.StatusAccepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			request.Header.Set("Authorization", token)
			request.Header.Set("Content-Type", "application/json")
			writer := &restoreDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
			started := time.Now()
			s.buildRouter().ServeHTTP(writer, request)
			require.Equal(t, tc.status, writer.Code, writer.Body.String())
			require.Len(t, writer.deadlines, 2, "long work must get a fresh response budget")
			require.True(t, writer.deadlines[0].IsZero())
			require.GreaterOrEqual(t, writer.deadlines[1].Sub(started), s.config.WriteTimeout)
			require.Equal(t, 2, writer.atResponse, "restore the deadline before response bytes")
		})
	}
}

func TestTransactionResponseOutlivesServerWriteTimeout(t *testing.T) {
	s, _ := setupTestServer(t)
	s.config.WriteTimeout = 100 * time.Millisecond
	handler := s.requestTimeoutMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(300 * time.Millisecond)
		_, _ = w.Write([]byte("done"))
	}))
	for _, secure := range []bool{false, true} {
		name := "http1"
		if secure {
			name = "http2"
		}
		t.Run(name, func(t *testing.T) {
			network := httptest.NewUnstartedServer(handler)
			network.Config.WriteTimeout = s.config.WriteTimeout
			network.EnableHTTP2 = secure
			if secure {
				network.StartTLS()
			} else {
				network.Start()
			}
			t.Cleanup(network.Close)
			client := network.Client()
			client.Timeout = 3 * time.Second
			response, err := client.Post(network.URL+"/db/nornic/tx/commit", "application/json", strings.NewReader(`{"statements":[]}`))
			require.NoError(t, err, "handler completion must not be cut off by the earlier write deadline")
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.StatusCode)
			require.Equal(t, "done", string(body))
			if secure {
				require.Equal(t, 2, response.ProtoMajor)
			}
		})
	}
}
