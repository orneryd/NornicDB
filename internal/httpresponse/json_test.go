package httpresponse

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWriteJSONEncodingFailureIsVisible(t *testing.T) {
	invalid := time.Date(12000, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, write := range []struct {
		name string
		fn   func(http.ResponseWriter, int, any)
	}{
		{"ordinary", WriteJSON},
		{"property", WritePropertyJSON},
	} {
		t.Run(write.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			write.fn(response, http.StatusOK, map[string]any{"date": invalid})
			require.Equal(t, http.StatusInternalServerError, response.Code)
			require.Equal(t, "application/json", response.Header().Get("Content-Type"))
			require.JSONEq(t, `{"error":"failed to encode JSON response"}`, response.Body.String())
			require.NotContains(t, response.Body.String(), "12000")
		})
	}
}

func TestWriteJSONPreservesSuccessfulStatusAndFraming(t *testing.T) {
	response := httptest.NewRecorder()
	WriteJSON(response, http.StatusCreated, map[string]any{"ok": true})
	require.Equal(t, http.StatusCreated, response.Code)
	require.Equal(t, "application/json", response.Header().Get("Content-Type"))
	require.Equal(t, `{"ok":true}`+"\n", response.Body.String())
	require.True(t, strings.HasSuffix(response.Body.String(), "\n"))
}
