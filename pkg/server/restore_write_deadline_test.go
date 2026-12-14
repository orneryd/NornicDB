package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type restoreDeadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlines  []time.Time
	atResponse int
}

func (w *restoreDeadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	w.deadlines = append(w.deadlines, deadline)
	return nil
}

func (w *restoreDeadlineRecorder) WriteHeader(code int) {
	w.atResponse = len(w.deadlines)
	w.ResponseRecorder.WriteHeader(code)
}

func TestRestoreResponseWriteDeadline(t *testing.T) {
	base := t.TempDir()
	backup := verifyH9SourceBackup(t, base, "")
	target, err := verifyH9Open(t, filepath.Join(base, "target"), true)
	require.NoError(t, err)
	router := target.srv.buildRouter()
	token := getAuthToken(t, target.auth, "admin")
	call := func(path string, code int) *restoreDeadlineRecorder {
		data, err := json.Marshal(map[string]string{"path": path})
		require.NoError(t, err)
		req := httptest.NewRequest(http.MethodPost, "/admin/restore", bytes.NewReader(data))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		w := &restoreDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
		router.ServeHTTP(w, req)
		require.Equal(t, code, w.Code, w.Body.String())
		return w
	}
	require.Empty(t, call("", http.StatusBadRequest).deadlines)
	for _, tc := range []struct {
		path string
		code int
	}{{backup + ".missing", http.StatusInternalServerError}, {backup, http.StatusOK}} {
		start := time.Now()
		w := call(tc.path, tc.code)
		require.Len(t, w.deadlines, 2)
		require.True(t, w.deadlines[0].IsZero())
		require.GreaterOrEqual(t, w.deadlines[1].Sub(start), target.srv.config.WriteTimeout)
		require.Equal(t, 2, w.atResponse, "reinstate the write limit before the first response byte")
	}
	require.EqualValues(t, 50, target.count("FR"))
}
