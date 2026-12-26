package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cfg "github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/heimdall"
	"github.com/orneryd/nornicdb/plugins/heimdall/saga"
	"github.com/stretchr/testify/require"
)

func TestNativeSagaServerStartup(t *testing.T) {
	model := os.Getenv("SAGA_MODEL")
	if model == "" {
		t.Skip("set SAGA_MODEL for native provider startup")
	}
	heimdall.ResetSubsystemManagerForTests()
	t.Cleanup(heimdall.ResetSubsystemManagerForTests)
	options := map[string]any{"Directory": model, "Vulkan": os.Getenv("SAGA_VULKAN") == "1", "Metal": os.Getenv("SAGA_METAL") == "1", "ReadingDatabase": "nornic"}
	if os.Getenv("SAGA_VULKAN_BETA_FP16") == "1" {
		options["VulkanBetaFP16"] = true
	}
	if weights := os.Getenv("SAGA_SIDECARS"); weights != "" {
		options["ELRWeights"] = filepath.Join(weights, "elr.bin")
		options["HybridWeights"] = filepath.Join(weights, "hybrid.bin")
		options["Loops"] = 2
	}
	path := filepath.Join(t.TempDir(), "saga.json")
	raw, err := json.Marshal(options)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	t.Setenv("NORNICDB_HEIMDALL_SAGA_CONFIG", path)
	s, auth := setupTestServerWithConfig(t, func(c *Config) {
		c.PluginsDir = ""
		c.Features = &cfg.FeatureFlagsConfig{HeimdallEnabled: true, HeimdallProvider: "saga",
			HeimdallModel: model, HeimdallContextSize: 2048, HeimdallMaxTokens: 8}
	})
	require.Eventually(t, func() bool { return s.getHeimdallHandler() != nil }, 30*time.Second, 10*time.Millisecond)
	p, ok := heimdall.GetSubsystemManager().GetPlugin("saga")
	require.True(t, ok)
	native, ok := p.(*saga.Plugin)
	require.True(t, ok)
	require.Equal(t, model, native.ModelPath())
	plan, err := native.Plan(t.Context(), "What state is Velmora in right now?")
	require.NoError(t, err)
	require.Equal(t, "now", plan)
	text, err := native.Generate(t.Context(), "Monday, Tuesday, Wednesday,", heimdall.GenerateParams{MaxTokens: 4})
	require.NoError(t, err)
	t.Logf("live native provider generated %q", text)
	_, err = s.db.GetCypherExecutor().Execute(t.Context(), "CREATE (:Reading {name:'Velmora', value:'violet'})", nil)
	require.NoError(t, err)
	server := httptest.NewServer(s.buildRouter())
	defer server.Close()
	stateQuestion := []byte(`{"messages":[{"role":"user","content":"What state is Velmora in right now?"}],"stream":false}`)
	token := getAuthToken(t, auth, "admin")
	post := func(body []byte, bearer string, code int) []byte {
		req, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/api/bifrost/chat/completions", bytes.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		res, err := server.Client().Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, code, res.StatusCode, string(data))
		return data
	}
	answer := func(body []byte) string {
		data := post(body, token, http.StatusOK)
		var reply struct {
			Choices []struct{ Message struct{ Content string } }
		}
		require.NoError(t, json.Unmarshal(data, &reply))
		require.Len(t, reply.Choices, 1, string(data))
		return strings.TrimSuffix(reply.Choices[0].Message.Content, "\n")
	}
	post(stateQuestion, "", http.StatusUnauthorized)
	require.Equal(t, "violet", answer(stateQuestion))
	_, err = s.db.GetCypherExecutor().Execute(t.Context(), "MATCH (n:Reading {name:'Velmora'}) SET n.value='amber'", nil)
	require.NoError(t, err)
	require.Equal(t, "amber", answer(stateQuestion))
	ordinary := []byte(`{"messages":[{"role":"user","content":"Monday, Tuesday, Wednesday,"}],"stream":false}`)
	require.NotEmpty(t, strings.TrimSpace(answer(ordinary)))
}
