package server

import (
	"bytes"
	"context"
	"crypto/rand"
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
	h "github.com/orneryd/nornicdb/pkg/heimdall"
	watcher "github.com/orneryd/nornicdb/plugins/heimdall"
	"github.com/orneryd/nornicdb/plugins/heimdall/saga"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type sagaProblemProvider struct{ *saga.Plugin }

func (p *sagaProblemProvider) GenerateWithTools(ctx context.Context, msg []h.ToolRoundMessage, _ []h.MCPTool, _ h.GenerateParams) (string, []h.ParsedToolCall, error) {
	if len(msg) == 0 || msg[len(msg)-1].Role != "user" {
		return "", nil, io.ErrUnexpectedEOF
	}
	limit := 24
	if os.Getenv("SAGA_LONG") == "1" {
		limit = 128
	}
	text, e := p.CompleteProblem(ctx, msg[len(msg)-1].Content, limit)
	if text == "" {
		text = "[empty]"
	}
	return text, nil, e
}

func TestSagaBifrostLive(t *testing.T) {
	dir := os.Getenv("SAGA_MODEL")
	if dir == "" || os.Getenv("SAGA_BIFROST") != "1" {
		t.Skip("set SAGA_MODEL and SAGA_BIFROST=1")
	}
	h.ResetSubsystemManagerForTests()
	t.Cleanup(h.ResetSubsystemManagerForTests)
	clarify := os.Getenv("SAGA_CLARIFY")
	p, err := saga.New(t.Context(), saga.Options{Directory: dir, ProblemExperts: os.Getenv("SAGA_EXPERTS"), Vulkan: os.Getenv("SAGA_VULKAN") == "1", Metal: os.Getenv("SAGA_METAL") == "1", ReadingDatabase: "nornic", ConsultHead: filepath.Join(dir, "consult.npz"), ClarifyHead: clarify, ReasonNorms: os.Getenv("SAGA_REASON"), PlanDirectory: os.Getenv("SAGA_PLAN") == "1"})
	require.NoError(t, err)
	t.Cleanup(func() { p.Shutdown() })
	problems := os.Getenv("SAGA_PROBLEMS")
	h.RegisterHeimdallProvider("saga-test", func(h.Config) (h.Generator, error) {
		if problems != "" {
			return &sagaProblemProvider{p}, nil
		}
		return p, nil
	})
	s, a := setupTestServerWithConfig(t, func(c *Config) {
		c.PluginsDir = ""
		c.Features = &cfg.FeatureFlagsConfig{HeimdallEnabled: true, HeimdallProvider: "saga-test", HeimdallModel: "saga", HeimdallContextSize: 8192, HeimdallMaxTokens: 128}
	})
	require.Eventually(t, func() bool { return s.getHeimdallHandler() != nil }, 10*time.Second, 10*time.Millisecond)
	require.NoError(t, h.GetSubsystemManager().RegisterStartedPlugin(t.Context(), p, "", true))
	require.NoError(t, h.GetSubsystemManager().RegisterStartedPlugin(t.Context(), &watcher.WatcherPlugin{}, "", true))
	server := httptest.NewServer(s.buildRouter())
	defer server.Close()
	token := getAuthToken(t, a, "admin")
	post := func(path string, body any, auth bool) []byte {
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		req, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/api/bifrost/"+path, bytes.NewReader(raw))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		if auth {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := server.Client().Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		if auth {
			require.Equal(t, 200, resp.StatusCode, string(data))
		} else {
			require.Equal(t, 401, resp.StatusCode)
		}
		return data
	}
	question := "What state is Velmora in right now?"
	chat := func(q, conv string, auth bool) string {
		start := time.Now()
		data := post("chat/completions", map[string]any{"conversation_id": conv, "message_id": rand.Text(), "messages": []map[string]string{{"role": "user", "content": q}}, "stream": false}, auth)
		if !auth {
			return ""
		}
		var response struct {
			Choices []struct{ Message struct{ Content string } }
		}
		require.NoError(t, json.Unmarshal(data, &response), string(data))
		require.Len(t, response.Choices, 1, string(data))
		t.Log(q, response.Choices[0].Message.Content, time.Since(start))
		return strings.TrimSuffix(response.Choices[0].Message.Content, "\n")
	}
	if problems != "" {
		chat(question, "", false)
		in, e := os.Open(problems + "/examples.jsonl")
		require.NoError(t, e)
		defer in.Close()
		name := "original"
		if os.Getenv("SAGA_REASON") != "" {
			name = "adapted"
		}
		if os.Getenv("SAGA_LONG") == "1" {
			switch os.Getenv("SAGA_VARIANT") {
			case "base", "gains", "ternary", "limited", "projection", "replay", "strong", "moe", "metalmoe":
				name = os.Getenv("SAGA_VARIANT")
			default:
				t.Fatal("missing long-form variant")
			}
		}
		out, e := os.Create(problems + "/" + name + ".jsonl")
		require.NoError(t, e)
		defer out.Close()
		dec, enc := json.NewDecoder(in), json.NewEncoder(out)
		n := 0
		for {
			var r struct{ Split, Task, Prompt string }
			if e := dec.Decode(&r); e == io.EOF {
				break
			} else {
				require.NoError(t, e)
			}
			if r.Split != "validation" {
				continue
			}
			answer := chat(r.Prompt, "", true)
			row := map[string]string{"prompt": r.Prompt, "answer": answer, "task": r.Task}
			if os.Getenv("SAGA_EXPERTS") != "" {
				row["route"], e = p.ProblemExpert(t.Context(), r.Prompt)
				require.NoError(t, e)
			}
			require.NoError(t, enc.Encode(row))
			n++
		}
		require.Equal(t, 168, n)
		return
	}
	update := func(query string) string {
		val := "state-" + rand.Text()[:8]
		_, err := s.db.GetCypherExecutor().Execute(t.Context(), query, map[string]any{"v": val})
		require.NoError(t, err)
		return val
	}
	if os.Getenv("SAGA_EXPERTS") != "" {
		_, e := p.CompleteProblem(t.Context(), "Differentiate: 6 x + 1\nAnswer:", 8)
		require.NoError(t, e)
	}
	first := update("CREATE (:Reading {name:'Velmora', value:$v})")
	chat(question, "", false)
	require.Equal(t, first, chat(question, "", true))
	post("workspace", map[string]string{"database": "saga-chats"}, true)
	raw := post("conversations", map[string]string{"database": "nornic", "title": "SAGA live test"}, true)
	var conv struct{ ID string }
	require.NoError(t, json.Unmarshal(raw, &conv))
	require.NotEmpty(t, conv.ID, string(raw))
	require.Equal(t, first, chat(question, conv.ID, true))
	next := update("MATCH (n:Reading {name:'Velmora'}) SET n.value=$v")
	require.NotEqual(t, first, next)
	require.Equal(t, next, chat("Recheck it.", conv.ID, true))
	boss, site, other := "M"+rand.Text()[:9], "O"+rand.Text()[:9], "B"+rand.Text()[:9]
	insert := func(subject, field, value string) {
		_, err := s.db.GetCypherExecutor().Execute(t.Context(), "CREATE (:DirectoryFact {subject:$s, field:$f, value:$v})", map[string]any{"s": subject, "f": field, "v": value})
		require.NoError(t, err)
	}
	insert("Aster", "manager", boss)
	insert("Dune", "manager", boss)
	insert("Aster", "office", "South")
	insert("Dune", "office", "West")
	insert(boss, "office", site)
	insert(boss, "manager", other)
	insert("Frost", "manager", other)
	insert("Frost", "office", "West")
	insert("Conflicting", "office", "East")
	insert("Conflicting", "office", "West")
	for _, pair := range [][2]string{
		{`Tell me who "Aster" reports to.`, boss},
		{`Tell me where "Dune" is based.`, "West"},
		{`Who does "Aster"'s supervisor report to?`, other},
		{`Do "Aster" and "Dune" share an office?`, "no"},
		{`Are "Aster" and "Dune" under one manager?`, "yes"},
		{`Which office does "Absent"'s boss work in?`, "I could not verify that from the directory."},
		{`Do not look up "Aster"'s boss.`, "I could not verify that from the directory."},
		{`What office is "Conflicting" based in?`, "I could not verify that from the directory."},
		{`Can you find the office for "Frost"'s manager?`, "I could not verify that from the directory."},
		{`Do "Frost" and "Dune" have a shared office?`, "yes"},
		{`Are "Frost" and "Dune" managed by the same person?`, "no"},
		{`Find where the manager of "Dune" works.`, site},
		{`Who is above "Dune"'s manager?`, other},
		{`What is the name of "Frost"'s boss?`, other},
	} {
		assert.Equal(t, pair[1], chat("Directory: "+pair[0], "", true))
	}
	require.Equal(t, site, chat(`Directory: Which office does "Aster"'s boss work in?`, conv.ID, true))
	changed := "N" + rand.Text()[:9]
	_, err = s.db.GetCypherExecutor().Execute(t.Context(), "MATCH (n:DirectoryFact {subject:$s, field:'office'}) SET n.value=$v", map[string]any{"s": boss, "v": changed})
	require.NoError(t, err)
	require.Equal(t, changed, chat("Recheck it.", conv.ID, true))
	if os.Getenv("SAGA_PLAN") == "1" {
		require.Equal(t, "I'm not sure which directory information you want. Do you mean the manager or the office?", chat(`Directory: Find the office or manager of "Aster".`, conv.ID, true))
		require.Equal(t, "South", chat("office", conv.ID, true))
	}
	if clarify != "" {
		fact := func(opt, val string) {
			_, e := s.db.GetCypherExecutor().Execute(t.Context(), "CREATE (:SagaFact {subject:'Mercury', option:$o, value:$v})", map[string]any{"o": opt, "v": val})
			require.NoError(t, e)
		}
		fact("planet", "Closest to the Sun")
		fact("chemical element", "Hg")
		ask := "I'm not sure which meaning you intend. Do you mean chemical element or planet?"
		require.Equal(t, ask, chat(`Lookup: "Mercury"`, conv.ID, true))
		require.Equal(t, ask, chat("either", conv.ID, true))
		require.Equal(t, "planet: Closest to the Sun", chat("the planet please", conv.ID, true))
		require.Equal(t, "chemical element: Hg", chat(`Lookup: "Mercury" chemical element`, "", true))
		require.Equal(t, ask, chat(`Lookup: "Mercury" planet or chemical element`, "", true))
		require.Equal(t, "I couldn't verify that from the available records.", chat(`Lookup: "Absent"`, "", true))
		fact("planet", "Other")
		require.Equal(t, "The records disagree. I can't verify a single answer.", chat(`Lookup: "Mercury" planet`, "", true))
	}
}
