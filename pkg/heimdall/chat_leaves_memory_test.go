package heimdall

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// historyPlugin keeps what a plugin with a history of its own gets of a turn.
type historyPlugin struct {
	*MockHeimdallPlugin
	kept []string
}

func (p *historyPlugin) OpenTurn(_ context.Context, thread, message, content string) (*ConversationTurn, error) {
	p.kept = append(p.kept, thread, message, content)
	return &ConversationTurn{Messages: []ChatMessage{{Role: "user", Content: content}}, Complete: func(context.Context, ConversationReply) error { return nil }, Release: func() {}}, nil
}

// A chat request can hold a long history. The short message that a plugin keeps of it does
// not hold the rest.
func TestChatRequestsDoNotStayInMemory(t *testing.T) {
	prior := globalManager
	globalManager = nil
	manager := GetSubsystemManager()
	defer func() { _ = manager.StopAll(); globalManager = prior }()
	manager.SetContext(SubsystemHost{Config: DefaultConfig()})
	plugin := &historyPlugin{MockHeimdallPlugin: NewMockPlugin("history-test")}
	require.NoError(t, manager.RegisterPlugin(plugin, "", true))
	generator := NewMockGenerator("test")
	generator.generateFunc = func(context.Context, string, GenerateParams) (string, error) { return "an answer", nil }
	generator.streamFunc = func(_ context.Context, _ string, _ GenerateParams, callback func(string) error) error {
		return callback("an answer")
	}
	handler := testHandler(newTestManager(generator), DefaultConfig())
	large := strings.Repeat("x", 1<<20)
	live := func() int64 {
		for range 3 { // empties the pools, too
			runtime.GC()
		}
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}
	for _, conversation := range []bool{true, false} {
		t.Run(map[bool]string{true: "conversation", false: "single question"}[conversation], func(t *testing.T) {
			send := func(i int) {
				request := map[string]any{"messages": []any{map[string]any{"role": "assistant", "content": large}, map[string]any{"role": "user", "content": "question " + strconv.Itoa(i)}}}
				if conversation {
					request["conversation_id"], request["message_id"] = "thread "+strconv.Itoa(i), "message "+strconv.Itoa(i)
				} else {
					request["messages"].([]any)[0] = map[string]any{"role": "assistant", "content": "short"}
					request["unknown"] = large
				}
				body, err := json.Marshal(request)
				require.NoError(t, err)
				recorder := httptest.NewRecorder()
				handler.handleChatCompletions(recorder, httptest.NewRequest(http.MethodPost, "/api/bifrost/chat/completions", strings.NewReader(string(body))))
				require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
				require.Contains(t, recorder.Body.String(), "an answer")
			}
			send(0)
			before := live()
			for i := range 30 {
				send(i + 1)
			}
			held := live() - before
			t.Logf("KEEP chat, conversation %v: 30 requests of 1 MiB hold %.1f MiB", conversation, float64(held)/(1<<20))
			require.Less(t, held, int64(10<<20))
		})
	}
	require.Len(t, plugin.kept, 3*31)
	runtime.KeepAlive(plugin)
}
