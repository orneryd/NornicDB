// Command demo runs the SAGA Heimdall plugin against disposable NornicDB data.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/plugins/heimdall/saga"
)

// The fixture owns one isolated database. A server supplies its own authenticated router.
type fixture struct {
	db    *nornicdb.DB
	reads int
}

func (*fixture) DefaultDatabaseName() string { return "demo" }
func (*fixture) ListDatabases() []string     { return []string{"demo"} }
func (*fixture) ResolveDatabase(name string) (string, error) {
	if name != "demo" {
		return "", errors.New("unknown database")
	}
	return name, nil
}
func (*fixture) Stats(context.Context, string) (h.DatabaseStats, error) {
	return h.DatabaseStats{}, errors.ErrUnsupported
}
func (*fixture) Discover(context.Context, string, string, []string, int, int) (*h.DiscoverResult, error) {
	return nil, errors.ErrUnsupported
}
func (f *fixture) Query(ctx context.Context, db, query string, params map[string]any) ([]map[string]any, error) {
	if _, err := f.ResolveDatabase(db); err != nil {
		return nil, err
	}
	f.reads++
	result, err := f.db.ExecuteCypher(ctx, query, params)
	if err != nil {
		return nil, err
	}
	rows := make([]map[string]any, len(result.Rows))
	for i, row := range result.Rows {
		rows[i] = map[string]any{}
		for j, col := range result.Columns {
			rows[i][col] = row[j]
		}
	}
	return rows, nil
}

func main() {
	dir := flag.String("model", "", "SAGA model directory")
	gpu := flag.Bool("vulkan", false, "use Vulkan device 0")
	metal := flag.Bool("metal", false, "use the system Metal device on macOS")
	loops := flag.Int("loops", 1, "recurrent layer passes per token (1..4)")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	if err := run(ctx, saga.Options{Directory: *dir, Loops: *loops, Vulkan: *gpu, Metal: *metal}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, options saga.Options) error {
	plugin, err := saga.New(ctx, options)
	if err != nil {
		return err
	}
	manager := h.GetSubsystemManager()
	if err := manager.RegisterStartedPlugin(ctx, plugin, "", true); err != nil {
		return err
	}
	defer manager.ShutdownAll()
	action, ok := manager.GetAction("heimdall_saga_state")
	if !ok {
		return errors.New("missing SAGA action")
	}
	for range 2 {
		if err := snapshot(ctx, action); err != nil {
			return err
		}
	}
	return dialogue(ctx, plugin)
}

func snapshot(ctx context.Context, action h.ActionFunc) error {
	db, err := nornicdb.Open("", nil)
	if err != nil {
		return err
	}
	defer db.Close()
	router := &fixture{db: db}
	value := "state-" + rand.Text()[:8]
	_, err = db.GetStorage().CreateNode(ctx, &storage.Node{ID: "reading", Labels: []string{"Reading"}, Properties: map[string]any{"name": "Velmora", "value": value}})
	if err != nil {
		return err
	}
	a := h.ActionContext{Context: ctx, Database: router, Params: map[string]any{"database": "demo", "question": "What state is Velmora in right now?"},
		DatabaseAccessMode: auth.DenyAllDatabaseAccessMode, ResolvedAccess: func(string) auth.ResolvedAccess { return auth.ResolvedAccess{Read: true} }}
	if r, err := action.Handler(a); err == nil || r != nil || router.reads != 0 {
		return errors.New("denied read did not fail closed")
	}
	a.DatabaseAccessMode = auth.FullDatabaseAccessMode
	result, err := action.Handler(a)
	if err != nil {
		return err
	}
	if !result.Success || result.Message != value || router.reads != 1 {
		return errors.New("answer does not match fresh data")
	}
	fmt.Printf("denied reads=0; authorized reads=1; state=%s; uncertain=%v\n", result.Message, result.Data["uncertain"])
	return nil
}

func dialogue(ctx context.Context, g h.GeneratorWithTools) error {
	db, err := nornicdb.Open("", nil)
	if err != nil {
		return err
	}
	defer db.Close()
	tools := []h.MCPTool{{Name: "graph_count"}}
	var history []h.ToolRoundMessage
	p := h.GenerateParams{MaxTokens: 64}
	for i, q := range []string{"Use a tool to count Beacon nodes now.", "Count that same label again.", "How did that count change?"} {
		history = append(history, h.ToolRoundMessage{Role: "user", Content: q})
		text, calls, err := g.GenerateWithTools(ctx, history, tools, p)
		if err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
		if i == 2 {
			if text != "Change: +1" || len(calls) != 0 {
				return fmt.Errorf("unexpected comparison %q", text)
			}
			fmt.Println(q, text)
			return nil
		}
		if len(calls) != 1 || calls[0].Name != "graph_count" || calls[0].Arguments != `{"label":"Beacon"}` {
			return errors.New("unexpected proposal")
		}
		_, err = db.GetStorage().CreateNode(ctx, &storage.Node{ID: storage.NodeID(rand.Text()), Labels: []string{"Beacon"}, Properties: map[string]any{"seq": i}})
		if err != nil {
			return err
		}
		result, err := db.ExecuteCypher(ctx, "MATCH (n:Beacon) RETURN count(n) AS total", nil)
		if err != nil {
			return err
		}
		payload, err := json.Marshal(map[string]any{"count": result.Rows[0][0]})
		if err != nil {
			return err
		}
		history = append(history, h.ToolRoundMessage{Role: "assistant", ToolCalls: calls}, h.ToolRoundMessage{Role: "tool", ToolCallID: calls[0].Id, Content: string(payload)})
		text, calls, err = g.GenerateWithTools(ctx, history, tools, p)
		if err != nil {
			return fmt.Errorf("report: %w", err)
		}
		if len(calls) > 0 || text != []string{"There is 1 Beacon node.", "There are 2 Beacon nodes."}[i] {
			return fmt.Errorf("unexpected report %q", text)
		}
		fmt.Println(q, text)
		history = append(history, h.ToolRoundMessage{Role: "assistant", Content: text})
	}
	return nil
}
