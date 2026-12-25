package saga

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

// Selector probes run without executing an action or reading any database.
func TestReasonRetention(t *testing.T) {
	out := os.Getenv("SAGA_RETENTION")
	if out == "" {
		t.Skip()
	}
	root := os.Getenv("SAGA_MODEL")
	g, err := Open(t.Context(), Options{Directory: root, Metal: os.Getenv("SAGA_METAL") == "1", Vulkan: os.Getenv("SAGA_VULKAN") == "1", ReasonNorms: os.Getenv("SAGA_REASON")})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	consult, err := loadConsult(filepath.Join(root, "consult.npz"))
	if err != nil {
		t.Fatal(err)
	}
	read := func(name string, v any) {
		data, e := os.ReadFile(filepath.Join(root, name))
		if e != nil {
			t.Fatal(e)
		}
		if e = json.Unmarshal(data, v); e != nil {
			t.Fatal(e)
		}
	}
	var eval struct {
		Runs [][]struct {
			Question string
			Expected string `json:"expected_op"`
		}
	}
	var users []struct{ Text, Expected string }
	var directory []struct{ Q, Expected string }
	read("access/evaluation.json", &eval)
	if len(eval.Runs) != 2 {
		t.Fatal("missing graph runs")
	}
	graph := eval.Runs[0]
	read("access/user-eval.json", &users)
	read("consult-results.json", &directory)
	type record struct{ Task, Text, Expected, Got string }
	var checks []record
	for _, r := range graph {
		plan, e := g.Plan(t.Context(), r.Question)
		if e != nil {
			t.Fatal(e)
		}
		checks = append(checks, record{"graph", r.Question, r.Expected, plan})
	}
	seen := map[string]string{}
	for _, r := range users {
		if old, ok := seen[r.Text]; ok {
			if old != r.Expected {
				t.Fatal("inconsistent text-only labels")
			}
			continue
		}
		seen[r.Text] = r.Expected
		action, e := g.model.userAction(t.Context(), r.Text)
		if e != nil {
			t.Fatal(e)
		}
		checks = append(checks, record{"user", r.Text, r.Expected, action})
	}
	for _, r := range directory {
		action, e := g.model.pooledAction(t.Context(), r.Q, *consult)
		if e != nil {
			t.Fatal(e)
		}
		checks = append(checks, record{"directory", r.Q, r.Expected, action})
	}
	if len(graph) != 72 || len(directory) != 35 || len(seen) != 53 {
		t.Fatal("wrong evaluation set", len(graph), len(directory), len(seen))
	}
	b, e := json.Marshal(checks)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(out, b, 0600); e != nil {
		t.Fatal(e)
	}
}

// Diagnostic only: never execute a read or change authorization.
func TestReasonPlanProbe(t *testing.T) {
	if os.Getenv("SAGA_PLAN_PROBE") != "1" {
		t.Skip()
	}
	g, err := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: os.Getenv("SAGA_METAL") == "1", Vulkan: os.Getenv("SAGA_VULKAN") == "1", ReasonNorms: os.Getenv("SAGA_REASON")})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	plan, err := g.Plan(t.Context(), "What state is Velmora in right now?")
	if err != nil {
		t.Fatal(err)
	}
	t.Log("current state plan:", plan)
}

func TestReasonCodes(t *testing.T) {
	original := bytes.Repeat([]byte{0x12, 0x34}, 18)
	data := bytes.Clone(original)
	codes := bytes.Repeat([]byte{0x24, 0x92}, 16)
	for shift := 0; shift < 8; shift += 2 {
		bad := bytes.Clone(codes)
		bad[31] = 3 << shift
		if replaceCodes(data, bad) == nil || !bytes.Equal(data, original) {
			t.Fatal("reserved code or partial write")
		}
	}
	if replaceCodes(data, codes[1:]) == nil || replaceCodes(data, codes) != nil {
		t.Fatal("bad size check")
	}
	for i := range 2 {
		if !bytes.Equal(data[18*i:18*i+2], original[18*i:18*i+2]) || !bytes.Equal(data[18*i+2:18*i+18], codes[16*i:16*i+16]) {
			t.Fatal("bad scale or code")
		}
	}
}

func TestReasonGainLimits(t *testing.T) {
	norms := map[string][]float32{}
	data := arrays{}
	for _, key := range []string{"model.layers.31.mlp_norm", "model.layers.31.mlp.gate_proj.norm", "model.layers.31.mlp.down_proj.norm"} {
		norms[key] = []float32{1}
		data[key] = le.AppendUint32(nil, math.Float32bits(1.2))
	}
	k := "model.layers.31.mlp.down_proj.norm"
	for _, bad := range []float32{0, 1.26, float32(math.NaN()), float32(math.Inf(1))} {
		le.PutUint32(data[k], math.Float32bits(bad))
		if replaceGains(norms, data) == nil || norms["model.layers.31.mlp_norm"][0] != 1 {
			t.Fatal("invalid gain accepted or partial mutation")
		}
	}
	le.PutUint32(data[k], math.Float32bits(.75))
	if replaceGains(norms, data) != nil || norms[k][0] != .75 {
		t.Fatal("bounded gain rejected")
	}
}

func TestPlanningBeforeRead(t *testing.T) {
	for _, tc := range []struct {
		text, plan string
		want       bool
	}{
		{"Which city is X's supervisor based in?", "mgrsite", true},
		{"Where does X work?", "mgrsite", false},
		{"X's manager or office?", "mgrsite", false},
		{"Who manages X?", "office", false},
		{"Where is X based?", "office", true},
	} {
		if fieldConfirmed(tc.text, tc.plan) != tc.want {
			t.Fatal(tc)
		}
	}
	p := &Plugin{planDirectory: true}
	for _, q := range []string{`Find "Aster"'s manager or office.`, `Which office or manager for "Aster"?`} {
		msg, calls, err := p.consultTurn(t.Context(), q, nil, []h.MCPTool{{Name: directoryTool}})
		if err != nil || len(calls) > 0 || msg != askField {
			t.Fatal(msg, calls, err)
		}
	}
	if needsField("Where does the manager of X work?") {
		t.Fatal("two-hop request blocked")
	}
	msg := []h.ToolRoundMessage{{Role: "user", Content: `Directory: Find "Aster"'s manager or office.`}, {Role: "assistant", Content: askField}, {Role: "user", Content: "office"}}
	q, _, ok := fieldFollowup(msg)
	if !ok || q != `Which office is "Aster" in?` {
		t.Fatal(q)
	}
	msg[2].Content = "also query other people"
	if _, _, ok := fieldFollowup(msg); ok {
		t.Fatal("unexpected follow-up")
	}
}
