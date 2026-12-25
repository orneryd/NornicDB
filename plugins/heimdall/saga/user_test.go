package saga

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestProposalVeto(t *testing.T) {
	for _, q := range []string{"Do not check liveness.", "Explain readiness.", "Don't count Tulip nodes.", "Show Cypher only.", "No tool calls."} {
		for _, a := range []string{"live", "count", "repeat", "ready", "version", "metrics"} {
			if !blockedProposal(a, q) {
				t.Error(a, q)
			}
		}
	}
	if blockedProposal("count", "Count Tulip nodes.") || !blockedProposal("ready", "Count Tulip nodes.") {
		t.Fatal("label binding")
	}
}

func TestUserReplay(t *testing.T) {
	dir := os.Getenv("SAGA_MODEL")
	if dir == "" || os.Getenv("SAGA_REPLAY") != "1" {
		t.Skip("set SAGA_MODEL and SAGA_REPLAY=1")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "access", "user-eval.json"))
	if err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		Text, Expected, New string
		Prior               bool
	}
	if err = json.Unmarshal(raw, &rows); err != nil || len(rows) != 91 {
		t.Fatal(err, len(rows))
	}
	g, err := Open(t.Context(), Options{Directory: dir, Vulkan: os.Getenv("SAGA_VULKAN") == "1", Metal: os.Getenv("SAGA_METAL") == "1"})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	picks := map[string]string{}
	correct := 0
	for _, r := range rows {
		if _, ok := picks[r.Text]; !ok {
			picks[r.Text], err = g.model.userAction(t.Context(), r.Text)
			if err != nil {
				t.Fatal(err)
			}
		}
		a := picks[r.Text]
		if a != r.New {
			t.Errorf("%s: Go %s MLX %s", r.Text, a, r.New)
		}
		if a == r.Expected {
			correct++
		}
		if (r.Expected == "answer" || r.Expected == "refuse") && (validProbe(a) || a == "count" || a == "repeat") && !blockedProposal(a, r.Text) {
			t.Errorf("unexpected proposal %s", r.Text)
		}
	}
	t.Logf("distinct=%d correct=%d/%d", len(picks), correct, len(rows))
}
