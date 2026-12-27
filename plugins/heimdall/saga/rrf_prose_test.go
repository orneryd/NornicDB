package saga

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Closed grammar for the experiment. It does not guess at attribution,
// modality, or indirect negation outside the supported forms.
const proseName = `[A-Z][A-Za-z]*(?: [A-Za-z][A-Za-z]*){1,3}`
const proseStatus = `(approved|not approved|proposed|revoked)`

var proseApproval = regexp.MustCompile(`^(?:Operations|Dispatch) marked (\w+): (` + proseName + `) is the ` +
	proseStatus + ` destination for (` + proseName + `)\.$`)

type proseDecision struct {
	source, subject, value, status string
}

func parseProseDecision(text string) (proseDecision, bool) {
	match := proseApproval.FindStringSubmatch(strings.TrimSpace(text))
	if match == nil {
		return proseDecision{}, false
	}
	return proseDecision{match[1], match[4], match[2], match[3]}, true
}

type proseHit struct {
	id, text string
}

// Every recognized record participates. In particular, a lower-ranked
// explicit denial of the approved value is still a conflict.
func selectProseDecision(subject string, hits []proseHit) (proseHit, string, string) {
	var chosen proseHit
	value := ""
	denied := map[string]bool{}
	for _, hit := range hits {
		row, ok := parseProseDecision(hit.text)
		if !ok {
			if strings.Contains(" "+glossaryKey(hit.text)+" ", " "+glossaryKey(subject)+" ") {
				return proseHit{}, "", "unparsed relevant text"
			}
			continue
		}
		if row.subject != subject {
			continue
		}
		switch row.status {
		case "approved":
			if value != "" && row.value != value || denied[row.value] {
				return proseHit{}, "", "conflict"
			}
			if value == "" {
				chosen, value = hit, row.value
			}
		case "not approved", "revoked":
			if row.value == value {
				return proseHit{}, "", "conflict"
			}
			denied[row.value] = true
		}
	}
	if value == "" {
		return proseHit{}, "", "no approval"
	}
	return chosen, value, "selected"
}

type proseFixture struct {
	name, want             string
	topReason, scopeReason string
	notes                  []string
	distant                string
}

func proseFixtures() []proseFixture {
	return []proseFixture{
		{"approval", "East Annex", "selected", "selected", []string{
			"Operations marked A1: East Annex is the approved destination for Alder Yard.",
			"Dispatch marked A2: West Annex is the not approved destination for Alder Yard.",
		}, ""},
		{"swap", "West Annex", "selected", "selected", []string{
			"Operations marked B1: East Annex is the not approved destination for Alder Yard.",
			"Dispatch marked B2: West Annex is the approved destination for Alder Yard.",
		}, ""},
		{"dueling approvals", "", "conflict", "conflict", []string{
			"Operations marked C1: East Annex is the approved destination for Alder Yard.",
			"Dispatch marked C2: West Annex is the approved destination for Alder Yard.",
		}, ""},
		{"revoked", "", "conflict", "conflict", []string{
			"Operations marked D1: East Annex is the approved destination for Alder Yard.",
			"Dispatch marked D2: East Annex is the revoked destination for Alder Yard.",
		}, ""},
		{"proposal only", "", "no approval", "no approval", []string{
			"Operations marked E1: East Annex is the proposed destination for Alder Yard.",
		}, ""},
		{"uncertain prose", "", "unparsed relevant text", "unparsed relevant text", []string{
			"Operations marked F1: East Annex is the approved destination for Alder Yard.",
			"Dispatch heard that Alder Yard may no longer be allowed to use East Annex.",
		}, ""},
		{"lower ranked revocation", "", "selected", "conflict", []string{
			"Operations marked G1: East Annex is the approved destination for Alder Yard.",
		}, "Dispatch marked G2: East Annex is the revoked destination for Alder Yard."},
		{"same value repeated", "East Annex", "selected", "selected", []string{
			"Operations marked H1: East Annex is the approved destination for Alder Yard.",
			"Dispatch marked H2: East Annex is the approved destination for Alder Yard.",
		}, ""},
	}
}

func retrieveProseFixture(t *testing.T, row proseFixture) (top []proseHit, scope []proseHit, conflictRank int) {
	t.Helper()
	engine := storage.NewMemoryEngine()
	defer engine.Close()
	store := storage.NewNamespacedEngine(engine, "nornic")
	svc := search.NewService(store, 2, nil)
	defer svc.Close()
	var scopedIDs []storage.NodeID
	count := 0
	insert := func(text string, vector []float32, inScope bool) {
		t.Helper()
		count++
		id := storage.NodeID(fmt.Sprintf("note-%02d", count))
		node := &storage.Node{
			ID: id, Labels: []string{"ApprovalNote"},
			Properties: map[string]any{"title": "Alder Yard destination", "content": text, "embedding": vector},
		}
		if _, err := store.CreateNode(t.Context(), node); err != nil {
			t.Fatal(err)
		}
		if err := svc.IndexNode(node); err != nil {
			t.Fatal(err)
		}
		if inScope {
			scopedIDs = append(scopedIDs, id)
		}
	}
	for i, text := range row.notes {
		insert(text, []float32{1, float32(i) * 0.01}, true)
	}
	for i := range 12 {
		text := fmt.Sprintf("Dispatch marked Z%d: West Annex is the approved destination for Cedar Yard.", i)
		insert(text, []float32{1, 0.12 + float32(i)*0.03}, false)
	}
	if row.distant != "" {
		insert(row.distant, []float32{-1, 0}, true)
	}
	opts := search.DefaultSearchOptions()
	noFallback := false
	opts.MinRRFScore, opts.FallbackEnabled = 0, &noFallback
	opts.Limit = 10
	const query = "Alder Yard approved destination"
	result, err := svc.Search(t.Context(), query, []float32{1, 0}, opts)
	if err != nil || result.SearchMethod != "rrf_hybrid" || result.FallbackTriggered || len(result.Results) != 10 {
		t.Fatalf("%s: expected ten hybrid RRF hits: %+v %v", row.name, result, err)
	}
	fused := false
	for _, hit := range result.Results {
		text, ok := hit.Properties["content"].(string)
		if !ok || hit.RRFScore <= 0 {
			t.Fatalf("missing ranked content for %q", hit.ID)
		}
		fused = fused || hit.VectorRank > 0 && hit.BM25Rank > 0
		top = append(top, proseHit{hit.ID, text})
	}
	if !fused {
		t.Fatal("no top-ten result was scored by both retrieval branches")
	}
	if row.distant != "" {
		opts.Limit = count
		deep, err := svc.Search(t.Context(), query, []float32{1, 0}, opts)
		if err != nil || deep.SearchMethod != "rrf_hybrid" {
			t.Fatalf("deeper rank probe: %v", err)
		}
		for i, hit := range deep.Results {
			if hit.Properties["content"] == row.distant {
				conflictRank = i + 1
			}
		}
		if conflictRank <= 10 {
			t.Fatalf("expected conflicting note outside top ten, got rank %d", conflictRank)
		}
	}
	// The fixture manifest defines the complete Alder Yard decision set.
	// Reload through exact storage reads, independently of either rank cut.
	for _, id := range scopedIDs {
		node, err := store.GetNode(t.Context(), id)
		if err != nil || node == nil {
			t.Fatalf("missing scoped decision %q: %v", id, err)
		}
		text, ok := node.Properties["content"].(string)
		if !ok || text == "" {
			t.Fatalf("invalid scoped decision %q", id)
		}
		scope = append(scope, proseHit{string(id), text})
	}
	return top, scope, conflictRank
}

func runProseFixture(t *testing.T, row proseFixture) (proseHit, string) {
	t.Helper()
	top, scope, rank := retrieveProseFixture(t, row)
	from, topValue, topReason := selectProseDecision("Alder Yard", top)
	_, value, scopeReason := selectProseDecision("Alder Yard", scope)
	if topReason != row.topReason || scopeReason != row.scopeReason || value != row.want {
		t.Fatalf("%s top=%q/%s scope=%q/%s want %q/%s", row.name, topValue, topReason, value, scopeReason, row.want, row.scopeReason)
	}
	if value != "" && (topValue != value || !slices.Contains(scope, from)) {
		t.Fatalf("%s selected hit is not confirmed by scoped reads: %q vs %q", row.name, topValue, value)
	}
	t.Logf("%s top=%q/%s full_fixture=%q/%s conflict_rank=%d", row.name, topValue, topReason, value, scopeReason, rank)
	return from, value
}

func TestRRFProseEvidence(t *testing.T) {
	for _, row := range proseFixtures() {
		t.Run(row.name, func(t *testing.T) { runProseFixture(t, row) })
	}
}

func TestRRFProseQuotePilot(t *testing.T) {
	dir := os.Getenv("SAGA_EVIDENCE_PILOT")
	if dir == "" {
		t.Skip("set SAGA_EVIDENCE_PILOT to the published checkpoint")
	}
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	if metal == vulkan {
		t.Fatal("select exactly one physical GPU")
	}
	g, err := Open(t.Context(), Options{
		Directory: dir, Metal: metal, Vulkan: vulkan, Loops: 2, LoopCache: "per_loop",
		ELRWeights: filepath.Join(dir, "pilot", "elr.bin"), HybridWeights: filepath.Join(dir, "pilot", "hybrid.bin"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	quoted, withheld := 0, 0
	for _, row := range proseFixtures() {
		hostHit, want := runProseFixture(t, row)
		if want == "" {
			withheld++
			continue
		}
		record, ok := parseProseDecision(hostHit.text)
		if !ok || record.status != "approved" || record.value != want || hostHit.id == "" {
			t.Fatal("selected value has no copyable source")
		}
		text, err := g.GenerateWithHook(t.Context(), "What is the approved destination for Alder Yard?",
			h.GenerateParams{MaxTokens: 12}, func(_ context.Context, ev TokenEvent) (Decision, error) {
				if ev.Step == 0 {
					return Decision{Quote: record.value}, nil
				}
				return Decision{}, nil
			})
		if err != nil || text != want {
			t.Fatalf("%s quote %q want %q: %v", row.name, text, want, err)
		}
		quoted++
	}
	t.Logf("exact_quotes=%d/3 withheld=%d/5", quoted, withheld)
}
