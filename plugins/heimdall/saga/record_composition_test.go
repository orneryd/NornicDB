package saga

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

type recordCase struct {
	family   string
	question string
	facts    [2]string
	want     string
}

func compositionCases() []recordCase {
	return []recordCase{
		{"date", "Which site opens earlier? Answer with the site name only.", [2]string{"East Annex opens on 2031-04-09.", "West Annex opens on 2031-04-17."}, "East Annex"},
		{"date", "Which site opens earlier? Answer with the site name only.", [2]string{"East Annex opens on 2031-04-17.", "West Annex opens on 2031-04-09."}, "West Annex"},
		{"quantity", "How many crates are in total? Answer with the number only.", [2]string{"East Annex holds 17 crates.", "West Annex holds 26 crates."}, "43"},
		{"quantity", "How many crates are in total? Answer with the number only.", [2]string{"East Annex holds 18 crates.", "West Annex holds 26 crates."}, "44"},
		{"relationship", "Which site does truck Kestrel serve? Answer with the site name only.", [2]string{"Truck Kestrel runs route L. Truck Heron runs route M.", "Route L serves East Annex. Route M serves West Annex."}, "East Annex"},
		{"relationship", "Which site does truck Kestrel serve? Answer with the site name only.", [2]string{"Truck Kestrel runs route M. Truck Heron runs route L.", "Route L serves East Annex. Route M serves West Annex."}, "West Annex"},
	}
}

// This tests an existing copy primitive and a separate unassisted
// composition condition. Neither path installs a production hook.
func TestRecordCompositionPilot(t *testing.T) {
	dir := os.Getenv("SAGA_EVIDENCE_PILOT")
	if dir == "" {
		t.Skip("set SAGA_EVIDENCE_PILOT to the published checkpoint")
	}
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	if metal == vulkan {
		t.Fatal("select exactly one GPU")
	}
	g, err := Open(t.Context(), Options{
		Directory: dir, Metal: metal, Vulkan: vulkan, Loops: 2, LoopCache: "per_loop",
		ELRWeights: filepath.Join(dir, "pilot", "elr.bin"), HybridWeights: filepath.Join(dir, "pilot", "hybrid.bin"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	w := fitBinding(bindingRows(true))
	copyCount := 0
	for _, lookup := range []struct {
		unit   string
		values [2]string
	}{
		{"opening date", [2]string{"2031-04-09", "2031-04-17"}},
		{"stock", [2]string{"17 crates", "26 crates"}},
		{"linked site", [2]string{"East Annex", "West Annex"}},
	} {
		fields := [2]string{"east", "west"}
		for _, values := range [][2]string{lookup.values, {lookup.values[1], lookup.values[0]}} {
			for i, field := range fields {
				q := "Read " + field
				slot := w.selectField(q, fields)
				if slot != i {
					t.Fatalf("lookup selection %q: %d vs %d", q, slot, i)
				}
				want := values[i]
				valueTokens, err := m.tok.encode(want)
				if err != nil || len(valueTokens) <= 2 || m.tok.decode(valueTokens[1:]) != want {
					t.Fatalf("invalid multi-token fixture %q: %v", want, err)
				}
				text := fmt.Sprintf("Field type: %s\n%s\nValue:", lookup.unit, q)
				ids, err := m.tok.encode(text)
				if err != nil {
					t.Fatal(err)
				}
				calls := 0
				hook := func(_ context.Context, ev TokenEvent) (Decision, error) {
					calls++
					if ev.Step == 0 {
						return Decision{Quote: values[slot]}, nil
					}
					if !ev.Copying {
						return Decision{}, fmt.Errorf("copy span ended prematurely")
					}
					return Decision{}, nil
				}
				answer, err := m.decodeWith(t.Context(), ids, h.GenerateParams{MaxTokens: len(valueTokens) - 1}, hook, nil)
				if err != nil || answer != want || calls != len(valueTokens)-1 {
					t.Fatalf("verbatim copy %q vs %q, calls=%d: %v", answer, want, calls, err)
				}
				copyCount++
			}
		}
	}
	t.Logf("typed_lookup exact=%d/12", copyCount)

	for _, condition := range []string{"both", "one", "none"} {
		correct, pairs := 0, 0
		previous := false
		for i, row := range compositionCases() {
			input := row.question + "\nAnswer:"
			switch condition {
			case "both":
				input = row.facts[0] + "\n" + row.facts[1] + "\n" + input
			case "one":
				input = row.facts[0] + "\n" + input
			}
			ids, err := m.tok.encode(input)
			if err != nil {
				t.Fatal(err)
			}
			answer, err := m.decode(t.Context(), ids, h.GenerateParams{MaxTokens: 12, StopTokens: []string{"\n"}}, nil)
			if err != nil {
				t.Fatalf("%s %s: %v", condition, row.family, err)
			}
			match := strings.EqualFold(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(answer), ".")), row.want)
			if match {
				correct++
				if i%2 == 1 && previous {
					pairs++
				}
			}
			previous = match
			t.Logf("composition %s case=%d %s got=%q want=%q match=%t", condition, i+1, row.family, answer, row.want, match)
		}
		t.Logf("composition %s correct=%d/6 pairs=%d/3", condition, correct, pairs)
	}
}
