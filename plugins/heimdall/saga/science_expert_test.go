//go:build scifact

package saga

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
)

func TestScienceClaimRoute(t *testing.T) {
	dir := os.Getenv("SCI_ROUTE_AUDIT")
	if dir == "" {
		t.Skip()
	}
	file, e := os.Open(dir + "/../queries.vectors")
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	d := json.NewDecoder(file)
	routes := map[string]string{}
	for d.More() {
		var q struct {
			ID   string `json:"_id"`
			Text string
		}
		if e = d.Decode(&q); e != nil {
			t.Fatal(e)
		}
		routes[q.ID] = []string{"logic", "contrast"}[comparisonRoute(strings.TrimSpace(q.Text), nil)]
	}
	if len(routes) != 300 {
		t.Fatal(len(routes))
	}
	b, e := json.Marshal(routes)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(dir+"/claim-routes.json", b, 0600); e != nil {
		t.Fatal(e)
	}
}

func TestScienceConsultFailClosed(t *testing.T) {
	if os.Getenv("SCI_HOOK_TEST") != "1" {
		t.Skip()
	}
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: os.Getenv("SAGA_METAL") == "1", Vulkan: os.Getenv("SAGA_VULKAN") == "1"})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	denied := errors.New("read denied")
	for _, mode := range []string{"deny", "cancel", "missing"} {
		calls := 0
		ctx, cancel := context.WithCancel(t.Context())
		result, e := g.ConsultScience(ctx, "A test claim.", func(_ context.Context, event TokenEvent) ([]string, error) {
			calls++
			if event.Step != 1 {
				t.Fatal(event)
			}
			if mode == "deny" {
				return nil, denied
			}
			if mode == "cancel" {
				cancel()
				return []string{"a", "b", "c"}, nil
			}
			return nil, nil
		})
		cancel()
		if calls != 1 || e == nil || result != (ScienceConsult{}) || mode == "deny" && !errors.Is(e, denied) || mode == "cancel" && !errors.Is(e, context.Canceled) {
			t.Fatal(mode, result, e, calls)
		}
	}
}

func TestComparisonRoute(t *testing.T) {
	for _, tc := range []struct {
		q, body string
		want    int
	}{
		{"A rises.", "There was no association.", 1},
		{"The rate decreased.", "A population study.", 1},
		{"The rate is stable.", "A population study.", 0},
	} {
		if got := comparisonRoute(tc.q, []string{tc.body, "unrelated negative finding"}); got != tc.want {
			t.Fatal(tc, got)
		}
	}
}

func TestScienceRoute(t *testing.T) {
	for q, want := range map[string]string{
		"IL-6 levels rise.":                   "logic",
		"A and B interact.":                   "decompose",
		"Both groups improved by 10 percent.": "arithmetic",
		"The interval is 3 days.":             "arithmetic",
	} {
		if got := expertNames[scienceRoute(q)]; got != want {
			t.Errorf("%q: %s, want %s", q, got, want)
		}
	}
}
