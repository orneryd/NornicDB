package graphrows

import (
	"context"
	"errors"
	"math"
	"os"
	"testing"

	"github.com/orneryd/nornicdb/pkg/heimdall"
	"github.com/stretchr/testify/require"
)

type fixture struct {
	rows    []map[string]any
	ids     []string
	failure error
}

func (v fixture) Query(ctx context.Context, q string, p map[string]any) ([]map[string]any, error) {
	if ctx.Value(scope{}) != "allowed" || q != readEvents || p != nil {
		return nil, errors.New("denied")
	}
	return v.rows, nil
}
func (v fixture) SearchEvents(ctx context.Context, _ string) ([]string, error) {
	if ctx.Value(scope{}) != "allowed" {
		return nil, errors.New("denied")
	}
	return v.ids, v.failure
}

type scope struct{}

func sample(id string) map[string]any {
	return map[string]any{"record": id, "actor": "Mara", "object": "the bike", "entity": "b", "action": "repair", "past": "repaired", "place": "Cedar", "day": "2026-02-06", "status": "verified", "source": "s" + id}
}

func TestPreconditions(t *testing.T) {
	ctx := context.WithValue(t.Context(), scope{}, "allowed")
	r := &Reader{} // No inference is allowed on these paths.
	v := fixture{rows: []map[string]any{sample("1")}}
	ask := func(q, want string) {
		out, err := r.Ask(ctx, v, q, Guidance{})
		require.NoError(t, err)
		require.Empty(t, out.Rows)
		require.Equal(t, want, out.Metadata["decision"])
	}
	const q = "Where did Mara repair the bike?"
	ask("DROP DATABASE", "unsupported")
	ask("Who fixed it?", "unresolved")
	ask("Who repaired the bike?", "no candidates")
	ask(q, "no candidates")
	_, err := r.Ask(t.Context(), v, q, Guidance{})
	require.ErrorContains(t, err, "denied")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = r.Ask(canceled, v, q, Guidance{})
	require.ErrorIs(t, err, context.Canceled)
	v.failure = errors.New("search failed")
	_, err = r.Ask(ctx, v, q, Guidance{})
	require.ErrorIs(t, err, v.failure)
	v.failure = nil
	v.rows[0]["status"] = "planned"
	ask(q, "unconfirmed")
	v.rows[0]["status"] = "verified"
	v.rows = append(v.rows, sample("2"))
	ask(q, "ambiguous")
	v.rows[1]["entity"] = "second"
	ask("What happened to the bike?", "ambiguous")
	v.rows[1] = sample("1")
	_, err = r.Ask(ctx, v, q, Guidance{})
	require.ErrorContains(t, err, "duplicate")
	v.rows[1]["day"] = "unknown"
	_, err = r.Ask(ctx, v, q, Guidance{})
	require.ErrorContains(t, err, "day")
	delete(v.rows[1], "source")
	_, err = r.Ask(ctx, v, q, Guidance{})
	require.ErrorContains(t, err, "source")
	v.rows = make([]map[string]any, 129)
	ask(q, "scope too large")
}
func TestGuidance(t *testing.T) {
	f := [3]float64{1, 0, 0}
	p := make([]float64, 19)
	p[18] = 3
	g := Guidance{Retrieval: true, Attention: p}
	b, err := g.bias(f, 0)
	require.NoError(t, err)
	require.Equal(t, 3.0, b)
	p[13] = math.NaN()
	_, err = g.bias(f, 1)
	require.Error(t, err)
	g.Attention = p[:1]
	_, err = g.bias(f, 1)
	require.Error(t, err)
	r := &Reader{}
	for _, offsets := range [][]float64{nil, make([]float64, 6), {math.NaN()}, {math.Inf(1)}} {
		_, _, err := r.Select(t.Context(), "test", offsets)
		require.Error(t, err)
	}
}
func TestLifecycle(t *testing.T) {
	g := &local{}
	g.current.Store(&model{})
	p := heimdall.GenerateParams{MaxTokens: 1}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := g.Generate(canceled, "test", p)
	require.ErrorIs(t, err, context.Canceled)
	_, err = g.Generate(t.Context(), "test", p)
	require.ErrorContains(t, err, "bounded")
	_, err = g.Generate(t.Context(), "test", heimdall.GenerateParams{})
	require.ErrorContains(t, err, "greedy")
	require.NoError(t, g.Close())
	_, err = g.Generate(t.Context(), "test", p)
	require.ErrorContains(t, err, "closed")
}
func TestHeimdallRows(t *testing.T) {
	path := os.Getenv("HGRN_IMAGE")
	if path == "" {
		t.Skip("set HGRN_IMAGE for checkpoint test")
	}
	r, err := Open(path)
	require.NoError(t, err)
	defer r.Close()
	ctx := context.WithValue(t.Context(), scope{}, "allowed")
	v := fixture{rows: []map[string]any{sample("2"), sample("1")}, ids: []string{"hidden", "1", "1", "2"}}
	v.rows[1]["day"] = "2026-02-01"
	v.rows[1]["action"] = "buy"
	v.rows[1]["past"] = "bought"
	p := make([]float64, 19)
	p[18] = 12
	res, err := r.Ask(ctx, v, "What happened to the bike?", Guidance{Retrieval: true, Attention: p})
	require.NoError(t, err)
	require.Equal(t, [][]any{{"Mara", "buy", "the bike", "2026-02-01", "Cedar", "s1"}, {"Mara", "repair", "the bike", "2026-02-06", "Cedar", "s2"}}, res.Rows)
	require.Equal(t, 2, res.Metadata["candidates"])
	v.ids = []string{"1"}
	res, err = r.Ask(ctx, v, "Who repaired the bike?", Guidance{})
	require.NoError(t, err)
	require.Empty(t, res.Rows)
	require.Equal(t, "model disagreement", res.Metadata["decision"])
	_, _, err = r.Select(ctx, "", []float64{0})
	require.Error(t, err)
	require.NoError(t, r.Close())
	_, _, err = r.Select(ctx, "test", []float64{0})
	require.Error(t, err)
}
