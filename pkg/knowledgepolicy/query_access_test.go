package knowledgepolicy

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestQueryAccessRunsPreserveOrderAndCounts(t *testing.T) {
	acc := newAccessAccumulator(true, 0, 4)
	ctx := t.Context()
	require.Equal(t, ctx, WithQueryAccess(ctx, QueryAccess{}))
	require.Empty(t, QueryAccessFrom(ctx))
	a, b := QueryAccess{Session: "alpha", Agent: "one"}, QueryAccess{Session: "alpha", Agent: "two"}
	require.Equal(t, b, QueryAccessFrom(WithQueryAccess(ctx, b)))
	for _, label := range []QueryAccess{a, a, {}, b, a} {
		acc.IncrementQueryAccess("db:id", label)
	}
	require.EqualValues(t, 5, acc.ReadThrough("db:id", "accessCount", 0))
	delta := acc.DrainAll()["db:id"]
	require.EqualValues(t, 5, delta.accessCount)
	require.Equal(t, []accessRun{{a, 2}, {b, 1}, {a, 1}}, delta.runs)
	require.Empty(t, acc.DrainAll())
	disabled := NewAccessAccumulator(false, 1)
	disabled.IncrementQueryAccess("db:id", a)
	require.Empty(t, disabled.DrainAll())
}

func TestConcurrentSessionAccessFlush(t *testing.T) {
	labels := []string{"Episode"}
	f := newAccessFlusherFixture(t,
		&DecayProfileBundle{Name: "profile", Function: DecayFunctionExponential, HalfLifeSeconds: 3600, Enabled: true},
		&DecayProfileBinding{Name: "binding", ProfileRef: "profile", TargetLabels: labels},
		&PromotionPolicyDef{Name: "policy", TargetLabels: labels, Enabled: true, OnAccess: &PromotionPolicyOnAccess{Mutations: []OnAccessMutation{
			{Expression: "n.accessCount = n.accessCount + 1"},
			{Expression: "n.agent = $_agent"},
			{Expression: "n.session = $_session"},
		}}}, &mockEntityMeta{labels: labels, createdAt: time.Now().UnixNano()})
	f.install()
	var wg sync.WaitGroup
	for _, id := range []string{"a", "b"} {
		for range 8 {
			wg.Go(func() {
				for range 10 {
					f.acc.IncrementQueryAccess(f.entityID(id), QueryAccess{Session: id, Agent: "agent-" + id})
				}
			})
		}
	}
	wg.Wait()
	f.flusher.Flush()
	for _, id := range []string{"a", "b"} {
		entry := f.entryFor(t, id)
		require.EqualValues(t, 80, entry.Fixed.AccessCount)
		require.Equal(t, "agent-"+id, entry.Overflow["agent"])
		require.Equal(t, id, entry.Overflow["session"])
	}
}
