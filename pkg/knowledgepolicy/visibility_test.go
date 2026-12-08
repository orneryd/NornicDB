package knowledgepolicy

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVisibilityAgeBandMatchesReference(t *testing.T) {
	s := NewScorer(NewResolver(NewBindingTable(), nil), true)
	for _, halfLife := range []int64{1, 101, 1e9, hour, 1<<53 + 1, math.MaxInt64} {
		for _, threshold := range []float64{0, 0x1p-33, 0x1p-32, .001, .1, .5, .9, 1 - 0x1p-16, 1, math.NaN()} {
			cutoff := computeThresholdAgeNanos(DecayFunctionExponential, halfLife, threshold)
			band := compileVisibilityAgeBand(DecayFunctionExponential, halfLife, cutoff, threshold)
			cb := &CompiledBinding{Function: DecayFunctionExponential, HalfLifeNanos: halfLife, VisibilityThreshold: threshold, visibilityBand: band}
			ages := []int64{0, 1, halfLife / 2, halfLife, math.MaxInt64}
			if cutoff > 0 && cutoff < math.MaxInt64 {
				ages = append(ages, cutoff-1, cutoff, cutoff+1)
			}
			if band.hiddenFrom != 0 {
				ages = append(ages, band.visibleThrough-1, band.visibleThrough, band.visibleThrough+1,
					band.hiddenFrom-1, band.hiddenFrom, band.hiddenFrom+1)
				_, decided := s.fastVisibility(cb, ScopeNode, VisibilityInput{ScoringTimeNanos: cutoff})
				require.False(t, decided, "the exact cutoff must use the reference")
			}
			for _, age := range ages {
				got, decided := s.fastVisibility(cb, ScopeNode, VisibilityInput{ScoringTimeNanos: age})
				if decided {
					want := s.score(cb, "", ScopeNode, 0, 0, age, nil, nil).SuppressionEligible
					require.Equal(t, want, got, "half-life=%d threshold=%g age=%d", halfLife, threshold, age)
				}
			}
		}
	}
}

func TestVisibilityUsesCompiledNodeEdgeAndPropertyCutoffs(t *testing.T) {
	bundles := map[string]*DecayProfileBundle{
		"hour": {Name: "hour", HalfLifeSeconds: 3600, DecayEnabled: true, VisibilityThreshold: .5},
		"slow": {Name: "slow", HalfLifeSeconds: 36000, DecayEnabled: true, VisibilityThreshold: .5},
	}
	bindings := map[string]*DecayProfileBinding{
		"node": {Name: "node", TargetLabels: []string{"Memory"}, ProfileRef: "hour",
			PropertyRules: []DecayProfilePropertyRule{{PropertyPath: "summary", ProfileRef: "slow"}}},
		"edge": {Name: "edge", IsEdge: true, TargetEdgeType: "LINK", ProfileRef: "hour"},
	}
	s := buildTestScorer(t, true, bundles, bindings, nil, nil)
	label := []string{"Memory"}
	summary := "summary"
	age := 5 * hour
	node := VisibilityInput{ID: "node", Labels: label, ScoringTimeNanos: age}
	edge := VisibilityInput{ID: "edge", IsEdge: true, EdgeType: "LINK", ScoringTimeNanos: age}
	nodeBinding := s.resolver.ResolveNode(label)
	edgeBinding := s.resolver.ResolveEdge("LINK")
	propertyBinding := s.resolver.ResolveProperty(label, summary)
	require.Positive(t, nodeBinding.visibilityBand.hiddenFrom)
	require.Positive(t, edgeBinding.visibilityBand.hiddenFrom)
	require.Greater(t, propertyBinding.visibilityBand.hiddenFrom, nodeBinding.visibilityBand.hiddenFrom)
	require.True(t, s.Visibility(node).SuppressionEligible)
	require.True(t, s.Visibility(edge).SuppressionEligible)
	node.Property = &summary
	require.False(t, s.Visibility(node).SuppressionEligible)
}

func TestVisibilityFallsBackForPromotionAndInverseDecay(t *testing.T) {
	s := NewScorer(NewResolver(NewBindingTable(), nil), true)
	cutoff := computeThresholdAgeNanos(DecayFunctionExponential, hour, .5)
	binding := CompiledBinding{Function: DecayFunctionExponential, HalfLifeNanos: hour, VisibilityThreshold: .5,
		visibilityBand: compileVisibilityAgeBand(DecayFunctionExponential, hour, cutoff, .5)}
	input := VisibilityInput{ScoringTimeNanos: 5 * hour}
	hidden, decided := s.fastVisibility(&binding, ScopeNode, input)
	require.True(t, hidden && decided)
	binding.DecayFloor = .5
	hidden, decided = s.fastVisibility(&binding, ScopeNode, input)
	require.True(t, !hidden && decided)
	binding.PromotionPolicy = &PromotionPolicyDef{Enabled: true}
	_, decided = s.fastVisibility(&binding, ScopeNode, input)
	require.False(t, decided)
	binding.PromotionPolicy = nil
	binding.HalfLifeNanos = -hour
	_, decided = s.fastVisibility(&binding, ScopeNode, input)
	require.False(t, decided)
}

func BenchmarkVisibilityRead(b *testing.B) {
	cutoff := computeThresholdAgeNanos(DecayFunctionExponential, hour, .5)
	bt := NewBindingTable()
	bt.SetNode("Memory", &CompiledBinding{Function: DecayFunctionExponential, HalfLifeNanos: hour, VisibilityThreshold: .5,
		visibilityBand: compileVisibilityAgeBand(DecayFunctionExponential, hour, cutoff, .5)})
	s := NewScorer(NewResolver(bt, nil), true)
	input := VisibilityInput{ID: "node", Labels: []string{"Memory"}, ScoringTimeNanos: 5 * hour}
	b.Run("full_score", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = s.ScoreNode(input.ID, input.Labels, nil, 0, 0, input.ScoringTimeNanos).SuppressionEligible
		}
	})
	b.Run("visibility_only", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = s.Visibility(input).SuppressionEligible
		}
	})
}
