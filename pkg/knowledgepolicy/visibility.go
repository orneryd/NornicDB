package knowledgepolicy

import (
	"context"

	math "github.com/orneryd/nornicdb/pkg/math/libm"
)

// visibilityAgeBand separates ages whose scores are safely on opposite sides
// of the threshold. Ages inside it use the reference floating-point scorer.
type visibilityAgeBand struct {
	visibleThrough int64
	hiddenFrom     int64
}

func compileVisibilityAgeBand(fn DecayFunction, halfLife, cutoff int64, threshold float64) visibilityAgeBand {
	// Bound the log and the exponent at the cutoff to ordinary values.
	if fn != DecayFunctionExponential || halfLife <= 0 || !(threshold >= 0x1p-32 && threshold <= 1-0x1p-16) || cutoff < 0 {
		return visibilityAgeBand{}
	}
	// Widen in both age and half-life units. A relative gap of at least
	// 2^-20 half-lives gives a relative score gap much larger than rounding
	// in the int64 conversion, float64 arithmetic, and libm Log/Exp.
	guard := (halfLife >> 20) + (cutoff >> 20) + 4
	if cutoff < guard || cutoff >= math.MaxInt64-guard {
		return visibilityAgeBand{}
	}
	band := visibilityAgeBand{visibleThrough: cutoff - guard, hiddenFrom: cutoff + guard}
	// Validate the margin with the same scorer used for ordinary reads.
	margin := threshold * 0x1p-24
	if !(exponentialDecay(band.visibleThrough, halfLife) >= threshold+margin &&
		exponentialDecay(band.hiddenFrom, halfLife) <= threshold-margin) {
		return visibilityAgeBand{}
	}
	return band
}

// VisibilityInput carries the data required for a storage visibility decision.
type VisibilityInput struct {
	ID               string
	Labels           []string
	EdgeType         string
	IsEdge           bool
	Property         *string
	Properties       map[string]interface{}
	AccessMeta       *AccessMetaEntry
	CreatedAtNanos   int64
	VersionAtNanos   int64
	ScoringTimeNanos int64
}

// VisibilityDecision reports whether the policy suppresses the target and
// whether the caller should instead use its explicit suppression flag.
type VisibilityDecision struct {
	SuppressionEligible bool
	NoDecay             bool
}

// Visibility evaluates a storage filter without computing a score when the
// compiled cutoff can decide it. Explanations and ranking use the Score APIs.
func (s *Scorer) Visibility(input VisibilityInput) VisibilityDecision {
	scope := ScopeNode
	if input.Property != nil {
		scope = ScopeProperty
	} else if input.IsEdge {
		scope = ScopeEdge
	}
	var binding *CompiledBinding
	if s.decayEnabled {
		if input.IsEdge {
			binding = s.resolver.ResolveEdge(input.EdgeType)
		} else {
			binding = s.resolver.ResolveNode(input.Labels)
		}
		if input.Property != nil {
			binding = resolvePropertyOverride(binding, *input.Property)
			input.Properties = nil
		}
	}
	if hidden, decided := s.fastVisibility(binding, scope, input); decided {
		return VisibilityDecision{SuppressionEligible: hidden}
	}
	res := s.score(binding, input.ID, scope, input.CreatedAtNanos, input.VersionAtNanos, input.ScoringTimeNanos, input.AccessMeta, input.Properties)
	return VisibilityDecision{SuppressionEligible: res.SuppressionEligible, NoDecay: res.NoDecay}
}

func (s *Scorer) fastVisibility(cb *CompiledBinding, scope ScopeType, input VisibilityInput) (hidden, decided bool) {
	if cb == nil || cb.NoDecay || cb.Function != DecayFunctionExponential || cb.HalfLifeNanos <= 0 ||
		(cb.PromotionPolicy != nil && cb.PromotionPolicy.Enabled) {
		return false, false
	}
	age := scoringAge(cb, input.CreatedAtNanos, input.VersionAtNanos, input.ScoringTimeNanos, input.AccessMeta)
	switch {
	case cb.HasNoDecayProperty, cb.DecayFloor >= cb.VisibilityThreshold:
	case cb.DecayFloor != 0 || cb.visibilityBand.hiddenFrom == 0:
		return false, false
	case age <= cb.visibilityBand.visibleThrough:
	case age >= cb.visibilityBand.hiddenFrom:
		hidden = true
	default:
		return false, false
	}
	if metrics := s.resolveMetrics(); metrics != nil {
		kind := scopeToEntityKind(scope)
		if hidden {
			metrics.IncScored(kind, "suppressed", s.database)
			metrics.IncSuppression(kind, "below_threshold", s.database)
		} else {
			metrics.IncScored(kind, "visible", s.database)
		}
		metrics.ObserveDecayScoreSampledLazy(context.Background(), kind, s.database, func() float64 {
			return computeFinalScore(exponentialDecay(age, cb.HalfLifeNanos), 1, 0, 1, cb.DecayFloor)
		})
	}
	return hidden, true
}
