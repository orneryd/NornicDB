package cypher

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// These are admission component controls, not a claim that the public
// deferred-fact/comparison-cut owner is connected. They preserve the report's
// complete predicates rather than proving only an equality extraction helper.
func TestMutationNodeReadAdmissionCompletePredicate(t *testing.T) {
	executor := NewStorageExecutor(newTestMemoryEngine(t))
	for _, tc := range []struct {
		name, predicate       string
		before, after         map[string]any
		wantBefore, wantAfter bool
	}{
		{"range", "n.score > 2", map[string]any{"score": int64(0)}, map[string]any{"score": int64(5)}, false, true},
		{"rejected_range", "n.score > 10", nil, map[string]any{"score": int64(5)}, false, false},
		{"not", "NOT n.score = 5", map[string]any{"score": int64(5)}, map[string]any{"score": int64(0)}, false, true},
		{"disjunction", "n.score > 2 OR n.score < -5", map[string]any{"score": int64(0)}, map[string]any{"score": int64(5)}, false, true},
		{"function", "abs(n.score) > 2", map[string]any{"score": int64(0)}, map[string]any{"score": int64(5)}, false, true},
		{"function_rejected", "abs(n.score) > 10", nil, map[string]any{"score": int64(5)}, false, false},
		{"two_variables", "n.score > a.x", map[string]any{"score": int64(0)}, map[string]any{"score": int64(5)}, false, true},
		{"null", "n.mark IS NOT NULL", map[string]any{}, map[string]any{"mark": int64(1)}, false, true},
		{"prefix", "n.t STARTS WITH 'ab'", map[string]any{"t": "x"}, map[string]any{"t": "abc"}, false, true},
		{"membership_rejected", "n.score IN [10,11]", nil, map[string]any{"score": int64(5)}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			admission := mutationNodeReadAdmission{
				pattern:   nodePatternInfo{variable: "n", labels: []string{"Counted"}},
				predicate: compileRowPredicateProgram(ctx, tc.predicate),
			}
			other := &storage.Node{ID: "a", Properties: map[string]any{"x": int64(0)}}
			input := pipelineRow{"a": other, "literal": int64(17)}
			for _, phase := range []struct {
				properties map[string]any
				want       bool
			}{{tc.before, tc.wantBefore}, {tc.after, tc.wantAfter}} {
				var node *storage.Node
				if phase.properties != nil {
					node = &storage.Node{ID: "n", Labels: []string{"Counted"}, Properties: phase.properties}
				}
				accepted, err := admission.holds(ctx, executor, node, input)
				require.NoError(t, err)
				require.Equal(t, phase.want, accepted)
				require.Equal(t, pipelineRow{"a": other, "literal": int64(17)}, input, "the producer's binding map remains unchanged")
			}
		})
	}
}

func TestMutationNodeReadAdmissionPreservesPatternAndFailure(t *testing.T) {
	executor := NewStorageExecutor(newTestMemoryEngine(t))
	admission := mutationNodeReadAdmission{pattern: nodePatternInfo{variable: "n", labels: []string{"Counted"}, properties: map[string]any{"k": int64(1)}}}
	for _, node := range []*storage.Node{
		nil,
		{ID: "n", Labels: []string{"Other"}, Properties: map[string]any{"k": int64(1)}},
		{ID: "n", Labels: []string{"Counted"}, Properties: map[string]any{"k": int64(2)}},
	} {
		accepted, err := admission.holds(t.Context(), executor, node, nil)
		require.NoError(t, err)
		require.False(t, accepted)
	}
	node := &storage.Node{ID: "n", Labels: []string{"Counted"}, Properties: map[string]any{"k": int64(1)}}
	accepted, err := admission.holds(t.Context(), executor, node, nil)
	require.NoError(t, err)
	require.True(t, accepted)
	ctx := withExpressionFailureSlot(t.Context())
	original := errors.New("original predicate failure")
	recordExpressionFailure(ctx, original)
	accepted, err = admission.holds(ctx, executor, node, nil)
	require.ErrorIs(t, err, original)
	require.False(t, accepted)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	accepted, err = admission.holds(canceled, executor, node, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, accepted)
}

func TestMutationNodeReadAdmissionKeepsBoundIdentity(t *testing.T) {
	executor := NewStorageExecutor(newTestMemoryEngine(t))
	admission := mutationNodeReadAdmission{pattern: nodePatternInfo{variable: "n"}}
	candidate := &storage.Node{ID: "actual", Properties: map[string]any{"score": int64(5)}}
	for _, value := range []any{nil, int64(1), &storage.Node{ID: "other"}, (*storage.Node)(nil)} {
		accepted, err := admission.holds(t.Context(), executor, candidate, pipelineRow{"n": value})
		require.NoError(t, err)
		require.False(t, accepted, "a bound variable is not rebound to another candidate")
	}
	prior := &storage.Node{ID: "actual", Properties: map[string]any{"score": int64(0)}}
	admission.predicate = compileRowPredicateProgram(t.Context(), "n.score > 2")
	accepted, err := admission.holds(t.Context(), executor, candidate, pipelineRow{"n": prior})
	require.NoError(t, err)
	require.True(t, accepted, "the same identity is evaluated from the supplied comparison image")
	require.Equal(t, int64(0), prior.Properties["score"])
}

// This observer is installed in a real canonical predicate program. It
// checks the reservation at evaluation, not a sizing helper in isolation.
type mutationAdmissionBudgetPredicate struct {
	t       *testing.T
	tracker *transactionMemoryTracker
	want    int64
	calls   int
}

func (p *mutationAdmissionBudgetPredicate) holds(_ *StorageExecutor, _ context.Context, values map[string]interface{}) bool {
	p.calls++
	require.Equal(p.t, p.want, p.tracker.used.Load())
	require.Len(p.t, values, 3)
	return true
}

func TestMutationNodeReadAdmissionShallowBackingBudget(t *testing.T) {
	// The two large payloads are already owned by the input producer. The
	// new map borrows them; they must not be charged as fresh allocations.
	input := pipelineRow{"text": strings.Repeat("x", 1<<20), "other": &storage.Node{ID: "other", Properties: map[string]any{"large": strings.Repeat("y", 1<<20)}}}
	node := &storage.Node{ID: "n"}
	want := int64(mapHeaderBytes) + 3*(int64(unsafe.Sizeof(""))+int64(unsafe.Sizeof(any(nil)))+mapEntryBytes)
	for _, allowed := range []bool{false, true} {
		name := "refused_before_evaluation"
		if allowed {
			name = "borrowed_payloads_fit"
		}
		t.Run(name, func(t *testing.T) {
			resetTransactionMemory(t)
			limit := want
			if !allowed {
				limit--
			}
			SetDatabaseTransactionMemoryLimits("admission", DatabaseTransactionMemoryLimits{TransactionMax: &limit})
			tracker := newTestMemoryTracker("admission")
			t.Cleanup(func() { tracker.end(); requirePoolsEmpty(t, "admission") })
			scope := memoryScope{tracker: tracker}
			ctx := context.WithValue(withExpressionFailureSlot(t.Context()), memoryScopeKey{}, &scope)
			observer := &mutationAdmissionBudgetPredicate{t: t, tracker: tracker, want: want}
			admission := mutationNodeReadAdmission{pattern: nodePatternInfo{variable: "n"}, predicate: &rowPredicateProgram{root: observer}}
			accepted, err := admission.holds(ctx, NewStorageExecutor(newTestMemoryEngine(t)), node, input)
			if !allowed {
				requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
				require.False(t, accepted)
				require.Zero(t, observer.calls, "reservation failure precedes the map copy and predicate evaluation")
				return
			}
			require.NoError(t, err)
			require.True(t, accepted)
			require.Equal(t, 1, observer.calls)
			require.Zero(t, tracker.used.Load(), "temporary map backing ends with this evaluation")
			accepted, err = admission.holds(ctx, NewStorageExecutor(newTestMemoryEngine(t)), node, input)
			require.NoError(t, err)
			require.True(t, accepted)
			require.Equal(t, 2, observer.calls)
			require.Zero(t, tracker.used.Load(), "repeated admissions do not accumulate dead maps")
			require.Len(t, input, 2)
		})
	}
}

func TestMutationNodeReadAdmissionKeepsDatabaseIdentity(t *testing.T) {
	executor := NewStorageExecutor(newTestMemoryEngine(t))
	admission := mutationNodeReadAdmission{pattern: nodePatternInfo{variable: "n"}}
	candidate := &storage.Node{ID: "same"}
	candidate.SetRuntimeMetadata(storage.NodeRuntimeMetadata{Database: "selected"})
	for _, database := range []string{"selected", "foreign", ""} {
		previous := &storage.Node{ID: "same"}
		previous.SetRuntimeMetadata(storage.NodeRuntimeMetadata{Database: database})
		accepted, err := admission.holds(t.Context(), executor, candidate, pipelineRow{"n": previous})
		require.NoError(t, err)
		require.Equal(t, database == "selected", accepted)
		require.Equal(t, database, previous.RuntimeMetadata().Database)
	}
}
