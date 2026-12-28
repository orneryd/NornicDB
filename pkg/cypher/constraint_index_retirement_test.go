package cypher

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Retire the selected declaration after selection and before the pending view
// opens. The context boundary is synchronous and does not depend on timing.
type retireSelectedIndexContext struct {
	context.Context
	once   sync.Once
	retire func()
	fired  bool
}

func (c *retireSelectedIndexContext) Err() error {
	var pcs [32]uintptr
	n := runtime.Callers(2, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	pending, lookup := false, false
	for {
		f, more := frames.Next()
		pending = pending || strings.Contains(f.Function, "SchemaManager).beginPendingRead")
		lookup = lookup || strings.Contains(f.Function, "SchemaManager).lookupPropertyIndex") || strings.Contains(f.Function, "SchemaManager).PropertyIndexLookupAnyLabel")
		if !more {
			break
		}
	}
	if pending && lookup {
		c.once.Do(func() { c.fired = true; c.retire() })
	}
	return c.Context.Err()
}

func TestConstraintIndexRetirementPreservesMatch(t *testing.T) {
	for _, shared := range []bool{false, true} {
		for _, label := range []string{"Doc", ""} {
			name := "standalone/" + label
			if shared {
				name = "shared/" + label
			}
			t.Run(name, func(t *testing.T) {
				b, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir(), LowMemory: true}))
				require.NoError(t, err)
				store := storage.NewNamespacedEngine(b, "test")
				e := NewStorageExecutor(store)
				seed := "CREATE (:Doc {k:'x'}),(:Doc:Other {k:'y'}),(:Other {k:'x'}),(:Outside {k:'x'}),({k:'x'})"
				if label == "" {
					// A label-free index union is admitted only when an indexed
					// label covers the namespace. Keep that proof valid so this
					// test actually retires a selected index. The separate whole-
					// graph test below covers nodes outside the indexed labels.
					seed = "CREATE (:Doc {k:'x'}),(:Doc:Other {k:'y'})"
				}
				_, err = e.Execute(t.Context(), seed, nil)
				require.NoError(t, err)
				def := &storage.SchemaDefinition{PropertyIndexes: []storage.SchemaPropertyIndexDef{{Name: "legacy", Label: "Doc", Properties: []string{"k"}}, {Name: "other", Label: "Other", Properties: []string{"k"}}}}
				if shared {
					def.Constraints = []storage.Constraint{{Name: "uk", Label: "Doc", Type: storage.ConstraintUnique, Properties: []string{"k"}}}
				}
				sm := b.GetSchemaForNamespace("test")
				require.NoError(t, sm.ReplaceDefinitionDurable(t.Context(), store, def))
				ctx := &retireSelectedIndexContext{Context: t.Context(), retire: func() { require.NoError(t, sm.DropIndex("legacy")) }}
				pattern := "(n {k:'x'})"
				if label != "" {
					pattern = "(n:Doc {k:'x'})"
				}
				result, err := e.Execute(ctx, "MATCH "+pattern+" RETURN n", nil)
				require.NoError(t, err)
				require.True(t, ctx.fired, "test must retire the selected index at read admission")
				require.Len(t, result.Rows, 1, "retiring the selected index must preserve the matching node")
				node, ok := result.Rows[0][0].(*storage.Node)
				require.True(t, ok)
				require.Equal(t, "x", node.Properties["k"])
				require.Equal(t, []string{"Doc"}, node.Labels)
			})
		}
	}
}

// Per-label postings cannot answer an unlabeled MATCH over nodes outside all
// indexed labels. Preserve that complete public result independently of whether
// the optimizer selects an index, both before and after a declaration is removed.
func TestConstraintIndexRetirementPreservesWholeGraphMatch(t *testing.T) {
	for _, shared := range []bool{false, true} {
		name := "standalone"
		if shared {
			name = "shared"
		}
		t.Run(name, func(t *testing.T) {
			b, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir(), LowMemory: true}))
			require.NoError(t, err)
			store := storage.NewNamespacedEngine(b, "test")
			e := NewStorageExecutor(store)
			_, err = e.Execute(t.Context(), "CREATE (:Doc {k:'x',tag:'doc'}),(:Doc:Other {k:'y',tag:'nonmatch'}),(:Other {k:'x',tag:'other'}),(:Outside {k:'x',tag:'outside'}),({k:'x',tag:'unlabeled'})", nil)
			require.NoError(t, err)
			def := &storage.SchemaDefinition{PropertyIndexes: []storage.SchemaPropertyIndexDef{{Name: "legacy", Label: "Doc", Properties: []string{"k"}}, {Name: "other", Label: "Other", Properties: []string{"k"}}}}
			if shared {
				def.Constraints = []storage.Constraint{{Name: "uk", Label: "Doc", Type: storage.ConstraintUnique, Properties: []string{"k"}}}
			}
			require.NoError(t, b.GetSchemaForNamespace("test").ReplaceDefinitionDurable(t.Context(), store, def))
			for _, phase := range []string{"before_drop", "after_drop"} {
				t.Run(phase, func(t *testing.T) {
					if phase == "after_drop" {
						_, err := e.Execute(t.Context(), "DROP INDEX legacy", nil)
						require.NoError(t, err)
					}
					ctx := &retireSelectedIndexContext{Context: t.Context(), retire: func() {}}
					result, err := e.Execute(ctx, "MATCH (n {k:'x'}) RETURN n.tag", nil)
					require.NoError(t, err)
					require.False(t, ctx.fired, "no indexed label covers this namespace, so no label-index union may be admitted")
					require.ElementsMatch(t, [][]interface{}{{"doc"}, {"other"}, {"outside"}, {"unlabeled"}}, result.Rows,
						"label-local postings must not omit nonindexed or unlabeled graph matches")
				})
			}
		})
	}
}
