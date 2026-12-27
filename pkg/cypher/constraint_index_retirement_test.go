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
				_, err = e.Execute(t.Context(), "CREATE (:Doc {k:'x'}),(:Doc:Other {k:'y'}),(:Other {k:'x'}),(:Outside {k:'x'}),({k:'x'})", nil)
				require.NoError(t, err)
				def := &storage.SchemaDefinition{PropertyIndexes: []storage.SchemaPropertyIndexDef{{Name: "legacy", Label: "Doc", Properties: []string{"k"}}, {Name: "other", Label: "Other", Properties: []string{"k"}}}}
				if shared {
					def.Constraints = []storage.Constraint{{Name: "uk", Label: "Doc", Type: storage.ConstraintUnique, Properties: []string{"k"}}}
				}
				sm := b.GetSchemaForNamespace("test")
				require.NoError(t, sm.ReplaceDefinitionDurable(t.Context(), store, def))
				ctx := &retireSelectedIndexContext{Context: t.Context(), retire: func() { require.NoError(t, sm.DropIndex("legacy")) }}
				pattern := "(n {k:'x'})"
				count := 4
				if label != "" {
					pattern = "(n:Doc {k:'x'})"
					count = 1
				}
				result, err := e.Execute(ctx, "MATCH "+pattern+" RETURN n", nil)
				require.NoError(t, err)
				require.True(t, ctx.fired, "test must retire the selected index at read admission")
				require.Len(t, result.Rows, count, "a retired or partial posting must fall back to the query's graph view")
			})
		}
	}
}
