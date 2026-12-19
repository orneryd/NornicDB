package replication_test

import (
	"testing"

	fixture "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestReplicatedDatabaseSchema(t *testing.T) {
	dir := t.TempDir()
	for _, phase := range []string{"initial", "reopen"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			base, err := fixture.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(dir))
			require.NoError(t, err)
			defer base.Close()
			if phase == "initial" {
				require.NoError(t, base.GetSchema().AddPropertyIndex("catalog_code", "Book", []string{"code"}))
				require.NoError(t, base.GetSchema().RegisterTokens(ctx, []string{"Catalog"}, []string{"LISTS"}))
				_, err = base.CreateNode(ctx, &storage.Node{ID: "library:item", Labels: []string{"Book"}, Properties: map[string]any{"code": "abc"}})
				require.NoError(t, err)
				require.NoError(t, base.GetSchemaForNamespace("library").AddUniqueConstraint("book_id", "Book", "isbn"))
			}
			replica := replication.NewReplicatedEngine(base, nil, 0)
			view := storage.NewNamespacedEngine(replica, "library")
			schema := view.GetSchema()
			require.Same(t, base.GetSchemaForNamespace("library"), schema)
			require.False(t, schema.KnowsGraphTokens([]string{"Catalog"}, nil))
			require.False(t, schema.KnowsGraphTokens(nil, []string{"LISTS"}))
			require.True(t, schema.MaintainsPropertyIndex("Book", "isbn"))
			require.False(t, schema.MaintainsPropertyIndex("Book", "code"))
			require.True(t, storage.NewNamespacedEngine(replica, "nornic").GetSchema().KnowsGraphTokens([]string{"Catalog"}, []string{"LISTS"}))
			executor := cypher.NewStorageExecutor(view)
			result, err := executor.Execute(ctx, "MATCH (b:Book {code: 'abc'}) RETURN b.code", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"abc"}}, result.Rows)
		})
	}
}
