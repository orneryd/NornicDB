package bolt

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// apoc.convert.toPythonJson writes 9,998 lists and maps in one another, as
// json.dumps of Python 3.13 on Linux does, and refuses more with an error of
// the statement: the server goes on, however deep the value is.
func TestPythonJSONNestingLimitBolt(t *testing.T) {
	store := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "json_depth")
	defer store.Close()
	_, port := startBoltIntegrationServer(t, store, boltIntegrationExplicitTx)
	ctx := context.Background()
	driver, err := neo4j.NewDriverWithContext(fmt.Sprintf("bolt://127.0.0.1:%d", port), neo4j.NoAuth())
	require.NoError(t, err)
	defer driver.Close(ctx)
	session := driver.NewSession(ctx, neo4j.SessionConfig{DatabaseName: "json_depth"})
	defer session.Close(ctx)
	single := func(query string, params map[string]any) (any, error) {
		result, err := session.Run(ctx, query, params)
		if err != nil {
			return nil, err
		}
		record, err := result.Single(ctx)
		if err != nil {
			return nil, err
		}
		return record.Values[0], nil
	}
	const limit = 9998
	for _, kind := range []string{"list", "map", "mixed"} {
		for _, depth := range []int{limit - 1, limit, limit + 1, 400000} {
			var value any = int64(1)
			var opening, closing []string
			for level := 0; level < depth; level++ {
				if kind == "list" || kind == "mixed" && level%2 == 0 {
					value, opening, closing = []any{value}, append(opening, "["), append(closing, "]")
				} else {
					value, opening, closing = map[string]any{"k": value}, append(opening, `{"k":`), append(closing, "}")
				}
			}
			for _, profile := range []string{"python-canonical", "python-sorted"} {
				text, err := single("RETURN apoc.convert.toPythonJson($value, {profile: $profile})", map[string]any{"value": value, "profile": profile})
				if depth > limit {
					require.ErrorContains(t, err, "nested more than 9998 levels deep", "%s %d %s", kind, depth, profile)
					var failure *neo4j.Neo4jError
					require.ErrorAs(t, err, &failure)
					require.Equal(t, "Neo.ClientError.Statement.ArgumentError", failure.Code)
					next, err := single("RETURN 1", nil)
					require.NoError(t, err, "the statement after the refusal")
					require.Equal(t, int64(1), next)
					continue
				}
				require.NoError(t, err, "%s %d %s", kind, depth, profile)
				var want strings.Builder
				for level := range opening {
					want.WriteString(opening[len(opening)-1-level])
				}
				want.WriteString("1" + strings.Join(closing, ""))
				if profile == "python-sorted" {
					require.Equal(t, strings.ReplaceAll(want.String(), ":", ": "), text, "%s %d", kind, depth)
				} else {
					require.Equal(t, want.String(), text, "%s %d", kind, depth)
				}
			}
		}
	}
}
