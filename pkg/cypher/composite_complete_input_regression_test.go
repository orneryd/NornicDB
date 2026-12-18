package cypher

import (
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestCompositeAdministrationConsumesCompleteInput(t *testing.T) {
	for _, parser := range []string{"nornic", "antlr"} {
		for _, command := range []string{
			"CREATE COMPOSITE DATABASE complete_input IF NOT EXISTS invalid_suffix",
			"ALTER COMPOSITE DATABASE complete_input DROP ALIAS kept invalid_suffix",
		} {
			t.Run(parser+"/"+command, func(t *testing.T) {
				previous := config.GetParserType()
				config.SetParserType(parser)
				t.Cleanup(func() { config.SetParserType(previous) })
				manager, err := multidb.NewDatabaseManager(t.Context(), newTestMemoryEngine(t), nil)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, manager.Close()) })
				refs := []multidb.ConstituentRef{{Alias: "kept", DatabaseName: "nornic", Type: "local", AccessMode: "read_write"}}
				require.NoError(t, manager.CreateCompositeDatabase(t.Context(), "complete_input", refs))
				engine, err := manager.GetStorage("nornic")
				require.NoError(t, err)
				executor := NewStorageExecutor(engine)
				executor.SetDatabaseManager(&testDatabaseManagerAdapter{manager: manager})
				_, err = executor.Execute(t.Context(), command, nil)
				assert.Error(t, err, "invalid trailing source must not be accepted")
				if err != nil {
					assert.Equal(t, "Neo.ClientError.Statement.SyntaxError", errorStatusCode(err))
				}
				actual, readErr := manager.GetCompositeConstituents("complete_input")
				require.NoError(t, readErr)
				assert.Equal(t, refs, actual, "invalid administration input must preserve the existing alias")
				_, err = executor.Execute(t.Context(), "CREATE COMPOSITE DATABASE complete_input IF NOT EXISTS ALIAS ignored FOR DATABASE missing_runtime_target", nil)
				require.NoError(t, err, "a syntactically valid no-op must not validate an unused target")
				actual, err = manager.GetCompositeConstituents("complete_input")
				require.NoError(t, err)
				require.Equal(t, refs, actual)
			})
		}
	}
}

func TestStandaloneAliasDropConsumesCompleteInput(t *testing.T) {
	for _, parser := range []string{"nornic", "antlr"} {
		for _, exists := range []bool{true, false} {
			t.Run(parser+"/"+map[bool]string{true: "existing", false: "missing"}[exists], func(t *testing.T) {
				previous := config.GetParserType()
				config.SetParserType(parser)
				t.Cleanup(func() { config.SetParserType(previous) })
				manager := newAliasTestDatabaseManager(t)
				require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "drop_target"}))
				if exists {
					require.NoError(t, manager.CreateAlias(t.Context(), "kept", "drop_target"))
				}
				before := manager.ListAliases("drop_target")
				executor := NewStorageExecutor(newTestMemoryEngine(t))
				executor.SetDatabaseManager(manager)
				_, err := executor.Execute(t.Context(), "DROP ALIAS kept IF EXISTS FOR DATABASE AT 'http://example.invalid'", nil)
				assert.Error(t, err, "trailing options must not bypass complete input admission")
				if err != nil {
					assert.Equal(t, "Neo.ClientError.Statement.SyntaxError", errorStatusCode(err))
				}
				assert.Equal(t, before, manager.ListAliases("drop_target"), "rejected input must preserve aliases")
				_, err = executor.Execute(t.Context(), "DROP ALIAS kept IF EXISTS FOR DATABASE", nil)
				require.NoError(t, err)
				require.Empty(t, manager.ListAliases("drop_target"))
			})
		}
	}
}

func TestConditionalCatalogCommands(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec, manager, _ := newCreateDatabaseRegressionExecutor(t)
		run := func(query string) *ExecuteResult {
			t.Helper()
			plan, err := exec.Execute(t.Context(), "EXPLAIN "+query, nil)
			require.NoError(t, err, query)
			require.Empty(t, plan.Columns, query)
			result, err := exec.Execute(t.Context(), query, nil)
			require.NoError(t, err, query)
			require.Empty(t, result.Columns, query)
			require.Empty(t, result.Rows, query)
			return result
		}
		run("CREATE DATABASE example")
		run("CREATE ALIAS localview IF NOT EXISTS FOR DATABASE example")
		run("CREATE ALIAS localview IF NOT EXISTS FOR DATABASE nornic")
		require.Equal(t, "example", manager.ListAliases("")["localview"])
		run("CREATE ALIAS example IF NOT EXISTS FOR DATABASE nornic")
		require.NotContains(t, manager.ListAliases(""), "example")
		run("CREATE COMPOSITE DATABASE emptygraph")
		require.True(t, manager.IsCompositeDatabase("emptygraph"))
		listing, err := exec.Execute(t.Context(), "SHOW CONSTITUENTS FOR COMPOSITE DATABASE emptygraph", nil)
		require.NoError(t, err)
		require.NotEmpty(t, listing.Columns)
		require.Empty(t, listing.Rows)
		run("CREATE COMPOSITE DATABASE emptygraph IF NOT EXISTS")
		for _, q := range []string{
			"CREATE ALIAS localview FOR DATABASE example",
			"CREATE ALIAS localview IF NOT EXISTS trailing FOR DATABASE nornic",
			"CREATE ALIAS newview IF NOT EXISTS FOR DATABASE absent",
			"DROP COMPOSITE DATABASE emptygraph IF EXISTS trailing",
			"DROP COMPOSITE DATABASE example IF EXISTS",
			"CREATE COMPOSITE DATABASE emptygraph",
		} {
			_, err := exec.Execute(t.Context(), q, nil)
			require.Error(t, err, q)
		}
		require.True(t, manager.IsCompositeDatabase("emptygraph"))
		require.True(t, manager.Exists("example"))
		run("DROP COMPOSITE DATABASE emptygraph IF EXISTS")
		require.False(t, manager.Exists("emptygraph"))
		run("DROP COMPOSITE DATABASE emptygraph IF EXISTS")
		run("DROP ALIAS localview")
		run("DROP ALIAS localview IF EXISTS")
		run("DROP DATABASE example")
		run("DROP DATABASE example IF EXISTS")
		_, err = exec.Execute(t.Context(), "DROP COMPOSITE DATABASE emptygraph", nil)
		require.Error(t, err)
	})
}
