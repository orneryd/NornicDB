package cypher

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/stretchr/testify/require"
)

func TestFabricConstituentInterpolation(t *testing.T) {
	for _, parser := range []struct {
		name string
		use  func() func()
	}{{"nornic", config.WithNornicParser}, {"antlr", config.WithANTLRParser}} {
		t.Run(parser.name, func(t *testing.T) {
			restore := parser.use()
			defer restore()
			exec := newFabricCallRowsExecutor(t)
			remoteExec := NewStorageExecutor(newTestMemoryEngine(t))
			remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				response := map[string]interface{}{"errors": []interface{}{}}
				if r.Method == http.MethodPost {
					var payload struct {
						Statements []struct {
							Statement  string
							Parameters map[string]interface{}
						}
					}
					if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					if strings.HasSuffix(r.URL.Path, "/tx") {
						response["commit"] = "http://" + r.Host + r.URL.Path + "/1/commit"
					}
					if len(payload.Statements) > 0 {
						stmt := payload.Statements[0]
						result, err := remoteExec.Execute(r.Context(), stmt.Statement, stmt.Parameters)
						if err != nil {
							response["errors"] = []map[string]string{{"code": "Neo.ClientError.Statement.SyntaxError", "message": err.Error()}}
						} else {
							data := make([]map[string]interface{}, 0, len(result.Rows))
							for _, row := range result.Rows {
								data = append(data, map[string]interface{}{"row": row, "meta": []interface{}{nil}})
							}
							response["results"] = []map[string]interface{}{{"columns": result.Columns, "data": data}}
						}
					}
				}
				_ = json.NewEncoder(w).Encode(response)
			}))
			t.Cleanup(remote.Close)
			mgr := exec.dbManager.(*testDatabaseManagerAdapter).manager
			require.NoError(t, mgr.AddConstituent(t.Context(), "comp", multidb.ConstituentRef{
				Alias: "remote", DatabaseName: "neo4j", Type: "remote", AccessMode: "read", URI: remote.URL,
			}))

			const expression = `RETURN s"x{1}y" AS v`
			const nestedMap = `RETURN s"{size(keys({k: v IN {a: 1} | k: v}))}" AS v`
			for _, mode := range []string{"autocommit", "explicit"} {
				t.Run(mode, func(t *testing.T) {
					runner := exec
					if mode == "explicit" {
						runner = fabricCallRowsCompositeExecutor(t, exec)
						_, err := runner.Execute(t.Context(), "BEGIN", nil)
						require.NoError(t, err)
					}
					for _, tc := range []struct {
						name, query, want string
					}{
						{"local", "USE comp.one " + expression, "x1y"},
						{"local_map", "USE comp.one " + nestedMap, "1"},
						{"remote_map", "USE comp.remote " + nestedMap, "1"},
						{"remote_call_map", "USE comp CALL { USE comp.remote " + nestedMap + " } RETURN v", "1"},
						{"plain_remote", "USE comp.remote RETURN 'plain' AS v", "plain"},
						{"remote", "USE comp.remote " + expression, "x1y"},
						{"remote_call", "USE comp CALL { USE comp.remote " + expression + " } RETURN v", "x1y"},
						{"remote_empty", `USE comp.remote RETURN s"" AS v`, ""},
						{"remote_parameter", `USE comp.remote RETURN s"{$word}" AS v`, "parameter"},
						{"remote_nested", `USE comp CALL { USE comp.remote RETURN s"{s"{{k: "}"} .k}"}" AS v } RETURN v`, "}"},
					} {
						t.Run(tc.name, func(t *testing.T) {
							result, err := runner.Execute(t.Context(), tc.query, map[string]interface{}{"word": "parameter"})
							require.NoError(t, err)
							require.Equal(t, []string{"v"}, result.Columns)
							require.Equal(t, [][]interface{}{{tc.want}}, result.Rows)
						})
					}
					t.Run("remote_unaliased", func(t *testing.T) {
						result, err := runner.Execute(t.Context(), `USE comp.remote RETURN s"x{1}y"`, nil)
						require.NoError(t, err)
						require.Equal(t, []string{`s"x{1}y"`}, result.Columns)
						require.Equal(t, [][]interface{}{{"x1y"}}, result.Rows)
					})
					if mode == "explicit" {
						_, err := runner.Execute(t.Context(), "COMMIT", nil)
						require.NoError(t, err)
					}
				})
			}
			for _, mode := range []string{"PROFILE", "EXPLAIN"} {
				t.Run(mode+"_local_map", func(t *testing.T) {
					result, err := exec.Execute(t.Context(), mode+" USE comp.one "+nestedMap, nil)
					require.NoError(t, err)
					require.Equal(t, []string{"v"}, result.Columns)
					if mode == "PROFILE" {
						require.Equal(t, [][]interface{}{{"1"}}, result.Rows)
					}
				})
			}
			t.Run("remote_profile", func(t *testing.T) {
				result, err := exec.Execute(t.Context(), "PROFILE USE comp.remote "+expression, nil)
				require.NoError(t, err)
				require.Equal(t, []string{"v"}, result.Columns)
				require.Equal(t, [][]interface{}{{"x1y"}}, result.Rows)
			})
		})
	}
}
