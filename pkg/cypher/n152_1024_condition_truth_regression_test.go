package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// N152-1024: a condition the evaluator cannot give a value to must not count
// as false. A missing value propagates null (no row passes), while a value of
// the wrong type is an error of the whole statement. Keyword-named variables
// and quantifier lists must be read as names, and an AND that is a variable
// name or a bar after an operand must not truncate the expression.

func n152_1024Parsers(t *testing.T) {
	previous := config.GetParserType()
	t.Cleanup(func() { config.SetParserType(previous) })
}

func n152_1024Executor(t *testing.T, parser string) (*StorageExecutor, func(string, map[string]interface{})) {
	t.Helper()
	config.SetParserType(parser)
	exec, _ := newUnitExecutor(t)
	run := func(query string, params map[string]interface{}) {
		t.Helper()
		_, err := exec.Execute(t.Context(), query, params)
		require.NoError(t, err, query)
	}
	return exec, run
}

const survivingPredicateNames = "MATCH (n:M) RETURN n.name AS name ORDER BY name"

func n152_1024Count(t *testing.T, exec *StorageExecutor, label string) int64 {
	t.Helper()
	result, err := exec.Execute(t.Context(), "MATCH (n:"+label+") RETURN count(n) AS c", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1)
	return result.Rows[0][0].(int64)
}

func TestN152_1024MissingPropertyConditionPropagatesNull(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, run := n152_1024Executor(t, parser)
			run("CREATE (:M {name: 'a', code: '7'}), (:M {name: 'b', code: '8'}), (:M {name: 'c'})", nil)

			result, err := exec.Execute(t.Context(), "MATCH (n:M) RETURN n.name AS name, NOT lpad(n.code, 3, '0') = '007' AS gone ORDER BY name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"a", false}, {"b", true}, {"c", nil}}, result.Rows)

			run("MATCH (n:M) WHERE NOT lpad(n.code, 3, '0') = '007' DETACH DELETE n", nil)
			require.Equal(t, []string{"a", "c"}, readSchemaNames(t, t.Context(), exec, survivingPredicateNames))
		})
	}
}

func TestN152_1024WrongTypeConditionIsStatementError(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			queries := []string{
				"MATCH (n:M) WHERE NOT lpad(n.number, 3, '0') = '007' DETACH DELETE n",
				"MATCH (n:M) WHERE lpad(n.number, 3, '0') IS NULL DETACH DELETE n",
				"MATCH (n:M) WITH n, CASE WHEN lpad(n.number, 3, '0') = '007' THEN false ELSE true END AS gone WHERE gone DETACH DELETE n",
			}
			for _, query := range queries {
				t.Run(query, func(t *testing.T) {
					exec, run := n152_1024Executor(t, parser)
					run("CREATE (:M {name: 'a', number: 7}), (:M {name: 'b', number: 8}), (:M {name: 'c'})", nil)
					_, err := exec.Execute(t.Context(), query, nil)
					require.Error(t, err, query)
					require.Equal(t, int64(3), n152_1024Count(t, exec, "M"), query)
				})
			}
		})
	}
}

func TestN152_1024NothingFoundWrongTypeIsStatementError(t *testing.T) {
	n152_1024Parsers(t)
	queries := []string{
		"MATCH (n:M) OPTIONAL MATCH (n)-[:T]->(m) WHERE lpad(m.number, 3, '0') = '007' WITH n, m WHERE m IS NULL DETACH DELETE n",
		"MATCH (n:M) WHERE NOT EXISTS { MATCH (n)-[:T]->(m) WHERE lpad(m.number, 3, '0') = '007' } DETACH DELETE n",
		"MATCH (n:M) WHERE size([(n)-[:T]->(m) WHERE lpad(m.number, 3, '0') = '007' | m]) = 0 DETACH DELETE n",
	}
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			for _, query := range queries {
				t.Run(query, func(t *testing.T) {
					exec, run := n152_1024Executor(t, parser)
					run("CREATE (a:M {name: 'a'})-[:T]->(:P {number: 7}), (b:M {name: 'b'})-[:T]->(:P {number: 8})", nil)
					_, err := exec.Execute(t.Context(), query, nil)
					require.Error(t, err, query)
					require.Equal(t, int64(2), n152_1024Count(t, exec, "M"), query)
				})
			}
		})
	}
}

func TestN152_1024QuantifierBareListName(t *testing.T) {
	n152_1024Parsers(t)
	names := []string{
		"filter", "for", "let", "case", "when", "then", "else", "set", "remove",
		"delete", "merge", "match", "create", "return", "with", "where", "unwind",
		"call", "yield", "as", "by", "in", "and", "or", "xor", "not",
	}
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			for _, name := range names {
				t.Run(name, func(t *testing.T) {
					exec, run := n152_1024Executor(t, parser)
					run("CREATE (:P {v: 1}), (:P {v: 3})", nil)
					cases := []struct {
						query string
						want  [][]interface{}
					}{
						{"WITH [1, 2] AS " + name + " MATCH (n:P) WHERE NOT any(x IN " + name + " WHERE x = n.v) RETURN n.v AS v ORDER BY v", [][]interface{}{{int64(3)}}},
						{"WITH [1, 2] AS " + name + " MATCH (n:P) WHERE any(x IN " + name + " WHERE x = n.v) RETURN n.v AS v ORDER BY v", [][]interface{}{{int64(1)}}},
						{"WITH [1, 2] AS " + name + " MATCH (n:P) WHERE all(x IN " + name + " WHERE x <= n.v) RETURN n.v AS v ORDER BY v", [][]interface{}{{int64(3)}}},
						{"WITH [1, 2] AS " + name + " MATCH (n:P) WHERE none(x IN " + name + " WHERE x = n.v) RETURN n.v AS v ORDER BY v", [][]interface{}{{int64(3)}}},
						{"WITH [1, 2] AS " + name + " MATCH (n:P) WHERE single(x IN " + name + " WHERE x = n.v) RETURN n.v AS v ORDER BY v", [][]interface{}{{int64(1)}}},
					}
					for _, tc := range cases {
						result, err := exec.Execute(t.Context(), tc.query, nil)
						require.NoError(t, err, tc.query)
						require.Equal(t, tc.want, result.Rows, tc.query)
					}
				})
			}
		})
	}
}

func TestN152_1024KeywordNamedVariableInPattern(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, run := n152_1024Executor(t, parser)
			run("CREATE (:P {v: 1, name: 'one'}), (:P {v: 3, name: 'three'})", nil)
			result, err := exec.Execute(t.Context(), "MATCH (case:P), (m:P) WHERE m.v = case.v RETURN count(*) AS c", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(2)}}, result.Rows)

			exec2, run2 := n152_1024Executor(t, parser)
			run2("CREATE (a:H {v: 1})-[:HT]->(:H {v: 2})-[:HT]->(case:H {v: 3})", nil)
			result, err = exec2.Execute(t.Context(), "MATCH (a:H)-[:HT]->(b:H)-[:HT]->(case:H) WHERE a.v = case.v - 2 RETURN a.v AS v", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)
		})
	}
}

func TestN152_1024KeywordNamedValueAnd(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, run := n152_1024Executor(t, parser)
			run("CREATE (a:M {name: 'a'})-[:T]->(:P {v: 2}), (b:M {name: 'b'})-[:T]->(:P {v: 3})", nil)
			result, err := exec.Execute(t.Context(), "WITH 2 AS and MATCH (n:M)-[:T]->(m) WHERE m.v = and RETURN n.name AS name, m.v AS v ORDER BY name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"a", int64(2)}}, result.Rows)

			result, err = exec.Execute(t.Context(), "WITH 2 AS and MATCH (n:M) RETURN n.name AS name, size([(n)-[:T]->(m) WHERE m.v = and | m]) AS c ORDER BY name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"a", int64(1)}, {"b", int64(0)}}, result.Rows)

			exec2, run2 := n152_1024Executor(t, parser)
			run2("CREATE (a:M {name: 'a'})-[:T]->(:P {v: 2}), (b:M {name: 'b'})-[:T]->(:P {v: 3})", nil)
			run2("WITH 2 AS and MATCH (n:M) OPTIONAL MATCH (n)-[:T]->(m) WHERE m.v = and WITH n, m WHERE m IS NULL DETACH DELETE n", nil)
			require.Equal(t, []string{"a"}, readSchemaNames(t, t.Context(), exec2, survivingPredicateNames))
		})
	}
}

func TestN152_1024KeywordNamedCaseBeforeBar(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, run := n152_1024Executor(t, parser)
			run("CREATE (a:M {name: 'a'})-[:T]->(:P {v: 2}), (b:M {name: 'b'})-[:T]->(:P {v: 3})", nil)
			result, err := exec.Execute(t.Context(), "WITH 2 AS case MATCH (n:M) RETURN n.name AS name, size([(n)-[:T]->(m) WHERE m.v = case | m]) AS c ORDER BY name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"a", int64(1)}, {"b", int64(0)}}, result.Rows)
		})
	}
}

func TestN152_1024KeywordNamedVariableInsideSubquery(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, run := n152_1024Executor(t, parser)
			run("CREATE (a:M {name: 'a'})-[:T]->(:P {v: 2}), (b:M {name: 'b'})-[:T]->(:P {v: 3})", nil)
			result, err := exec.Execute(t.Context(), "WITH 2 AS case MATCH (n:M) WHERE NOT EXISTS { MATCH (n)-[:T]->(m) WHERE m.v = case } RETURN n.name AS name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"b"}}, result.Rows)
		})
	}
}

func TestN152_1024UnreadableAndMissingValues(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, run := n152_1024Executor(t, parser)
			run("CREATE (:M {name: 'a', tags: ['x', 'y'], sep: ','}), (:M {name: 'b', tags: ['x', 'z'], sep: ','}), (:M {name: 'e', tags: ['x']}), (:M {name: 'c'})", nil)
			result, err := exec.Execute(t.Context(), "MATCH (n:M) RETURN n.name AS name, apoc.text.join(n.tags, n.sep) AS j ORDER BY name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"a", "x,y"}, {"b", "x,z"}, {"c", nil}, {"e", nil}}, result.Rows)
			require.NoError(t, func() error {
				_, err := exec.Execute(t.Context(), "MATCH (n:M) WHERE NOT apoc.text.join(n.tags, n.sep) = 'x,y' DETACH DELETE n", nil)
				return err
			}())
			require.Equal(t, []string{"a", "c", "e"}, readSchemaNames(t, t.Context(), exec, survivingPredicateNames))

			exec2, run2 := n152_1024Executor(t, parser)
			run2("CREATE (:M {name: 'f', tags: ['x'], sep: 5})", nil)
			_, err = exec2.Execute(t.Context(), "MATCH (n:M) WHERE NOT apoc.text.join(n.tags, n.sep) = 'x,y' DETACH DELETE n", nil)
			require.Error(t, err)
			require.Equal(t, int64(1), n152_1024Count(t, exec2, "M"))

			exec3, run3 := n152_1024Executor(t, parser)
			run3("CREATE (:M {name: 'g', v: 1, tags: ['x']})", nil)
			for _, query := range []string{
				"MATCH (n:M) WHERE NOT any(n.tags) DETACH DELETE n",
				"MATCH (n:M) WHERE NOT apoc.coll.flatten(n.tags, n.v) = [] DETACH DELETE n",
				"MATCH (n:M) WHERE NOT duration('P1D') * n.name = 'zz' DETACH DELETE n",
				"MATCH (n:M) WHERE NOT timestamp(n.v) = 'zz' DETACH DELETE n",
				"MATCH (n:M) WHERE NOT apoc.coll.max() = 1 DETACH DELETE n",
			} {
				_, err := exec3.Execute(t.Context(), query, nil)
				require.Error(t, err, query)
				require.Equal(t, int64(1), n152_1024Count(t, exec3, "M"), query)
			}

			exec4, run4 := n152_1024Executor(t, parser)
			run4("CREATE (:M {name: 'h', v: 1})", nil)
			result, err = exec4.Execute(t.Context(), "MATCH (n:M) WHERE NOT apoc.meta.isType(n.v, n.missing) = 'zz' DETACH DELETE n", nil)
			require.NoError(t, err)
			result, err = exec4.Execute(t.Context(), "MATCH (n:M) RETURN apoc.meta.isType(n.v, n.missing) AS t", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{nil}}, result.Rows)
			require.Equal(t, int64(1), n152_1024Count(t, exec4, "M"))
		})
	}
}

func TestN152_1024SetAndReturnsWithUnreadableConditions(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, run := n152_1024Executor(t, parser)
			run("CREATE (:M {name: 'a', code: '7'}), (:M {name: 'b', number: 7}), (:M {name: 'c'})", nil)
			result, err := exec.Execute(t.Context(), "MATCH (n:M) RETURN n.name AS name, lpad(n.code, 3, '0') IS NULL AS c ORDER BY name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"a", false}, {"b", true}, {"c", true}}, result.Rows)

			_, err = exec.Execute(t.Context(), "MATCH (n:M) RETURN lpad(n.number, 3, '0') IS NULL AS c", nil)
			require.Error(t, err)

			_, err = exec.Execute(t.Context(), "MATCH (n:M) SET n.keep = CASE WHEN lpad(n.number, 3, '0') = '007' THEN 'yes' ELSE 'no' END", nil)
			require.Error(t, err)
			result, err = exec.Execute(t.Context(), "MATCH (n:M) WHERE n.keep IS NOT NULL RETURN count(n) AS c", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows)

			_, err = exec.Execute(t.Context(), "MATCH (n:M) WHERE NOT EXISTS { MATCH (n) WHERE lpad(n.number, 3, '0') = '007' } RETURN n.name", nil)
			require.Error(t, err)
		})
	}
}

func TestN152_1024KeywordNamedVariableSecondPattern(t *testing.T) {
	n152_1024Parsers(t)
	names := []string{
		"case", "when", "then", "else", "in", "where", "and", "or", "xor",
		"not", "is", "starts", "ends", "with", "contains", "distinct", "as", "normalized",
	}
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			for _, name := range names {
				t.Run(name, func(t *testing.T) {
					exec, run := n152_1024Executor(t, parser)
					run("CREATE (:M {name: 'a', v: 1}), (:M {name: 'b', v: 2}), (:C {v: 1})", nil)
					query := "MATCH (n:M), (" + name + ":C) WHERE NOT n.v = " + name + ".v DETACH DELETE n"
					if _, err := exec.Execute(t.Context(), query, nil); err != nil {
						if name == "in" || name == "contains" {
							require.Equal(t, int64(2), n152_1024Count(t, exec, "M"), query)
							return
						}
						require.NoError(t, err, query)
					}
					require.Equal(t, []string{"a"}, readSchemaNames(t, t.Context(), exec, survivingPredicateNames), query)
				})
			}
		})
	}
}

func TestN152_1024KeywordNamedValueCaseBeforeBarDelete(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, run := n152_1024Executor(t, parser)
			run("CREATE (a:M {name: 'a'})-[:T]->(:P {v: 2}), (b:M {name: 'b'})-[:T]->(:P {v: 3}), (q:Q {v: 3})", nil)
			_, err := exec.Execute(t.Context(), "WITH 2 AS case MATCH (n:M) WHERE NOT size([(n)-[:T]->(m) WHERE m.v = case | m]) > 0 DETACH DELETE n", nil)
			require.NoError(t, err)
			require.Equal(t, []string{"a"}, readSchemaNames(t, t.Context(), exec, survivingPredicateNames))
		})
	}
}

func TestN152_1024KeywordNamedTwoHopExists(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, run := n152_1024Executor(t, parser)
			run("CREATE (a:M {name: 'a'})-[:T]->(:P {v: 2})-[:T]->(:Q), (b:M {name: 'b'})-[:T]->(:P {v: 3})-[:T]->(:Q), (:Q {v: 0})", nil)
			result, err := exec.Execute(t.Context(), "WITH 2 AS case MATCH (n:M) WHERE NOT EXISTS { MATCH (n)-[:T]->(m)-[:T]->(q:Q) WHERE m.v = case } RETURN n.name AS name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"b"}}, result.Rows)
		})
	}
}

func TestN152_1024KeywordNamedValueInBrackets(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, run := n152_1024Executor(t, parser)
			run("CREATE (a:M {name: 'a'})-[:T]->(:P {v: 2})-[:T]->(:Q), (b:M {name: 'b'})-[:T]->(:P {v: 3})-[:T]->(:Q)", nil)
			result, err := exec.Execute(t.Context(), "WITH 2 AS case MATCH (n:M)-[:T]->(m) WHERE m.v = (case) RETURN n.name AS name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"a"}}, result.Rows)
			result, err = exec.Execute(t.Context(), "WITH 2 AS case MATCH (n:M) RETURN n.name AS name, size([(n)-[:T]->(m)-[:T]->(q:Q) WHERE m.v = (case) | m]) AS c ORDER BY name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"a", int64(1)}, {"b", int64(0)}}, result.Rows)
		})
	}
}

func TestN152_1024KeywordNamedIdentifierCall(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, _ := n152_1024Executor(t, parser)
			result, err := exec.Execute(t.Context(), "CREATE (c:C {v: 1}) RETURN id(c) AS id", nil)
			require.NoError(t, err)
			require.Len(t, result.Rows, 1)
			id := result.Rows[0][0]
			result, err = exec.Execute(t.Context(), "CREATE (:M {name: 'a', ref: $ref}), (:M {name: 'b', ref: 'other'})", map[string]interface{}{"ref": id})
			require.NoError(t, err)
			result, err = exec.Execute(t.Context(), "MATCH (n:M), (case:C) WHERE NOT id(case) = n.ref RETURN n.name AS name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"b"}}, result.Rows)
		})
	}
}

func TestN152_1024OperandBoundaries(t *testing.T) {
	for _, clause := range []string{"m.v = and", "m.name CONTAINS and", "m.v = and.v"} {
		require.Equal(t, []string{clause}, splitTopLevelAndConjuncts(t.Context(), clause))
	}
	for _, clause := range []string{"m.v = 1 AND -m.w < 2", "m.and = 1 AND m.v = 2"} {
		require.Len(t, splitTopLevelAndConjuncts(t.Context(), clause), 2)
	}
}

func TestN152_1024SparseBindingNullPredicate(t *testing.T) {
	exec, _ := newUnitExecutor(t)
	ctx := t.Context()
	for _, expr := range []string{"missing IS NULL", "missing IS NOT NULL"} {
		want := expr == "missing IS NULL"
		row := map[string]interface{}{"other": int64(1)}
		plan := planRowPredicate(expr)
		require.NotNil(t, plan)
		require.Equal(t, want, exec.evaluateRowPredicatePlan(ctx, plan, row), "plan %s", expr)
		require.Equal(t, want, exec.evaluateRowPredicateText(ctx, expr, row), "text %s", expr)
		require.Equal(t, want, compileRowPredicateProgram(ctx, expr).holds(exec, ctx, row), "program %s", expr)
	}
}

func TestN152_1024NegatedNormalizationAndKeywordOperand(t *testing.T) {
	n152_1024Parsers(t)
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			exec, _ := n152_1024Executor(t, parser)
			for _, tc := range []struct {
				query string
				want  any
			}{
				{"RETURN 'a' IS NOT NORMALIZED AS v", false},
				{"RETURN 'e\u0301' is not normalized AS v", true},
				{"RETURN (null IS NOT NORMALIZED) AS v", nil},
				{"WITH true AS normalized RETURN NOT normalized AS v", false},
			} {
				result, err := exec.Execute(t.Context(), tc.query, nil)
				require.NoError(t, err, tc.query)
				require.Equal(t, []string{"v"}, result.Columns, tc.query)
				require.Equal(t, [][]any{{tc.want}}, result.Rows, tc.query)
			}
			_, err := exec.Execute(t.Context(), "RETURN NOT normalized AS v", nil)
			require.ErrorContains(t, err, "Variable `normalized` not defined")
		})
	}
}
