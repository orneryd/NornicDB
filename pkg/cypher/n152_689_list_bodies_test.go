package cypher

import (
	"context"
	"strconv"
	"strings"
	"testing"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/stretchr/testify/require"
)

// listBodyExecutor has ten Stock nodes, n 0 to 9, and a function testing.used(x) that
// notes what the statement uses and what it holds when it is called, and returns x. The procedure
// listbody.size(k) runs a statement of its own, with the context it got, that builds
// lists.
func listBodyExecutor(t *testing.T, used, held *[]int64) *StorageExecutor {
	t.Helper()
	resetTransactionMemory(t)
	e := newTransactionMemoryExecutor(t)
	for _, statement := range []string{
		"CREATE CONSTRAINT stock_id FOR (n:Stock) REQUIRE n.id IS UNIQUE",
		"UNWIND range(0, 9) AS i CREATE (:Stock {id: 'c' + toString(i), n: i})",
		"CREATE (:Total {sum: 0})",
	} {
		_, err := e.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	const name = "testing.used"
	builtInCypherFunctions[name] = struct{}{}
	t.Cleanup(func() { delete(builtInCypherFunctions, name) })
	cypherfn.Register(name, func(ctx context.Context, call cypherfn.Context, args []string) (interface{}, error) {
		if scope := memoryScopeFromContext(ctx); scope != nil {
			*used, *held = append(*used, scope.mark()), append(*held, scope.tracker.held.Load())
		}
		return call.Eval(args[0])
	}, cypherfn.CanonicalReads, cypherfn.ArgumentInputImage)
	t.Cleanup(ClearUserProcedures)
	require.NoError(t, RegisterUserProcedure(ProcedureSpec{Name: "listbody.size", Signature: "listbody.size(k :: INTEGER) :: (n :: INTEGER)", Mode: ProcedureModeRead, MinArgs: 1, MaxArgs: 1,
		Returns: []ProcedureColumn{{Name: "n", Type: "INTEGER"}}}, func(ctx context.Context, e *StorageExecutor, _ string, args []interface{}) (*ExecuteResult, error) {
		return e.Execute(ctx, "WITH reverse(range(1, $k)) AS own RETURN size(own) AS n", map[string]interface{}{"k": args[0]})
	}))
	return e
}

// A body that is run for each row builds a list and throws it away, or hands it on, to
// an expression around it that has lists too. What was taken for it is given back once:
// what the statement uses after 100 rows is the same for lists of 50 and of 500 numbers.
// The rows of a body stay counted until the statement ends, so it is not the same as
// before them; and a CALL keeps its rows with the lists in them, which count once.
func TestListsOfABodyAreGivenBackOnce(t *testing.T) {
	const thrown, handed, rows = "size(reverse(range(1, $size)))", "reverse(range(1, $size))", 100
	for name, value := range map[string]string{
		"thrown away":                  "head(COLLECT { MATCH (f:Stock {id: k}) WITH f, " + thrown + " AS s RETURN s })",
		"thrown away in a lookup":      "COUNT { MATCH (f:Stock {id: k}) WHERE " + thrown + " = $size } * $size",
		"thrown away after a hop":      "$size + COUNT { MATCH (f:Stock {id: k})-->(g) WHERE " + thrown + " = $size RETURN g }",
		"handed on":                    "size(head(COLLECT { MATCH (f:Stock {id: k}) RETURN " + handed + " AS l }))",
		"handed on by a comprehension": "size(head(COLLECT { MATCH (f:Stock {id: k}) RETURN [x IN range(1, $size) | x + f.n] AS l }))",
		"handed on by a reduce":        "size(head(COLLECT { MATCH (f:Stock {id: k}) RETURN reduce(a = [], x IN range(1, $size) | a + [x]) AS l }))",
		"beside another list":          "size(" + handed + ") - $size + head(COLLECT { MATCH (f:Stock {id: k}) WITH f, " + thrown + " AS s RETURN s })",
		"handed on twice":              "size(head(COLLECT { MATCH (f:Stock {id: k}) RETURN head(COLLECT { MATCH (g:Stock {id: f.id}) RETURN " + handed + " AS l }) AS m }))",
		"in a CALL in it":              "head(COLLECT { MATCH (f:Stock {id: k}) CALL (f) { WITH f WHERE f.n >= 0 RETURN " + thrown + " AS s } RETURN s })",
		"handed on by a CALL in it":    "size(head(COLLECT { MATCH (f:Stock {id: k}) CALL (f) { MATCH (g:Stock {id: f.id}) RETURN " + handed + " AS l } RETURN l }))",
		"in a loop":                    "reduce(a = 0, x IN range(1, 5) | a + size(head(COLLECT { MATCH (f:Stock {id: k}) RETURN range(1, $size / 5) AS l })))",
		"in a loop, in a lookup":       "reduce(a = 0, x IN range(1, 5) | a + COUNT { MATCH (f:Stock {id: k}) WHERE " + thrown + " = $size } * $size / 5)",
		"in a loop, in a CALL":         "reduce(a = 0, x IN range(1, 5) | a + head(COLLECT { MATCH (f:Stock {id: k}) CALL (f) { RETURN " + thrown + " AS s } RETURN s }) / 5)",
		"in a loop, of its own":        "reduce(a = 0, x IN range(1, 5) | a + head(COLLECT { CALL listbody.size($size + 0 * size(k)) YIELD n RETURN n }) / 5)",
		"in a statement of its own":    "head(COLLECT { CALL listbody.size($size + 0 * size(k)) YIELD n RETURN n })",
		"in a UNION":                   "size(head(COLLECT { MATCH (f:Stock {id: k}) RETURN " + handed + " AS l UNION ALL MATCH (g:Stock {id: k}) RETURN range(1, 3) AS l }))",
	} {
		t.Run(name, func(t *testing.T) {
			var used, held []int64
			e := listBodyExecutor(t, &used, &held)
			// A lookup runs no body, and one that calls a procedure is not kept.
			shares := !strings.Contains(name, "lookup") && !strings.Contains(name, "of its own")
			kept, limit := int64(0), int64(1<<20) // which has no room for 100 lists
			if name == "handed on by a CALL in it" {
				kept, limit = rows*(500-50)*valueSlotBytes, 32<<20
			}
			for owner, configure := range limitsOf(limit) {
				configure()
				for form, statement := range map[string]string{
					"RETURN": "UNWIND range(0, 100) AS i WITH i, 'c' + toString(i % 10) AS k RETURN sum(testing.used(0) + " + value + ") AS n",
					"WHERE":  "UNWIND range(0, 100) AS i WITH i, 'c' + toString(i % 10) AS k WHERE testing.used(0) + " + value + " = $size RETURN count(i) * $size AS n",
					"CALL":   "UNWIND range(0, 100) AS i CALL (i) { WITH 'c' + toString(i % 10) AS k RETURN testing.used(0) + " + value + " AS s } RETURN sum(s) AS n",
					"SET":    "UNWIND range(0, 100) AS i WITH i, 'c' + toString(i % 10) AS k MATCH (t:Total) SET t.sum = t.sum + testing.used(0) + " + value + " WITH t, count(i) AS c WITH t, t.sum AS n SET t.sum = 0 RETURN n",
					"CREATE": "UNWIND range(0, 100) AS i WITH i, 'c' + toString(i % 10) AS k CREATE (t:Made {n: testing.used(0) + " + value + "}) WITH collect(t) AS l RETURN reduce(a = 0, t IN l | a + t.n) AS n",
				} {
					if owner != "transaction" && form != "RETURN" {
						continue
					}
					var grown [2]int64
					for index, size := range []int{50, 500} {
						used, held = nil, nil
						result, err := e.Execute(t.Context(), strings.ReplaceAll(statement, "$size", strconv.Itoa(size)), nil)
						require.NoError(t, err, "%s, limit of the %s", form, owner)
						require.Equal(t, [][]interface{}{{int64((rows + 1) * size)}}, result.Rows, form)
						require.Len(t, used, rows+1, form)
						grown[index] = used[rows] - used[0]
						// Of a limit that statements share, one takes up to 1 MiB ahead: here
						// that is all of it, which leaves no room to keep anything.
						if form == "RETURN" && owner == "transaction" {
							require.Equal(t, shares, held[rows] >= pipelineRunBytes, "the rows share a set-up")
						}
						requirePoolsEmpty(t, "nornic")
					}
					want := kept
					if form == "CALL" && kept != 0 {
						want = 0 // the outer CALL gives back what its row's run took
					}
					t.Logf("LISTS %s | %s | %s: %d with 50, %d with 500", name, form, owner, grown[0], grown[1])
					require.Equal(t, want, grown[1]-grown[0], "%s, limit of the %s", form, owner)
				}
			}
		})
	}
}
