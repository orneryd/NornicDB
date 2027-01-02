package cypher

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// collectedFirst is statement with a path in its MATCH (n:T), which has the nodes of the label
// collected before the condition is asked: the same rows, with the same condition.
func collectedFirst(statement string) string {
	return strings.Replace(statement, "MATCH (n:T", "MATCH p = (n:T", 1)
}

// conditionNodes are nodes :T with values of several types, zeros and gaps.
func conditionNodes(t *testing.T, store storage.Engine, count int) {
	t.Helper()
	values := []any{int64(1), int64(2), int64(3), 2.5, nil, "x", int64(0), int64(-1)}
	for index := range count {
		properties := map[string]any{"id": fmt.Sprintf("t%03d", index), "b": int64(index % 4), "part": int64(index % 2), "list": []any{int64(index % 3), int64(7)}, "flag": index%3 == 0}
		if value := values[index%len(values)]; value != nil {
			properties["a"] = value
		}
		if index%5 != 0 {
			properties["s"] = strings.Repeat("xy", index%4) + "z"
		}
		labels := []string{"T"}
		if index%6 == 0 {
			labels = append(labels, "Other")
		}
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("t%03d", index)), Labels: labels, Properties: properties})
		require.NoError(t, err)
	}
}

// A condition that is asked while the label is read gives the rows, their order and the error
// that it gives when every node of the label has been collected first.
func TestConditionAskedWhileReadingAnswersAsAfterwards(t *testing.T) {
	covered := []string{"n.a > 2", "n.b = $k", "n.a <> n.b", "n.s STARTS WITH 'xy'", "n.s CONTAINS 'y'", "n.s ENDS WITH 'z'", "n.a IS NULL", "n.s IS NOT NULL", "n.b IN [1, 2, null]", "n.b IN n.list", "n.b + 1 < 3",
		"n.a + n.b > 2", "6 / n.b > 2", "size(n.s) + 1 > 3", "n.part = 1", "n.missing = 1", "n.s < 'y'", "n.flag = true", "n.b > 0 AND 6 / n.b > 2"}
	others := []string{"id(n) <> -1", "EXISTS { MATCH (n)-[:R]->() }", "toUpper(n.s) = 'Z'", "n:Other", "rand() >= 0", "size(n.s) > 2", "NOT (n.b = 1)", "any(v IN n.list WHERE v = n.b)", "n.flag"}
	for side, conditions := range map[bool][]string{true: covered, false: others} {
		for _, condition := range conditions {
			plan := planRowPredicate(condition)
			require.Equal(t, side, plan != nil && plan.complete, condition)
		}
	}
	forms := []string{
		"%s RETURN n.id AS i",
		"%s RETURN n.id AS i, n.b AS b ORDER BY b DESC, i",
		"%s RETURN n AS n",
		"%s RETURN n.id AS i LIMIT 3",
		"%s WITH n.b AS b, count(*) AS c RETURN b, c ORDER BY b",
		"%s WITH n WHERE n.b > 0 RETURN n.id AS i SKIP 1",
		"CALL { %s RETURN n.id AS i } RETURN i",
		"UNWIND [1, 2, null] AS x %s RETURN x, n.id AS i",
		"UNWIND [1, 2] AS x CALL (x) { %s RETURN n.id AS i } RETURN x, i",
		"%s SET n.seen = true RETURN n.id AS i",
		"%s CREATE (c:T {id: 'new', b: n.b}) RETURN n.id AS i",
	}
	random := rand.New(rand.NewSource(1467))
	pick := func(from []string) string { return from[random.Intn(len(from))] }
	var condition func(depth int, inner bool) string
	condition = func(depth int, inner bool) string {
		if depth == 0 || random.Intn(3) == 0 {
			if random.Intn(5) == 0 {
				return pick(others)
			}
			if inner && random.Intn(3) == 0 {
				return pick([]string{"n.b > x", "n.b = x", "x IS NULL"})
			}
			return pick(covered)
		}
		switch random.Intn(5) {
		case 0:
			return "NOT (" + condition(depth-1, inner) + ")"
		case 1:
			return "(" + condition(depth-1, inner) + " XOR " + condition(depth-1, inner) + ")"
		}
		return "(" + condition(depth-1, inner) + pick([]string{" AND ", " OR "}) + condition(depth-1, inner) + ")"
	}

	fixture := newDemandFixtureOf(t, 2)
	conditionNodes(t, fixture.store, 48)
	_, err := fixture.exec.Execute(t.Context(), "MATCH (a:T), (b:T) WHERE a.b = 1 AND b.b = 2 AND a.part = b.part + 1 CREATE (a)-[:R]->(b)", nil)
	require.NoError(t, err)
	writing := fixture.executorOver(t, fixture.store)
	viewing := NewStorageExecutor(&temporalViewportProbeEngine{Engine: fixture.store, visibleIDs: map[string]bool{"t001": true, "t002": true, "t005": true, "t010": true, "t012": true}})
	ways := []struct {
		name string
		exec *StorageExecutor
		ctx  context.Context
	}{
		{"plain", fixture.exec, t.Context()},
		{"after a write", writing, t.Context()},
		{"limited rights", fixture.exec, auth.WithFineGrainedRequest(t.Context(), cosineRights(t, "the-condition-side-hidden"))},
		{"another time", viewing, WithTemporalViewport(t.Context(), AsOfTemporalViewport(time.Now()))},
	}
	asked, answered, refused := 0, 0, 0
	for round := range 1200 {
		way, form := ways[round%len(ways)], pick(forms)
		where := condition(2, strings.Contains(form, " AS x "))
		pattern := pick([]string{"(n:T)", "(n:T)", "(n:T {part: 1})", "(n:T:Other)"})
		statement := fmt.Sprintf(form, "MATCH "+pattern+" WHERE "+where)
		run := func(statement string) (rows []string, text string) {
			begun := way.exec == writing || strings.Contains(form, " SET ") || strings.Contains(form, " CREATE ")
			if begun && way.name != "another time" {
				_, err := way.exec.Execute(t.Context(), "BEGIN", nil)
				require.NoError(t, err)
				defer func() {
					_, err := way.exec.Execute(t.Context(), "ROLLBACK", nil)
					require.NoError(t, err)
				}()
			}
			if way.exec == writing {
				_, err := way.exec.Execute(t.Context(), "MATCH (n:T {b: 1}) SET n.b = 2, n.a = null", nil)
				require.NoError(t, err)
			}
			result, err := way.exec.Execute(way.ctx, statement, map[string]any{"k": int64(round % 3)})
			if err != nil {
				return nil, err.Error()
			}
			return demandRows(result), ""
		}
		if way.name != "plain" && way.name != "after a write" && (strings.Contains(form, " SET ") || strings.Contains(form, " CREATE ")) {
			continue
		}
		want, refusal := run(collectedFirst(statement))
		got, text := run(statement)
		require.Equal(t, refusal, text, "%s: %s", way.name, statement)
		rows := len(want)
		if way.exec == writing && !strings.Contains(form, "ORDER BY") {
			// Without ORDER BY the order is open, and a scan may hand on what this transaction
			// has changed after everything else. So LIMIT and SKIP may choose other rows, too.
			if strings.Contains(form, "LIMIT") || strings.Contains(form, "SKIP") {
				require.Len(t, got, rows, "%s: %s", way.name, statement)
				want, got = nil, nil
			}
			slices.Sort(want)
			slices.Sort(got)
		}
		require.Equal(t, want, got, "%s: %s", way.name, statement)
		if plan := planRowPredicate(where); plan != nil && plan.complete {
			asked++
		}
		if refusal != "" {
			refused++
		} else if rows > 0 {
			answered++
		}
	}
	t.Logf("%d conditions can be asked while reading, %d statements answered with rows, %d refused", asked, answered, refused)
	require.Greater(t, asked, 300)
	require.Greater(t, answered, 300)
	require.Greater(t, refused, 30)
}

// The properties and the other labels of a pattern hold beside a condition, and a node of the
// server's own stays hidden, whether the label is read or an index on the property of the
// condition finds the nodes.
func TestConditionHoldsBesideItsPattern(t *testing.T) {
	const count = 48
	patterns := map[string]func(index int) bool{
		"(n:T {part: 1})":             func(index int) bool { return index%2 == 1 },
		"(n:T:Other)":                 func(index int) bool { return index%6 == 0 },
		"(n:T:Other {flag: true})":    func(index int) bool { return index%6 == 0 },
		"(n:T {part: 0, flag: true})": func(index int) bool { return index%6 == 0 },
	}
	conditions := map[string]func(b int) bool{
		"n.b > 1":                    func(b int) bool { return b > 1 },
		"n.b = 2":                    func(b int) bool { return b == 2 },
		"n.b IN [2, 3]":              func(b int) bool { return b >= 2 },
		"n.b > 0 AND size(n.id) = 4": func(b int) bool { return b > 0 },
	}
	for _, index := range []string{"", "CREATE INDEX condition_b FOR (n:T) ON (n.b)"} {
		store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
		exec := NewStorageExecutor(store)
		if index != "" {
			_, err := exec.Execute(t.Context(), index, nil)
			require.NoError(t, err)
		}
		conditionNodes(t, store, count)
		for b := range 4 { // the server's own nodes, which fit everything else
			_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("own%d", b)), Labels: []string{"T", "Other", "_internal"},
				Properties: map[string]any{"id": fmt.Sprintf("own%d", b), "b": int64(b), "part": int64(b % 2), "flag": true}})
			require.NoError(t, err)
		}
		for pattern, fits := range patterns {
			for condition, meets := range conditions {
				want := []string{}
				for index := range count {
					if fits(index) && meets(index%4) {
						want = append(want, exactValue([]any{fmt.Sprintf("t%03d", index)}))
					}
				}
				statement := "MATCH " + pattern + " WHERE " + condition + " RETURN n.id AS i ORDER BY i"
				result, err := exec.Execute(t.Context(), statement, nil)
				require.NoError(t, err, statement)
				assert.Equal(t, want, demandRows(result), "index %q: %s", index, statement)
			}
		}
	}
}

// scanWatch sees what has happened after each node that a scan of a label has handed on.
type scanWatch struct {
	*storage.NamespacedEngine
	after func(ctx context.Context, visited int)
}

func (w *scanWatch) StreamNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*storage.Node) error) error {
	visited := 0
	return w.NamespacedEngine.StreamNodesByLabelProjected(ctx, label, properties, func(node *storage.Node) error {
		err := visit(node)
		visited++
		w.after(ctx, visited)
		return err
	})
}

// The condition is asked when a node is read, unless it may read the graph or the path, or
// gives another value each time. A request that ends stops the reading.
func TestConditionIsAskedWhileTheLabelIsRead(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	conditionNodes(t, store, 40)
	failedAt, visits := 0, 0
	var stop context.CancelFunc
	watch := &scanWatch{NamespacedEngine: store, after: func(ctx context.Context, visited int) {
		visits = visited
		if failedAt == 0 && getExpressionFailure(ctx) != nil {
			failedAt = visited
		}
		if stop != nil && visited == 3 {
			stop()
		}
	}}
	exec := NewStorageExecutor(watch)
	for statement, while := range map[string]bool{
		"MATCH (n:T) WHERE n.b / 0 > 1 RETURN n.id AS i":                                    true,
		"MATCH (n:T) WHERE n.b >= 0 AND n.b / 0 > 1 RETURN n.id AS i ORDER BY i":            true,
		"UNWIND [1, 2] AS x MATCH (n:T) WHERE n.b + x > 0 AND n.b / 0 > 1 RETURN n.id AS i": true,
		"MATCH (n:T) WHERE (n.b IN n.list) AND n.b / 0 > 0 RETURN n.id AS i":                true,
		"MATCH (n:T) WHERE NOT (n.b = 1) AND n.b / 0 > 0 RETURN n.id AS i":                  false,
		"MATCH p = (n:T) WHERE n.b / 0 > 1 RETURN n.id AS i":                                false,
		"MATCH (n:T) WHERE id(n) = id(n) AND n.b / 0 > 1 RETURN n.id AS i":                  false,
		"MATCH (n:T) WHERE EXISTS { MATCH (n) } AND n.b / 0 > 1 RETURN n.id AS i":           false,
	} {
		failedAt, visits = 0, 0
		_, err := exec.Execute(t.Context(), statement, nil)
		require.ErrorContains(t, err, "/ by zero", statement)
		require.Equal(t, while, failedAt > 0, statement)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stop = cancel
	_, err := exec.Execute(ctx, "MATCH (n:T) WHERE n.b >= 0 RETURN n.id AS i", nil)
	require.ErrorIs(t, err, context.Canceled)
	require.LessOrEqual(t, visits, 4)
}

// PROFILE says of the reading what was read, and of the clause what has passed, and the
// memory of a statement counts the rows, as when the nodes are collected first.
func TestConditionAskedWhileReadingKeepsTheNumbers(t *testing.T) {
	resetTransactionMemory(t)
	exec := newTransactionMemoryExecutor(t)
	conditionNodes(t, exec.storage, 200)
	numbers := func(statement string) (lines []string) {
		result, err := exec.Execute(t.Context(), "PROFILE "+statement, nil)
		require.NoError(t, err)
		plan := executionPlanFromResult(t, result)
		var walk func(operator *PlanOperator)
		walk = func(operator *PlanOperator) {
			if operator == nil {
				return
			}
			lines = append(lines, fmt.Sprint(operator.OperatorType, operator.ActualRows, operator.DBHits))
			for _, child := range operator.Children {
				walk(child)
			}
		}
		walk(plan.Root)
		return append(lines, fmt.Sprint(plan.TotalDBHits))
	}
	outcomes := map[string]bool{}
	for _, statement := range []string{
		"MATCH (n:T) WHERE n.b = 1 RETURN n.id AS i",
		"MATCH (n:T) WHERE n.b > 0 AND n.part = 1 WITH n ORDER BY n.id RETURN n.s AS s",
		"MATCH (n:T) WHERE n.b > 9 RETURN n.id AS i",
	} {
		SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{})
		got := numbers(statement)
		require.Equal(t, numbers(collectedFirst(statement)), got, statement)
		require.True(t, slices.ContainsFunc(got, func(line string) bool {
			return strings.HasPrefix(line, "NodeByLabelScan") && strings.Contains(line, "200")
		}), "%v", got)
		for limit := int64(1 << 10); limit < 4<<20; limit *= 2 {
			SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: &limit})
			outcome := func(statement string) string {
				_, err := exec.Execute(t.Context(), statement, nil)
				return errorStatusCode(err)
			}
			want := outcome(collectedFirst(statement))
			// A path is a value of the row, so its rows weigh more.
			if got := outcome(statement); got != want {
				require.Empty(t, got, "%d %s", limit, statement)
			}
			outcomes[outcome(statement)] = true
		}
	}
	require.Len(t, outcomes, 2, "some limits are enough and some are not")
}

// A condition over a property that decay hides is asked over what the statement can see.
func TestConditionAskedWhileReadingSeesNoDecayedValue(t *testing.T) {
	exec, _ := queryMemoryPolicyFixture(t)
	for _, statement := range []string{"MATCH (n:Fact) WHERE n.secret = 'hidden' RETURN n.display AS d ORDER BY d", "MATCH (n:Fact) WHERE n.secret IS NULL RETURN n.display AS d ORDER BY d", "MATCH (n:Fact) WHERE n.promote = true AND n.display <> 'a' RETURN n.display AS d ORDER BY d"} {
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
		control, err := exec.Execute(t.Context(), strings.Replace(statement, "MATCH (", "MATCH p = (", 1), nil)
		require.NoError(t, err)
		require.Equal(t, demandRows(control), demandRows(result), statement)
	}
}
