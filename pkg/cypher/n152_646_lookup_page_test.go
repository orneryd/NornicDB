package cypher

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestLookupPageN152646HighCardinality(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
	for _, query := range []string{
		"CREATE INDEX entity_id FOR (m:Entity) ON (m.id)",
		"CREATE INDEX doc_id FOR (d:Doc) ON (d.id)",
		"UNWIND range(0, 499) AS i CREATE (:Entity {id:i, doc_id:'d'+toString(i)})",
		"UNWIND range(0, 499) AS i CREATE (:Doc {id:'d'+toString(i)})",
	} {
		_, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
	}
	for _, query := range []string{
		"PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id LIMIT 10",
		"PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) WITH m,d ORDER BY m.id LIMIT 10 RETURN m.id,d.id",
		"PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id LIMIT 10",
	} {
		res, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
		require.Len(t, res.Rows, 10)
		if strings.Contains(query, "ORDER BY") {
			for index, row := range res.Rows {
				require.EqualValues(t, index, row[0], "ordered page row %d for %s", index, query)
				require.Equal(t, fmt.Sprintf("d%d", index), row[1], "ordered lookup row %d for %s", index, query)
			}
		}
		plan, ok := res.Metadata["plan"].(*ExecutionPlan)
		require.True(t, ok)
		require.True(t, plan.TotalDBHitsObserved)
		t.Logf("N152-646 indexed lookup page DB hits: %d (%s)", plan.TotalDBHits, query)
		require.Less(t, plan.TotalDBHits, int64(200), "page did full-label lookups for %s", query)
	}
}

// n152_646_fixture is a deterministic population for the lookup-page
// controls: every entity id is unique, entities whose id is a multiple of 7
// look up a document that doesn't exist (refill), and docs/links carry unique
// ids so an ordered page's expected rows are exactly the prefix of the
// unbounded statement's rows.
var n152_646_fixture = []string{
	"CREATE INDEX entity_id FOR (m:Entity) ON (m.id)",
	"CREATE INDEX doc_id FOR (d:Doc) ON (d.id)",
	"CREATE INDEX link_slot FOR (l:Link) ON (l.slot)",
	"UNWIND range(0, 59) AS i WITH i WHERE i % 7 <> 0 CREATE (:Entity {id:i, doc_id:'d'+toString(i), bucket: i % 3})",
	"UNWIND range(0, 59) AS i WITH i WHERE i % 7 = 0 CREATE (:Entity {id:i, doc_id:'none-'+toString(i), bucket: i % 3})",
	"UNWIND range(0, 59) AS i CREATE (:Doc {id:'d'+toString(i), tag: i % 4, slot: 's'+toString(i)})",
	"UNWIND range(0, 59) AS i CREATE (:Link {slot:'s'+toString(i), slug: 'g'+toString(i)})",
}

func newLookupPageExecutor(t *testing.T, setup ...string) *StorageExecutor {
	t.Helper()
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
	for _, query := range setup {
		if _, err := exec.Execute(t.Context(), query, nil); err != nil {
			t.Fatalf("setup %q: %v", query, err)
		}
	}
	return exec
}

func lookupPageCells(rows [][]interface{}) [][]string {
	out := make([][]string, len(rows))
	for i, row := range rows {
		cells := make([]string, len(row))
		for j, cell := range row {
			cells[j] = fmt.Sprint(cell)
		}
		out[i] = cells
	}
	return out
}

func lookupPageQuery(t *testing.T, exec *StorageExecutor, query string, params map[string]interface{}) [][]string {
	t.Helper()
	res, err := exec.Execute(t.Context(), query, params)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return lookupPageCells(res.Rows)
}

type lookupPageProfile struct {
	rows      [][]string
	hits      int64
	observed  bool
	operators []string
}

func profileLookupPageQuery(t *testing.T, exec *StorageExecutor, query string, params map[string]interface{}) lookupPageProfile {
	t.Helper()
	res, err := exec.Execute(t.Context(), query, params)
	if err != nil {
		t.Fatalf("profile query %q: %v", query, err)
	}
	plan, ok := res.Metadata["plan"].(*ExecutionPlan)
	if !ok {
		t.Fatalf("no profile plan for %q", query)
	}
	var operators []string
	var walk func(*PlanOperator)
	walk = func(op *PlanOperator) {
		if op == nil {
			return
		}
		operators = append(operators, op.OperatorType)
		for _, child := range op.Children {
			walk(child)
		}
	}
	walk(plan.Root)
	return lookupPageProfile{rows: lookupPageCells(res.Rows), hits: plan.TotalDBHits, observed: plan.TotalDBHitsObserved, operators: operators}
}

func hasPlanOperator(operators []string, want string) bool {
	for _, operator := range operators {
		if operator == want {
			return true
		}
	}
	return false
}

func TestLookupPageN152646PageControls(t *testing.T) {
	exec := newLookupPageExecutor(t, n152_646_fixture...)

	full := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id", nil)
	require.NotEmpty(t, full)
	// The fixture's first id that has a doc is 1 (0 is a missing lookup), so the
	// ordered page must refill past the missing lookups.
	require.Equal(t, "1", full[0][0])
	require.Equal(t, "2", full[1][0])

	t.Run("ordered RETURN refills past missing lookups", func(t *testing.T) {
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id LIMIT 7", nil)
		require.Equal(t, full[:7], got.rows)
		require.True(t, got.observed)
		require.Less(t, got.hits, int64(100), "ordered page must stream the driving index")
		require.True(t, hasPlanOperator(got.operators, "NodeByIdSeek"), "ordered page must read the driving index: %v", got.operators)
		require.NotContains(t, got.operators, "NodeByLabelScan", "ordered page must not scan the driving label: %v", got.operators)
	})

	t.Run("ordered RETURN skip and limit window", func(t *testing.T) {
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id SKIP 3 LIMIT 4", nil)
		require.Equal(t, full[3:7], got.rows)
		require.True(t, got.observed)
		require.Less(t, got.hits, int64(100), "skip window must refill from the driving index")
	})

	t.Run("unordered RETURN stops after the page", func(t *testing.T) {
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id LIMIT 7", nil)
		require.Len(t, got.rows, 7)
		require.True(t, got.observed)
		require.Less(t, got.hits, int64(100), "unordered page must stream the driving label")
		seen := map[string]bool{}
		for _, row := range got.rows {
			key := strings.Join(row, "|")
			require.False(t, seen[key], "unordered page repeated a row: %v", got.rows)
			seen[key] = true
		}
		exists := map[string]bool{}
		for _, row := range full {
			exists[strings.Join(row, "|")] = true
		}
		for _, row := range got.rows {
			require.True(t, exists[strings.Join(row, "|")], "unordered page row %v is not a lookup result", row)
		}
	})

	t.Run("RETURN alias orders the page", func(t *testing.T) {
		query := "RETURN m.id AS entity, d.id AS document ORDER BY entity LIMIT 5"
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) "+query, nil)
		want := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id AS entity, d.id AS document ORDER BY entity", nil)
		require.Equal(t, want[:5], got.rows)
		require.Less(t, got.hits, int64(100), "aliased ordered page must stream")
	})

	t.Run("LIMIT parameter orders the page", func(t *testing.T) {
		params := map[string]interface{}{"n": 6}
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id LIMIT $n", params)
		require.Equal(t, full[:6], got.rows)
		require.Less(t, got.hits, int64(100), "parameterized page must stream")
	})

	t.Run("zero limit reads no rows", func(t *testing.T) {
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id LIMIT 0", nil)
		require.Empty(t, got.rows)
		require.Less(t, got.hits, int64(100), "an empty page reads nothing")
	})

	t.Run("ordered WITH window", func(t *testing.T) {
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) WITH m,d ORDER BY m.id SKIP 2 LIMIT 5 RETURN m.id,d.id", nil)
		require.Equal(t, full[2:7], got.rows)
		require.True(t, got.observed)
		require.Less(t, got.hits, int64(100), "ordered WITH window must stream")
	})

	t.Run("unordered WITH window stops after the page", func(t *testing.T) {
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) WITH m,d LIMIT 5 RETURN m.id,d.id", nil)
		require.Len(t, got.rows, 5)
		require.Less(t, got.hits, int64(100), "unordered WITH window must stream")
	})

	t.Run("three linked lookups refill", func(t *testing.T) {
		query := "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) MATCH (l:Link {slot:d.slot}) RETURN m.id,d.id,l.slug ORDER BY m.id LIMIT 5"
		fullLinked := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) MATCH (l:Link {slot:d.slot}) RETURN m.id,d.id,l.slug ORDER BY m.id", nil)
		got := profileLookupPageQuery(t, exec, "PROFILE "+query, nil)
		require.Equal(t, fullLinked[:5], got.rows)
		require.Less(t, got.hits, int64(100), "chained lookup page must stream")
	})

	t.Run("WHERE on a lookup keeps exact rows", func(t *testing.T) {
		fullTagged := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) WHERE d.tag = 2 RETURN m.id,d.id ORDER BY m.id", nil)
		require.NotEmpty(t, fullTagged)
		got := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) WHERE d.tag = 2 RETURN m.id,d.id ORDER BY m.id LIMIT 5", nil)
		require.Equal(t, fullTagged[:5], got)
	})

	t.Run("WHERE on the driving MATCH keeps exact rows", func(t *testing.T) {
		fullBucket := lookupPageQuery(t, exec, "MATCH (m:Entity) WHERE m.bucket = 1 MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id", nil)
		require.NotEmpty(t, fullBucket)
		got := lookupPageQuery(t, exec, "MATCH (m:Entity) WHERE m.bucket = 1 MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id LIMIT 5", nil)
		require.Equal(t, fullBucket[:5], got)
	})

	t.Run("WHERE after a WITH window filters the taken page", func(t *testing.T) {
		got := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) WITH m,d ORDER BY m.id LIMIT 8 WHERE d.tag = 1 RETURN m.id,d.id", nil)
		var want [][]string
		for _, row := range full[:8] {
			index := 0
			_, err := fmt.Sscanf(row[1], "d%d", &index)
			require.NoError(t, err)
			if index%4 == 1 {
				want = append(want, row)
			}
		}
		require.Equal(t, want, got)
	})

	t.Run("descending order keeps exact rows", func(t *testing.T) {
		want := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id DESC", nil)
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id DESC LIMIT 4", nil)
		require.Equal(t, want[:4], got.rows)
	})

	t.Run("multi-key order keeps exact rows", func(t *testing.T) {
		want := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id, d.id", nil)
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id, d.id LIMIT 4", nil)
		require.Equal(t, want[:4], got.rows)
	})

	t.Run("order on the lookup variable keeps exact rows", func(t *testing.T) {
		want := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY d.id", nil)
		got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY d.id LIMIT 4", nil)
		require.Equal(t, want[:4], got.rows)
	})

	t.Run("DISTINCT keeps exact rows", func(t *testing.T) {
		want := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN DISTINCT m.id ORDER BY m.id", nil)
		got := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN DISTINCT m.id ORDER BY m.id LIMIT 5", nil)
		require.Equal(t, want[:5], got)
	})

	t.Run("aggregation keeps exact rows", func(t *testing.T) {
		want := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id, count(d) AS docs ORDER BY m.id", nil)
		got := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id, count(d) AS docs ORDER BY m.id LIMIT 5", nil)
		require.Equal(t, want[:5], got)
	})

	t.Run("limit beyond the population returns every row", func(t *testing.T) {
		got := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id LIMIT 1000", nil)
		require.Equal(t, full, got)
	})
}

func TestLookupPageN152646Fanout(t *testing.T) {
	exec := newLookupPageExecutor(t,
		"CREATE INDEX entity_id FOR (m:Entity) ON (m.id)",
		"CREATE INDEX doc_id FOR (d:Doc) ON (d.id)",
		"UNWIND range(0, 9) AS i CREATE (:Entity {id:i, doc_id:'k'+toString(i)})",
		"UNWIND range(0, 9) AS i CREATE (:Doc {id:'k'+toString(i), part: 0})",
		"UNWIND range(0, 9) AS i WITH i WHERE i % 2 = 0 CREATE (:Doc {id:'k'+toString(i), part: 1})",
	)
	full := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id,d.part ORDER BY m.id", nil)
	require.Len(t, full, 15)

	got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id,d.part ORDER BY m.id LIMIT 10", nil)
	require.Len(t, got.rows, 10)
	require.Less(t, got.hits, int64(100), "fan-out page must stream")

	// The ordered keys of the first 10 rows are fixed by the fixture: ids 0..5
	// contribute 2+1+2+1+2+1 rows and the 10th row is one of id 6's two docs.
	var keys []string
	for _, row := range got.rows {
		keys = append(keys, row[0])
	}
	require.Equal(t, []string{"0", "0", "1", "2", "2", "3", "4", "4", "5", "6"}, keys)

	// Every row below the boundary is complete; the boundary tie keeps one of
	// its two rows, and every page row is a real lookup row.
	fullCount := map[string]int{}
	for _, row := range full {
		fullCount[strings.Join(row, "|")]++
	}
	pageCount := map[string]int{}
	for _, row := range got.rows {
		pageCount[strings.Join(row, "|")]++
	}
	for key, count := range pageCount {
		require.LessOrEqual(t, count, fullCount[key], "page row %s is not a lookup row", key)
	}
	for _, row := range full {
		if row[0] <= "5" {
			require.Equal(t, 1, pageCount[strings.Join(row, "|")], "row %v below the page boundary is missing", row)
		}
	}
	boundary := 0
	for _, row := range got.rows {
		if row[0] == "6" {
			boundary++
		}
	}
	require.Equal(t, 1, boundary, "the page boundary must take exactly one of id 6's two docs")
}

func TestLookupPageN152646EmptyLookups(t *testing.T) {
	exec := newLookupPageExecutor(t,
		"CREATE INDEX entity_id FOR (m:Entity) ON (m.id)",
		"CREATE INDEX doc_id FOR (d:Doc) ON (d.id)",
		"UNWIND range(0, 19) AS i CREATE (:Entity {id:i, doc_id:'none-'+toString(i)})",
		"CREATE (:Doc {id:'other'})",
	)
	for _, query := range []string{
		"MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id LIMIT 10",
		"MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) WITH m,d ORDER BY m.id LIMIT 10 RETURN m.id,d.id",
		"MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id LIMIT 10",
	} {
		got := profileLookupPageQuery(t, exec, "PROFILE "+query, nil)
		require.Empty(t, got.rows, "query %q", query)
	}
}

func TestLookupPageN152646NullSortProperty(t *testing.T) {
	exec := newLookupPageExecutor(t,
		"CREATE INDEX entity_id FOR (m:Entity) ON (m.id)",
		"CREATE INDEX doc_id FOR (d:Doc) ON (d.id)",
		"UNWIND range(1, 3) AS i CREATE (:Entity {id:i, doc_id:'d'+toString(i)})",
		"UNWIND range(4, 8) AS i CREATE (:Entity {doc_id:'d'+toString(i)})",
		"UNWIND range(1, 8) AS i CREATE (:Doc {id:'d'+toString(i)})",
	)
	got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id LIMIT 6", nil)
	require.Len(t, got.rows, 6)
	require.True(t, got.observed)
	require.Less(t, got.hits, int64(100), "null-key page must stream after the ordered index")
	require.Equal(t, []string{"1", "2", "3"}, []string{got.rows[0][0], got.rows[1][0], got.rows[2][0]})
	seen := map[string]bool{"d1": true, "d2": true, "d3": true}
	for _, row := range got.rows[3:] {
		require.Equal(t, "<nil>", row[0], "null sort keys must sort last ascending: %v", got.rows)
		require.False(t, seen[row[1]], "null-key row repeated: %v", got.rows)
		require.True(t, strings.HasPrefix(row[1], "d"), "unexpected doc id %v", row[1])
		seen[row[1]] = true
	}
}

func TestLookupPageN152646UnorderedSortPropertyValues(t *testing.T) {
	exec := newLookupPageExecutor(t,
		"CREATE INDEX entity_id FOR (m:Entity) ON (m.id)",
		"CREATE INDEX doc_id FOR (d:Doc) ON (d.id)",
		"CREATE (:Entity {id: [1, 2], doc_id:'dlist'})",
		"CREATE (:Entity {id: 'x', doc_id:'dstring'})",
		"CREATE (:Entity {id: 5, doc_id:'dnumber'})",
		"CREATE (:Doc {id:'dlist'}), (:Doc {id:'dstring'}), (:Doc {id:'dnumber'})",
	)
	want := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id", nil)
	require.Len(t, want, 3)
	got := profileLookupPageQuery(t, exec, "PROFILE MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id LIMIT 2", nil)
	require.Equal(t, want[:2], got.rows, "a list-valued sort key must fall back to ordering the actual values")
	require.True(t, hasPlanOperator(got.operators, "NodeByLabelScan"), "unordered index values must use the ordering scan: %v", got.operators)
}

func TestLookupPageN152646ImportsAndSubqueries(t *testing.T) {
	exec := newLookupPageExecutor(t, n152_646_fixture...)
	// A correlated subquery imports m: the body's MATCHes are not a page over
	// the statement's own seed row.
	res, err := exec.Execute(t.Context(), `
		MATCH (m:Entity) WHERE m.id < 5
		CALL {
			WITH m
			MATCH (d:Doc {id:m.doc_id})
			RETURN m.id AS entity, d.id AS document ORDER BY entity LIMIT 2
		}
		RETURN entity, document ORDER BY entity
	`, nil)
	require.NoError(t, err)
	var got []string
	for _, row := range res.Rows {
		got = append(got, fmt.Sprint(row[0], "/", row[1]))
	}
	require.Equal(t, []string{"1/d1", "2/d2", "3/d3", "4/d4"}, got)
}

func TestLookupPageN152646OrderedPageWithoutLimitStaysSame(t *testing.T) {
	exec := newLookupPageExecutor(t, n152_646_fixture...)
	// Baseline statements carry no LIMIT, so the page admission cannot apply;
	// sorting their rows proves the fixture's expected prefixes are stable.
	rows := lookupPageQuery(t, exec, "MATCH (m:Entity) MATCH (d:Doc {id:m.doc_id}) RETURN m.id,d.id ORDER BY m.id", nil)
	sorted := make([][]string, len(rows))
	copy(sorted, rows)
	sort.SliceStable(sorted, func(i, j int) bool {
		left, right := 0, 0
		_, _ = fmt.Sscanf(sorted[i][0], "%d", &left)
		_, _ = fmt.Sscanf(sorted[j][0], "%d", &right)
		return left < right
	})
	require.Equal(t, sorted, rows)
}
