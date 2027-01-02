package cypher

import (
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// hitStatements makes statements that use the node a search yields in ever other
// combinations of the forms the demand analysis has to tell apart. {own} in one is a name
// that a value gets: hidingHit gives it the name of the node, and ownName one of its own.
type hitStatements struct{ *rand.Rand }

func hidingHit(statement string) string { return strings.ReplaceAll(statement, "{own}", "node") }
func ownName(statement string) string   { return strings.ReplaceAll(statement, "{own}", "own") }

func (r hitStatements) pick(options ...string) string { return options[r.Intn(len(options))] }

func (r hitStatements) test(depth int) string {
	if depth > 0 {
		switch r.Intn(5) {
		case 0:
			return "(" + r.test(depth-1) + r.pick(" AND ", " OR ", " XOR ") + r.test(depth-1) + ")"
		case 1:
			return r.test(depth-1) + r.pick(" AND ", " OR ") + r.test(depth-1)
		case 2:
			return "NOT (" + r.test(depth-1) + ")"
		case 3:
			return "coalesce(" + r.value(depth-1) + " = " + r.value(depth-1) + ", false)"
		}
	}
	return r.pick("node:Article", "node : Note", "(node:Article)", "node:Article|Note", "node:!Note", "'Article' IN labels(node)",
		"node.group = '1'", "node.part IS NULL", "node IS NOT NULL", "node.`title` ENDS WITH '2'", "any(l IN labels(node) WHERE l = 'Note')",
		"EXISTS { (node)-[:NEXT]->(:Note) }", "EXISTS { MATCH (m:Note) WHERE node:Article }", "EXISTS { MATCH (m:Note {group: node.group}) }",
		"(node)-[:NEXT]->(:Article)", "COUNT { (node)--() } > 1", "COUNT { MATCH (m:Note) WHERE node:Note AND m.part = 1 } > 0", "elementId(node) ENDS WITH '4'")
}

func (r hitStatements) value(depth int) string {
	if depth > 0 {
		switch r.Intn(4) {
		case 0:
			return "CASE WHEN " + r.test(depth-1) + " THEN " + r.value(depth-1) + " ELSE " + r.value(depth-1) + " END"
		case 1:
			return "coalesce(" + r.value(depth-1) + ", " + r.value(depth-1) + ")"
		case 2:
			return "[" + r.value(depth-1) + ", " + r.value(depth-1) + "][" + r.pick("0", "1") + "]"
		}
	}
	return r.pick("node.title", "node.group", "node.part", "node['title']", "node.missing", "id(node)", "size(labels(node))", "labels(node)[0]",
		"head(labels(node))", "size(keys(node))", "properties(node).title", "node {.title, .part}.title", "{kept: node}.kept.group", "{kept: node.group}.kept",
		"[node][0].title", "toString(node.part)", "[l IN labels(node) WHERE l STARTS WITH 'A' | l][0]", "size([(node)-[:NEXT]->(m) | m.title])")
}

func (r hitStatements) tail() string {
	depth := r.Intn(3)
	switch r.Intn(17) {
	case 12: // from here on the name of the node can be given to something else
		return "WITH " + r.value(depth) + " AS {own}, id(node) AS id ORDER BY {own}, id" + r.pick("", " LIMIT 4") + " RETURN id, {own}"
	case 13:
		return "RETURN " + r.value(depth) + " AS {own}, id(node) AS id ORDER BY " + r.pick("{own}, id", "id DESC, {own}") + r.pick("", " LIMIT 4")
	case 14:
		return "WITH node AS other, " + r.value(depth) + " AS {own} WHERE {own} IS NOT NULL RETURN id(other) AS id, {own}, other." + r.pick("title", "part") + " AS v"
	case 15:
		return "WITH DISTINCT " + r.value(depth) + " AS {own} ORDER BY {own} RETURN count({own}) AS some"
	case 16:
		return "RETURN id(node) AS id, [{own} IN [" + r.value(depth) + "] | {own}] AS list, " + r.value(0) + " AS v ORDER BY id"
	case 11:
		return "MATCH (node:" + r.pick("Article", "Note") + ") RETURN id(node) AS id, " + r.value(depth) + " AS v"
	case 9:
		return "RETURN id(node) AS id, " + r.test(r.Intn(2)) + " AS t" // nothing else needs what the test reads
	case 10:
		return "RETURN id(node) AS id, " + r.value(r.Intn(2)) + " AS v"
	case 0:
		return "RETURN id(node) AS id, " + r.value(depth) + " AS v, " + r.test(depth) + " AS t"
	case 1:
		return "WHERE " + r.test(depth) + " RETURN id(node) AS id, " + r.value(depth) + " AS v"
	case 2:
		return "WHERE " + r.test(depth) + " RETURN count(node) AS hits"
	case 3:
		return "WITH node, " + r.value(depth) + " AS v WHERE " + r.test(depth) + " RETURN v, " + r.value(0) + " AS w"
	case 4:
		return "RETURN " + r.value(depth) + " AS v, count(node) AS hits, count(DISTINCT node) AS nodes"
	case 5:
		return "RETURN count(CASE WHEN " + r.test(depth) + " THEN 1 END) AS some, count(*) AS all"
	case 6:
		return "WITH node AS other, " + r.test(depth) + " AS t RETURN t, other." + r.pick("title", "group") + " AS v, other:Note AS note"
	case 7:
		return "MATCH (node)-[:NEXT]->(m) WHERE " + r.test(depth) + " RETURN " + r.value(depth) + " AS v, m.title AS title"
	default:
		return "WHERE " + r.test(0) + " RETURN node, " + r.value(depth) + " AS v"
	}
}

// Whatever a statement uses of the hits, reading only that gives the answer of a
// store that reads every hit whole.
func TestSearchProceduresAnswerAsOverWholeNodes(t *testing.T) {
	fixture := newDemandFixture(t)
	for _, exec := range []*StorageExecutor{fixture.exec, fixture.reference} {
		exec.search().SetSearchResultCachePolicy(0, 0) // every statement reads its hits
	}
	random := hitStatements{rand.New(rand.NewSource(1068))}
	calls := []string{demandCall, demandArticles, vectorDemandCall, "CALL db.index.fulltext.queryNodes('words', 'common') "}
	parts, refused := 0, 0
	for index := range 2000 {
		statement := calls[index%len(calls)] + "YIELD node, score " + random.tail()
		want, wantErr := fixture.reference.Execute(t.Context(), ownName(statement), nil)
		fixture.store.reads = nil
		got, err := fixture.exec.Execute(t.Context(), hidingHit(statement), nil)
		if wantErr != nil {
			require.EqualError(t, err, wantErr.Error(), statement)
			refused++
			continue
		}
		require.NoError(t, err, statement)
		wanted, answered := demandRows(want), demandRows(got)
		sort.Strings(wanted)
		sort.Strings(answered)
		require.Equal(t, wanted, answered, statement)
		if reads := strings.Join(fixture.store.reads, "|"); reads != "" && !strings.Contains(reads, "whole") {
			parts++
		}
	}
	require.Greater(t, parts, 200, "statements that read parts of nodes")
	require.Less(t, refused, 100, "statements refused by both")
}

// MATCH reads its nodes by the same analysis. Carrying all properties along keeps
// them whole, and the answer the same.
func TestMatchAnswersAsOverWholeNodes(t *testing.T) {
	fixture := newDemandFixture(t)
	random := hitStatements{rand.New(rand.NewSource(1226))}
	for range 1200 {
		tail := random.tail()
		want, wantErr := fixture.exec.Execute(t.Context(), "MATCH (node) WITH node, properties(node) AS everything "+ownName(tail), nil)
		got, err := fixture.exec.Execute(t.Context(), "MATCH (node) "+hidingHit(tail), nil)
		if wantErr != nil {
			require.Error(t, err, tail)
			continue
		}
		require.NoError(t, err, tail)
		wanted, answered := demandRows(want), demandRows(got)
		sort.Strings(wanted)
		sort.Strings(answered)
		require.Equal(t, wanted, answered, tail)
	}
}
