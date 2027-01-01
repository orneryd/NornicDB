package cypher

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// nameStatements makes statements in which few names stand for many things: a node, a
// value, a variable inside an expression, an import of a CALL. What a name stands for
// changes from clause to clause, and every use is one that some reader of the text
// could take for another.
//
// Each statement is made once and written twice (written): with those few names, and with a
// name of its own for everything that gets one. A name that hides another one changes
// nothing in what a statement means, so the two have the same answer.
type nameStatements struct {
	*rand.Rand
	given *[]string // the few names, by the number of the mark that stands for each in a statement
}

// namesInScope says what each visible name stands for. rows is the same without the names
// that an expression has bound: an aggregate reads the rows before any loop runs.
type namesInScope struct{ names, rows map[string]boundName }

type boundName struct {
	mark string
	node bool
}

var namePool = []string{"a", "b", "n", "N", "`a b`"}

func (r nameStatements) pick(options ...string) string { return options[r.Intn(len(options))] }

// bind gives something the name, and returns the mark that stands for it.
func (r nameStatements) bind(name string) string {
	*r.given = append(*r.given, name)
	return fmt.Sprintf("«%d»", len(*r.given)-1)
}

// other is a name that hides nothing, in both ways of writing.
func (r nameStatements) other() string { return r.bind(fmt.Sprint("o", len(*r.given))) }

// name is the one of the few that the mark is written as.
func (r nameStatements) name(mark string) string {
	var number int
	if _, err := fmt.Sscanf(mark, "«%d»", &number); err != nil {
		return mark
	}
	return (*r.given)[number]
}

var nameMarks, ownNameOnly = regexp.MustCompile("«[0-9]+»"), regexp.MustCompile("‹([^›]*)›")

// written is the statement with the few names, or with own ones. What stands in ‹› is only
// needed with own names.
func (r nameStatements) written(text string, own bool) string {
	if own {
		return nameMarks.ReplaceAllStringFunc(ownNameOnly.ReplaceAllString(text, "$1"), func(mark string) string {
			return "v" + strings.Trim(mark, "«»")
		})
	}
	return nameMarks.ReplaceAllStringFunc(ownNameOnly.ReplaceAllString(text, ""), r.name)
}

var itemAggregate = regexp.MustCompile(`\b(count|max|collect)\(`)

// aggregated reports whether one of the items is an aggregate or has one in it: then only
// what the clause projects is visible behind it.
func aggregated(items []string) bool { return slices.ContainsFunc(items, itemAggregate.MatchString) }

// groupable is the item, or a count where the item has an aggregate and beside it a name of
// an import that stands for something else by now. Whether such an item is refused depends
// on the name: the check takes what a CALL was given for constant, by its name.
func (r nameStatements) groupable(item string, scope namesInScope, imports map[string]string) string {
	if !itemAggregate.MatchString(item) {
		return item
	}
	beside := removeAggregateCalls(item)
	for name, given := range imports {
		if now, known := scope.rows[name]; known && now.mark != given && strings.Contains(beside, now.mark) {
			return "count(*)"
		}
	}
	return item
}

func inScope(names map[string]boundName) namesInScope { return namesInScope{names, names} }

func oneOf(r nameStatements, names map[string]boundName, node bool) string {
	var marks []string
	for _, name := range slices.Sorted(maps.Keys(names)) {
		if names[name].node == node {
			marks = append(marks, names[name].mark)
		}
	}
	if len(marks) == 0 {
		return ""
	}
	return r.pick(marks...)
}

func (r nameStatements) one(scope namesInScope, node bool) string {
	return oneOf(r, scope.names, node)
}

// local is scope with one more name inside an expression.
func (r nameStatements) local(scope namesInScope, mark string, node bool) namesInScope {
	inner := maps.Clone(scope.names)
	inner[r.name(mark)] = boundName{mark, node}
	return namesInScope{inner, scope.rows}
}

// orderTerm is a term of an ORDER BY. One that is written like an item is its column,
// whatever its names stand for behind the projection. A name alone is what it stands for.
func (r nameStatements) orderTerm(term string, items []string) string {
	if nameMarks.FindString(term) == term {
		return term
	}
	for _, item := range items {
		if r.written(term, false) == r.written(item, false) {
			return item
		}
	}
	return term
}

func (r nameStatements) property(node string) string {
	return fmt.Sprintf(r.pick("%s.title", "%s.title", "%s.title", "%s.id", "%s.id", "%s.group", "%s.group", "%s.part", "%s.part", "%s.missing", "%s['title']", "%s[$key]", "%s[toLower('TITLE')]", "(%s).title",
		"%s {.title, .id}.title", "properties(%s).title", "{l: %s}.l.title", "[%s, 1][0].title", "head([%s]).group", "[%s][0]['id']"), node)
}

func (r nameStatements) value(depth int, scope namesInScope) string {
	node, plain := r.one(scope, true), r.one(scope, false)
	if depth <= 0 {
		if node != "" && r.Intn(5) > 0 {
			return r.property(node)
		}
		if plain != "" && r.Intn(4) > 0 {
			return plain
		}
		return r.pick("1", "'x|y'", "'a IN b'", "null", "'title 04'")
	}
	inner := func(scope namesInScope) string { return r.value(depth-1, scope) }
	list, element := "["+inner(scope)+", "+inner(scope)+"]", false
	if node != "" && r.Intn(3) == 0 {
		list, element = "["+node+"]", true
	}
	first := r.one(scope, r.Intn(2) == 0)
	if first == "" {
		first = "1"
	}
	switch r.Intn(23) {
	case 0:
		return "[" + inner(scope) + ", " + inner(scope) + "][" + r.pick("0", "1", "-1") + "]"
	case 1:
		return "{k: " + inner(scope) + ", l: " + inner(scope) + "}." + r.pick("k", "l")
	case 2:
		return "CASE WHEN " + r.test(depth-1, scope) + " THEN " + inner(scope) + " ELSE " + inner(scope) + " END"
	case 3:
		return "coalesce(" + inner(scope) + ", " + inner(scope) + ")"
	case 4: // a list that begins like a path
		return "[" + first + " = (" + first + "), " + inner(scope) + "][" + r.pick("0", "1") + "]"
	case 5:
		return "{l: [" + first + " = (" + first + "), " + inner(scope) + "]}.l[1]"
	case 6: // an argument that begins like a loop
		return "toString(" + first + " IN [] OR " + r.labelled(node, first) + " AND " + r.test(depth-1, scope) + ")"
	case 7:
		return "toString(" + first + " IN [" + inner(scope) + "])"
	case 8, 9:
		any := r.bind(r.pick(namePool...))
		local := r.local(scope, any, element)
		return "[" + any + " IN " + list + r.pick("", " WHERE ("+r.test(depth-1, local)+")") + " | " + inner(local) + "]" + r.pick("", "[0]")
	case 10, 11:
		any := r.bind(r.pick(namePool...))
		return r.pick("any", "all", "none", "single") + "(" + any + " IN " + list + " WHERE " + r.test(depth-1, r.local(scope, any, element)) + ")"
	case 12, 13:
		first, second := r.pick(namePool...), r.pick(namePool...)
		if second == first {
			second = "x"
		}
		any, other := r.bind(first), r.bind(second)
		return "reduce(" + any + " = " + inner(scope) + ", " + other + " IN " + list + " | coalesce(" + any + ", " + inner(r.local(r.local(scope, any, false), other, element)) + "))"
	case 14:
		if node != "" {
			end := r.other()
			return "[(" + node + ")-[:NEXT]->(" + end + ") | " + inner(r.local(scope, end, true)) + "]" + r.pick("", "[0]")
		}
	case 15:
		if path := r.pick(namePool...); node != "" && r.name(node) != path {
			return "[" + r.bind(path) + " = (" + node + ")-[:NEXT]->(m) | m.title]" + r.pick("", "[0]")
		}
	case 16:
		if node != "" {
			return fmt.Sprintf(r.pick("size(labels(%s))", "size(keys(%s))", "size(COLLECT { MATCH (m:Note) WHERE m.group = %s.group RETURN m.id })", "[x IN labels(%s) | x][0]"), node)
		}
	case 17:
		any := r.bind(r.pick(namePool...))
		return "[" + any + " IN " + list + "][0]"
	case 19, 20: // an aggregate, which is computed before the loop around it
		if node := oneOf(r, scope.rows, true); node != "" {
			return r.aggregate(r.pick(namePool...), node)
		}
	case 21:
		any, each := r.bind(r.pick(namePool...)), r.bind("x")
		return "allReduce(" + any + " = 0, " + each + " IN " + list + " | " + any + " + 1, " + r.test(depth-1, r.local(r.local(scope, any, false), each, element)) + ")"
	case 18:
		any := r.bind(r.pick(namePool...))
		return "size([" + any + " IN " + list + " | " + inner(r.local(scope, any, element)) + "])"
	}
	return "[" + inner(scope) + "]"
}

// aggregate is one inside a loop that may give the name of the node, or another one, to
// something else.
func (r nameStatements) aggregate(local, node string) string {
	if r.Intn(2) == 0 {
		local = r.name(node)
	}
	list := r.pick("[{title: 'x', id: 'y'}]", "[null]", "$items")
	input := fmt.Sprintf(r.pick("%s.title", "%s.group", "%s.part", "%s[$key]", "properties(%s).title"), node)
	return fmt.Sprintf(r.pick("reduce(s = 0, %s IN %s | count(%s))", "reduce(s = '', %s IN %s | max(%s))", "any(%s IN %s WHERE count(%s) > 0)",
		"none(%s IN %s WHERE count(%s) > 9)", "allReduce(s = 0, %s IN %s | s + 1, count(%s) > 0)"), r.bind(local), list, input)
}

func (r nameStatements) labelled(node, other string) string {
	if node != "" {
		other = node
	}
	return other + ":" + r.pick("Article|Note", "Article", "Note", "!Note")
}

func (r nameStatements) test(depth int, scope namesInScope) string {
	node := r.one(scope, true)
	switch r.Intn(9) {
	case 0:
		return r.value(depth, scope) + " IS " + r.pick("", "NOT ") + "NULL"
	case 1:
		return r.value(depth, scope) + " IN [" + r.value(depth-1, scope) + ", 'title 04']"
	case 2:
		if node != "" {
			return r.labelled(node, "")
		}
	case 3:
		if depth > 0 {
			return "(" + r.test(depth-1, scope) + r.pick(" AND ", " OR ", " XOR ") + r.test(depth-1, scope) + ")"
		}
	case 4:
		if depth > 0 {
			return "NOT (" + r.test(depth-1, scope) + ")"
		}
	case 5:
		if node != "" {
			return "EXISTS { MATCH (m:Note) WHERE m.group = " + node + ".group }"
		}
	}
	return r.value(depth, scope) + r.pick(" = ", " <> ", " < ") + r.value(depth-1, scope)
}

// names are count different ones.
func (r nameStatements) names(count int) []string {
	names := slices.Clone(namePool)
	r.Shuffle(len(names), func(a, b int) { names[a], names[b] = names[b], names[a] })
	return names[:count]
}

// tail are the clauses behind a source. The rows are in one order in every clause that
// cuts and at the end: i tells the node of a row, and a grouping sorts by all it has.
// key tells the row of the source apart, and one says that the last clause must have the
// columns of all others (UNION).
func (r nameStatements) tail(scope namesInScope, imports map[string]string, columns []string, key string, one bool) string {
	var text strings.Builder
	id := key
	for range r.Intn(3) {
		terms, items, after := []string{id}, []string{id + " AS i"}, map[string]boundName{}
		distinct := r.pick("", "", "", "", "", "", "", "DISTINCT ")
		for _, name := range r.names(1 + r.Intn(3)) {
			term, isNode := "", false
			if node := r.one(scope, true); node != "" && r.Intn(12) == 0 {
				aggregate := r.pick("count(%s.part)", "max(%s.title)", "head(collect(%s))")
				term, isNode = fmt.Sprintf(aggregate, node), strings.HasPrefix(aggregate, "head")
			} else if node != "" && r.Intn(2) == 0 {
				term, isNode = node, true
			} else {
				term = r.groupable(r.value(r.Intn(2), scope), scope, imports)
			}
			mark := r.bind(name)
			terms, items, after[name] = append(terms, term), append(items, term+" AS "+mark), boundName{mark, isNode}
		}
		r.Shuffle(len(items), func(a, b int) { items[a], items[b] = items[b], items[a] })
		behind, grouped := maps.Clone(scope.names), distinct != "" || aggregated(terms)
		if grouped {
			behind = map[string]boundName{}
		}
		maps.Copy(behind, after)
		// What a CALL was given goes on through each WITH, as what it stands for now. With a
		// name of its own, what has taken the place of an import has to be carried.
		for name, given := range imports {
			now, known := scope.names[name]
			if _, again := after[name]; again || !known || grouped && now.mark != given {
				continue
			}
			if after[name] = now; now.mark != given {
				items[len(items)-1] += "‹, " + now.mark + "›"
			}
		}
		text.WriteString(" WITH " + distinct + strings.Join(items, ", "))
		if r.Intn(2) == 0 {
			text.WriteString(" ORDER BY " + r.orderTerm(r.value(r.Intn(2), inScope(behind)), terms) + r.pick("", " DESC") + ", i" + r.pick("", " LIMIT 5", " SKIP 1 LIMIT 6"))
		}
		if r.Intn(3) == 0 {
			text.WriteString(" WHERE " + r.test(r.Intn(2), inScope(behind)))
		}
		scope, id = inScope(after), "i"
	}
	switch value, node := r.groupable(r.value(1+r.Intn(2), scope), scope, imports), r.one(scope, true); {
	case !one && r.Intn(8) == 0:
		text.WriteString(" RETURN " + value + " AS " + columns[0] + ", count(*) AS c ORDER BY " + columns[0] + ", c")
	case !one && r.Intn(8) == 0:
		text.WriteString(" RETURN DISTINCT " + value + " AS " + columns[0] + ", 1 AS c ORDER BY " + columns[0])
	case !one && r.Intn(8) == 0 && node != "":
		text.WriteString(" RETURN " + node + " AS " + columns[0] + ", " + value + " AS c, " + id + " AS i ORDER BY i")
	default:
		second, behind := r.groupable(r.value(r.Intn(2), scope), scope, imports), maps.Clone(scope.names)
		if aggregated([]string{value, second}) {
			behind = map[string]boundName{}
		}
		for _, column := range columns {
			behind[r.name(column)] = boundName{column, false}
		}
		text.WriteString(" RETURN " + value + " AS " + columns[0] + ", " + second + " AS " + columns[1] + ", 0 AS c, " + id + " AS i" +
			" ORDER BY " + r.pick("", r.orderTerm(r.value(r.Intn(2), inScope(behind)), []string{value, second, id})+r.pick(", ", " DESC, ")) + "i" + r.pick("", " LIMIT 4"))
	}
	return text.String()
}

// nameSources are where the rows of a statement come from: its text, in which <n> is the
// name n, which names are nodes and relationships and which are values, and what tells one
// row from another.
var nameSources = []struct {
	name, text string
	scope      map[string]bool
	key        string
}{
	{"nodes", "MATCH (<n>:Article)", map[string]bool{"n": true}, "<n>.id"},
	{"nodes", "MATCH (<n>:Article)", map[string]bool{"n": true}, "<n>.id"},
	{"db.retrieve", demandArticles + "YIELD node AS <n>", map[string]bool{"n": true}, "<n>.id"},
	{"db.retrieve", demandArticles + "YIELD node AS <n>", map[string]bool{"n": true}, "<n>.id"},
	{"full-text search", "CALL db.index.fulltext.queryNodes('words', 'common') YIELD node AS <n>", map[string]bool{"n": true}, "<n>.id"},
	{"vector search", "CALL db.index.vector.queryNodes('vectors', 5, [1.0, 3.0]) YIELD node AS <n>", map[string]bool{"n": true}, "<n>.id"},
	{"pattern", "MATCH (<n>:Article)-[:NEXT]->(<b>:Note)", map[string]bool{"n": true, "b": true}, "<n>.id"},
	{"pattern", "MATCH (<a>:Note)-[<b>:NEXT]->(<n>:Article)", map[string]bool{"n": true, "a": true, "b": true}, "<n>.id"},
	{"chain", "MATCH (<a>:Article)-[:NEXT]->(<b>)-[<N>:NEXT]->(<n>:Article)", map[string]bool{"n": true, "a": true, "b": true, "N": true}, "<n>.id"},
	{"optional pattern", "MATCH (<a>) OPTIONAL MATCH (<a>)-[<b>:NEXT]->(<n>)", map[string]bool{"n": true, "a": true, "b": true}, "<a>.id"},
	{"UNWIND", "UNWIND [1, 2] AS <b> MATCH (<n>:Article)", map[string]bool{"n": true, "b": false}, "<n>.id + toString(<b>)"},
}

// typed returns a value of the node, and a parameter under a name that can be the node's.
// Parameters have types before the statement runs, so what the ORDER BY says is checked
// against them, and a term that repeats an item has to be told from one that does not.
func (r nameStatements) typed(from, node, key string) string {
	names := r.names(2)
	first, second, value := r.bind(names[0]), r.bind(names[1]), r.property(node)
	parameter := r.pick("$i", "$m", "$i2", "[$i]")
	now := node // what the name of the node stands for behind the clause
	for _, mark := range []string{first, second} {
		if r.name(mark) == r.name(node) {
			now = mark
		}
	}
	behind := func(text string) string { return strings.ReplaceAll(text, node, now) }
	term := r.orderTerm(behind(value), []string{value, parameter, key})
	distinct, count := r.pick("", "", "DISTINCT "), r.pick("", "", ", count(*) AS c")
	longer := behind(value) + " + ''"
	switch { // whether an item that is repeated inside a term is its column too
	case count != "":
		longer = term + " + ''"
	case distinct != "": // it depends on the item, whatever the names are
		longer = term
	}
	order := r.pick(term, term+" DESC", term+", "+parameter, first, second, term+", $i2", "'"+value+"'", r.orderTerm(behind(key), []string{key}), r.orderTerm(second+".title", []string{value}), longer)
	items := []string{value + " AS " + first, parameter + " AS " + second, key + " AS i"}
	r.Shuffle(len(items), func(a, b int) { items[a], items[b] = items[b], items[a] })
	given := distinct + strings.Join(items, ", ") + count + " ORDER BY " + order + ", i" + r.pick("", " LIMIT 4", " LIMIT $i2", " SKIP $i")
	if r.Intn(2) == 0 {
		return from + " RETURN " + given
	}
	return from + " WITH " + given + " RETURN " + first + ", " + second + ", i ORDER BY i"
}

const cosineSource = "cosine search"

// cosine orders nodes by their likeness to a vector, which the vector index can answer by
// itself. The score, the node and a value of it change their names, and some are given
// twice. Every order has one key, whose values all differ.
func (r nameStatements) cosine() string {
	const score = "vector.similarity.cosine(n.embedding, [1.0, 3.0])"
	value := func() string { return r.pick("n.title", "n.id", "properties(n).title", "n.title + 'x'") }
	tail := func(names ...string) string {
		return " ORDER BY " + r.pick(names...) + r.pick(" DESC", " DESC", " ASC", "") + " LIMIT " + r.pick("1", "3", "$i2", "1 + 1")
	}
	// The index can only answer when what has no vector is left out.
	match := "MATCH (n:Article) " + r.pick("", "WHERE n.embedding IS NOT NULL ", "WHERE n.embedding IS NOT NULL AND n.part = 1 ")
	names := r.names(3)
	if r.Intn(4) == 0 {
		items := []string{score + " AS " + names[0], value() + " AS " + names[1], "n AS " + names[2]}
		r.Shuffle(len(items), func(a, b int) { items[a], items[b] = items[b], items[a] })
		return match + "RETURN " + r.pick("", "", "DISTINCT ") + strings.Join(items, ", ") + tail(names[0], names[0], names[1])
	}
	carried := []string{r.pick("n", "n", "n AS n", "(n) AS n", "n AS "+names[2]), score + " AS " + names[0]}
	known := []string{names[0], names[0], "n.title", "n.id", "n", names[2], "elementId(n)", names[0] + " * 2", "{k: " + names[0] + "}.k", "[x IN [n] | x.title][0]"}
	if r.Intn(2) == 0 {
		carried, known = append(carried, value()+" AS "+names[1]), append(known, names[1], names[1], "toUpper("+names[1]+")")
	}
	r.Shuffle(len(carried), func(a, b int) { carried[a], carried[b] = carried[b], carried[a] })
	from := match + "WITH " + r.pick("", "", "DISTINCT ") + strings.Join(carried, ", ")
	given := r.names(2)
	returned := " RETURN " + r.pick("", "", "DISTINCT ") + r.pick(known...) + " AS " + given[0] + ", " + r.pick(known...) + " AS " + given[1]
	if r.Intn(4) == 0 {
		return from + tail(names[0], names[0], names[1]) + r.pick("", "", " WHERE "+names[0]+" > 0.9") + returned + r.pick("", "", tail(given...))
	}
	where := r.pick("", "", " WHERE "+names[0]+" > 0.8", " WHERE "+names[0]+" IS NOT NULL", " WHERE 0.9 > "+names[0])
	return from + where + returned + tail(names[0], names[0], given[0], given[1])
}

// statement is one in marks, and the name of its source.
func (r nameStatements) statement() (text, name string) {
	*r.given = nil
	if r.Intn(20) == 0 {
		return r.cosine(), cosineSource
	}
	source := nameSources[r.Intn(len(nameSources))]
	begin := func() (from, key string, names map[string]boundName) {
		from, key, names = source.text, source.key, map[string]boundName{}
		for _, name := range slices.Sorted(maps.Keys(source.scope)) {
			mark := r.bind(name)
			names[name] = boundName{mark, source.scope[name]}
			from, key = strings.ReplaceAll(from, "<"+name+">", mark), strings.ReplaceAll(key, "<"+name+">", mark)
		}
		return from, key, names
	}
	columns := func(names ...string) []string { return []string{r.bind(names[0]), r.bind(names[1])} }
	from, key, scope := begin()
	if r.Intn(10) == 0 {
		return r.typed(from, scope["n"].mark, key), source.name
	}
	if r.Intn(5) == 0 {
		from += " WHERE " + r.test(r.Intn(2), inScope(scope))
	}
	if r.Intn(12) == 0 {
		columns := columns(r.names(2)...)
		text = from + r.tail(inScope(scope), nil, columns, key, true) + r.pick(" UNION ALL ", " UNION ")
		from, key, scope = begin()
		return text + from + r.tail(inScope(scope), nil, columns, key, true), source.name
	}
	if r.Intn(3) > 0 {
		return from + r.tail(inScope(scope), nil, columns(r.names(2)...), key, false), source.name
	}
	imports, given, marks := map[string]string{}, []string{}, []string{}
	for _, name := range []string{"N", "a", "b"} {
		if _, taken := scope[name]; !taken {
			mark := r.bind(name)
			imports[name], scope[name] = mark, boundName{mark, false}
			given, marks = append(given, fmt.Sprint(len(given), " AS ", mark)), append(marks, mark)
		}
	}
	returned := columns("r1", "r2")
	inner := r.tail(inScope(scope), imports, returned, key, false)
	last, outer, order := inner[strings.LastIndex(inner, " RETURN "):], "r1, c", "r1, c"
	if strings.Contains(last, " AS i ORDER BY") {
		outer, order = "i, "+r.pick("r1", "r1.group AS g", "r1.title AS g")+", c", "i, c"
	}
	outer, order = strings.ReplaceAll(outer, "r1", returned[0]), strings.ReplaceAll(order, "r1", returned[0])
	if len(marks) == 0 {
		return "CALL { " + from + inner + " } RETURN " + outer + " ORDER BY " + order, source.name
	}
	return "WITH " + strings.Join(given, ", ") + " CALL (" + strings.Join(marks, ", ") + ") { " + from + inner + " } RETURN " + outer + " ORDER BY " + order, source.name
}

// labelReadSpy counts the nodes with a label that a store handed out in part, and the
// portions in which patterns read their ends.
type labelReadSpy struct {
	*demandReadSpy
	label             string
	parts, selections int
}

// QueryNodeSelectionOwner lets the readers of a pattern take their own ways here, as over
// the store itself.
func (s *labelReadSpy) QueryNodeSelectionOwner() storage.Engine { return s }

func (s *labelReadSpy) note(properties []string, node *storage.Node) {
	if properties != nil && node != nil && slices.Contains(node.Labels, s.label) {
		s.parts++
	}
}

func (s *labelReadSpy) noting(properties []string, visit func(*storage.Node) error) func(*storage.Node) error {
	return func(node *storage.Node) error {
		s.note(properties, node)
		return visit(node)
	}
}

func (s *labelReadSpy) StreamNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*storage.Node) error) error {
	return s.NamespacedEngine.StreamNodesByLabelProjected(ctx, label, properties, s.noting(properties, visit))
}

func (s *labelReadSpy) StreamNodesWithOptions(ctx context.Context, options storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	return s.NamespacedEngine.StreamNodesWithOptions(ctx, options, s.noting(options.Projection, visit))
}

func (s *labelReadSpy) GetNodeProjected(ctx context.Context, id storage.NodeID, properties []string) (*storage.Node, error) {
	node, err := s.demandReadSpy.GetNodeProjected(ctx, id, properties)
	s.note(properties, node)
	return node, err
}

func (s *labelReadSpy) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	s.selections++
	return s.demandReadSpy.ReadNodeSelection(ctx, selection, func(position int, node *storage.Node) error {
		s.note(selection.Properties, node)
		return visit(position, node)
	})
}

var (
	marksAsNames = regexp.MustCompile(`\bv[0-9]+\b`)
	places       = regexp.MustCompile(`(?:line|column|offset:|position) *[0-9]+|\("[^"]*\.\.\."\)|\s+`)
)

// renamed is a text about the statement with own names as it would be about the one with the
// few: each own name is the few one of its mark, and as a column it has no quotes.
func (r nameStatements) renamed(text string, column bool) string {
	return marksAsNames.ReplaceAllStringFunc(text, func(own string) string {
		number, _ := strconv.Atoi(own[1:])
		name := (*r.given)[number]
		if column {
			return strings.Trim(name, "`")
		}
		return name
	})
}

// refusal is the code and the text of an error, without where something stands in the
// statement and how much of it is quoted.
func refusal(err error, text func(string) string) string {
	if err == nil {
		return ""
	}
	return errorStatusCode(err) + " " + places.ReplaceAllString(text(err.Error()), " ")
}

// A statement in which a name is given again has the columns, the rows, their order and the
// refusal, with its code and its text, of the same statement in which everything has a name
// of its own. A cosine search has them of a store without an index.
func TestNamesAtRandomAnswerAsWithNamesOfTheirOwn(t *testing.T) {
	count, seed, enough := 2000, int64(1467), 12
	if given := os.Getenv("NAMES_STATEMENTS"); given != "" { // a long run: NAMES_STATEMENTS=20000 NAMES_SEED=1
		enough = 60
		count, _ = strconv.Atoi(given)
		seed, _ = strconv.ParseInt(os.Getenv("NAMES_SEED"), 10, 64)
	}
	fixture := newDemandFixtureOf(t, 72)
	_, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article) WHERE n.id IN ['id04', 'id08'] REMOVE n.embedding", nil)
	require.NoError(t, err)
	spy := &labelReadSpy{demandReadSpy: fixture.store, label: "Article"}
	exec := fixture.executorOver(t, spy)
	exec.search().SetSearchResultCachePolicy(0, 0)
	plain := cosineFixture(t, 72, false) // for the searches that an index can answer
	random := nameStatements{rand.New(rand.NewSource(seed)), new([]string)}
	type tally struct{ tried, answered, inPart int }
	sources, all, wrongs, byIndex, refused := map[string]*tally{}, tally{}, 0, 0, map[string]int{}
	for all.tried < count && wrongs < enough {
		text, name := random.statement()
		statement, own := random.written(text, false), random.written(text, true)
		parameters := map[string]any{"key": "title", "items": []any{map[string]any{"title": "x", "id": "y"}},
			"i": int64(1), "i2": int64(2), "m": map[string]any{"title": "of the map", "id": "m"}}
		of := sources[name]
		if of == nil {
			of = &tally{}
			sources[name] = of
		}
		of.tried, all.tried = of.tried+1, all.tried+1
		spy.parts = 0
		got, err := exec.Execute(t.Context(), statement, parameters)
		if name == cosineSource && exec.LastHotPathTrace().CosineVectorIndexFastPath {
			byIndex++
		}
		if err == nil && spy.parts > 0 {
			of.inPart, all.inPart = of.inPart+1, all.inPart+1
		}
		asker := exec
		if name == cosineSource {
			asker = plain.exec
		}
		want, wantErr := asker.Execute(t.Context(), own, parameters)
		switch {
		case refusal(err, func(text string) string { return text }) != refusal(wantErr, func(text string) string { return random.renamed(text, false) }):
			wrongs++
			t.Errorf("%s\n%v\nwith own names: %s\n%v", statement, err, own, wantErr)
		case err != nil:
			refused[strings.Fields(err.Error())[0]]++
		default:
			of.answered, all.answered = of.answered+1, all.answered+1
			columns := slices.Clone(want.Columns)
			for index, column := range columns {
				columns[index] = random.renamed(column, true)
			}
			answered := append([]string{fmt.Sprintf("%q", got.Columns)}, demandRows(got)...)
			wanted := append([]string{fmt.Sprintf("%q", columns)}, demandRows(want)...)
			if !slices.Equal(answered, wanted) {
				wrongs++
				t.Errorf("%s\n%.600v\nwith own names: %s\n%.600v", statement, answered, own, wanted)
			}
		}
	}
	t.Logf("%d statements tried: %d answered, %d of them over articles read in part; %d portions; %d cosine searches by the index; refused: %v", all.tried, all.answered, all.inPart, spy.selections, byIndex, refused)
	for name, of := range sources {
		t.Logf("%s: %d tried, %d answered, %d in part", name, of.tried, of.answered, of.inPart)
	}
	if wrongs == 0 {
		require.Greater(t, all.answered, count/2)
		for name, of := range sources {
			// A full-text search reads its hits at a snapshot, past the spy.
			if name != "full-text search" {
				require.Positive(t, of.inPart, name)
			}
		}
	}
}
