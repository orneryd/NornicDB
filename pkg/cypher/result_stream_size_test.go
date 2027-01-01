package cypher

import (
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/transportread"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// sizedLarge is the content of the large values below. It is far less than a batch, which is
// what a kind without a size counts.
const sizedLarge = 100_000

// sizedKinds has a value of every kind that Bolt sends, by its Go type, and what it holds.
func sizedKinds() map[string]struct {
	value any
	holds int
} {
	type kind = struct {
		value any
		holds int
	}
	const large = sizedLarge
	text, numbers, now := strings.Repeat("x", large), make([]float64, large/8), time.Now()
	node := func() storage.Node {
		return storage.Node{ID: "test:n", Properties: map[string]any{"v": numbers}}
	}
	edge := func() storage.Edge {
		return storage.Edge{ID: "test:r", Type: "R", Properties: map[string]any{"v": numbers}}
	}
	a, b, r, q := node(), node(), edge(), edge()
	path := PathResult{Nodes: []*storage.Node{&a, &b}, Relationships: []*storage.Edge{&r}, SegmentLengths: []int{1}}
	return map[string]kind{
		"nil": {nil, 0}, "bool": {true, 0},
		"int": {int(1), 0}, "int8": {int8(1), 0}, "int16": {int16(1), 0}, "int32": {int32(1), 0}, "int64": {int64(1), 0},
		"uint": {uint(1), 0}, "uint8": {uint8(1), 0}, "uint16": {uint16(1), 0}, "uint32": {uint32(1), 0}, "uint64": {uint64(1), 0},
		"float32": {float32(1), 0}, "float64": {float64(1), 0}, "time.Duration": {time.Second, 0}, "time.Time": {now, 0},
		"string": {text, large}, "storage.NodeID": {storage.NodeID(text), large}, "storage.EdgeID": {storage.EdgeID(text), large}, "map[string]string": {map[string]string{"v": text}, large}, "[]string": {[]string{text}, large},
		"[]byte": {make([]byte, large), large}, "[]bool": {make([]bool, large), large},
		"[]int": {make([]int, large/8), large}, "[]int32": {make([]int32, large/4), large}, "[]int64": {make([]int64, large/8), large}, "[]uint64": {make([]uint64, large/8), large},
		"[]float32": {make([]float32, large/4), large}, "[]float64": {numbers, large},
		"[]any": {[]any{numbers}, large}, "[][]any": {[][]any{{numbers}}, large},
		"map[string]any": {map[string]any{"v": numbers}, large}, "[]map[string]any": {[]map[string]any{{"v": numbers}}, large},
		"storage.Node": {a, large}, "*storage.Node": {&a, large}, "[]storage.Node": {[]storage.Node{a, b}, 2 * large}, "[]*storage.Node": {[]*storage.Node{&a, &b}, 2 * large},
		"storage.Edge": {r, large}, "*storage.Edge": {&r, large}, "[]storage.Edge": {[]storage.Edge{r, q}, 2 * large}, "[]*storage.Edge": {[]*storage.Edge{&r, &q}, 2 * large},
		"storage.RemoteEntityValue": {storage.RemoteEntityValue{"v": numbers}, large}, "storage.RemotePathValue": {storage.RemotePathValue{{"v": numbers}}, large},
		"cypher.CypherDate": {CypherDate{now}, 0}, "cypher.CypherLocalTime": {CypherLocalTime{now}, 0}, "cypher.CypherTime": {CypherTime{now}, 0},
		"cypher.CypherLocalDateTime": {CypherLocalDateTime{now}, 0}, "cypher.CypherDateTime": {CypherDateTime{Time: now, ZoneID: "Europe/Vienna"}, 0},
		"*cypher.CypherDuration": {&CypherDuration{Days: 1}, 0}, "cypher.CypherPoint": {CypherPoint{X: 1}, 0}, "*cypher.CypherPoint": {&CypherPoint{X: 1}, 0},
		"cypher.CypherVector": {CypherVector{Floats: numbers}, large}, "cypher.CypherUUID": {CypherUUID{}, 0},
		// What the encoder takes apart first.
		"PathResult": {path, 3 * large}, "*PathResult": {&path, 3 * large},
		"path map of a row":              {map[string]any{"_pathResult": path, "nodes": []any{&a, &b}, "relationships": []any{map[string]any{"v": numbers}}, "length": int64(1)}, 6 * large},
		"path map of the path evaluator": {pathContextEntryValue(&path), 6 * large},
	}
}

// Every kind of value that a client can get counts with what the client's copy of it holds,
// also as the property of a node. A kind that Bolt's encoder learns has to be added here.
func TestEveryKindOfAValueIsSized(t *testing.T) {
	kinds := sizedKinds()
	for _, name := range boltEncodedKinds(t) {
		if !strings.HasSuffix(name, "unboundRelationship") { // the encoder's own, for the parts of a path
			require.Contains(t, kinds, name, "Bolt sends %s: give streamedSize a case for it and add it here", name)
		}
	}
	for name, kind := range kinds {
		for form, size := range map[string]int64{
			"alone":             streamedValueBytes(kind.value),
			"in a list":         streamedValueBytes([]any{kind.value}),
			"in a map":          streamedValueBytes(map[string]any{"v": kind.value}),
			"in a node":         streamedValueBytes(&storage.Node{Properties: map[string]any{"v": kind.value}}),
			"in a relationship": streamedValueBytes(&storage.Edge{Properties: map[string]any{"v": kind.value}}),
		} {
			require.GreaterOrEqual(t, size, int64(kind.holds), "%s %s", name, form)
			require.LessOrEqual(t, size, int64(kind.holds)+3000, "%s %s", name, form)
		}
	}
	// A kind without a case ends a batch, wherever it stands.
	type unknown struct{ content []float64 }
	for _, value := range []any{unknown{}, &unknown{}, []any{unknown{}}, map[string]any{"v": unknown{}}, &storage.Node{Properties: map[string]any{"v": unknown{}}}} {
		require.GreaterOrEqual(t, streamedRowBytes([]any{value}), int64(resultBatchBytes))
	}
	// A value that contains itself ends as well.
	circle := map[string]any{}
	circle["a"], circle["b"] = circle, []any{circle}
	require.GreaterOrEqual(t, streamedValueBytes(circle), int64(resultFirstBytes))
}

// boltEncodedKinds reads the types that the encoder of Bolt has a case for.
func boltEncodedKinds(t *testing.T) (names []string) {
	files := token.NewFileSet()
	file, err := parser.ParseFile(files, "../bolt/packstream.go", nil, 0)
	require.NoError(t, err)
	read := map[string]bool{"appendValue": false, "encodePackStreamValue": false, "encodeRecordValueInto": false, "extractPathFromMap": false}
	for _, declaration := range file.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if !ok {
			continue
		}
		if _, wanted := read[function.Name.Name]; !wanted {
			continue
		}
		ast.Inspect(function.Body, func(node ast.Node) bool {
			statement, ok := node.(*ast.TypeSwitchStmt)
			if !ok {
				return true
			}
			read[function.Name.Name] = true
			for _, clause := range statement.Body.List {
				for _, expression := range clause.(*ast.CaseClause).List {
					var name strings.Builder
					require.NoError(t, printer.Fprint(&name, files, expression))
					names = append(names, strings.Replace(name.String(), "cypher.PathResult", "PathResult", 1))
				}
			}
			return true
		})
	}
	for name, found := range read {
		require.True(t, found, "the encoder's %s was not found", name)
	}
	require.Greater(t, len(names), 60)
	return names
}

// Every field of a node and a relationship that can hold memory counts. A field that is added
// later is found here.
func TestEveryFieldOfAnEntityIsSized(t *testing.T) {
	small := map[string]string{ // fields that are not looked into
		"Node.runtime":  "the store's record of the node",
		"Edge.handed":   "the statement's record of the read that gave the relationship out",
		"Edge.Database": "the name of the database, the same text for all",
	}
	for _, entity := range []any{&storage.Node{}, &storage.Edge{}} {
		kind := reflect.TypeOf(entity).Elem()
		for index := range kind.NumField() {
			field := kind.Field(index)
			name := kind.Name() + "." + field.Name
			switch field.Type.Kind() {
			case reflect.String, reflect.Slice, reflect.Map, reflect.Pointer, reflect.Interface:
			default:
				continue
			}
			if small[name] != "" {
				continue
			}
			value := reflect.New(kind)
			fillSized(t, name, value.Elem().Field(index))
			size := streamedValueBytes(value.Interface())
			require.GreaterOrEqual(t, size, int64(sizedLarge), name)
			require.LessOrEqual(t, size, int64(sizedLarge+3000), name)
		}
	}
}

func fillSized(t *testing.T, name string, field reflect.Value) {
	require.True(t, field.CanSet(), "%s can hold memory and is not sized", name)
	switch field.Interface().(type) {
	case string, storage.NodeID, storage.EdgeID:
		field.SetString(strings.Repeat("x", sizedLarge))
	case []string:
		field.Set(reflect.ValueOf([]string{strings.Repeat("x", sizedLarge)}))
	case map[string]any:
		field.Set(reflect.ValueOf(map[string]any{"v": make([]float64, sizedLarge/8)}))
	case [][]float32:
		field.Set(reflect.ValueOf([][]float32{make([]float32, sizedLarge/4)}))
	case map[string][]float32:
		field.Set(reflect.ValueOf(map[string][]float32{"v": make([]float32, sizedLarge/4)}))
	default:
		t.Fatalf("%s has a type this test cannot fill: %s", name, field.Type())
	}
}

// Paths and lists of nodes go out in batches of about resultBatchBytes too, whatever form
// they have in the row.
func TestGraphValuesAreBatchedByTheirSize(t *testing.T) {
	const floats = 10_000 // 80 KB for each entity
	exec, _ := newStreamTestExecutor(t, 0)
	_, err := exec.Execute(t.Context(), "CREATE (:A {v: $v})-[:T {v: $v}]->(:B {v: $v})", map[string]interface{}{"v": make([]float64, floats)})
	require.NoError(t, err)
	for value, entities := range map[string]int{
		"p":                           6, // the copy of a path has its nodes and relationships twice
		"nodes(p)":                    2,
		"[p]":                         6,
		"{path: p}":                   6,
		"a":                           1,
		"r":                           1,
		"nodes(p) + relationships(p)": 3,
	} {
		run := executeStreamed(transportread.Claim(t.Context()), exec, "MATCH p = (a:A)-[r:T]->(b:B) UNWIND range(1, 1100) AS i RETURN "+value+" AS v", 1000)
		require.NoError(t, run.errIfDone(), value)
		require.True(t, run.stream.streamed(), value)
		rows, done := 0, false
		for !done {
			var batch [][]interface{}
			batch, done = run.stream.NextBatch(1000)
			require.LessOrEqual(t, (len(batch)-1)*entities*floats*8, resultBatchBytes, "%s: %d rows in a batch", value, len(batch))
			rows += len(batch)
		}
		<-run.stream.Done()
		require.NoError(t, run.err, value)
		require.Equal(t, 1100, rows, value)
	}
}
