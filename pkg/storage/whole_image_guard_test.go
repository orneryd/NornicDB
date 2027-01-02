package storage

import (
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// guardedState is a state that an entity has, or had: all its labels and properties.
type guardedState struct {
	labels     []string
	properties map[string]any
}

// wholeImageGuard calls every read of a store, whatever it is called, and looks at every
// image it hands out. A new read is part of it without a word here.
type wholeImageGuard struct {
	states  map[string][]guardedState
	values  map[reflect.Type][]any
	seen    map[string]map[bool]int // by read: images that are whole, and those that are not
	refused map[string]string
	// selecting says that the reader has asked for a part.
	selecting bool
}

var (
	guardedNode, guardedEdge = reflect.TypeOf((*Node)(nil)), reflect.TypeOf((*Edge)(nil))
	guardedError             = reflect.TypeOf((*error)(nil)).Elem()
)

// carriesImage reports whether a value of type kind can have an image in it.
func carriesImage(kind reflect.Type) bool {
	switch kind.Kind() {
	case reflect.Slice, reflect.Map:
		return carriesImage(kind.Elem())
	}
	return kind == guardedNode || kind == guardedEdge
}

func (g *wholeImageGuard) check(t *testing.T, read string, value reflect.Value) {
	t.Helper()
	switch value.Kind() {
	case reflect.Slice:
		for index := range value.Len() {
			g.check(t, read, value.Index(index))
		}
		return
	case reflect.Map:
		for _, key := range value.MapKeys() {
			g.check(t, read, value.MapIndex(key))
		}
		return
	}
	if value.IsNil() {
		return
	}
	var id string
	var labels []string
	var properties map[string]any
	var whole bool
	if node, ok := value.Interface().(*Node); ok {
		id, labels, properties, whole = string(node.ID), node.Labels, node.Properties, node.IsWhole()
	} else {
		edge := value.Interface().(*Edge)
		id, properties, whole = string(edge.ID), edge.Properties, edge.IsWhole()
	}
	states := g.states[strings.TrimPrefix(id, "test:")]
	require.NotEmpty(t, states, "%s: %s", read, id)
	all := slices.ContainsFunc(states, func(state guardedState) bool {
		return slices.Equal(state.labels, labels) && maps.EqualFunc(state.properties, properties, func(a, b any) bool {
			stored, isTime := a.(time.Time)
			read, _ := b.(time.Time)
			return isTime && stored.Equal(read) || reflect.DeepEqual(a, b)
		})
	})
	require.False(t, whole && !all, "%s hands out %s with %v and says that it is whole", read, id, slices.Sorted(maps.Keys(properties)))
	if !g.selecting && !strings.Contains(read, "Visible") && !strings.Contains(read, "Effective") {
		// A selection can be put together from parts, and a version from before is not what a
		// write starts from.
		require.False(t, all && !whole, "%s hands out all of %s and does not say so: its writer reads it again", read, id)
	}
	if g.seen[read] == nil {
		g.seen[read] = make(map[bool]int)
	}
	g.seen[read][whole]++
}

// run calls every read with every combination of the values, each in the store that next
// returns for it.
func (g *wholeImageGuard) run(t *testing.T, next func() any) {
	t.Helper()
	kind := reflect.TypeOf(next())
	for number := range kind.NumMethod() {
		method := kind.Method(number)
		name, called := kind.Elem().Name()+"."+method.Name, method.Type
		hands, writes := false, false
		for index := range called.NumOut() {
			hands = hands || carriesImage(called.Out(index))
		}
		for index := 1; index < called.NumIn(); index++ {
			in := called.In(index)
			writes = writes || carriesImage(in) || in.Kind() == reflect.Struct && in != reflect.TypeOf(AdjacentEdgeRead{}) && strings.Contains(in.Name(), "Request")
			if in.Kind() == reflect.Func {
				for argument := range in.NumIn() {
					hands = hands || carriesImage(in.In(argument))
				}
			}
		}
		// What a validation reads goes to the condition that it validates, and nowhere else.
		if !hands || writes || strings.HasPrefix(method.Name, "Validate") {
			continue
		}
		choices, unknown := make([][]reflect.Value, called.NumIn()), ""
		choices[0] = make([]reflect.Value, 1)
		for index := 1; index < called.NumIn(); index++ {
			in := called.In(index)
			if in.Kind() == reflect.Func {
				choices[index] = []reflect.Value{reflect.MakeFunc(in, func(arguments []reflect.Value) []reflect.Value {
					results := make([]reflect.Value, in.NumOut())
					for _, argument := range arguments {
						if carriesImage(argument.Type()) {
							g.check(t, name, argument)
						}
					}
					for index := range results {
						results[index] = reflect.Zero(in.Out(index))
						if in.Out(index).Kind() == reflect.Bool {
							results[index] = reflect.ValueOf(true)
						}
					}
					return results
				})}
				continue
			}
			for _, value := range g.values[in] {
				choice := reflect.New(in).Elem()
				if value != nil {
					choice.Set(reflect.ValueOf(value))
				}
				choices[index] = append(choices[index], choice)
			}
			if len(choices[index]) == 0 {
				unknown = in.String()
			}
		}
		if unknown != "" {
			g.refused[name] = "no value of type " + unknown
			continue
		}
		position := make([]int, len(choices))
		for done := false; !done; {
			arguments := make([]reflect.Value, len(choices))
			g.selecting = false
			choices[0][0] = reflect.ValueOf(next())
			for index := range choices {
				arguments[index] = choices[index][position[index]]
				if index != 0 && arguments[index].CanInterface() {
					switch argument := arguments[index].Interface().(type) {
					case []string:
						g.selecting = g.selecting || argument != nil
					case NodeSelection:
						g.selecting = g.selecting || argument.Properties != nil
					case StreamNodesOptions:
						g.selecting = g.selecting || argument.Projection != nil || argument.PropertyKeysOnly || argument.IDsOnly
					}
				}
			}
			var results []reflect.Value
			if called.IsVariadic() {
				results = method.Func.CallSlice(arguments)
			} else {
				results = method.Func.Call(arguments)
			}
			for _, result := range results {
				if carriesImage(result.Type()) {
					g.check(t, name, result)
				} else if result.Type() == guardedError && !result.IsNil() && g.seen[name] == nil {
					g.refused[name] = result.Interface().(error).Error()
				}
			}
			done = true
			for index := range position {
				if position[index]++; position[index] < len(choices[index]) {
					done = false
					break
				}
				position[index] = 0
			}
		}
	}
}

// An image says that it is whole exactly if it has all labels and properties of a state of
// the entity (N152-1502). One that lacks something and passes for whole takes the rest of
// the entity away when a statement writes it, so no read may hand out such a one: whatever
// it selects, from whichever cache or record it answers, and with decay or without.
func TestEveryReadSaysWhetherItsImageIsWhole(t *testing.T) {
	ctx := t.Context()
	small := map[string]any{"a": int64(1), "b": "two", "c": []string{"x", "y"}}
	wide := maps.Clone(small)
	for index := range 12 {
		wide[fmt.Sprintf("p%02d", index)] = strings.Repeat("text ", 400)
	}
	changed, own := maps.Clone(small), maps.Clone(small)
	changed["d"], own["e"] = int64(4), int64(5)
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	temporal := map[string]any{"a": int64(1), "from": from, "more": "x"}
	states := map[string][]guardedState{
		"n1": {{[]string{"N"}, small}, {[]string{"N"}, changed}, {[]string{"N"}, own}}, "n2": {{[]string{"N"}, wide}}, "n3": {{[]string{"N", "M"}, small}},
		"r1": {{nil, small}, {nil, changed}, {nil, own}}, "r2": {{nil, wide}},
		"own": {{[]string{"N"}, small}}, "rown": {{nil, small}}, "t1": {{[]string{"T"}, temporal}},
	}
	for _, projected := range []bool{false, true} {
		for _, decay := range []bool{false, true} {
			t.Run(fmt.Sprintf("projected %v, decay %v", projected, decay), func(t *testing.T) {
				engine := newTestEngine(t)
				if projected {
					engine = newProjectedBodyCacheTestEngine(t)
				}
				engine.SetDecayEnabled(decay)
				create := func(store interface {
					CreateNode(context.Context, *Node) (NodeID, error)
					CreateEdge(context.Context, *Edge) error
				}, nodes []string, edges ...string) {
					for _, id := range nodes {
						_, err := store.CreateNode(ctx, &Node{ID: NodeID("test:" + id), Labels: slices.Clone(states[id][0].labels), Properties: maps.Clone(states[id][0].properties)})
						require.NoError(t, err)
					}
					for _, id := range edges {
						require.NoError(t, store.CreateEdge(ctx, &Edge{ID: EdgeID("test:" + id), StartNode: "test:n1", EndNode: "test:n2", Type: "R", Properties: maps.Clone(states[id][0].properties)}))
					}
				}
				create(engine, []string{"n1", "n2", "n3", "t1"}, "r1", "r2")
				old, err := engine.GetNodeCurrentHead(ctx, "test:n1")
				require.NoError(t, err)
				node := func(properties map[string]any) NodeUpdateRequest {
					return NodeUpdateRequest{After: &Node{ID: "test:n1", Labels: []string{"N"}, Properties: maps.Clone(properties)}}
				}
				edge := func(properties map[string]any) EdgeUpdateRequest {
					return EdgeUpdateRequest{After: &Edge{ID: "test:r1", StartNode: "test:n1", EndNode: "test:n2", Type: "R", Properties: maps.Clone(properties)}}
				}
				require.NoError(t, engine.UpdateNode(ctx, node(changed)))
				require.NoError(t, engine.UpdateEdge(ctx, edge(changed)))
				head, err := engine.GetNodeCurrentHead(ctx, "test:n1")
				require.NoError(t, err)

				guard := &wholeImageGuard{states: states, seen: make(map[string]map[bool]int), refused: make(map[string]string)}
				values := func(prefix string) map[reflect.Type][]any {
					id, edge := NodeID(prefix+"n1"), EdgeID(prefix+"r1")
					ids := []NodeID{id, NodeID(prefix + "n2"), NodeID(prefix + "n3")}
					list := func(kind any, values ...any) (reflect.Type, []any) { return reflect.TypeOf(kind), values }
					result := make(map[reflect.Type][]any)
					set := func(kind reflect.Type, values []any) { result[kind] = values }
					names := []any{[]string(nil), []string{}, []string{"a"}, []string{"b", "missing"}, []string{"a", "b", "c", "d"}}
					result[reflect.TypeOf((*context.Context)(nil)).Elem()] = []any{ctx}
					result[reflect.TypeOf((*any)(nil)).Elem()] = []any{int64(1)}
					set(list(id, id, ids[1]))
					set(list(edge, edge, EdgeID(prefix+"r2")))
					set(list(ids, ids))
					set(list("", "N", "R", "T", "test", "test:", "a", "from"))
					set(list([]string(nil), names...))
					set(list(map[string]any{}, map[string]any{"a": int64(1)}))
					set(list([]any{}, []any{int64(1)}))
					set(list(MVCCVersion{}, old.Version, head.Version))
					set(list(time.Time{}, from.AddDate(0, 1, 0)))
					set(list(true, true, false))
					set(list(0, 2))
					set(list(EdgeMatchReadPolicy(0), SnapshotEdgeMatch, CurrentEdgeMatch))
					var reads, selections, streams []any
					for _, headers := range []bool{false, true} {
						reads = append(reads, AdjacentEdgeRead{Direction: AdjacentOutgoing, Node: id, Headers: headers}, AdjacentEdgeRead{Direction: AdjacentBetween, Node: id, Other: ids[1], Types: []string{"R"}, Headers: headers})
					}
					for _, selected := range names {
						selected := selected.([]string)
						selections = append(selections, NodeSelection{IDs: ids, Properties: selected})
						for _, label := range []string{"", "N"} {
							streams = append(streams, StreamNodesOptions{Prefix: prefix, Label: label, Projection: selected, QueryNodes: true}, StreamNodesOptions{Prefix: prefix, Label: label, Projection: selected, WithEmbeddings: true, ApplyDecayFilter: true},
								StreamNodesOptions{Prefix: prefix, Label: label, Projection: selected, QueryNodes: true, PropertyKeysOnly: true}, StreamNodesOptions{Prefix: prefix, Label: label, Projection: selected, Unordered: true, IDsOnly: true})
						}
					}
					set(list(AdjacentEdgeRead{}, reads...))
					set(list(NodeSelection{}, selections...))
					set(list(StreamNodesOptions{}, streams...))
					return result
				}
				stores := []struct {
					prefix string
					store  any
				}{{"test:", engine}, {"", NewNamespacedEngine(engine, "test")}}
				// What a read leaves in a cache would answer the next one. So each is asked in a
				// store that has nothing cached, too: only there is a record read in part.
				forget := func() {
					for _, id := range []NodeID{"test:n1", "test:n2", "test:n3", "test:t1"} {
						engine.cacheDeleteNode(id, nodeCacheAllForms)
					}
					for _, id := range []EdgeID{"test:r1", "test:r2"} {
						engine.cacheDeleteEdge(id)
					}
				}
				for _, tc := range stores {
					guard.values = values(tc.prefix)
					guard.run(t, func() any { forget(); return tc.store })
					guard.run(t, func() any { return tc.store })
					guard.run(t, func() any { return tc.store })
				}
				guard.values = values("test:")
				var cold *BadgerTransaction
				guard.run(t, func() any {
					if cold != nil {
						require.NoError(t, cold.Rollback())
					}
					forget()
					cold = beginAdjacencyTransaction(t, engine, false)
					return cold
				})
				require.NoError(t, cold.Rollback())
				for _, writing := range []bool{false, true} {
					tx, end := beginAdjacencyTransaction(t, engine, false), func(context.Context) error { return nil }
					if writing {
						create(tx, []string{"own"}, "rown")
						require.NoError(t, ApplyNodeUpdate(ctx, tx, node(own)))
						require.NoError(t, tx.UpdateEdge(ctx, edge(own)))
						end = tx.BeginMutationReads(nil)
					}
					guard.values = values("test:")
					scope := &MutationReadScope{Names: &MutationReadNames{Properties: []string{"a"}}}
					guard.values[reflect.TypeOf((*context.Context)(nil)).Elem()] = []any{ctx, WithMutationReadScope(ctx, scope)}
					guard.run(t, func() any { return tx })
					guard.run(t, func() any { return tx })
					require.NoError(t, end(ctx))
					require.NoError(t, tx.Rollback(), "it holds the write locks that its reads have taken")
				}
				for read, reason := range guard.refused {
					if guard.seen[read] == nil {
						t.Errorf("%s was never seen to hand out an image: %s", read, reason)
					}
				}
				for _, read := range []string{"BadgerEngine.GetNodeProjected", "BadgerEngine.ReadNodeSelection", "BadgerEngine.StreamNodesWithOptions", "BadgerEngine.ReadAdjacentEdges", "NamespacedEngine.GetNodeProjected", "BadgerTransaction.GetNodeProjected"} {
					require.Positive(t, guard.seen[read][true], "%s with all", read)
					require.Positive(t, guard.seen[read][false], "%s with a part", read)
				}
				t.Logf("%d reads handed out images", len(guard.seen))
			})
		}
	}
}

// eachFunction visits every function in the source of the folders, without the tests, and
// every variable of a package, which can hold one. Files that do not have the word in them
// are left out.
func eachFunction(t *testing.T, folders []string, word string, visit func(file, name string, function ast.Node)) {
	t.Helper()
	for _, folder := range folders {
		paths, err := filepath.Glob(filepath.Join(folder, "*.go"))
		require.NoError(t, err)
		for _, path := range paths {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			source, err := os.ReadFile(path)
			require.NoError(t, err)
			if !strings.Contains(string(source), word) {
				continue
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, source, parser.SkipObjectResolution)
			require.NoError(t, err)
			for _, declared := range file.Decls {
				function, ok := declared.(*ast.FuncDecl)
				if !ok {
					for _, spec := range declared.(*ast.GenDecl).Specs {
						if variable, ok := spec.(*ast.ValueSpec); ok {
							visit(filepath.Base(path), file.Name.Name+"."+variable.Names[0].Name, variable)
						}
					}
					continue
				}
				name := function.Name.Name
				if function.Recv != nil {
					receiver := function.Recv.List[0].Type
					if pointer, ok := receiver.(*ast.StarExpr); ok {
						receiver = pointer.X
					}
					name = fmt.Sprint(receiver) + "." + name
				}
				visit(filepath.Base(path), file.Name.Name+"."+name, function)
			}
		}
	}
}

// requireListed compares the functions that were found with a list that gives the reason
// for each.
func requireListed(t *testing.T, list map[string][]string, found []string, message string) {
	t.Helper()
	var listed []string
	for _, functions := range list {
		listed = append(listed, functions...)
	}
	require.ElementsMatch(t, listed, found, message)
}

// mayDeclareWhole are the functions that say that an image is whole, by how they know.
var mayDeclareWhole = map[string][]string{
	"it has compared what was read with what the record has": {"storage.Node.declareReadOf"},
	"the image is what is being stored": {
		"storage.BadgerTransaction.createNode", "storage.BadgerTransaction.updateGraphNode", "storage.BadgerTransaction.setPendingEdgeLocked", "storage.setNodeImage", "storage.setEdgeImage",
	},
	"the statement makes the entity": {"cypher.StorageExecutor.applyCreatePlan", "cypher.StorageExecutor.executeMergeWithContext"},
	"the record, or the answer of another server, is decoded in one piece": {
		"storage.decodeEdge", "storage.decodeEdgeCompactV1", "storage.valueToNode", "storage.valueToEdge",
	},
}

// A builder that says "whole" of a part is the fault itself: a statement stores that part
// (N152-1502). So who reads a record does not say it, declareReadOf compares; and nobody
// else says it without a reason in the list above.
func TestWhoSaysThatAnImageIsWholeHasAReason(t *testing.T) {
	var folders, found []string
	for _, root := range []string{"..", filepath.Join("..", "..", "cmd")} {
		require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err == nil && entry.IsDir() {
				folders = append(folders, path)
			}
			return err
		}))
	}
	eachFunction(t, folders, "DeclareWhole", func(_, name string, function ast.Node) {
		says := false
		ast.Inspect(function, func(node ast.Node) bool {
			selector, ok := node.(*ast.SelectorExpr)
			says = says || ok && selector.Sel.Name == "DeclareWhole"
			return true
		})
		if says {
			found = append(found, name)
		}
	})
	requireListed(t, mayDeclareWhole, found, "who reads a stored record calls declareReadOf; who has the whole entity in hand stands in the list, with the reason")
}

// givesOtherProperties are the functions that give something other properties or labels and
// say nothing of whether it is whole, by the reason why nothing is to be said.
var givesOtherProperties = map[string][]string{
	"it writes: what the entity has from then on is what it is given": {
		"cypher.StorageExecutor.callSetVectorProperty", "cypher.StorageExecutor.applySetToRelationshipWithContext",
		"cypher.StorageExecutor.applyNodeSetClause", "cypher.StorageExecutor.removeFromNode", "cypher.setNodeProperty", "cypher.setRelationshipProperty",
		"cypher.StorageExecutor.persistSetEntities", "cypher.StorageExecutor.pipelineApplyAdmittedRemove", "cypher.restoreSetEntities", "cypher.removeObservations.mutableNode",
		"cypher.removeObservations.mutableEdge", "cypher.StorageExecutor.callApocImportJson", "cypher.StorageExecutor.installPersistedProcedure",
		"auth.fineGrainedGraph.UpdateNode", "auth.graphPropertyFields", "auth.applyRoleRecords",
	},
	"a copy with all of them": {
		"storage.copyNodeWithoutEmbeddings", "storage.copyEdge", "storage.privateImage", "cypher.callRows.changing", "search.copyQueuedNode", "search.copyQueuedEdge",
	},
	"the record itself, on its way to or from the disk or another server": {
		"storage.BadgerEngine.nodeFrameInTxn", "storage.newMVCCNodeUndo", "storage.newMVCCEdgeUndo", "storage.legacyNode.UnmarshalJSON",
		"storage.legacyEdge.UnmarshalJSON", "storage.decodeStoredGob", "storage.Node.decodeStoredNodeFields", "storage.projectedNodeDecoder.decodeMetadata",
		"storage.prepareRecoveryNode", "storage.prepareRecoveryEdge", "storage.transportNodeImage.DecodeMsgpack", "storage.decodeV4GobEntityTransaction",
		"storage.Node.ExtractInternalProperties", "storage.Edge.ExtractInternalProperties",
	},
	"a version from history, which never says that it is whole": {
		"storage.mvccNodeUndo.apply", "storage.mvccEdgeUndo.apply",
	},
	"a cached part gets more: it is whole only if one of the parts was": {
		"storage.BadgerEngine.keepNodeBody",
	},
	"only the names of the properties, for an image that is cut before": {
		"storage.BadgerEngine.streamNodesByLabelProjectedInScope",
	},
	"only measured, or a result of a search, whose way out says that it is cut": {
		"storage.mutationPhaseNodeBytes", "storage.mutationPhaseEdgeBytes", "search.searchResultFromNode", "search.compactContinuationResult",
		"search.hydrateContinuationResult", "search.searchResultFromContinuationNode", "search.hydrateContinuationResultsContext",
	},
	"what a user may see is the whole of it for that user": {
		"auth.fineGrainedGraph.projectNode", "auth.fineGrainedGraph.projectEdgeAt",
	},
	"no node and no relationship: names, constraints, indexes, rights, events, plans": {
		"storage.nodeChangeEvent", "storage.CompositeEngine.readSchema", "storage.QueryAnalyzer.AnalyzeQuery", "storage.RecordConstraintAdmission",
		"storage.cloneConstraintContractEntry", "storage.SchemaManager.AddFulltextIndex", "storage.cloneConstraint",
		"storage.BadgerTransaction.importMutationReadNamesLocked", "storage.MutationReadNames.UnionReserved", "storage.mutationSourceImage.differences",
		"storage.deliveredState.join", "storage.BadgerTransaction.givenLocked", "cypher.ASTBuilder.parseRemove", "cypher.appendFineGrainedPrivilege",
		"cypher.parseFineGrainedPrivilegeCommand", "cypher.parseFineGrainedExecutablePrivilege", "cypher.gdsAggregationProjection.addNode",
		"cypher.StorageExecutor.buildGraphProjection", "cypher.mutationReadPlan.collectExactSites", "cypher.mutationReadPlan.collectSites",
		"cypher.compactMutationReadNames", "cypher.analyzeQuery", "cypher.readRelationshipPattern", "search.VectorFileStore.giveNodeTables",
		"auth.fineGrainedGraph.ReadNodeSelection", "auth.FineGrainedAccess.allowsAllEntityProperties", "auth.FineGrainedScope.clone",
	},
}

// A copy of a whole image says that it is whole. Whoever gives it fewer properties has to
// take that back, or a statement stores it like that (N152-1502). So each function that
// replaces properties or labels says what comes out, or stands in the list above.
func TestWhoeverReplacesPropertiesSaysWhatComesOut(t *testing.T) {
	speaks := []string{"DeclareCut", "DeclareHistoric", "declareCutOfBody", "DeclareWhole", "declareReadOf", "takeSelection", "takeSelectionOfBody", "narrowProperties", "KeepProperties", "NarrowProperties", "SelectProperties", "ShowProperties"}
	replaced := func(expression ast.Expr) bool {
		selector, ok := expression.(*ast.SelectorExpr)
		return ok && (selector.Sel.Name == "Properties" || selector.Sel.Name == "Labels")
	}
	var found []string
	folders := []string{".", filepath.Join("..", "cypher"), filepath.Join("..", "search"), filepath.Join("..", "auth")}
	eachFunction(t, folders, "", func(_, name string, function ast.Node) {
		said, replaces := false, false
		shared := make(map[string]bool) // the local names of properties or labels that an image has
		taken := func(expression ast.Expr) bool {
			name, ok := expression.(*ast.Ident)
			return ok && shared[name.Name] || replaced(expression)
		}
		ast.Inspect(function, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.SelectorExpr:
				said = said || slices.Contains(speaks, node.Sel.Name)
			case *ast.ValueSpec:
				for index, value := range node.Values {
					shared[node.Names[index].Name] = taken(value)
				}
			case *ast.AssignStmt:
				replaces = replaces || node.Tok == token.ASSIGN && slices.ContainsFunc(node.Lhs, replaced)
				for index, written := range node.Lhs {
					if len(node.Rhs) != len(node.Lhs) {
						break
					}
					switch written := written.(type) {
					case *ast.Ident:
						shared[written.Name] = taken(node.Rhs[index])
					case *ast.IndexExpr:
						value, ok := node.Rhs[index].(*ast.Ident)
						replaces = replaces || ok && value.Name == "nil" && taken(written.X)
					}
				}
			case *ast.UnaryExpr:
				replaces = replaces || node.Op == token.AND && replaced(node.X)
			case *ast.CallExpr:
				called := node.Fun
				if selector, ok := called.(*ast.SelectorExpr); ok {
					called = selector.Sel
				}
				name, _ := called.(*ast.Ident)
				replaces = replaces || name != nil && len(node.Args) != 0 && taken(node.Args[0]) && slices.Contains([]string{"delete", "clear", "DeleteFunc"}, name.Name)
			}
			return true
		})
		if replaces && !said {
			found = append(found, name)
		}
	})
	requireListed(t, givesOtherProperties, found, "a function that gives a node or a relationship other properties says whether it is whole")
}

// The mark has one writer, cut_image.go. Everybody else takes it along: with the record of a
// node, which its copies share, and with the copy of a relationship. So nobody else names the
// record that says "whole" and nothing more, and who gives a node a record stands here.
func TestOneFileDecidesWhetherAnImageIsWhole(t *testing.T) {
	found := make(map[string]bool)
	eachFunction(t, []string{"."}, "", func(file, function string, declared ast.Node) {
		note := func(name string) {
			if file != "cut_image.go" && (name == "whole" || name == "historic" || name == "wholeNodeRuntime" || name == "runtime" && file != "node_runtime.go") {
				found[file+" "+function[strings.LastIndex(function, ".")+1:]+" "+name] = true
			}
		}
		written := func(expression ast.Expr) {
			if selector, ok := expression.(*ast.SelectorExpr); ok {
				note(selector.Sel.Name)
			}
		}
		ast.Inspect(declared, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.Ident:
				if node.Name == "wholeNodeRuntime" {
					note(node.Name)
				}
			case *ast.AssignStmt:
				for _, expression := range node.Lhs {
					if pointer, ok := expression.(*ast.StarExpr); ok {
						expression = pointer.X
					}
					written(expression)
				}
			case *ast.UnaryExpr:
				if node.Op == token.AND {
					written(node.X)
				}
			case *ast.KeyValueExpr:
				if name, ok := node.Key.(*ast.Ident); ok {
					note(name.Name)
				}
			}
			return true
		})
	})
	require.Equal(t, map[string]bool{
		"node_runtime.go setRuntimeState whole":                                true,
		"transaction.go copyEdge whole":                                        true,
		"transaction.go copyEdge historic":                                     true,
		"transaction.go copyNodeWithoutEmbeddings runtime":                     true, // a copy
		"managed_vector_anchor.go replayManagedVectorAnchor runtime":           true, // a copy with other vectors
		"transaction_mutation_read_comparison.go WithPhase runtime":            true, // none: it says nothing
		"transaction_mutation_read_phase.go mutationPhaseNode runtime":         true, // none: it says nothing
		"stored_entity_publication.go GetOrAttachManagedEntityRuntime runtime": true, // the runtime of an observer, no node
		"stored_entity_publication.go RetireManagedEntityRuntime runtime":      true, // the same
	}, found)
}
