package search

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// notAboutNodes are the fields of the service that emptyIndexesLocked need not know, by
// the reason.
var notAboutNodes = map[string]string{
	"the graph itself": "engine",
	"settings and what the service works with": `memoryPolicy vectorStorage logger localizer bm25Analyzer embedTextOptions fulltextProperties
		relationshipFulltextProperties reranker fulltextLabels refreshRetry embeddingSpace gpuManager hnswQuantizationOverride vectorMetadataCipher
		relationshipCipher warm warmFunc persistTimer scopedLogSlot completePolicy strategyTransitionTimer metrics boundDurationIndex
		boundDurationFuse lifecycleCtx lifetimeWork`,
	"what became of builds, and the files": "population buildFailure vectorIndexPopulations buildPhase savedFiles",
	"writes and searches that go on": `buildWrites mutationLanes exactSearches mutationReservations nodeMutations edgeMutations
		strategyTransitionDeltas clusterStaging hnswBuild hnswRebuildOverlay hnswCatchUp`,
	"clearIndexes empties it itself, under other locks":            "hnswIndex ivfpqIndex ivfpqOverlay gpuEmbeddingIndex clusterIndex clusterGen vectorPipeline",
	"an owner of its own, which hears of each change of the graph": "fulltextDocuments continuationRegistry",
	"about relationships alone":                                    "relationships",
}

// Everything that the service holds about nodes is given up in one place. A new field of
// the service is either emptied there or has a reason above why it need not be.
func TestEveryFieldAboutNodesIsEmptied(t *testing.T) {
	emptied := fieldsUsedBy(t, "emptyIndexesLocked", "chargeNothingLocked", "forgetAllHitValuesLocked", "fulltext", "closeVectorFileStoreLocked", "replaceVectorFileStoreLocked")
	reasons := map[string]string{}
	for reason, names := range notAboutNodes {
		for _, name := range strings.Fields(names) {
			reasons[name] = reason
		}
	}
	service := reflect.TypeFor[Service]()
	for i := range service.NumField() {
		field := service.Field(i)
		reason, excepted := reasons[field.Name]
		delete(reasons, field.Name)
		switch {
		case excepted && emptied[field.Name]:
			t.Errorf("%s is emptied, and there is a reason why it need not be: %s", field.Name, reason)
		case !excepted && !emptied[field.Name] && canHoldNodes(field.Type):
			t.Errorf("Service.%s (%s) is new here: empty it in emptyIndexesLocked if it holds anything about a node, or give the reason why it need not be", field.Name, field.Type)
		}
	}
	require.Empty(t, reasons, "no such fields")
}

// canHoldNodes is false for a type that has room for one plain value only.
func canHoldNodes(field reflect.Type) bool {
	switch kind := field.Kind(); {
	case kind >= reflect.Bool && kind <= reflect.Complex128, kind == reflect.String, kind == reflect.Func, kind == reflect.Chan:
		return false
	case field.PkgPath() == "sync":
		return false
	case field.PkgPath() == "sync/atomic":
		return field.Name() == "Value" || strings.HasPrefix(field.Name(), "Pointer[")
	}
	return true
}

// fieldsUsedBy returns the names that these methods of the service select from it.
func fieldsUsedBy(t *testing.T, methods ...string) map[string]bool {
	t.Helper()
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	used, found := map[string]bool{}, map[string]bool{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		require.NoError(t, err)
		for _, declaration := range file.Decls {
			method, ok := declaration.(*ast.FuncDecl)
			if !ok || method.Recv == nil || method.Body == nil || len(method.Recv.List[0].Names) == 0 {
				continue
			}
			receiver, ok := method.Recv.List[0].Type.(*ast.StarExpr)
			if !ok {
				continue
			}
			if owner, ok := receiver.X.(*ast.Ident); !ok || owner.Name != "Service" {
				continue
			}
			for _, wanted := range methods {
				if method.Name.Name != wanted {
					continue
				}
				found[wanted] = true
				self := method.Recv.List[0].Names[0].Name
				ast.Inspect(method.Body, func(node ast.Node) bool {
					if selector, ok := node.(*ast.SelectorExpr); ok {
						if from, ok := selector.X.(*ast.Ident); ok && from.Name == self {
							used[selector.Sel.Name] = true
						}
					}
					return true
				})
			}
		}
	}
	require.Len(t, found, len(methods), "the methods that empty the service")
	return used
}

// A search with a types filter notes the kinds of the nodes that it meets. A clear of the
// vectors leaves them, for the texts are still there; a clear of everything ends them.
func TestClearIndexesForgetsTheKindsOfATypesFilter(t *testing.T) {
	engine := newInstallHookEngine(t)
	svc := ownVectorService(t, engine, 3)
	svc.SetFulltextProperties([]string{"text"})
	node := func(id, label string) *storage.Node {
		return &storage.Node{ID: storage.NodeID("nornic:" + id), Labels: []string{label}, Properties: map[string]any{"text": "alpha", "type": "Kind of " + label}}
	}
	engine.store(t, svc, node("article", "Article"))
	engine.store(t, svc, node("note", "Note"))
	find := func(label string, want ...string) {
		t.Helper()
		response, err := svc.Search(t.Context(), "alpha", nil, &SearchOptions{Limit: 10, Types: []string{label}})
		require.NoError(t, err)
		ids := []string{}
		for _, result := range response.Results {
			ids = append(ids, string(result.ID))
		}
		require.ElementsMatch(t, append([]string{}, want...), ids)
	}
	find("Article", "nornic:article")
	require.Len(t, svc.documentKinds.kinds, 2)
	require.NoError(t, svc.ClearVectorIndex())
	require.Len(t, svc.documentKinds.kinds, 2)
	find("Note", "nornic:note")

	require.NoError(t, svc.ClearIndexes())
	require.Empty(t, svc.documentKinds.kinds)
	require.Empty(t, svc.documentKinds.numbers)
	require.Empty(t, svc.documentKinds.slots)
	require.Nil(t, svc.documentKinds.index)
	require.Nil(t, svc.hitPresence.presence)
	require.Empty(t, svc.nodeLabels)
	require.Empty(t, svc.nodeTypes)
	require.Empty(t, svc.labelLists.lists)
	find("Article")

	engine.store(t, svc, node("article", "Note")) // the same node and slot, another kind
	find("Article")
	find("Note", "nornic:article")
}
