package storeabilities

import (
	"go/ast"
	"go/token"
	"go/types"
	"maps"
	"slices"
	"testing"
)

// dropsVectors names the functions that take the vectors out of a node themselves, with the
// reason why nobody misses the number of its chunks, or with the fault that is known there.
// Whoever hands a node to a reader uses Node.DropVectors, which states that number in the
// metadata: without it has_embedding, the check of a hit with limited rights and the places of
// its matches answer otherwise than for the whole node.
var dropsVectors = map[string]string{
	"storage.DropVectors":                       "the owner",
	"storage.copyNodeForStrippedRead":           "the owner's rule, for a copy or a projection",
	"storage.detachSearchChunks":                "states the number; the vectors are handed over beside the node",
	"storage.loadNodeEmbeddingState":            "the settled metadata states the number by which the vectors are loaded",
	"storage.keepNodeBody":                      "keeps only nodes that have no vectors or state their number (nodeBodyCacheable)",
	"storage.copyNodeWithChunks":                "a copy that gets the vectors next",
	"storage.deliverNodeEvent":                  "the subscriber gets the dimensions beside the body and asks for no more",
	"storage.mutationPhaseNodeBytes":            "measures an image, which nobody gets",
	"storage.nodeFrameInTxn":                    "a write: tries whether the rest can be encoded",
	"storage.mvccSnapshotNode":                  "a write: a record of the past keeps no embedding of its own",
	"storage.dropStaleCarriedEmbeddings":        "a write: the embedding is gone, with its metadata",
	"storage.reconcileManagedEmbeddingsLocked":  "a write: the embedding is gone or is kept beside the node, with its metadata",
	"storage.clearEmbeddingsForPrefix":          "a write: the embedding is gone, with its metadata",
	"storage.replayEmbeddingOutcome":            "a write: the embedding is gone, with its metadata",
	"storage.selectedEmbeddingBody":             "a known loss of the number, older than this list: with chosen properties the embedding worker can overwrite vectors that a node brought itself (N152-1414)",
	"storage.readEmbeddingInput":                "a known loss of the number, older than this list: with chosen properties the embedding worker can overwrite vectors that a node brought itself (N152-1414)",
	"storage.detachBodyChunks":                  "a write: states the number if the caller has not",
	"auth.projectNode":                          "the user may not read the embedding: its metadata goes, too",
	"embeddingutil.InvalidateManagedEmbeddings": "a write: the embedding is gone, with its metadata",
}

func TestVectorsAreDroppedWithTheirNumber(t *testing.T) {
	loaded, err := loadModule()
	if err != nil {
		t.Fatal(err)
	}
	var field types.Object
	for _, p := range loaded {
		if p.PkgPath == module+"pkg/storage" {
			node := p.Types.Scope().Lookup("Node").Type().Underlying().(*types.Struct)
			for candidate := range node.Fields() {
				if candidate.Name() == "ChunkEmbeddings" {
					field = candidate
				}
			}
		}
	}
	found := map[string]token.Position{}
	for _, p := range loaded {
		isNil := func(value ast.Expr) bool { return p.TypesInfo.Types[value].IsNil() }
		for _, file := range p.Syntax {
			for _, declaration := range file.Decls {
				function, ok := declaration.(*ast.FuncDecl)
				if !ok || function.Body == nil {
					continue
				}
				drops := func(at token.Pos) {
					found[p.Types.Name()+"."+function.Name.Name] = p.Fset.Position(at)
				}
				ast.Inspect(function.Body, func(node ast.Node) bool {
					switch x := node.(type) {
					case *ast.AssignStmt:
						for i, target := range x.Lhs {
							selector, ok := target.(*ast.SelectorExpr)
							if ok && len(x.Rhs) == len(x.Lhs) && p.TypesInfo.Uses[selector.Sel] == field && isNil(x.Rhs[i]) {
								drops(x.Pos())
							}
						}
					case *ast.CallExpr:
						if name, ok := x.Fun.(*ast.Ident); ok && name.Name == "copyNodeWithoutEmbeddings" {
							drops(x.Pos())
						}
					}
					return true
				})
			}
		}
	}
	if _, planted := found["storage.plantedDrop"]; !planted {
		t.Error("the planted place is not found")
	}
	delete(found, "storage.plantedDrop")
	for _, name := range slices.Sorted(maps.Keys(found)) {
		if dropsVectors[name] == "" {
			t.Errorf("%s takes the vectors out of a node at %s: use Node.DropVectors, or say in dropsVectors why nobody misses their number", name, found[name])
		}
	}
	for _, name := range slices.Sorted(maps.Keys(dropsVectors)) {
		if _, still := found[name]; !still {
			t.Errorf("%s takes no vectors out of a node any more: take it out of dropsVectors", name)
		}
	}
}
