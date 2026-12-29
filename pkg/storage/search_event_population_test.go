package storage

import (
	"go/ast"
	"go/build/constraint"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// entityStateKeys build the keys of what a node or relationship read returns:
// the body, its embeddings and its manual suppression.
var entityStateKeys = map[string]bool{
	"nodeKey": true, "edgeKey": true, "embeddingKey": true, "embeddingChunkPartKey": true,
	"embeddingMetaKey": true, "manualSuppressionKey": true,
	// every key family a namespace owns (a namespace-wide deletion)
	"namespaceOwnsBadgerKey": true,
}

// entityStateWriters are the calls that persist or drop keys.
var entityStateWriters = map[string]bool{"Set": true, "SetEntry": true, "Delete": true, "DropPrefix": true}

type storageMutatorFunction struct {
	calls map[string]bool
	seed  bool
}

// storageMutatorReachability records which functions can reach a state write.
func storageMutatorReachability(funcs map[string]*storageMutatorFunction) map[string]bool {
	reaches := make(map[string]bool, len(funcs))
	callers := make(map[string][]string)
	var queue []string
	for name, fn := range funcs {
		if fn.seed {
			reaches[name] = true
			queue = append(queue, name)
		}
		for callee := range fn.calls {
			callers[callee] = append(callers[callee], name)
		}
	}
	// Walk backwards from the actual state writers. A cycle is not proof that
	// its members cannot reach a writer: another edge in the cycle may do so.
	for len(queue) != 0 {
		last := len(queue) - 1
		name := queue[last]
		queue = queue[:last]
		for _, caller := range callers[name] {
			if !reaches[caller] {
				reaches[caller] = true
				queue = append(queue, caller)
			}
		}
	}
	return reaches
}

func TestStorageMutatorReachabilityHandlesCycles(t *testing.T) {
	funcs := map[string]*storageMutatorFunction{
		"A":    {calls: map[string]bool{"B": true, "Z": true}},
		"B":    {calls: map[string]bool{"A": true}},
		"Z":    {seed: true},
		"self": {calls: map[string]bool{"self": true}},
	}
	reaches := storageMutatorReachability(funcs)
	require.True(t, reaches["A"])
	require.True(t, reaches["B"], "B reaches the state writer through A")
	require.True(t, reaches["Z"])
	require.False(t, reaches["self"], "a disconnected cycle has no state writer")
}

// storageMutatorPopulation computes, from the package's production source,
// every exported method of the Badger engine and its transaction that reaches
// a function both building an entity-state key and writing or deleting keys.
// It over-approximates (a function may build the key only to read it), which
// only adds methods that must be classified.
func storageMutatorPopulation(t *testing.T) []string {
	t.Helper()
	fset := token.NewFileSet()
	paths, err := filepath.Glob("*.go")
	require.NoError(t, err)
	var files []*ast.File
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
		require.NoError(t, err)
		if !buildsOnLinux(file) {
			continue
		}
		files = append(files, file)
	}
	// Calls are resolved by type: a method call reaches the method of the
	// receiver's static type, not every method of that name.
	info := &types.Info{Uses: make(map[*ast.Ident]types.Object), Selections: make(map[*ast.SelectorExpr]*types.Selection)}
	conf := types.Config{Importer: importer.ForCompiler(fset, "source", nil), Error: func(error) {}}
	pkg, _ := conf.Check("github.com/orneryd/nornicdb/pkg/storage", fset, files, info)
	require.NotNil(t, pkg)
	keyOf := func(fn *types.Func) string {
		if fn == nil || fn.Pkg() != pkg {
			return ""
		}
		sig, _ := fn.Type().(*types.Signature)
		if sig == nil || sig.Recv() == nil {
			return fn.Name()
		}
		recv := sig.Recv().Type()
		if ptr, ok := recv.(*types.Pointer); ok {
			recv = ptr.Elem()
		}
		named, ok := recv.(*types.Named)
		if !ok {
			return "" // an interface method: dispatched at run time
		}
		return named.Obj().Name() + "." + fn.Name()
	}
	funcs := make(map[string]*storageMutatorFunction)
	for _, file := range files {
		for _, decl := range file.Decls {
			d, ok := decl.(*ast.FuncDecl)
			if !ok || d.Body == nil {
				continue
			}
			name := d.Name.Name
			if d.Recv != nil && len(d.Recv.List) == 1 {
				recv := d.Recv.List[0].Type
				if star, ok := recv.(*ast.StarExpr); ok {
					recv = star.X
				}
				if id, ok := recv.(*ast.Ident); ok {
					name = id.Name + "." + name
				}
			}
			f := &storageMutatorFunction{calls: make(map[string]bool)}
			builds, writes := false, false
			ast.Inspect(d.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				var callee *types.Func
				switch fun := call.Fun.(type) {
				case *ast.Ident:
					if entityStateKeys[fun.Name] {
						builds = true
					}
					callee, _ = info.Uses[fun].(*types.Func)
				case *ast.SelectorExpr:
					if entityStateWriters[fun.Sel.Name] {
						writes = true
					}
					if sel := info.Selections[fun]; sel != nil {
						callee, _ = sel.Obj().(*types.Func)
					} else {
						callee, _ = info.Uses[fun.Sel].(*types.Func)
					}
				}
				if key := keyOf(callee); key != "" {
					f.calls[key] = true
				}
				return true
			})
			f.seed = builds && writes
			funcs[name] = f
		}
	}
	reaches := storageMutatorReachability(funcs)
	var population []string
	for name := range funcs {
		receiver, method, ok := strings.Cut(name, ".")
		if !ok || (receiver != "BadgerEngine" && receiver != "BadgerTransaction") || !ast.IsExported(method) {
			continue
		}
		if reaches[name] {
			population = append(population, name)
		}
	}
	sort.Strings(population)
	return population
}

// buildsOnLinux reports whether a file's build constraint admits the
// production build the CI runs (linux/amd64, noui, nolocalllm).
func buildsOnLinux(file *ast.File) bool {
	for _, group := range file.Comments {
		for _, comment := range group.List {
			if !strings.HasPrefix(comment.Text, "//go:build ") {
				continue
			}
			expr, err := constraint.Parse(comment.Text)
			if err != nil {
				return true
			}
			return expr.Eval(func(tag string) bool {
				switch tag {
				case "linux", "amd64", "noui", "nolocalllm", "cgo", "unix":
					return true
				}
				return strings.HasPrefix(tag, "go1.")
			})
		}
	}
	return true
}

// storageMutatorClassification assigns every member of the population a
// publication scenario of TestStorageMutatorsPublishTheirEvents (or
// TestDecayFlipsPublishUpdates), or the reason it publishes nothing a search
// derives from. Adding a mutator without a row fails
// TestStorageMutatorPopulationIsClassified.
var storageMutatorClassification = map[string]string{
	"BadgerEngine.WriteAccessMeta":                   "access-policy state only; FlushExistingEntity reads graph keys for presence but writes only accessMetaInTxn; entity images/suppression/index keys are preserved (TestAccessMetaConditionalWriterStoredAndRetiredEntities)",
	"BadgerEngine.PutDeindexWorkItem":                "queues policy work through WriteAccessMeta RecordState; does not execute graph deindexing or alter entity visibility; the cleanup publication owns that change",
	"BadgerTransaction.PrepareEntityCommit":          scenarioPublishes + " (prepared client/stored-image commit and abort; preparation itself publishes nothing)",
	"BadgerTransaction.AdvanceImplicitSnapshot":      "advances a read snapshot only; independent child commits publish their own events",
	"BadgerTransaction.ResumeAfterIndependentCommit": "advances a read snapshot while retaining pending mutations; only Commit publishes those writes",
	"BadgerEngine.CreateNode":                        scenarioPublishes,
	"BadgerEngine.UpdateNode":                        scenarioPublishes,
	"BadgerEngine.DeleteNode":                        scenarioPublishes,
	"BadgerEngine.CreateEdge":                        scenarioPublishes,
	"BadgerEngine.UpdateEdge":                        scenarioPublishes,
	"BadgerEngine.DeleteEdge":                        scenarioPublishes,
	"BadgerEngine.BulkCreateNodes":                   scenarioPublishes,
	"BadgerEngine.BulkCreateEdges":                   scenarioPublishes,
	"BadgerEngine.BulkDeleteNodes":                   scenarioPublishes,
	"BadgerEngine.BulkDeleteEdges":                   scenarioPublishes,
	"BadgerEngine.SetManualSuppression":              scenarioPublishes,
	"BadgerEngine.UpdateNodeEmbeddingSidecar":        scenarioPublishes,
	"BadgerEngine.ClearAllEmbeddings":                scenarioPublishes,
	"BadgerEngine.ClearAllEmbeddingsForPrefix":       scenarioPublishes,
	"BadgerEngine.DeleteByPrefix":                    scenarioPublishes,
	// Author: NOR-288 lane (Codex), 2026-10-27. New accepted retry
	// reachability uses the same native publisher, including failed attempts.
	"BadgerEngine.SubmitEntityCommit":                   "TestAcceptedNativeConflictSurvivesCrashRestart (exactly-once native events after conflict and settlement)",
	"BadgerEngine.EnqueueDeindexIfSuppressed":           scenarioDecay,
	"BadgerEngine.ReconcileDecaySuppression":            scenarioDecay,
	"BadgerEngine.ReconcileDecaySuppressionWithChanges": scenarioDecay,
	"BadgerTransaction.Commit":                          scenarioPublishes + " (a transaction commit)",
	"BadgerTransaction.CommitContext":                   "Commit's implementation; " + scenarioPublishes,
	"BadgerTransaction.PublishCommit":                   "Commit's implementation; " + scenarioPublishes,
	"BadgerTransaction.CreateNode":                      "buffers in the transaction; published by its Commit",
	"BadgerTransaction.CreateEdge":                      "buffers in the transaction; published by its Commit",
	"BadgerTransaction.UpsertGraphNode":                 scenarioPublishes + " (create/update staged without events, published by Commit)",
	"BadgerTransaction.UpdateGraphNodeInScope":          scenarioPublishes + " (scoped node update at commit only)",
	"BadgerTransaction.UpdateEdge":                      scenarioPublishes + " (staged relationship update at commit only)",
	"BadgerTransaction.UpdateGraphNode":                 "buffers in the transaction; published by its Commit",
	"BadgerTransaction.DeleteGraphNode":                 "buffers deletion with the selected relationship policy; published by its Commit",
	"BadgerTransaction.BulkCreateEdges":                 "buffers in the transaction; published by its Commit",
	"BadgerTransaction.CreateMintedNode":                "CreateNode for a minted ID; published by its Commit",
	"BadgerTransaction.CreateMintedEdge":                "CreateEdge for a minted ID; published by its Commit",
	"BadgerTransaction.BulkCreateMintedEdges":           "BulkCreateEdges for minted IDs; published by its Commit",
	"BadgerTransaction.PrepareCreateNode":               "reserves complete keys for explicit CREATE without staging an entity; only Commit publishes the later CreateNode",
	"BadgerTransaction.PrepareMergeKey":                 "reserves a MERGE key in the transaction; no entity state",
	"BadgerTransaction.PrepareMergeNode":                "admits MERGE constraint tuples and may advance the snapshot; entity writes are published by CreateNode/UpdateGraphNode at Commit",
	"BadgerTransaction.PrepareMergeNodeForWrite":        "admits MERGE write keys and may land previously published buffered commits; new entity writes are published by its Commit",
	"BadgerTransaction.LockNodeForWrite":                "takes a node's write lock and reads its committed image; the write is published by UpdateGraphNode/DeleteGraphNode at Commit",
	"BadgerTransaction.LockEdgeForWrite":                "takes a relationship's write lock and reads its committed image; the write is published by UpdateEdge/DeleteEdge at Commit",
	"BadgerTransaction.ValidateMutationNodePopulation":  "compares membership across read cuts and can discard a failed transaction; it publishes no entity state",
	"BadgerEngine.Close":                                "deletes the stored suppressions of entities deleted before it (endSuppressions); no entity state",
	"BadgerEngine.Restore":                              "replaces the whole store offline; DB.Restore owns the reset of search (restartSearchAfterRestore)",
	"BadgerEngine.RestoreFrom":                          "loads the native stream into an offline store; offline admin restore loads a private destination, and DB.Restore rebuilds search after the live restore wrapper returns",
	"BadgerEngine.RestoreLegacyFrom":                    "explicit offline salvage loads an unproven legacy stream into a private destination; search indexes are rebuilt when the restored store opens",
	"BadgerEngine.RunOnStartMigrations":                 "manual entry rejects pre-V4 stores before any migration writes; opening runs the ordered migration before search exists, and search builds from the migrated snapshot",
	"BadgerEngine.ConsumeCleanShutdownMarker":           "a startup marker; no entity state",
	"BadgerEngine.GetSchema":                            "persists schema metadata; reads entities only",
	"BadgerEngine.GetSchemaForNamespace":                "persists schema metadata; reads entities only",
	"BadgerTransaction.Schema":                          "builds the transaction's own view of the schema and takes the identity of the full-text declarations from the committed one (GetSchemaForNamespace); its edits are staged and published by Commit; no entity state",
	"BadgerTransaction.ReconcileNodeIndexCandidates":    "looks a key up in an index of the namespace's schema (GetSchemaForNamespace); reads entities only",
	"BadgerEngine.GetTemporalNodeAsOfInNamespace":       "temporal history index; below the current version",
	"BadgerEngine.IsCurrentTemporalNode":                "temporal history index; below the current version",
	"BadgerEngine.IsCurrentTemporalNodeInNamespace":     "temporal history index; below the current version",
	"BadgerEngine.PruneMVCCVersions":                    "retires history and IDs after deletion has published; does not change the visible graph (TestDeletedEntityPruningDoesNotRepublishDeletion)",
	"BadgerEngine.PruneTemporalHistory":                 "temporal history index; below the current version",
	"BadgerEngine.RebuildTemporalIndexes":               "temporal history index; below the current version",
}

const (
	scenarioPublishes = "TestStorageMutatorsPublishTheirEvents"
	scenarioDecay     = "TestDecayFlipsPublishUpdates"
)

// The population of storage mutators is derived from the source, so a new one
// cannot be added without its publication being tested or its exclusion
// reasoned.
func TestStorageMutatorPopulationIsClassified(t *testing.T) {
	population := storageMutatorPopulation(t)
	require.NotEmpty(t, population)
	var missing []string
	for _, name := range population {
		if storageMutatorClassification[name] == "" {
			missing = append(missing, name)
		}
	}
	require.Empty(t, missing, "storage mutators without a publication scenario or a reasoned exclusion:\n%s", strings.Join(missing, "\n"))
	var stale []string
	inPopulation := make(map[string]bool, len(population))
	for _, name := range population {
		inPopulation[name] = true
	}
	for name := range storageMutatorClassification {
		if !inPopulation[name] {
			stale = append(stale, name)
		}
	}
	sort.Strings(stale)
	require.Empty(t, stale, "classified methods no longer in the population")
}

func TestBuildConstraintsForStorageSourceGuards(t *testing.T) {
	for _, tc := range []struct {
		text string
		want bool
	}{
		{"", true}, {"linux && amd64 && cgo && noui && nolocalllm", true},
		{"linux || windows", true}, {"!linux", false}, {"windows || darwin", false},
		{"ignore", false}, {"!(windows || darwin)", true}, {"go1.26", true}, {"(", true},
	} {
		t.Run(tc.text, func(t *testing.T) {
			file := &ast.File{}
			if tc.text != "" {
				file.Comments = []*ast.CommentGroup{{List: []*ast.Comment{{Text: "//go:build " + tc.text}}}}
			}
			require.Equal(t, tc.want, buildsOnLinux(file))
		})
	}
}
