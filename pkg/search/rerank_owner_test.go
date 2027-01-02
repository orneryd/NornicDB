package search

import (
	"go/ast"
	"go/types"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hitWriters are the functions that may do each of these things, in pkg/search, pkg/voyage and every
// package that imports pkg/search, without testing/ and packages whose path ends in "test". It is
// about who: how often a listed function does it, and a package that sees only pkg/nornicdb's copy
// of a hit, are for the tests of behavior.
var hitWriters = map[string][]string{
	// The scores of a hit: where it is made from a ranking, or from the outcome of a rerank. The
	// Kalman adapter smooths the scores of a search, also after a rerank; gRPC takes the address of a
	// copy for its optional field; Heimdall fills hits from a searcher of its own. pkg/nornicdb copies
	// a hit into its own type; similar nodes are a vector search without a rerank.
	"SearchResult.Score RRFScore RerankScore": {
		"pkg/heimdall QueryExecutor.Discover", "pkg/nornicdb DB.FindSimilarInDatabase", "pkg/nornicdb mapSingleSearchResult", "pkg/nornicgrpc grpcSearchHit",
		"pkg/search KalmanSearchAdapter.applyRankingStability", "pkg/search KalmanSearchAdapter.enhanceResult",
		"pkg/search Service.SearchRelationships", "pkg/search Service.enrichIndexResults", "pkg/search Service.enrichRankedDocuments", "pkg/search Service.enrichResults",
		"pkg/search Service.rerankGraphPool", "pkg/search Service.rrfHybridSearch", "pkg/search Service.searchGraph",
		"pkg/search searchDecisions.decide", "pkg/search searchSeveralQueryChunks", "pkg/server Server.handleSimilar",
	},
	// What a continued search has decided: its own steps.
	"searchDecisions.hits known rejected last applied reason": {"pkg/search searchDecisions.add", "pkg/search searchDecisions.admitted", "pkg/search searchDecisions.decide", "pkg/search searchDecisions.take"},
	// What the reranker said about the hits of a search: the outcome of a rerank, the merge of
	// several query chunks.
	"SearchResponse.judged": {"pkg/search SearchResponse.decided", "pkg/search searchSeveralQueryChunks"},
	// The reason: one place gives it, nobody takes it back, and a continued search and a page copy it.
	"SearchResponse.FallbackReason": {"pkg/search SearchContinuationPage.SearchResponse", "pkg/search SearchResponse.because", "pkg/search searchDecisions.take"},
	"SearchResponse.SearchMethod":   {"pkg/search SearchContinuationPage.SearchResponse", "pkg/search SearchResponse.decided", "pkg/search searchDecisions.take", "pkg/search searchSeveralQueryChunks"},
	// Who reads the number: what decides, and the protocols, which show it.
	"reads RerankScore": {
		"pkg/cypher StorageExecutor.graphSearchPage", "pkg/cypher StorageExecutor.graphSearchResult", "pkg/cypher StorageExecutor.runRetrieval", "pkg/cypher mapContinuationPage",
		"pkg/nornicgrpc grpcSearchHit",
		"pkg/search completeRerankOutcome", "pkg/search judgedRows", "pkg/search orderJudgedRows", "pkg/search rerankOrderScore", "pkg/search rerankOutcome.results",
		"pkg/voyage RerankScore.Any", "pkg/voyage RerankScore.Better", "pkg/voyage RerankScore.MarshalJSON", "pkg/voyage RerankScore.UnmarshalJSON",
	},
	// The installed reranker: bindReranker takes it, and no search reads it again. The others
	// install it, or answer an operator's question about it.
	"Service.reranker": {"pkg/search Service.CrossEncoderAvailable", "pkg/search Service.RerankerAvailable", "pkg/search Service.RerankerName", "pkg/search Service.SetReranker", "pkg/search Service.bindReranker"},
	// Where work begins that may rerank: a search, a cursor's start and each pull that needs new hits, db.rerank.
	"begins a rerank": {"pkg/search Service.RerankCandidates", "pkg/search Service.Search", "pkg/search Service.startTextContinuation"},
	// What lets hits out of package search, also inside another type.
	"gives out hits": {
		"pkg/search KalmanSearchAdapter.Search", "pkg/search SearchContinuationPage.SearchResponse", "pkg/search SearchTextChunks", "pkg/search SearchTextChunksWithErrorPolicy",
		"pkg/search Service.Search", "pkg/search Service.SearchRelationships", "pkg/search Service.SearchTextContinuation",
	},
}

func TestNobodyElseChangesADecidedHit(t *testing.T) {
	const module = "github.com/orneryd/nornicdb/"
	repository := listRepository(t)
	found := make(map[string]map[string]bool)
	named := func(of types.Type) string {
		if pointer, is := of.(*types.Pointer); is {
			of = pointer.Elem()
		}
		if declared, is := types.Unalias(of).(*types.Named); is && declared.Obj().Pkg() != nil {
			if in := strings.TrimPrefix(declared.Obj().Pkg().Path(), module); in == "pkg/search" || in == "pkg/voyage" || in == "pkg/nornicdb" {
				return declared.Obj().Name()
			}
		}
		return ""
	}
	for path, listed := range repository.listed {
		if !strings.HasPrefix(path, module) || strings.HasPrefix(path, module+"testing/") || strings.HasSuffix(path, "test") || len(listed.GoFiles)+len(listed.CgoFiles) == 0 {
			continue
		}
		files, err := parseProviderPackageFiles(repository.fset, listed)
		require.NoError(t, err)
		if path != module+"pkg/search" && path != module+"pkg/voyage" && !slices.ContainsFunc(files, func(file *ast.File) bool {
			return slices.ContainsFunc(file.Imports, func(imported *ast.ImportSpec) bool { return imported.Path.Value == `"`+module+`pkg/search"` })
		}) {
			continue // it can't see a hit
		}
		info := &types.Info{Types: make(map[ast.Expr]types.TypeAndValue), Defs: make(map[*ast.Ident]types.Object)}
		configuration := types.Config{FakeImportC: true, Importer: repository.importerFor(listed), Error: func(error) {}}
		_, _ = configuration.Check(path, repository.fset, files, info)
		for _, file := range files {
			for _, declared := range file.Decls {
				// What is exported goes out through callbacks: it holds no reranker of a search.
				if general, is := declared.(*ast.GenDecl); is && path == module+"pkg/search" {
					for _, spec := range general.Specs {
						declaredType, is := spec.(*ast.TypeSpec)
						if !is || !declaredType.Name.IsExported() {
							continue
						}
						if structure, is := declaredType.Type.(*ast.StructType); is {
							for _, field := range structure.Fields.List {
								assert.NotEqual(t, "rerankBinding", named(info.TypeOf(field.Type)), declaredType.Name.Name)
							}
						}
					}
				}
				function, is := declared.(*ast.FuncDecl)
				if !is || function.Body == nil {
					continue
				}
				signature := info.Defs[function.Name].Type().(*types.Signature)
				name := function.Name.Name
				visible := function.Name.IsExported()
				if receiver := signature.Recv(); receiver != nil {
					of := named(receiver.Type())
					if of == "" {
						of = strings.TrimPrefix(types.TypeString(receiver.Type(), func(*types.Package) string { return "" }), "*")
					}
					name, visible = of+"."+name, visible && ast.IsExported(of)
				}
				name = strings.TrimPrefix(path, module) + " " + name
				note := func(row string) {
					if found[row] == nil {
						found[row] = make(map[string]bool)
					}
					found[row][name] = true
				}
				if path == module+"pkg/search" && visible {
					for result := range signature.Results().Variables() {
						if holdsHits(result.Type(), map[types.Type]bool{}) {
							note("gives out hits")
						}
					}
				}
				// written notes every watched field on the way to what is written.
				written := func(target ast.Expr) {
					for target != nil {
						switch node := target.(type) {
						case *ast.SelectorExpr:
							of := named(info.TypeOf(node.X))
							for row := range hitWriters {
								if kind, fields, is := strings.Cut(row, "."); is && kind == of && slices.Contains(strings.Fields(fields), node.Sel.Name) {
									note(row)
								}
							}
							target = node.X
						case *ast.IndexExpr:
							target = node.X
						case *ast.SliceExpr:
							target = node.X
						case *ast.StarExpr:
							target = node.X
						case *ast.ParenExpr:
							target = node.X
						default:
							target = nil
						}
					}
				}
				ast.Inspect(function.Body, func(node ast.Node) bool {
					switch node := node.(type) {
					case *ast.AssignStmt:
						for _, target := range node.Lhs {
							written(target)
						}
					case *ast.IncDecStmt:
						written(node.X)
					case *ast.UnaryExpr:
						if node.Op.String() == "&" {
							written(node.X)
						}
					case *ast.CallExpr:
						if called, is := node.Fun.(*ast.Ident); is && (called.Name == "delete" || called.Name == "clear" || called.Name == "copy") && len(node.Args) > 0 {
							written(node.Args[0])
						}
					case *ast.CompositeLit:
						if of := info.TypeOf(node); of != nil && named(of) == "SearchResult" {
							for _, element := range node.Elts {
								if pair, is := element.(*ast.KeyValueExpr); is {
									if key, is := pair.Key.(*ast.Ident); is && slices.Contains([]string{"Score", "RRFScore", "RerankScore"}, key.Name) {
										note("SearchResult.Score RRFScore RerankScore")
									}
								}
							}
						}
					case *ast.SelectorExpr:
						if of := info.TypeOf(node.X); of != nil && named(of) == "RerankScore" && (node.Sel.Name == "Value" || node.Sel.Name == "Any") {
							note("reads RerankScore")
						} else if of != nil && named(of) == "Service" && node.Sel.Name == "reranker" {
							note("Service.reranker")
						} else if of != nil && named(of) == "Service" && node.Sel.Name == "bindReranker" {
							note("begins a rerank")
						}
					}
					return true
				})
			}
		}
	}
	for row, allowed := range hitWriters {
		for name := range found[row] {
			assert.True(t, slices.Contains(allowed, name), "a new place: %s: %s", name, row)
		}
		for _, name := range allowed {
			assert.True(t, found[row][name], "no longer a place, take it out: %s: %s", name, row)
		}
	}
}

// holdsHits reports whether a value of this type can contain a hit that a caller can reach.
func holdsHits(of types.Type, seen map[types.Type]bool) bool {
	if seen[of] {
		return false
	}
	seen[of] = true
	switch of := types.Unalias(of).(type) {
	case *types.Named:
		return of.Obj().Name() == "SearchResult" && of.Obj().Pkg() != nil && strings.HasSuffix(of.Obj().Pkg().Path(), "pkg/search") || holdsHits(of.Underlying(), seen)
	case *types.Pointer:
		return holdsHits(of.Elem(), seen)
	case *types.Slice:
		return holdsHits(of.Elem(), seen)
	case *types.Array:
		return holdsHits(of.Elem(), seen)
	case *types.Chan:
		return holdsHits(of.Elem(), seen)
	case *types.Map:
		return holdsHits(of.Key(), seen) || holdsHits(of.Elem(), seen)
	case *types.Struct:
		for field := range of.Fields() {
			if field.Exported() && holdsHits(field.Type(), seen) {
				return true
			}
		}
	}
	return false
}
