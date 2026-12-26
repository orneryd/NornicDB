package cypher

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// While a statement that writes runs, storage makes whatever it reads a dependency
// of the commit (N152-1039). The tests here fail when something writes outside such a
// statement, or when a new clause or procedure that writes is in none of the routes.
// TestReadsThatDeliverEntitiesAreListed is for the reads.

// changingRequests are the requests of a transaction, or of the statement's view
// of it, that lock, change or delete what the statement can have read, and
// creatingRequests those that only add to it. otherRequests are all others.
var (
	changingRequests = strings.Fields(`BulkDeleteEdges BulkDeleteNodes DeleteByPrefix DeleteEdge DeleteGraphNode DeleteNode LockEdgeForWrite LockNodeForWrite UpdateEdge
		UpdateGraphNodeInScope UpdateNode`)
	creatingRequests = strings.Fields(`BulkCreateEdges BulkCreateMintedEdges BulkCreateMintedNodes BulkCreateNodes CreateEdge CreateMintedEdge CreateMintedNode CreateNode`)
	otherRequests    = strings.Fields(`AdmitWrite AdvanceImplicitSnapshot AllEdges AllNodes BatchGetNodes BeginMutationReads BindMutationRead Close
		CurrentNodeIndexMatchesSnapshot CurrentNodeWriteCandidatesSinceSnapshot DropMutationCandidates
		DropMutationRead EdgeCommittedAfterSnapshot EdgeCount EdgeCountByEndLabel EdgeCountByStartLabel
		EdgeCountByType EdgeCreateWasNoOp ForEachNodeIDByLabel GetEdge GetEdgeBetween GetEdgesByType
		GetEdgesByTypeVisibleAt GetFirstNodeByLabel GetInDegree GetInnerEngine GetNode GetNodeProjected
		GetNodesByLabel GetNodesByLabelVisibleAt GetOrOpen GetOutDegree GetQueryNode GetQueryNodeForMetadataRows
		GetSchema GetStoredEdge GetStoredNode GetStoredNodesByLabel HasKnowledgePolicyChanges HasPendingEdgeMutations
		HasPendingNodeMutations HideMutationRead HoldMutationRead IncidentEdges JoinMutationRead KeepMutationRead LookupEdgesByPropertyEquality MatchEdgesBetween
		MergePendingCompositeMatches MergePendingPropertyMatches MutationReadOwner Namespace ReadNodeSelection NarrowMutationRead NarrowMutationReads NativeSchemaTransaction
		NodeCommittedAfterSnapshot NodeCount NodeCountByLabel OperationCount PendingCompositeMatchCount
		PendingCountStoreDelta PendingEdgeTypeCountDelta PendingNodeCountDelta PendingNodeLabelCountDelta
		PendingPropertyMatchCount PrepareCreateNode PrepareMergeNode PrepareMergeNodeForWrite PropertyKeyKnown
		ReadAdjacentEdges ReadAdjacentEdgesVisibleAt ReadCountStore ReadEdges ReadStoredAdjacentEdges
		ReconcileNodeIndexCandidates RecordMaterializedAccess RejectMutationCandidate RelationshipEndpointVisible
		RequiresCommitValidation ResumeAfterIndependentCommit Schema ScopeCountStoreRead SetNamespace
		SetWriteAdmission SettleMutationRead StageSchemaChanges StartTime StreamEdgesByType
		StreamNodesByLabelProjected StreamNodesWithOptions StreamStoredEdgesByType StreamStoredNodesByLabelProjected
		TakeMutationCandidate WithStoreTransaction`)
)

// writersOutsideAStatement lead to a write that needs no statement around it, or that
// no function of one calls by its name.
var writersOutsideAStatement = map[string]string{
	"callSetVectorProperty":           "a procedure's: executeProcedureCall begins the statement",
	"callApocImportJson":              "a procedure's: executeProcedureCall begins the statement",
	"installPersistedProcedure":       "a procedure's: executeProcedureCall begins the statement",
	"dropPersistedProcedure":          "a procedure's: executeProcedureCall begins the statement",
	"applyInlineEmbeddingMutations":   "the vectors of nodes that the statement has written",
	"prepareNewPropertyTargets":       "locks the nodes that the statement is about to write, before it finds them",
	"pipelineApplyRemove":             "only tests call it",
	"resolveProcedureCatalogIdentity": "a stored procedure gets its identity when it is loaded",
}

// packageFunctions are the functions of this package by name, without its tests.
func packageFunctions(t *testing.T) map[string][]*ast.FuncDecl {
	t.Helper()
	paths, err := filepath.Glob("*.go")
	require.NoError(t, err)
	functions := make(map[string][]*ast.FuncDecl)
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, declaration := range file.Decls {
			if function, ok := declaration.(*ast.FuncDecl); ok && function.Body != nil {
				functions[function.Name.Name] = append(functions[function.Name.Name], function)
			}
		}
	}
	return functions
}

// namesIn are the names a function uses.
func namesIn(function *ast.FuncDecl) map[string]bool {
	names := make(map[string]bool)
	ast.Inspect(function.Body, func(node ast.Node) bool {
		if name, ok := node.(*ast.Ident); ok {
			names[name.Name] = true
		}
		return true
	})
	return names
}

func ofTheTransactionView(function *ast.FuncDecl) bool {
	if function.Recv == nil {
		return false
	}
	owner, pointer := function.Recv.List[0].Type.(*ast.StarExpr)
	if !pointer {
		return false
	}
	name, ok := owner.X.(*ast.Ident)
	return ok && name.Name == "transactionStorageWrapper"
}

// Every request of the statement's view of a transaction is in one of the lists.
func TestEveryRequestOfTheTransactionViewIsListed(t *testing.T) {
	listed := slices.Concat(changingRequests, creatingRequests, otherRequests)
	view := reflect.TypeFor[*transactionStorageWrapper]()
	for index := range view.NumMethod() {
		require.Contains(t, listed, view.Method(index).Name, "is this a request that writes?")
	}
}

// Every way to a function that asks the store for a write leads through one that
// begins a statement.
func TestEveryWriteIsInAStatementThatNotesItsReads(t *testing.T) {
	functions := packageFunctions(t)
	callers := make(map[string][]string)
	begins := make(map[string]bool)
	var writers []string
	for name, declarations := range functions {
		for _, function := range declarations {
			names := namesIn(function)
			for used := range names {
				if used != name && functions[used] != nil {
					callers[used] = append(callers[used], name)
				}
				if slices.Contains(changingRequests, used) || slices.Contains(creatingRequests, used) {
					if !ofTheTransactionView(function) {
						writers = append(writers, name)
					}
				}
			}
			begins[name] = begins[name] || names["beginPipelineMutationSourceScope"] || names["withCallSources"]
		}
	}
	slices.Sort(writers)
	writers = slices.Compact(writers)
	exempted := make(map[string]bool)
	for _, writer := range writers {
		from := map[string]string{writer: ""}
		for next := []string{writer}; len(next) != 0; next = next[1:] {
			if _, exempt := writersOutsideAStatement[next[0]]; exempt || begins[next[0]] {
				exempted[next[0]] = exempt
				continue
			}
			if len(callers[next[0]]) == 0 {
				way := next[0]
				for at := from[next[0]]; at != ""; at = from[at] {
					way += " > " + at
				}
				t.Errorf("a write outside a statement: %s", way)
				break
			}
			for _, caller := range callers[next[0]] {
				if _, seen := from[caller]; !seen {
					from[caller] = next[0]
					next = append(next, caller)
				}
			}
		}
	}
	for name := range writersOutsideAStatement {
		require.True(t, exempted[name], "%s no longer writes", name)
	}
}

// clauseKindsInRoutes says of every kind of clause whether it reads or, for one
// that writes, with which words it stands in the routes.
var clauseKindsInRoutes = map[string][]string{
	"pipelineClauseMatch": nil, "pipelineClauseOptionalMatch": nil, "pipelineClauseWith": nil, "pipelineClauseUnwind": nil,
	"pipelineClauseReturn": nil, "pipelineClauseLet": nil, "pipelineClauseFilter": nil, "pipelineClauseLoadCSV": nil, "pipelineClauseCommand": nil,
	"pipelineClauseCreate":       {"CREATE ("},
	"pipelineClauseMerge":        {"MERGE (", "ON CREATE SET ", "ON MATCH SET ", "]->("},
	"pipelineClauseDelete":       {" DELETE ", "DETACH DELETE "},
	"pipelineClauseSet":          {".copy = ", " += {", "['copy'] = ", " = {", ":$("},
	"pipelineClauseRemove":       {"REMOVE t[", "REMOVE t:$(", "REMOVE chosen."},
	"pipelineClauseForeach":      {"| SET ", "| DETACH DELETE ", "| CREATE "},
	"pipelineClauseCallSubquery": {"{ SET ", "DETACH DELETE t }", "CREATE (:OvC {copy:v}) }"},
	"pipelineClauseCall":         {"CALL db.create.", "CALL apoc.cypher."},
}

// proceduresThatWrite are the built-in procedures that write or run a text: those
// in the routes have no reason why they are in none.
var proceduresThatWrite = map[string]string{
	"db.create.setNodeVectorProperty": "", "db.create.setRelationshipVectorProperty": "",
	"apoc.cypher.doIt": "", "apoc.cypher.run": "", "apoc.cypher.doitall": "", "apoc.cypher.runMany": "",
	"apoc.periodic.iterate": "", "apoc.periodic.commit": "",
	"apoc.import.json":                          "writes what a file holds",
	"apoc.export.json.query":                    "writes a file",
	"apoc.export.csv.query":                     "writes a file",
	"apoc.periodic.rock_n_roll":                 "another name of apoc.periodic.iterate",
	"apoc.custom.installProcedure":              "writes the catalogue of procedures",
	"apoc.custom.declareProcedure":              "writes the catalogue of procedures",
	"apoc.custom.dropProcedure":                 "writes the catalogue of procedures",
	"db.index.fulltext.createNodeIndex":         "changes the schema",
	"db.index.fulltext.createRelationshipIndex": "changes the schema",
	"db.index.fulltext.drop":                    "changes the schema",
	"db.index.vector.createNodeIndex":           "changes the schema",
	"db.index.vector.createRelationshipIndex":   "changes the schema",
	"db.index.vector.drop":                      "changes the schema",
	"gds.graph.project":                         "keeps a copy of the graph in memory",
	"gds.graph.drop":                            "keeps a copy of the graph in memory",
	"kp.suppress":                               "keeps a mark beside the entity",
	"kp.unsuppress":                             "keeps a mark beside the entity",
}

func TestEveryClauseAndProcedureThatWritesIsInTheRoutes(t *testing.T) {
	var tails []string
	for _, route := range slices.Concat(oldValueRoutesToAWrite, oldValueWrites) {
		tails = append(tails, route.tail)
	}
	inRoutes := func(text string) bool {
		return slices.ContainsFunc(tails, func(tail string) bool { return strings.Contains(tail, text) })
	}
	file, err := parser.ParseFile(token.NewFileSet(), "pipeline_executor.go", nil, parser.SkipObjectResolution)
	require.NoError(t, err)
	var kinds []string
	ast.Inspect(file, func(node ast.Node) bool {
		if declaration, ok := node.(*ast.GenDecl); ok && declaration.Tok == token.CONST {
			if kind, typed := declaration.Specs[0].(*ast.ValueSpec).Type.(*ast.Ident); typed && kind.Name == "pipelineClauseKind" {
				for _, spec := range declaration.Specs {
					kinds = append(kinds, spec.(*ast.ValueSpec).Names[0].Name)
				}
			}
		}
		return true
	})
	require.Len(t, kinds, int(pipelineClauseCommand)+1)
	exec := NewStorageExecutor(newTestMemoryEngine(t))
	for kind, name := range kinds {
		words, listed := clauseKindsInRoutes[name]
		require.True(t, listed, "%s: does it write?", name)
		for _, word := range words {
			require.True(t, inRoutes(word), "%s: no route has %q", name, word)
		}
		if name != "pipelineClauseCall" && name != "pipelineClauseCallSubquery" {
			require.Equal(t, len(words) != 0, exec.pipelineClausesRequestMutationSources(t.Context(), []pipelineClause{{kind: pipelineClauseKind(kind)}}), name)
		}
	}

	var writing []string
	for _, spec := range globalProcedureRegistry.ListBuiltIns() {
		if spec.writes() || spec.ExecutesStatements || spec.Mode == "" {
			writing = append(writing, spec.Name)
		}
	}
	for _, name := range writing {
		reason, listed := proceduresThatWrite[name]
		require.True(t, listed, "%s: is it in the routes?", name)
		require.True(t, reason != "" || inRoutes("CALL "+name+"("), "%s is in no route", name)
	}
	require.Len(t, proceduresThatWrite, len(writing))
}
