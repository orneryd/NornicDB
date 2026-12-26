package cypher

// Author: declared-list-owners lane (Claude), 2026-10-30: result headers come from procedure_result_columns.go.

import (
	"context"
	"errors"
	"fmt"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"log/slog"
	"strings"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// ========================================
// Neo4j Vector Index Procedures
// ========================================

// vectorQueryRequest carries arguments and the definition whose ONLINE wait
// completed, shared by both entity procedures without resolving it twice.
type vectorQueryRequest struct {
	indexName string
	k         int
	vector    []float32
	index     *storage.VectorIndex
}

// callDbIndexVectorQueryNodesWithVector reads the node population selected by
// the validated procedure request.
func (e *StorageExecutor) callDbIndexVectorQueryNodesWithVector(ctx context.Context, request vectorQueryRequest) (*ExecuteResult, error) {
	indexName, k, queryVector := request.indexName, request.k, request.vector
	ctx, demand := takeProcedureNodeDemand(ctx)
	result := &ExecuteResult{
		Columns: columnNames(nodeScoreColumns),
		Rows:    [][]interface{}{},
	}

	// Get vector index configuration (if it exists) and decide service dimensions.
	// Prefer: 1) schema index dimensions, 2) query vector length, 3) search package default.
	var targetLabel, targetProperty string
	var similarityFunc string = "cosine"

	// The index's definition is the one its wait for ONLINE ended on.
	vectorIdx := request.index
	wantDims := 0
	indexFound := vectorIdx != nil
	if indexFound {
		targetLabel = vectorIdx.Label
		targetProperty = vectorIdx.Property
		similarityFunc = vectorIdx.SimilarityFunc
		if vectorIdx.Dimensions > 0 {
			wantDims = vectorIdx.Dimensions
		}
	}
	svc := e.search()
	// Honour the wired-in service's master switch before the implicit
	// managed-vector existence scan. A disabled database returns no hits even
	// when it has no vector index or stored managed vectors. Do this before
	// dimension-driven replacement, which starts with default-enabled flags.
	if svc != nil && !svc.VectorEnabled() {
		e.logEvent(ctx, slog.LevelWarn, localization.CypherVectorSearchDisabledEvent(indexName))
		return result, nil
	}
	if svc != nil && svc.VectorEnabled() {
		// The implicit managed-vector path otherwise scans stored nodes before
		// reaching vectorIndexServiceAnswers. A rebuilding service cannot
		// answer this warm procedure read, including in an explicit transaction.
		if err := vectorQueryBuildGate(svc, vectorReadWarm); err != nil {
			return nil, err
		}
	}
	if !indexFound {
		// A name with no vector index reads the managed embeddings (named
		// embeddings and chunks). Storage decides whether there are any, with
		// or without a search service: vector arrays a dropped index left in
		// the search service don't make its name queryable, and managed
		// embeddings the service hasn't loaded yet, or holds in another
		// dimension, still do.
		managed, err := storageHasManagedNodeEmbeddings(ctx, e.storage)
		if err != nil {
			return nil, err
		}
		if !managed {
			// A transaction's older snapshot may predate the managed population.
			// Confirm existence against committed storage, but return no hits:
			// querying the newer service would violate this snapshot's visibility.
			if snapshot, ok := e.storage.(*transactionStorageWrapper); ok {
				current, err := storageHasManagedNodeEmbeddings(ctx, snapshot.underlying)
				if err != nil {
					return nil, err
				}
				if current {
					return result, nil
				}
			}
			return nil, noSuchVectorIndexError(indexName)
		}
	}
	if wantDims <= 0 && len(queryVector) > 0 {
		wantDims = len(queryVector)
	}
	if wantDims <= 0 {
		wantDims = search.DefaultVectorDimensions
	}
	// The per-database flag can change while checking the managed population.
	// Preserve the pre-selection check before any dimension-driven replacement.
	if svc != nil && !svc.VectorEnabled() {
		e.logEvent(ctx, slog.LevelWarn, localization.CypherVectorSearchDisabledEvent(indexName))
		return result, nil
	}

	gate := ""
	if indexFound {
		gate = indexName
	}
	useService := false
	// A transaction-local image can contain vectors the shared index has
	// not received yet. Ordinary fine-grained reads use the indexed filter.
	if _, transaction := e.fineGrainedSource.(*transactionStorageWrapper); !transaction {
		var err error
		useService, err = e.vectorIndexServiceAnswers(ctx, svc, gate, search.VectorIndexTarget{Label: targetLabel, Property: targetProperty}, wantDims, vectorReadWarm)
		if err != nil {
			return nil, err
		}
	}
	if !useService {
		nodeScores, ok := e.fetchCosineNodeScoresExact(ctx, targetLabel, targetProperty, similarityFunc, k, queryVector, true, wantDims)
		if !ok {
			return nil, localizedError(localization.CypherSpecializedCallsVectorQueryFailed(), nil)
		}
		metadataRows := e.queryNodeReader(ctx, e.storage) != nil
		for _, hit := range nodeScores {
			// Scoring owns this detached image from its original read view.
			// Project that same image for rows; never reread a newer snapshot.
			if metadataRows && hit.node != nil {
				hit.node.NamedEmbeddings = nil
				hit.node.ChunkEmbeddings = nil
			}
			result.Rows = append(result.Rows, []interface{}{hit.node, hit.score})
		}
		return result, nil
	}

	// Belt-and-braces: if anyone else flipped the flag on the wired service
	// since we entered this function, still bail.
	if !svc.VectorEnabled() {
		e.logEvent(ctx, slog.LevelWarn, localization.CypherVectorSearchDisabledEvent(indexName))
		return result, nil
	}

	spec := search.VectorQuerySpec{
		IndexName:  indexName,
		Label:      targetLabel,
		Property:   targetProperty,
		Similarity: similarityFunc,
		Limit:      k,
	}
	rows, err := e.readVectorHits(ctx, svc, queryVector, spec, demand, func(ids []storage.NodeID) ([]*storage.Node, error) {
		return e.readHitNodes(ctx, ids, demand)
	})
	for _, row := range rows {
		result.Rows = append(result.Rows, []interface{}{row.entity, row.hit.Score})
	}
	return result, err
}

// readVectorHits asks the vector index for the hits of spec and reads their nodes with
// read, as many as demand has use for.
func (e *StorageExecutor) readVectorHits(ctx context.Context, svc *search.Service, vector []float32, spec search.VectorQuerySpec, demand procedureNodeDemand, read func(ids []storage.NodeID) ([]*storage.Node, error)) ([]rankedHit[search.VectorQueryHit, storage.Node], error) {
	return readRankedHits(spec.Limit, func() ([]search.VectorQueryHit, int, error) {
		hits, err := svc.VectorQueryNodes(ctx, vector, spec)
		return hits, demand.pagedHits(len(hits), func(index int) float64 { return hits[index].Score }), err
	}, func(hits []search.VectorQueryHit) ([]*storage.Node, error) {
		ids := make([]storage.NodeID, len(hits))
		for index, hit := range hits {
			ids[index] = storage.NodeID(hit.ID)
		}
		return read(ids)
	}, func(hit search.VectorQueryHit) bool {
		if e.fineGrainedGraph != nil {
			return false // it may only be hidden
		}
		e.logEvent(ctx, slog.LevelWarn, localization.CypherOrphanedEmbeddingDetectedEvent(hit.ID))
		// Unless the node was stored again after this read.
		err := svc.RefreshNode(ctx, storage.NodeID(hit.ID))
		if err != nil {
			e.logEvent(ctx, slog.LevelError, localization.CypherOrphanedEmbeddingRemovalFailedEvent(hit.ID, err))
		}
		return err == nil
	})
}

// rankedHit is a hit of an index with the node or relationship it names.
type rankedHit[Hit, Entity any] struct {
	hit    Hit
	entity *Entity
}

// readRankedHits reads the hits that rank names, best first, until it has the page of them
// that the statement needs. One that is gone or hidden makes room for the next. forget
// takes one that is gone out of the index and reports whether it could: when the hits have
// run out before the page is full, rank then names others in their place, unless it has
// already named fewer than limit.
func readRankedHits[Hit comparable, Entity any](limit int, rank func() (hits []Hit, page int, err error), read func(hits []Hit) ([]*Entity, error), forget func(hit Hit) bool) (rows []rankedHit[Hit, Entity], err error) {
	gone := make(map[Hit]bool)
	var hits []Hit
	err = search.AnswerHits(func(int) (search.RankedPage, error) {
		var page int
		var err error
		if hits, page, err = rank(); err != nil {
			return search.RankedPage{}, err
		}
		rows = make([]rankedHit[Hit, Entity], 0, page)
		return search.RankedPage{Hits: len(hits), Page: page, More: len(hits) >= limit}, nil
	}, func(start, end int) (kept, left int, err error) {
		window := hits[start:end]
		entities, err := read(window)
		if err != nil {
			return 0, 0, err
		}
		for index, hit := range window {
			if entities[index] != nil {
				rows, kept = append(rows, rankedHit[Hit, Entity]{hit: hit, entity: entities[index]}), kept+1
			} else if !gone[hit] && forget(hit) {
				gone[hit], left = true, left+1
			}
		}
		return kept, left, nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// storageHasManagedNodeEmbeddings reports whether any stored node has a named
// embedding or a managed chunk: the data a vector query naming no vector
// index reads.
func storageHasManagedNodeEmbeddings(ctx context.Context, store storage.Engine) (bool, error) {
	stop := errors.New("managed vector found")
	err := store.StreamNodesWithOptions(ctx, storage.StreamNodesOptions{WithEmbeddings: true, Projection: []string{}}, queryprofile.EntityVisitor(ctx, queryprofile.KindAllNodesScan, "", func(node *storage.Node) error {
		for _, vector := range node.NamedEmbeddings {
			if len(vector) > 0 {
				return stop
			}
		}
		for _, vector := range node.ChunkEmbeddings {
			if len(vector) > 0 {
				return stop
			}
		}
		return nil
	}))
	if err != nil && !errors.Is(err, stop) {
		return false, err
	}
	return errors.Is(err, stop), nil
}

// callDbIndexVectorEmbed implements db.index.vector.embed: the embedding of
// the call's evaluated STRING argument.
// Syntax: CALL db.index.vector.embed('query text') YIELD embedding
func (e *StorageExecutor) callDbIndexVectorEmbed(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	ctx, finish, err := e.queryEmbedder.BeginUse(ctx)
	if err != nil {
		return nil, err
	}
	defer finish()
	embedder := e.queryEmbedderForStatement(ctx)
	if embedder == nil {
		return nil, localizedError(localization.CypherSpecializedCallsEmbedderNotConfigured(), nil)
	}
	text, err := requiredProcedureString("db.index.vector.embed", args, 0, "text")
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(text) == "" {
		return nil, localizedError(localization.CypherSpecializedCallsVectorEmbedTextRequired(), nil)
	}

	embedding, err := embedQueryChunked(ctx, embedder, text)
	if err != nil {
		return nil, localizedError(localization.CypherSpecializedCallsVectorEmbedFailed(err), err)
	}

	return &ExecuteResult{
		Columns: columnNames(dbIndexVectorEmbedColumns),
		Rows:    [][]interface{}{{embedding}},
	}, nil
}

// noSuchVectorIndexError is the failure of a vector query naming no vector
// index, as Neo4j's ProcedureCallFailed.
func noSuchVectorIndexError(indexName string) error {
	return newSemanticError("Neo.ClientError.Procedure.ProcedureCallFailed", "ProcedureCallFailed",
		fmt.Sprintf("There is no such vector schema index: %s", indexName))
}

// vectorQueryInputTypes is the third argument's contract in the diagnostics a
// vector query reports for a value of another type.
const vectorQueryInputTypes = "[]float32, []float64, []interface{}, or string"

// vectorQueryInputDiagnostics names the localized messages one vector query
// procedure reports while it resolves its third argument. The node and
// relationship procedures keep their own message identities; the resolution
// itself is shared.
type vectorQueryInputDiagnostics struct {
	stringQueryEmbedderRequired func() localization.Message
	embedQueryFailed            func(query string, cause error) localization.Message
	queryInputRequired          func() localization.Message
}

var (
	nodeVectorQueryInputDiagnostics = vectorQueryInputDiagnostics{
		stringQueryEmbedderRequired: localization.CypherSpecializedCallsStringQueryEmbedderRequired,
		embedQueryFailed:            localization.CypherSpecializedCallsEmbedQueryTextFailed,
		queryInputRequired:          localization.CypherSpecializedCallsQueryInputRequired,
	}
	relationshipVectorQueryInputDiagnostics = vectorQueryInputDiagnostics{
		stringQueryEmbedderRequired: localization.CypherProceduresStringQueryEmbedderRequired,
		embedQueryFailed:            localization.CypherProceduresEmbedQueryFailed,
		queryInputRequired:          localization.CypherProceduresQueryInputRequired,
	}
)

// vectorQueryCoordinates is the one owner of a vector query's third-argument
// resolution. The statement has already evaluated and bound the argument, so
// this is the actual value: search text is embedded server-side, a numeric
// list is the query vector, and any other value is the argument error its type
// earns.
func (e *StorageExecutor) vectorQueryCoordinates(ctx context.Context, procedure string, diagnostics vectorQueryInputDiagnostics, query interface{}) ([]float32, error) {
	if text, isText := query.(string); isText {
		if text == "" {
			return nil, localizedError(diagnostics.queryInputRequired(), nil)
		}
		if e.queryEmbedderForStatement(ctx) == nil {
			return nil, localizedError(diagnostics.stringQueryEmbedderRequired(), nil)
		}
		embedded, err := e.embedVectorQueryText(ctx, text)
		if err != nil {
			return nil, localizedError(diagnostics.embedQueryFailed(text, err), err)
		}
		return embedded, nil
	}
	list, isList := valueconvert.ReadList(query)
	if !isList {
		return nil, localizedError(localization.CypherProceduresArgumentType(procedure, "query", vectorQueryInputTypes, cypherTypeName(query)), nil)
	}
	coordinates, issue := list.Numbers32()
	if issue != nil {
		if issue.OutOfRange {
			return nil, localizedError(localization.CypherCoreFunctionArgumentInvalid("vector query", "representable numeric coordinates", fmt.Sprint(issue.Value)), nil)
		}
		return nil, localizedError(localization.CypherProceduresArgumentType(procedure, "query", "numeric coordinates", cypherTypeName(issue.Value)), nil)
	}
	return coordinates, nil
}

// callVectorQueryArguments is the one owner of the two vector query
// procedures' arguments: it checks the index name and neighbour count, resolves
// the query input, then hands the resolved vector to the procedure's own
// search.
func (e *StorageExecutor) callVectorQueryArguments(ctx context.Context, args []interface{}, relationships bool) (*ExecuteResult, error) {
	if len(args) != 3 {
		return nil, newSemanticError("Neo.ClientError.Statement.SyntaxError", "InvalidArgumentCount", "vector queries require three arguments")
	}
	procedure := "db.index.vector.queryNodes"
	diagnostics := nodeVectorQueryInputDiagnostics
	if relationships {
		procedure = "db.index.vector.queryRelationships"
		diagnostics = relationshipVectorQueryInputDiagnostics
	}
	// A null name or count fails the call (ProcedureCallFailed), as in
	// Neo4j; a value of another type is a TypeError.
	indexName, err := requiredProcedureString(procedure, args, 0, "indexName")
	if err != nil {
		return nil, err
	}
	count, err := requiredProcedureInteger(procedure, args, 1, "numberOfNearestNeighbours")
	if err != nil {
		return nil, err
	}
	queryVector, err := e.vectorQueryCoordinates(ctx, procedure, diagnostics, args[2])
	if err != nil {
		return nil, err
	}
	index, err := e.awaitVectorIndexDefinition(ctx, indexName)
	if err != nil {
		return nil, err
	}
	if len(queryVector) == 0 || (index != nil && index.Dimensions > 0 && len(queryVector) != index.Dimensions) {
		return nil, newSemanticError("Neo.ClientError.Procedure.ProcedureCallFailed", "InvalidArgument", "query vector must be nonempty and match the vector index dimensions")
	}
	request := vectorQueryRequest{indexName: indexName, k: int(count), vector: queryVector, index: index}
	if relationships {
		return e.callDbIndexVectorQueryRelationshipsWithVector(ctx, request)
	}
	return e.callDbIndexVectorQueryNodesWithVector(ctx, request)
}
