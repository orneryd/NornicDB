package cypher

// Author: declared-list-owners lane (Claude), 2026-10-30: result headers are the declared values in procedure_result_headers.go.

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/search"
)

// callDbRetrieveRelationships searches relationships as db.retrieve searches
// nodes (#1065), with db.retrieve's request (ragProcedureRequest).
func (e *StorageExecutor) callDbRetrieveRelationships(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	req, err := ragProcedureRequest("db.retrieveRelationships", args)
	if err != nil {
		return nil, err
	}
	return e.runRetrieval(ctx, req, false, false, "db.retrieveRelationships")
}

// relationshipSearchResult is a relationship search's rows: each matching
// relationship with its start and end nodes (null when not visible), then
// the same scores and search metadata as node results (#1065). Each endpoint
// is read through the statement's admitted point read, as every other row
// node is, so the image the statement declared decides what its vectors hold.
func (e *StorageExecutor) relationshipSearchResult(ctx context.Context, response *search.SearchResponse) (*ExecuteResult, error) {
	result := &ExecuteResult{
		Columns: retrievalResultSchemas(dbRetrieveRelationshipsColumns)[0],
		Rows:    make([][]interface{}, 0, len(response.Results)),
	}
	endpoints, err := e.hitEndpoints(ctx, response.Results)
	if err != nil {
		return nil, err
	}
	for _, r := range response.Results {
		relationship := r.Relationship
		start, end := endpoints(relationship)
		result.Rows = append(result.Rows, []interface{}{
			relationship,
			start,
			end,
			r.Score,
			r.RRFScore,
			r.VectorRank,
			r.BM25Rank,
			response.SearchMethod,
			response.FallbackTriggered,
			string(response.FallbackReason),
		})
	}
	return result, nil
}
