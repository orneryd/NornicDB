package cypher

// Author: declared-list-owners lane (Claude), 2026-10-30: result headers are the declared values in procedure_result_headers.go.

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// callDbRetrieveGraph ranks nodes and relationships in one pool, with
// db.retrieve's request (ragProcedureRequest), plus relationshipTypes for the
// relationships (types filters the nodes' labels). With n or maxResults it
// returns a ranked page instead of rows.
func (e *StorageExecutor) callDbRetrieveGraph(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	return e.runGraphSearchRequest(ctx, "db.retrieveGraph", args, false)
}

// callDbRRetrieveGraph is db.retrieveGraph with the configured reranker, when
// one is available, ordering the fused pool of nodes and relationships in one
// call, as db.rretrieve reranks db.retrieve's nodes.
func (e *StorageExecutor) callDbRRetrieveGraph(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	return e.runGraphSearchRequest(ctx, "db.rretrieveGraph", args, true)
}

func (e *StorageExecutor) runGraphSearchRequest(ctx context.Context, procedure string, args []interface{}, useConfiguredRerank bool) (*ExecuteResult, error) {
	req, err := ragProcedureRequest(procedure, args)
	if err != nil {
		return nil, err
	}
	return e.runRetrieval(ctx, req, false, useConfiguredRerank, procedure)
}

// graphSearchEntity is one graph search result's kind and entities: a node,
// or a relationship with its start and end nodes (null when not visible). Its
// endpoints are read through the statement's admitted point read, as the row
// node is materialized for the statement it belongs to.
func (e *StorageExecutor) graphSearchEntity(result *search.SearchResult, endpoints func(*storage.Edge) (start, end interface{})) (kind string, node, relationship, start, end interface{}) {
	if result.Relationship == nil {
		return "node", result.MaterializedNode(storage.DatabaseOf(e.storage)), nil, nil, nil
	}
	start, end = endpoints(result.Relationship)
	return "relationship", nil, result.Relationship, start, end
}

// hitEndpoints reads the start and end nodes of the relationships among results,
// together, and returns those of one of them: each null when it is gone or hidden.
func (e *StorageExecutor) hitEndpoints(ctx context.Context, results []search.SearchResult) (func(relationship *storage.Edge) (start, end interface{}), error) {
	var ids []storage.NodeID
	uses := make(map[storage.NodeID]int)
	for index := range results {
		if relationship := results[index].Relationship; relationship != nil {
			for _, id := range []storage.NodeID{relationship.StartNode, relationship.EndNode} {
				if uses[id]++; uses[id] == 1 {
					ids = append(ids, id)
				}
			}
		}
	}
	read, err := e.readHitNodes(ctx, ids, procedureNodeDemand{})
	if err != nil {
		return nil, err
	}
	nodes := make(map[storage.NodeID]*storage.Node, len(ids))
	for index, id := range ids {
		nodes[id] = read[index]
	}
	endpoint := func(id storage.NodeID) interface{} {
		node := nodes[id]
		if node == nil {
			return nil
		}
		if uses[id]--; uses[id] > 0 {
			return storage.CopyNode(node) // each row has a node of its own
		}
		return node
	}
	return func(relationship *storage.Edge) (start, end interface{}) {
		start = endpoint(relationship.StartNode)
		return start, endpoint(relationship.EndNode)
	}, nil
}

// graphSearchResult is a graph search's rows (db.retrieveGraph's columns),
// each hit with its matches and, as db.retrieve's rows, how many chunks of a
// query split into chunks were searched (0 and 0 for a query searched whole).
func (e *StorageExecutor) graphSearchResult(ctx context.Context, response *search.SearchResponse) (*ExecuteResult, error) {
	result := &ExecuteResult{
		Columns: retrievalResultSchemas(retrievalGraphColumns)[0],
		Rows:    make([][]interface{}, 0, len(response.Results)),
	}
	chunksSearched, chunksTotal := int64(response.QueryChunksSearched), int64(response.QueryChunksTotal)
	endpoints, err := e.hitEndpoints(ctx, response.Results)
	if err != nil {
		return nil, err
	}
	for index := range response.Results {
		r := &response.Results[index]
		kind, node, relationship, start, end := e.graphSearchEntity(r, endpoints)
		result.Rows = append(result.Rows, []interface{}{
			kind, node, relationship, start, end,
			r.Score, r.RRFScore, r.VectorRank, r.BM25Rank,
			response.SearchMethod, response.FallbackTriggered, string(response.FallbackReason),
			chunksSearched, chunksTotal, search.SearchMatchValues(r.Matches),
		})
	}
	return result, nil
}

// graphSearchPage is a graph search as one terminal page, the form
// db.rretrieve's pages take: results carry kind, node or relationship with
// start and end, scores and matches; the page carries the search method,
// fallback and, for a query split into chunks, how many were searched. It has
// no qid: there is nothing to continue.
func (e *StorageExecutor) graphSearchPage(ctx context.Context, response *search.SearchResponse) (*ExecuteResult, error) {
	results := make([]interface{}, 0, len(response.Results))
	endpoints, err := e.hitEndpoints(ctx, response.Results)
	if err != nil {
		return nil, err
	}
	for index := range response.Results {
		r := &response.Results[index]
		kind, node, relationship, start, end := e.graphSearchEntity(r, endpoints)
		results = append(results, map[string]interface{}{
			"kind": kind, "node": node, "relationship": relationship, "start": start, "end": end,
			"score": r.Score, "rrf_score": r.RRFScore,
			"vector_rank": int64(r.VectorRank), "bm25_rank": int64(r.BM25Rank), "matches": search.SearchMatchValues(r.Matches),
		})
	}
	page := map[string]interface{}{
		"results": results, "qid": "", "has_more": false,
		"position": int64(len(results)), "returned": int64(len(results)), "discovered": int64(response.TotalCandidates),
		"search_method": response.SearchMethod, "fallback_triggered": response.FallbackTriggered,
		"fallback_reason": string(response.FallbackReason), "completion": search.SearchContinuationMaxResultsComplete,
	}
	if response.QueryChunksTotal > 0 {
		page["query_chunks_searched"] = int64(response.QueryChunksSearched)
		page["query_chunks_total"] = int64(response.QueryChunksTotal)
	}
	return &ExecuteResult{Columns: retrievalResultSchemas(retrievalGraphColumns)[1], Rows: [][]interface{}{{page}}}, nil
}
