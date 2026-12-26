package qdrantgrpc

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"sort"
	"strconv"
	"time"

	"github.com/orneryd/nornicdb/internal/grpcresponse"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
	"google.golang.org/grpc/codes"
)

// PointsService implements the upstream Qdrant Points gRPC service (package `qdrant`).
// It stores points as NornicDB nodes and (optionally) indexes them via search.Service.
type PointsService struct {
	qpb.UnimplementedPointsServer
	config         *Config
	collections    CollectionStore
	searchProvider SearchServiceProvider
	checker        DatabaseAccessChecker // optional; when set, enforces per-database (per-collection) RBAC
}

func NewPointsService(config *Config, collections CollectionStore, searchProvider SearchServiceProvider, checker DatabaseAccessChecker) *PointsService {
	return &PointsService{
		config:         config,
		collections:    collections,
		searchProvider: searchProvider,
		checker:        checker,
	}
}

// pointCollectionAccess keeps the batch endpoint's existing empty-request
// contract distinct from operations that require a collection name.
type pointCollectionAccess uint8

const (
	pointCollectionRead pointCollectionAccess = iota
	pointCollectionWrite
	pointCollectionBatchRead
)

// admitCollection owns name validation and authorization in their original
// order. An empty QueryBatch still performs its authorization check; concrete
// child queries retain their ordinary required-name validation.
func (s *PointsService) admitCollection(ctx context.Context, collectionName string, access pointCollectionAccess) error {
	if collectionName == "" && access != pointCollectionBatchRead {
		return grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantCollectionNameRequired(), grpcresponse.QdrantSourceFallback)
	}
	if s.checker == nil {
		return nil
	}
	return s.checker.AllowDatabaseAccess(ctx, collectionName, access == pointCollectionWrite)
}

func (s *PointsService) openCollection(ctx context.Context, name string) (storage.Engine, *CollectionMeta, error) {
	if s.collections == nil {
		return nil, nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantCollectionStoreNotConfigured(), grpcresponse.QdrantSourceFallback)
	}
	engine, meta, err := s.collections.Open(ctx, name)
	if err != nil {
		return nil, nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.NotFound, localization.QdrantCollectionNotFoundWithCause(err), grpcresponse.QdrantSourceFallback)
	}
	return engine, meta, nil
}

func (s *PointsService) getSearchService(ctx context.Context, database string, store storage.Engine, metadata *CollectionMeta) (*search.Service, error) {
	if s.searchProvider == nil {
		return nil, nil
	}
	svc, err := s.searchProvider(database, store)
	if err != nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantSearchFailed(err), grpcresponse.QdrantSourceFallback)
	}
	if svc != nil && metadata != nil && metadata.Quantization != nil {
		cfg, configErr := searchQuantizationConfig(metadata.Quantization)
		if configErr == nil {
			configErr = svc.ConfigureHNSWQuantization(ctx, cfg)
		}
		if configErr != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantSearchFailed(configErr), grpcresponse.QdrantSourceFallback)
		}
	}
	return svc, nil
}

// getVectorWriteSearchService returns the collection's search service for a
// write that stores vectors of the collection's dimension, after checking the
// service can index them. Upsert and UpdateVectors store points before
// indexing them, so a collection whose dimension the service doesn't admit
// (a service fixed at the embedding dimension) is rejected here, before
// anything is stored, instead of leaving stored points the index never holds.
func (s *PointsService) getVectorWriteSearchService(ctx context.Context, database string, store storage.Engine, metadata *CollectionMeta) (*search.Service, error) {
	svc, err := s.getSearchService(ctx, database, store, metadata)
	if err != nil {
		return nil, err
	}
	if svc != nil && metadata != nil && !svc.AdmitsVectorDimensions(metadata.Dimensions) {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantVectorDimensionMismatch(metadata.Dimensions, svc.VectorIndexDimensions()), grpcresponse.QdrantSourceFallback)
	}
	return svc, nil
}

// Only text requests capture a provider. The owner keeps the same binding when
// a batch delegates to Query or Recommend, including an unavailable provider.
func (s *PointsService) bindQueryEmbedding(ctx context.Context, request any) context.Context {
	if s.config.BindQueryEmbedding != nil && queryRequestHasText(request) {
		return s.config.BindQueryEmbedding(ctx)
	}
	return ctx
}

func queryRequestHasText(request any) bool {
	switch req := request.(type) {
	case *qpb.QueryPoints:
		return req.GetQuery().GetNearest().GetDocument().GetText() != ""
	case *qpb.RecommendPoints:
		for _, vectors := range [][]*qpb.Vector{req.GetPositiveVectors(), req.GetNegativeVectors()} {
			for _, v := range vectors {
				// Match vectorFromVector's precedence: dense data needs no model.
				if len(v.GetDense().GetData()) == 0 && len(v.GetData()) == 0 && v.GetDocument().GetText() != "" {
					return true
				}
			}
		}
	case *qpb.QueryBatchPoints:
		for _, query := range req.GetQueryPoints() {
			if queryRequestHasText(query) {
				return true
			}
		}
	case *qpb.RecommendBatchPoints:
		for _, query := range req.GetRecommendPoints() {
			if queryRequestHasText(query) {
				return true
			}
		}
	}
	return false
}

// Upsert inserts or overwrites points. If a point exists, its payload/vectors are replaced.
func (s *PointsService) Upsert(ctx context.Context, req *qpb.UpsertPoints) (*qpb.PointsOperationResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionWrite); err != nil {
		return nil, err
	}
	if !s.config.AllowVectorMutations {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.FailedPrecondition, localization.QdrantVectorMutationsDisabled(), grpcresponse.QdrantSourceFallback)
	}
	if len(req.GetPoints()) == 0 {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldsRequired("points"), grpcresponse.QdrantSourceFallback)
	}
	if len(req.GetPoints()) > s.config.MaxBatchPoints {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantTooManyPoints(len(req.GetPoints()), s.config.MaxBatchPoints), grpcresponse.QdrantSourceFallback)
	}

	store, meta, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	searchSvc, err := s.getVectorWriteSearchService(ctx, req.CollectionName, store, meta)
	if err != nil {
		return nil, err
	}
	// The service above keeps the collection engine: the index answers for the
	// whole collection, never for one principal. Point access below is scoped.
	store = s.pointStore(ctx, req.CollectionName, store)

	nodeIDs := make([]storage.NodeID, 0, len(req.Points))
	for _, point := range req.Points {
		if point == nil || point.Id == nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("point id"), grpcresponse.QdrantSourceFallback)
		}
		nodeIDs = append(nodeIDs, pointIDToNodeID(point.Id))
	}

	existing, err := store.BatchGetNodes(ctx, nodeIDs)
	if err != nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantReadExistingPointsFailed(err), grpcresponse.QdrantSourceFallback)
	}

	nodesToCreate := make([]*storage.Node, 0, len(req.Points))
	nodesToUpdate := make([]*storage.Node, 0, len(req.Points))

	for i, point := range req.Points {
		nodeID := nodeIDs[i]

		if point.Vectors == nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldsRequired("vectors"), grpcresponse.QdrantSourceFallback)
		}
		vecNames, vecs, err := extractVectors(ctx, s.config.Localizer, point.Vectors)
		if err != nil {
			return nil, err
		}
		for _, v := range vecs {
			if len(v) != meta.Dimensions {
				return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantVectorDimensionMismatch(len(v), meta.Dimensions), grpcresponse.QdrantSourceFallback)
			}
		}

		props := payloadToProperties(point.Payload)
		node := &storage.Node{
			ID:         nodeID,
			Labels:     []string{QdrantPointLabel, "Point"},
			Properties: props,
		}

		// Write vectors to NamedEmbeddings
		// Qdrant unnamed vector → NamedEmbeddings["default"]
		// Qdrant named vectors → NamedEmbeddings[name]
		if node.NamedEmbeddings == nil {
			node.NamedEmbeddings = make(map[string][]float32)
		}
		for i, name := range vecNames {
			if i >= len(vecs) {
				break
			}
			// Map empty string to "default" for unnamed vectors
			vectorName := name
			if vectorName == "" {
				vectorName = "default"
			}
			node.NamedEmbeddings[vectorName] = vecs[i]
		}

		if prev := existing[nodeID]; prev != nil {
			node.CreatedAt = prev.CreatedAt
			node.UpdatedAt = time.Now()
			nodesToUpdate = append(nodesToUpdate, node)
		} else {
			node.CreatedAt = time.Now()
			nodesToCreate = append(nodesToCreate, node)
		}
	}

	if len(nodesToCreate) > 0 {
		if err := store.BulkCreateNodes(ctx, nodesToCreate); err != nil {
			return nil, s.pointWriteFailed(ctx, err, localization.QdrantCreatePointsFailed(err))
		}
	}
	for _, node := range nodesToUpdate {
		if err := store.UpdateNode(ctx, storage.NodeUpdateRequest{Before: existing[node.ID], After: node}); err != nil {
			return nil, s.pointWriteFailed(ctx, err, localization.QdrantUpdatePointFailed(string(node.ID), err))
		}
	}

	// Re-read the committed values through the authorized engine. A one-pass
	// refresh of a bulk import should not repopulate the entire read cache.
	refreshCtx := ctx
	if len(nodesToCreate) > 1 {
		refreshCtx = storage.WithoutNodeCacheAdmission(ctx)
	}
	for _, node := range append(nodesToCreate, nodesToUpdate...) {
		if err := indexPoint(refreshCtx, searchSvc, node); err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantIndexPointFailed(string(node.ID), err), grpcresponse.QdrantSourceFallback)
		}
	}

	return &qpb.PointsOperationResponse{
		Result: &qpb.UpdateResult{Status: qpb.UpdateStatus_Completed},
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) Get(ctx context.Context, req *qpb.GetPoints) (*qpb.GetResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionRead); err != nil {
		return nil, err
	}
	if len(req.GetIds()) == 0 {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldsRequired("ids"), grpcresponse.QdrantSourceFallback)
	}

	store, _, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	store = s.pointStore(ctx, req.CollectionName, store)

	includeVectors, requestedVectorNames := withVectorsSelection(req.WithVectors)

	results := make([]*qpb.RetrievedPoint, 0, len(req.Ids))
	for _, pid := range req.Ids {
		if pid == nil {
			continue
		}
		nodeID := pointIDToNodeID(pid)
		node, err := store.GetNode(ctx, nodeID)
		if err != nil {
			continue
		}

		out := &qpb.RetrievedPoint{
			Id:      pid,
			Payload: propertiesToPayload(withPayloadSelection(node.Properties, req.WithPayload)),
		}
		if includeVectors {
			out.Vectors = vectorsOutputFromNode(node, requestedVectorNames)
		}
		results = append(results, out)
	}

	return &qpb.GetResponse{
		Result: results,
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) Delete(ctx context.Context, req *qpb.DeletePoints) (*qpb.PointsOperationResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionWrite); err != nil {
		return nil, err
	}
	if req.Points == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("points selector"), grpcresponse.QdrantSourceFallback)
	}

	store, meta, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	searchSvc, err := s.getSearchService(ctx, req.CollectionName, store, meta)
	if err != nil {
		return nil, err
	}
	store = s.pointStore(ctx, req.CollectionName, store)

	nodeIDs, err := s.resolvePointsSelector(ctx, store, req.Points)
	if err != nil {
		return nil, err
	}

	for _, nodeID := range nodeIDs {
		// Persist first, as upserts do: population must either see the deletion
		// or finish before the final shared-index removal can be acknowledged.
		if err := store.DeleteNode(ctx, nodeID); err != nil && !errors.Is(err, storage.ErrNotFound) {
			return nil, s.pointWriteFailed(ctx, err, localization.QdrantDeletePointFailed(string(nodeID)))
		}
		if searchSvc != nil {
			_ = searchSvc.RefreshNode(context.WithoutCancel(ctx), nodeID)
		}
	}

	return &qpb.PointsOperationResponse{
		Result: &qpb.UpdateResult{Status: qpb.UpdateStatus_Completed},
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) Count(ctx context.Context, req *qpb.CountPoints) (*qpb.CountResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionRead); err != nil {
		return nil, err
	}

	store, _, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	store = s.pointStore(ctx, req.CollectionName, store)

	count, err := countPoints(ctx, store, req.Filter)
	if err != nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantGetPointsFailed(err), grpcresponse.QdrantSourceFallback)
	}
	return &qpb.CountResponse{
		Result: &qpb.CountResult{Count: uint64(count)},
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) Search(ctx context.Context, req *qpb.SearchPoints) (*qpb.SearchResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionRead); err != nil {
		return nil, err
	}
	if len(req.GetVector()) == 0 {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("vector"), grpcresponse.QdrantSourceFallback)
	}

	store, meta, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	if len(req.Vector) != meta.Dimensions {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantVectorDimensionMismatch(len(req.Vector), meta.Dimensions), grpcresponse.QdrantSourceFallback)
	}

	limit := int(req.Limit)
	if limit <= 0 {
		limit = 10
	}
	if limit > s.config.MaxTopK {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantLimitTooLarge(uint64(limit), s.config.MaxTopK), grpcresponse.QdrantSourceFallback)
	}

	offset := 0
	if req.Offset != nil {
		if *req.Offset > uint64(^uint(0)>>1) {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantOffsetTooLarge(), grpcresponse.QdrantSourceFallback)
		}
		offset = int(*req.Offset)
	}

	ef := 0
	if req.Params != nil && req.Params.HnswEf != nil {
		raw := req.Params.GetHnswEf()
		if raw > uint64(^uint(0)>>1) {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantHNSWEfTooLarge(), grpcresponse.QdrantSourceFallback)
		}
		ef = int(raw)
	}

	if q := req.GetParams().GetQuantization(); q != nil && q.Oversampling != nil {
		value := q.GetOversampling()
		if value < 1 || math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantInvalidQuantizationOversampling(), grpcresponse.QdrantSourceFallback)
		}
	}
	var minScore *float64
	if req.ScoreThreshold != nil {
		threshold := float64(*req.ScoreThreshold)
		minScore = &threshold
	}

	vectorName := ""
	if req.VectorName != nil {
		vectorName = *req.VectorName
	}

	includeVectors, requestedVectorNames := withVectorsSelection(req.WithVectors)
	includePayload := wantsPayload(req.WithPayload, false)

	ctx, projection, releaseProjection := storage.BeginQueryResultProjectionContext(ctx, store)
	defer releaseProjection()

	searchSvc, err := s.getSearchService(ctx, req.CollectionName, store, meta)
	if err != nil {
		return nil, err
	}
	// The service above keeps the collection engine; only the payload reads below
	// use the principal's view.
	store = s.pointStore(ctx, req.CollectionName, store)
	needNode := includePayload || includeVectors
	results, err := searchCollection(ctx, searchSvc, meta.Distance, vectorName, req.Vector, req.Filter, limit, offset, minScore, ef, req.GetParams().GetExact(), needNode, req.GetParams().GetQuantization())
	if err != nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantSearchFailed(err), grpcresponse.QdrantSourceFallback)
	}

	together := false // whether the store has read the nodes of all hits that had none
	if includePayload && !includeVectors {
		// A payload needs no vectors, so that its points can be read together.
		var ids []storage.NodeID
		var unread []*searchResult
		for index := range results {
			if results[index].Node == nil {
				ids, unread = append(ids, storage.NodeID(results[index].ID)), append(unread, &results[index])
			}
		}
		if len(ids) > 0 {
			var nodes []*storage.Node
			if nodes, together, err = search.ReadHitNodes(ctx, store, ids, search.HitNodeWhole, nil); err != nil {
				return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantSearchFailed(err), grpcresponse.QdrantSourceFallback)
			}
			for index := range nodes {
				unread[index].Node = nodes[index] // nil for a point that is gone
			}
		}
	}
	out := make([]*qpb.ScoredPoint, 0, len(results))
	for _, r := range results {
		nodeID := storage.NodeID(r.ID)
		pid := nodeIDToPointID(nodeID)

		sp := &qpb.ScoredPoint{
			Id:    pid,
			Score: float32(r.Score),
		}

		if needNode {
			node := r.Node
			if node == nil && !together {
				if node, err = search.ReadHit(ctx, nodeID, store.GetNode); err != nil {
					return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantSearchFailed(err), grpcresponse.QdrantSourceFallback)
				}
			}
			if node != nil {
				if includePayload {
					sp.Payload = propertiesToPayload(withPayloadSelection(projection.NodeProperties(node), req.WithPayload))
				}
				if includeVectors {
					sp.Vectors = vectorsOutputFromNode(node, requestedVectorNames)
				}
			}
		}

		out = append(out, sp)
	}

	return &qpb.SearchResponse{
		Result: out,
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) Scroll(ctx context.Context, req *qpb.ScrollPoints) (*qpb.ScrollResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionRead); err != nil {
		return nil, err
	}

	limit := 10
	if req.Limit != nil && *req.Limit > 0 {
		limit = int(*req.Limit)
	}

	includeVectors, requestedVectorNames := withVectorsSelection(req.WithVectors)

	store, _, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	store = s.pointStore(ctx, req.CollectionName, store)

	ctx, projection, releaseProjection := storage.BeginQueryResultProjectionContext(ctx, store)
	defer releaseProjection()

	page, more, err := scrollPage(ctx, store, req, limit, includeVectors)
	if err != nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantGetPointsFailed(err), grpcresponse.QdrantSourceFallback)
	}
	out := make([]*qpb.RetrievedPoint, 0, len(page))
	for _, node := range page {
		pid := nodeIDToPointID(node.ID)
		p := &qpb.RetrievedPoint{
			Id:      pid,
			Payload: propertiesToPayload(withPayloadSelection(projection.NodeProperties(node), req.WithPayload)),
		}
		if includeVectors {
			p.Vectors = vectorsOutputFromNode(node, requestedVectorNames)
		}
		out = append(out, p)
	}

	var next *qpb.PointId
	if more {
		next = nodeIDToPointID(page[len(page)-1].ID)
	}

	return &qpb.ScrollResponse{
		NextPageOffset: next,
		Result:         out,
		Time:           time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) SetPayload(ctx context.Context, req *qpb.SetPayloadPoints) (*qpb.PointsOperationResponse, error) {
	return s.updatePayload(ctx, req, false)
}

func (s *PointsService) OverwritePayload(ctx context.Context, req *qpb.SetPayloadPoints) (*qpb.PointsOperationResponse, error) {
	return s.updatePayload(ctx, req, true)
}

func (s *PointsService) updatePayload(ctx context.Context, req *qpb.SetPayloadPoints, overwrite bool) (*qpb.PointsOperationResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionWrite); err != nil {
		return nil, err
	}
	if req.Payload == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("payload"), grpcresponse.QdrantSourceFallback)
	}

	store, meta, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	searchSvc, err := s.getSearchService(ctx, req.CollectionName, store, meta)
	if err != nil {
		return nil, err
	}
	store = s.pointStore(ctx, req.CollectionName, store)

	nodeIDs, err := s.resolvePointsSelector(ctx, store, req.PointsSelector)
	if err != nil {
		return nil, err
	}

	for _, nodeID := range nodeIDs {
		node, err := store.GetNode(ctx, nodeID)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantUpdatePointFailed(string(nodeID), err), grpcresponse.QdrantSourceFallback)
		}

		before := *node
		if overwrite {
			node.Properties = payloadToProperties(req.Payload)
		} else {
			before.Properties = maps.Clone(node.Properties)
			if node.Properties == nil {
				node.Properties = make(map[string]any)
			}
			for k, v := range payloadToProperties(req.Payload) {
				node.Properties[k] = v
			}
		}
		node.UpdatedAt = time.Now()
		if err := store.UpdateNode(ctx, storage.NodeUpdateRequest{Before: &before, After: node}); err != nil {
			return nil, s.pointWriteFailed(ctx, err, localization.QdrantUpdatePointFailed(string(node.ID), err))
		}
		if err := indexPoint(ctx, searchSvc, node); err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantIndexPointFailed(string(node.ID), err), grpcresponse.QdrantSourceFallback)
		}
	}

	return &qpb.PointsOperationResponse{
		Result: &qpb.UpdateResult{Status: qpb.UpdateStatus_Completed},
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) DeletePayload(ctx context.Context, req *qpb.DeletePayloadPoints) (*qpb.PointsOperationResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionWrite); err != nil {
		return nil, err
	}
	if len(req.GetKeys()) == 0 {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldsRequired("keys"), grpcresponse.QdrantSourceFallback)
	}

	store, meta, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	searchSvc, err := s.getSearchService(ctx, req.CollectionName, store, meta)
	if err != nil {
		return nil, err
	}
	store = s.pointStore(ctx, req.CollectionName, store)

	nodeIDs, err := s.resolvePointsSelector(ctx, store, req.PointsSelector)
	if err != nil {
		return nil, err
	}

	for _, nodeID := range nodeIDs {
		node, err := store.GetNode(ctx, nodeID)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantUpdatePointFailed(string(nodeID), err), grpcresponse.QdrantSourceFallback)
		}
		before := *node
		before.Properties = maps.Clone(node.Properties)
		for _, k := range req.Keys {
			delete(node.Properties, k)
		}
		node.UpdatedAt = time.Now()
		if err := store.UpdateNode(ctx, storage.NodeUpdateRequest{Before: &before, After: node}); err != nil {
			return nil, s.pointWriteFailed(ctx, err, localization.QdrantUpdatePointFailed(string(node.ID), err))
		}
		if err := indexPoint(ctx, searchSvc, node); err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantIndexPointFailed(string(node.ID), err), grpcresponse.QdrantSourceFallback)
		}
	}

	return &qpb.PointsOperationResponse{
		Result: &qpb.UpdateResult{Status: qpb.UpdateStatus_Completed},
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) ClearPayload(ctx context.Context, req *qpb.ClearPayloadPoints) (*qpb.PointsOperationResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionWrite); err != nil {
		return nil, err
	}
	if req.Points == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("points selector"), grpcresponse.QdrantSourceFallback)
	}

	store, meta, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	searchSvc, err := s.getSearchService(ctx, req.CollectionName, store, meta)
	if err != nil {
		return nil, err
	}
	store = s.pointStore(ctx, req.CollectionName, store)

	nodeIDs, err := s.resolvePointsSelector(ctx, store, req.Points)
	if err != nil {
		return nil, err
	}

	for _, nodeID := range nodeIDs {
		node, err := store.GetNode(ctx, nodeID)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantUpdatePointFailed(string(nodeID), err), grpcresponse.QdrantSourceFallback)
		}
		before := *node
		node.Properties = nil
		node.UpdatedAt = time.Now()
		if err := store.UpdateNode(ctx, storage.NodeUpdateRequest{Before: &before, After: node}); err != nil {
			return nil, s.pointWriteFailed(ctx, err, localization.QdrantUpdatePointFailed(string(node.ID), err))
		}
		if err := indexPoint(ctx, searchSvc, node); err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantIndexPointFailed(string(node.ID), err), grpcresponse.QdrantSourceFallback)
		}
	}

	return &qpb.PointsOperationResponse{
		Result: &qpb.UpdateResult{Status: qpb.UpdateStatus_Completed},
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) UpdateVectors(ctx context.Context, req *qpb.UpdatePointVectors) (*qpb.PointsOperationResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionWrite); err != nil {
		return nil, err
	}
	if !s.config.AllowVectorMutations {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.FailedPrecondition, localization.QdrantVectorMutationsDisabled(), grpcresponse.QdrantSourceFallback)
	}
	if len(req.GetPoints()) == 0 {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldsRequired("points"), grpcresponse.QdrantSourceFallback)
	}

	store, meta, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	searchSvc, err := s.getVectorWriteSearchService(ctx, req.CollectionName, store, meta)
	if err != nil {
		return nil, err
	}
	store = s.pointStore(ctx, req.CollectionName, store)

	for _, pv := range req.Points {
		if pv == nil || pv.Id == nil || pv.Vectors == nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantPointIDAndVectorsRequired(), grpcresponse.QdrantSourceFallback)
		}

		nodeID := pointIDToNodeID(pv.Id)
		node, err := store.GetNode(ctx, nodeID)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantUpdatePointFailed(string(nodeID), err), grpcresponse.QdrantSourceFallback)
		}

		names, vecs, err := extractVectors(ctx, s.config.Localizer, pv.Vectors)
		if err != nil {
			return nil, err
		}
		for _, v := range vecs {
			if len(v) != meta.Dimensions {
				return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantVectorDimensionMismatch(len(v), meta.Dimensions), grpcresponse.QdrantSourceFallback)
			}
		}

		before := *node
		before.NamedEmbeddings = maps.Clone(node.NamedEmbeddings)
		upsertNodeVectors(node, names, vecs)
		node.UpdatedAt = time.Now()
		if err := store.UpdateNode(ctx, storage.NodeUpdateRequest{Before: &before, After: node}); err != nil {
			return nil, s.pointWriteFailed(ctx, err, localization.QdrantUpdatePointFailed(string(node.ID), err))
		}

		if err := indexPoint(ctx, searchSvc, node); err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantIndexPointFailed(string(node.ID), err), grpcresponse.QdrantSourceFallback)
		}
	}

	return &qpb.PointsOperationResponse{
		Result: &qpb.UpdateResult{Status: qpb.UpdateStatus_Completed},
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) DeleteVectors(ctx context.Context, req *qpb.DeletePointVectors) (*qpb.PointsOperationResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionWrite); err != nil {
		return nil, err
	}
	if !s.config.AllowVectorMutations {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.FailedPrecondition, localization.QdrantVectorMutationsDisabled(), grpcresponse.QdrantSourceFallback)
	}
	if req.PointsSelector == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("points_selector"), grpcresponse.QdrantSourceFallback)
	}
	if req.Vectors == nil || len(req.Vectors.Names) == 0 {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("vectors.names"), grpcresponse.QdrantSourceFallback)
	}

	store, meta, err := s.openCollection(ctx, req.CollectionName)
	if err != nil {
		return nil, err
	}
	searchSvc, err := s.getSearchService(ctx, req.CollectionName, store, meta)
	if err != nil {
		return nil, err
	}
	store = s.pointStore(ctx, req.CollectionName, store)

	nodeIDs, err := s.resolvePointsSelector(ctx, store, req.PointsSelector)
	if err != nil {
		return nil, err
	}

	for _, nodeID := range nodeIDs {
		node, err := store.GetNode(ctx, nodeID)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantUpdatePointFailed(string(nodeID), err), grpcresponse.QdrantSourceFallback)
		}
		before := *node
		before.NamedEmbeddings = maps.Clone(node.NamedEmbeddings)
		deleteNodeVectors(node, req.Vectors.Names)
		node.UpdatedAt = time.Now()
		if err := store.UpdateNode(ctx, storage.NodeUpdateRequest{Before: &before, After: node}); err != nil {
			return nil, s.pointWriteFailed(ctx, err, localization.QdrantUpdatePointFailed(string(node.ID), err))
		}

		if err := indexPoint(ctx, searchSvc, node); err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantIndexPointFailed(string(node.ID), err), grpcresponse.QdrantSourceFallback)
		}
	}

	return &qpb.PointsOperationResponse{
		Result: &qpb.UpdateResult{Status: qpb.UpdateStatus_Completed},
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) SearchBatch(ctx context.Context, req *qpb.SearchBatchPoints) (*qpb.SearchBatchResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionRead); err != nil {
		return nil, err
	}
	if len(req.GetSearchPoints()) == 0 {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldsRequired("search_points"), grpcresponse.QdrantSourceFallback)
	}

	results, err := batchEachChild(ctx, req.SearchPoints, req.CollectionName, batchNilAsEmpty, func(sp *qpb.SearchPoints) *string { return &sp.CollectionName }, func(ctx context.Context, sp *qpb.SearchPoints) (*qpb.BatchResult, error) {
		resp, err := s.Search(ctx, sp)
		if err != nil {
			return nil, err
		}
		return &qpb.BatchResult{Result: resp.Result}, nil
	})
	if err != nil {
		return nil, err
	}

	return &qpb.SearchBatchResponse{
		Result: results,
		Time:   time.Since(start).Seconds(),
	}, nil
}

// batchEachChild is the batch workflow SearchBatch and RecommendBatch share:
// a present child is pointed at the parent's collection name (SDKs typically
// set it, but the parent is authoritative) through the child's collection-name
// field, which only this owner writes; a nil child contributes an empty result
// under batchNilAsEmpty. QueryBatch dispatches nil to its original validator.
// The first child error ends the batch without a
// partial result. Only the per-child operation differs.
type batchNilChildPolicy uint8

const (
	batchNilAsEmpty batchNilChildPolicy = iota
	batchDispatchNil
)

func batchEachChild[T any](ctx context.Context, children []*T, collectionName string, nilPolicy batchNilChildPolicy, named func(*T) *string, operation func(context.Context, *T) (*qpb.BatchResult, error)) ([]*qpb.BatchResult, error) {
	results := make([]*qpb.BatchResult, 0, len(children))
	for _, child := range children {
		if child == nil && nilPolicy == batchNilAsEmpty {
			results = append(results, &qpb.BatchResult{Result: nil})
			continue
		}
		if child != nil {
			*named(child) = collectionName
		}
		result, err := operation(ctx, child)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	return results, nil
}

func (s *PointsService) Recommend(ctx context.Context, req *qpb.RecommendPoints) (*qpb.RecommendResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionRead); err != nil {
		return nil, err
	}

	limit := uint64(10)
	if req.Limit > 0 {
		limit = req.Limit
	}
	if limit > uint64(s.config.MaxTopK) {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantLimitTooLarge(limit, s.config.MaxTopK), grpcresponse.QdrantSourceFallback)
	}

	using := ""
	if req.Using != nil {
		using = *req.Using
	}

	ctx = s.bindQueryEmbedding(ctx, req)
	queryVec, err := s.recommendQueryVector(ctx, req.CollectionName, using, req.Positive, req.Negative, req.PositiveVectors, req.NegativeVectors)
	if err != nil {
		return nil, err
	}

	searchResp, err := s.Search(ctx, &qpb.SearchPoints{
		Params:         req.Params,
		CollectionName: req.CollectionName,
		Vector:         queryVec,
		Filter:         req.Filter,
		Limit:          limit,
		Offset:         req.Offset,
		VectorName:     ptrString(using),
		WithVectors:    req.WithVectors,
		WithPayload:    req.WithPayload,
		ScoreThreshold: req.ScoreThreshold,
	})
	if err != nil {
		return nil, err
	}

	return &qpb.RecommendResponse{
		Result: searchResp.Result,
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) RecommendBatch(ctx context.Context, req *qpb.RecommendBatchPoints) (*qpb.RecommendBatchResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionRead); err != nil {
		return nil, err
	}
	if len(req.GetRecommendPoints()) == 0 {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldsRequired("recommend_points"), grpcresponse.QdrantSourceFallback)
	}

	ctx = s.bindQueryEmbedding(ctx, req)
	results, err := batchEachChild(ctx, req.RecommendPoints, req.CollectionName, batchNilAsEmpty, func(r *qpb.RecommendPoints) *string { return &r.CollectionName }, func(ctx context.Context, r *qpb.RecommendPoints) (*qpb.BatchResult, error) {
		resp, err := s.Recommend(ctx, r)
		if err != nil {
			return nil, err
		}
		return &qpb.BatchResult{Result: resp.Result}, nil
	})
	if err != nil {
		return nil, err
	}

	return &qpb.RecommendBatchResponse{
		Result: results,
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) SearchGroups(ctx context.Context, req *qpb.SearchPointGroups) (*qpb.SearchGroupsResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionRead); err != nil {
		return nil, err
	}
	if len(req.GetVector()) == 0 {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("vector"), grpcresponse.QdrantSourceFallback)
	}
	if req.GroupBy == "" {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("group_by"), grpcresponse.QdrantSourceFallback)
	}

	groupLimit := int(req.Limit)
	if groupLimit <= 0 {
		groupLimit = 3
	}
	groupSize := int(req.GroupSize)
	if groupSize <= 0 {
		groupSize = 10
	}

	// Oversample then group.
	searchResp, err := s.Search(ctx, &qpb.SearchPoints{
		Params:         req.Params,
		CollectionName: req.CollectionName,
		Vector:         req.Vector,
		Filter:         req.Filter,
		Limit:          uint64(groupLimit * groupSize),
		ScoreThreshold: req.ScoreThreshold,
		VectorName:     req.VectorName,
		WithPayload:    req.WithPayload,
		WithVectors:    req.WithVectors,
	})
	if err != nil {
		return nil, err
	}

	grouped := make(map[string][]*qpb.ScoredPoint)
	for _, sp := range searchResp.Result {
		if sp == nil || sp.Payload == nil {
			continue
		}
		val, ok := sp.Payload[req.GroupBy]
		if !ok {
			continue
		}
		keyAny := valueToAny(val)
		key := fmt.Sprintf("%v", keyAny)
		if key == "" {
			continue
		}
		grouped[key] = append(grouped[key], sp)
	}

	// Stable order: by group key.
	keys := make([]string, 0, len(grouped))
	for k := range grouped {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	groups := make([]*qpb.PointGroup, 0, groupLimit)
	for _, k := range keys {
		if len(groups) >= groupLimit {
			break
		}
		hits := grouped[k]
		if len(hits) > groupSize {
			hits = hits[:groupSize]
		}
		groups = append(groups, &qpb.PointGroup{
			Id:   &qpb.GroupId{Kind: &qpb.GroupId_StringValue{StringValue: k}},
			Hits: hits,
		})
	}

	return &qpb.SearchGroupsResponse{
		Result: &qpb.GroupsResult{Groups: groups},
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) CreateFieldIndex(ctx context.Context, req *qpb.CreateFieldIndexCollection) (*qpb.PointsOperationResponse, error) {
	return s.fieldIndexOperation(ctx, req.GetCollectionName(), func() string { return req.FieldName })
}

func (s *PointsService) DeleteFieldIndex(ctx context.Context, req *qpb.DeleteFieldIndexCollection) (*qpb.PointsOperationResponse, error) {
	return s.fieldIndexOperation(ctx, req.GetCollectionName(), func() string { return req.FieldName })
}

// fieldIndexOperation is the shared workflow of the field-index endpoints. They
// differ only in the operation being completed: both admit the collection for
// write, require a field name, and open the collection, but NornicDB manages
// schema indexes internally, so neither has anything left to do.
func (s *PointsService) fieldIndexOperation(ctx context.Context, collectionName string, requestFieldName func() string) (*qpb.PointsOperationResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, collectionName, pointCollectionWrite); err != nil {
		return nil, err
	}
	// Read request fields after admission, preserving the original nil-request
	// ordering even when authorization rejects the request.
	fieldName := requestFieldName()
	if fieldName == "" {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("field_name"), grpcresponse.QdrantSourceFallback)
	}

	if _, _, err := s.openCollection(ctx, collectionName); err != nil {
		return nil, err
	}

	// NornicDB schema indexes are managed internally; treat as a no-op.
	return &qpb.PointsOperationResponse{
		Result: &qpb.UpdateResult{Status: qpb.UpdateStatus_Completed},
		Time:   time.Since(start).Seconds(),
	}, nil
}

// Query implements Qdrant's universal query API for the most common variant:
// Query(nearest = VectorInput).
//
// This enables text/inference-shaped queries via VectorInput.Document when
// Config.EmbedQuery is provided.
func (s *PointsService) Query(ctx context.Context, req *qpb.QueryPoints) (*qpb.QueryResponse, error) {
	start := time.Now()

	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionRead); err != nil {
		return nil, err
	}

	limit := uint64(10)
	if req.Limit != nil && *req.Limit > 0 {
		limit = *req.Limit
	}

	using := ""
	if req.Using != nil {
		using = *req.Using
	}

	if req.Query == nil {
		// No query: treat as scroll-by-id (not implemented here).
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Unimplemented, localization.QdrantQueryVariantMissing(), grpcresponse.QdrantSourceFallback)
	}

	ctx = s.bindQueryEmbedding(ctx, req)
	switch q := req.Query.Variant.(type) {
	case *qpb.Query_Nearest:
		vec, err := s.vectorFromInput(ctx, req.CollectionName, using, q.Nearest)
		if err != nil {
			return nil, err
		}

		// Reuse Search behavior.
		searchResp, err := s.Search(ctx, &qpb.SearchPoints{
			CollectionName:   req.CollectionName,
			Vector:           vec,
			Filter:           req.Filter,
			Limit:            limit,
			ScoreThreshold:   req.ScoreThreshold,
			Offset:           req.Offset,
			VectorName:       ptrString(using),
			WithVectors:      req.WithVectors,
			WithPayload:      req.WithPayload,
			ReadConsistency:  req.ReadConsistency,
			ShardKeySelector: req.ShardKeySelector,
			Timeout:          req.Timeout,
			Params:           req.Params,
		})
		if err != nil {
			return nil, err
		}

		// SearchResponse and QueryResponse share the same result type.
		return &qpb.QueryResponse{
			Result: searchResp.Result,
			Time:   time.Since(start).Seconds(),
		}, nil
	default:
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Unimplemented, localization.QdrantQueryVariantUnsupported(q), grpcresponse.QdrantSourceFallback)
	}
}

func (s *PointsService) QueryBatch(ctx context.Context, req *qpb.QueryBatchPoints) (*qpb.QueryBatchResponse, error) {
	start := time.Now()
	if err := s.admitCollection(ctx, req.GetCollectionName(), pointCollectionBatchRead); err != nil {
		return nil, err
	}

	ctx = s.bindQueryEmbedding(ctx, req)
	results, err := batchEachChild(ctx, req.GetQueryPoints(), req.GetCollectionName(), batchDispatchNil, func(q *qpb.QueryPoints) *string { return &q.CollectionName }, func(ctx context.Context, q *qpb.QueryPoints) (*qpb.BatchResult, error) {
		resp, err := s.Query(ctx, q)
		if err != nil {
			return nil, err
		}
		return &qpb.BatchResult{Result: resp.Result}, nil
	})
	if err != nil {
		return nil, err
	}

	return &qpb.QueryBatchResponse{
		Result: results,
		Time:   time.Since(start).Seconds(),
	}, nil
}

func (s *PointsService) vectorFromInput(ctx context.Context, collection string, using string, in *qpb.VectorInput) ([]float32, error) {
	if in == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("vector input"), grpcresponse.QdrantSourceFallback)
	}
	switch v := in.Variant.(type) {
	case *qpb.VectorInput_Dense:
		if v.Dense == nil || len(v.Dense.Data) == 0 {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("dense vector"), grpcresponse.QdrantSourceFallback)
		}
		return v.Dense.Data, nil
	case *qpb.VectorInput_Id:
		if v.Id == nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("id"), grpcresponse.QdrantSourceFallback)
		}
		store, _, err := s.openCollection(ctx, collection)
		if err != nil {
			return nil, err
		}
		store = s.pointStore(ctx, collection, store)
		nodeID := pointIDToNodeID(v.Id)
		node, err := store.GetNode(ctx, nodeID)
		if err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.NotFound, localization.QdrantPointNotFoundWithCause(err), grpcresponse.QdrantSourceFallback)
		}
		emb, ok := nodeVectorByName(node, using)
		if !ok {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.NotFound, localization.QdrantVectorNotFoundForPoint(), grpcresponse.QdrantSourceFallback)
		}
		return emb, nil
	case *qpb.VectorInput_Document:
		if v.Document == nil || v.Document.Text == "" {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("document.text"), grpcresponse.QdrantSourceFallback)
		}
		if s.config.EmbedQuery == nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.FailedPrecondition, localization.QdrantTextQueryEmbeddingsRequired(), grpcresponse.QdrantSourceFallback)
		}
		emb, err := s.config.EmbedQuery(ctx, v.Document.Text)
		if err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantEmbedQueryFailed(err), grpcresponse.QdrantSourceFallback)
		}
		return emb, nil
	default:
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Unimplemented, localization.QdrantVectorInputVariantUnsupported(v), grpcresponse.QdrantSourceFallback)
	}
}

func (s *PointsService) recommendQueryVector(
	ctx context.Context,
	collection string,
	using string,
	positiveIDs []*qpb.PointId,
	negativeIDs []*qpb.PointId,
	positiveVectors []*qpb.Vector,
	negativeVectors []*qpb.Vector,
) ([]float32, error) {
	store, _, err := s.openCollection(ctx, collection)
	if err != nil {
		return nil, err
	}
	store = s.pointStore(ctx, collection, store)

	var vectorsPos [][]float32
	for _, id := range positiveIDs {
		if id == nil {
			continue
		}
		node, err := store.GetNode(ctx, pointIDToNodeID(id))
		if err != nil {
			continue
		}
		if emb, ok := nodeVectorByName(node, using); ok {
			vectorsPos = append(vectorsPos, emb)
		}
	}
	for _, v := range positiveVectors {
		emb, err := s.vectorFromVector(ctx, v)
		if err != nil {
			return nil, err
		}
		vectorsPos = append(vectorsPos, emb)
	}

	if len(vectorsPos) == 0 {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantPositiveExampleRequired(), grpcresponse.QdrantSourceFallback)
	}

	var vectorsNeg [][]float32
	for _, id := range negativeIDs {
		if id == nil {
			continue
		}
		node, err := store.GetNode(ctx, pointIDToNodeID(id))
		if err != nil {
			continue
		}
		if emb, ok := nodeVectorByName(node, using); ok {
			vectorsNeg = append(vectorsNeg, emb)
		}
	}
	for _, v := range negativeVectors {
		emb, err := s.vectorFromVector(ctx, v)
		if err != nil {
			return nil, err
		}
		vectorsNeg = append(vectorsNeg, emb)
	}

	pos := averageVectors(vectorsPos)
	if pos == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantPositiveAverageFailed(), grpcresponse.QdrantSourceFallback)
	}
	if len(vectorsNeg) == 0 {
		return pos, nil
	}
	neg := averageVectors(vectorsNeg)
	if neg == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantNegativeAverageFailed(), grpcresponse.QdrantSourceFallback)
	}
	if len(pos) != len(neg) {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantRecommendationDimensionMismatch(len(pos), len(neg)), grpcresponse.QdrantSourceFallback)
	}
	for i := range pos {
		pos[i] = pos[i] - neg[i]
	}
	return pos, nil
}

func (s *PointsService) vectorFromVector(ctx context.Context, v *qpb.Vector) ([]float32, error) {
	if v == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("vector"), grpcresponse.QdrantSourceFallback)
	}
	if dense := v.GetDense(); dense != nil && len(dense.Data) > 0 {
		return dense.Data, nil
	}
	if len(v.Data) > 0 {
		return v.Data, nil
	}
	if doc := v.GetDocument(); doc != nil && doc.Text != "" {
		if s.config.EmbedQuery == nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.FailedPrecondition, localization.QdrantTextQueryEmbeddingsRequired(), grpcresponse.QdrantSourceFallback)
		}
		emb, err := s.config.EmbedQuery(ctx, doc.Text)
		if err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantEmbedQueryFailed(err), grpcresponse.QdrantSourceFallback)
		}
		return emb, nil
	}
	return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Unimplemented, localization.QdrantUnsupportedVectorKind(), grpcresponse.QdrantSourceFallback)
}

func averageVectors(vectors [][]float32) []float32 {
	if len(vectors) == 0 {
		return nil
	}
	dim := len(vectors[0])
	out := make([]float32, dim)
	count := 0
	for _, v := range vectors {
		if len(v) != dim {
			continue
		}
		for i := range v {
			out[i] += v[i]
		}
		count++
	}
	if count == 0 {
		return nil
	}
	inv := float32(1.0 / float32(count))
	for i := range out {
		out[i] *= inv
	}
	return out
}

// =============================================================================
// Helpers
// =============================================================================

type searchResult struct {
	ID    string
	Score float64
	Node  *storage.Node // the image that the score is of, if the search has read it
}

// indexPoint brings the collection database's search index in step with a
// point just written: its previous vectors are removed and its stored ones
// indexed, which is what Search finds. The refresh reads the point back, so a
// newer write or delete of it wins over this one. The storage event has reserved a
// refresh of the point when it was stored; this one takes its place, so that the
// point is in the index when the request is answered. A database without a search
// service (vector search disabled for it) has nothing to index.
func indexPoint(ctx context.Context, searchSvc *search.Service, node *storage.Node) error {
	if searchSvc == nil {
		return nil
	}
	return searchSvc.RefreshNode(context.WithoutCancel(ctx), node.ID)
}

// searchCollection runs a Qdrant vector search on the collection database's
// search service: the same index, ANN strategy (NORNICDB_VECTOR_ANN_QUALITY)
// and query as Cypher's db.index.vector.queryNodes, restricted to the
// collection's points and the requested vector name. Scores are Qdrant's raw
// similarities. A database without a search service (vector search disabled
// for it) has no hits, as for Cypher.
//
// ef is the request's hnsw_ef (0 for the index's configured ef, see
// qdrantSearchEf); minScore is nil without a score_threshold. With returns, an exact search gives each
// result with the node that its score is of.
func searchCollection(ctx context.Context, searchSvc *search.Service, dist qpb.Distance, vectorName string, queryVec []float32, filter *qpb.Filter, limit int, offset int, minScore *float64, ef int, exact, returns bool, quantization *qpb.QuantizationSearchParams) ([]searchResult, error) {
	if searchSvc == nil {
		return nil, nil
	}
	if vectorName == "" {
		vectorName = "default"
	}
	opts := &search.SearchOptions{HNSWEf: qdrantSearchEf(ef, limit+offset)}
	if quantization != nil {
		q := quantization
		opts.QuantizationIgnore = q.GetIgnore()
		opts.QuantizationRescore = q.Rescore
		opts.QuantizationOversampling = q.GetOversampling()
	}
	opts.HitImage = returns
	if filter != nil {
		opts.Where = func(_ context.Context, node *storage.Node) (bool, error) { return matchesFilter(node, filter), nil }
	}
	hits, err := searchSvc.VectorQueryNodesWithOptions(ctx, queryVec, search.VectorQuerySpec{
		Label:      QdrantPointLabel,
		Property:   vectorName,
		Similarity: similarityName(dist),
		Limit:      limit,
		Offset:     offset,
		ScoreScale: search.VectorScoreSimilarity,
		Exact:      exact,
		MinScore:   minScore,
	}, opts)
	if err != nil {
		return nil, err
	}
	if len(hits) == 0 {
		return nil, nil
	}

	results := make([]searchResult, 0, len(hits))
	for _, hit := range hits {
		results = append(results, searchResult{ID: hit.ID, Score: hit.Score, Node: hit.Node})
	}
	return results, nil
}

// qdrantSearchEf is the HNSW beam width (ef) of a Qdrant search: the request's
// hnsw_ef, or, as Qdrant defaults it, the index's configured ef (the
// NORNICDB_VECTOR_ANN_QUALITY preset's efSearch) when the request has none;
// never less than the results it must return. A Cypher vector query without an
// ef keeps the pipeline's wider default instead.
func qdrantSearchEf(requested, need int) int {
	ef := requested
	if ef <= 0 {
		ef = search.HNSWConfigFromEnv().EfSearch
	}
	return max(ef, need)
}

// similarityName is the search service's name for a Qdrant distance.
func similarityName(dist qpb.Distance) string {
	switch dist {
	case qpb.Distance_Dot:
		return "dot"
	case qpb.Distance_Euclid:
		return "euclidean"
	default:
		return "cosine"
	}
}

func isQdrantPointNode(node *storage.Node) bool {
	if node == nil {
		return false
	}
	for _, label := range node.Labels {
		if label == QdrantPointLabel {
			return true
		}
	}
	return false
}

func resolvePointIDs(ctx context.Context, manager *localization.Manager, sel *qpb.PointsSelector) ([]*qpb.PointId, error) {
	if sel == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, manager, codes.InvalidArgument, localization.QdrantFieldRequired("points selector"), grpcresponse.QdrantSourceFallback)
	}
	switch opt := sel.PointsSelectorOneOf.(type) {
	case *qpb.PointsSelector_Points:
		if opt.Points == nil || len(opt.Points.Ids) == 0 {
			return nil, grpcresponse.LocalizedStatus(ctx, manager, codes.InvalidArgument, localization.QdrantFieldsRequired("ids"), grpcresponse.QdrantSourceFallback)
		}
		return opt.Points.Ids, nil
	default:
		return nil, nil
	}
}

func (s *PointsService) resolvePointsSelector(ctx context.Context, store storage.Engine, sel *qpb.PointsSelector) ([]storage.NodeID, error) {
	if sel == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantFieldRequired("points selector"), grpcresponse.QdrantSourceFallback)
	}

	switch opt := sel.PointsSelectorOneOf.(type) {
	case *qpb.PointsSelector_Points:
		ids, err := resolvePointIDs(ctx, s.config.Localizer, sel)
		if err != nil {
			return nil, err
		}
		out := make([]storage.NodeID, 0, len(ids))
		for _, id := range ids {
			out = append(out, pointIDToNodeID(id))
		}
		return out, nil
	case *qpb.PointsSelector_Filter:
		var out []storage.NodeID
		opts := storage.StreamNodesOptions{Projection: pointFilterFields(opt.Filter, []string{})}
		err := scanPoints(ctx, store, opt.Filter, opts, func(node *storage.Node) { out = append(out, node.ID) })
		if err != nil {
			return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Internal, localization.QdrantScanPointsFailed(err), grpcresponse.QdrantSourceFallback)
		}
		return out, nil
	default:
		return nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.InvalidArgument, localization.QdrantInvalidPointsSelector(), grpcresponse.QdrantSourceFallback)
	}
}

func sortNodesByID(nodes []*storage.Node) {
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
}

func pointIDToNodeID(pid *qpb.PointId) storage.NodeID {
	idStr := ""
	switch opt := pid.PointIdOptions.(type) {
	case *qpb.PointId_Num:
		idStr = fmt.Sprintf("%d", opt.Num)
	case *qpb.PointId_Uuid:
		idStr = opt.Uuid
	}
	return storage.NodeID(fmt.Sprintf("qdrant:point:%s", idStr))
}

func nodeIDToPointID(id storage.NodeID) *qpb.PointId {
	nodeIDStr := string(id)
	parts := splitNodeID(nodeIDStr)
	if len(parts) != 3 {
		return &qpb.PointId{PointIdOptions: &qpb.PointId_Uuid{Uuid: nodeIDStr}}
	}
	raw := parts[2]
	if n, err := strconv.ParseUint(raw, 10, 64); err == nil {
		return &qpb.PointId{PointIdOptions: &qpb.PointId_Num{Num: n}}
	}
	return &qpb.PointId{PointIdOptions: &qpb.PointId_Uuid{Uuid: raw}}
}

func splitNodeID(nodeID string) []string {
	// Expected: qdrant:point:<id>
	parts := make([]string, 0, 3)
	start := 0
	for i := 0; i < len(nodeID); i++ {
		if nodeID[i] == ':' {
			parts = append(parts, nodeID[start:i])
			start = i + 1
			if len(parts) == 2 {
				break
			}
		}
	}
	parts = append(parts, nodeID[start:])
	return parts
}

// extractVectors extracts one or more dense vectors from a Vectors message.
// We support Qdrant's single unnamed vector and named vectors. Other vector
// kinds (sparse/multi/document) are rejected for storage.
func extractVectors(ctx context.Context, manager *localization.Manager, v *qpb.Vectors) ([]string, [][]float32, error) {
	if v == nil {
		return nil, nil, grpcresponse.LocalizedStatus(ctx, manager, codes.InvalidArgument, localization.QdrantFieldRequired("vectors"), grpcresponse.QdrantSourceFallback)
	}

	switch opt := v.VectorsOptions.(type) {
	case *qpb.Vectors_Vector:
		vec, err := extractDenseFromVector(ctx, manager, opt.Vector)
		if err != nil {
			return nil, nil, err
		}
		return []string{""}, [][]float32{vec}, nil
	case *qpb.Vectors_Vectors:
		if opt.Vectors == nil || len(opt.Vectors.Vectors) == 0 {
			return nil, nil, grpcresponse.LocalizedStatus(ctx, manager, codes.InvalidArgument, localization.QdrantFieldsRequired("vectors"), grpcresponse.QdrantSourceFallback)
		}
		keys := make([]string, 0, len(opt.Vectors.Vectors))
		for k := range opt.Vectors.Vectors {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		names := make([]string, 0, len(keys))
		vecs := make([][]float32, 0, len(keys))
		for _, name := range keys {
			vec := opt.Vectors.Vectors[name]
			dense, err := extractDenseFromVector(ctx, manager, vec)
			if err != nil {
				return nil, nil, err
			}
			names = append(names, name)
			vecs = append(vecs, dense)
		}
		return names, vecs, nil
	default:
		return nil, nil, grpcresponse.LocalizedStatus(ctx, manager, codes.InvalidArgument, localization.QdrantUnsupportedVectorsType(), grpcresponse.QdrantSourceFallback)
	}
}

func extractDenseFromVector(ctx context.Context, manager *localization.Manager, v *qpb.Vector) ([]float32, error) {
	if v == nil {
		return nil, grpcresponse.LocalizedStatus(ctx, manager, codes.InvalidArgument, localization.QdrantFieldRequired("vector"), grpcresponse.QdrantSourceFallback)
	}
	if dense := v.GetDense(); dense != nil && len(dense.Data) > 0 {
		return dense.Data, nil
	}
	if len(v.Data) > 0 {
		return v.Data, nil
	}
	return nil, grpcresponse.LocalizedStatus(ctx, manager, codes.InvalidArgument, localization.QdrantFieldRequired("dense vector data"), grpcresponse.QdrantSourceFallback)
}

func nodeVectorByName(node *storage.Node, vectorName string) ([]float32, bool) {
	// Get vector from NamedEmbeddings
	effectiveName := vectorName
	if effectiveName == "" {
		effectiveName = "default"
	}
	if node.NamedEmbeddings != nil {
		if vec, ok := node.NamedEmbeddings[effectiveName]; ok && len(vec) > 0 {
			return vec, true
		}
	}
	return nil, false
}

func upsertNodeVectors(node *storage.Node, names []string, vectors [][]float32) {
	if node == nil || len(vectors) == 0 {
		return
	}

	// Write vectors to NamedEmbeddings
	// Qdrant unnamed vector → NamedEmbeddings["default"]
	// Qdrant named vectors → NamedEmbeddings[name]
	if node.NamedEmbeddings == nil {
		node.NamedEmbeddings = make(map[string][]float32)
	}
	for i, name := range names {
		if i >= len(vectors) {
			break
		}
		// Map empty string to "default" for unnamed vectors
		vectorName := name
		if vectorName == "" {
			vectorName = "default"
		}
		node.NamedEmbeddings[vectorName] = vectors[i]
	}
}

func deleteNodeVectors(node *storage.Node, names []string) {
	if node == nil || len(names) == 0 {
		return
	}

	// Delete from NamedEmbeddings
	if node.NamedEmbeddings != nil {
		for _, n := range names {
			key := n
			if key == "" {
				key = "default"
			}
			delete(node.NamedEmbeddings, key)
		}
		if len(node.NamedEmbeddings) == 0 {
			node.NamedEmbeddings = nil
		}
	}
}

// wantsPayload reports whether a request with this selector asks for a payload.
// unset is the answer for a request without a selector: a search then returns
// none, a scroll and a get return the whole payload.
func wantsPayload(selector *qpb.WithPayloadSelector, unset bool) bool {
	if selector == nil {
		return unset
	}
	enable, ok := selector.SelectorOptions.(*qpb.WithPayloadSelector_Enable)
	return !ok || enable.Enable
}

func withPayloadSelection(props map[string]any, selector *qpb.WithPayloadSelector) map[string]any {
	if props == nil || !wantsPayload(selector, true) {
		return nil
	}

	// Strip internal keys.
	clean := func() map[string]any {
		hasInternal := false
		for k := range props {
			if len(k) >= 8 && k[:8] == "_qdrant_" {
				hasInternal = true
				break
			}
		}
		if !hasInternal {
			return props
		}

		out := make(map[string]any, len(props))
		for k, v := range props {
			if len(k) >= 8 && k[:8] == "_qdrant_" {
				continue
			}
			out[k] = v
		}
		return out
	}

	if selector == nil {
		return clean()
	}

	switch opt := selector.SelectorOptions.(type) {
	case *qpb.WithPayloadSelector_Include:
		out := make(map[string]any)
		if opt.Include == nil || len(opt.Include.Fields) == 0 {
			return clean()
		}
		for _, f := range opt.Include.Fields {
			if v, ok := props[f]; ok {
				out[f] = v
			}
		}
		return out
	case *qpb.WithPayloadSelector_Exclude:
		out := clean()
		if opt.Exclude == nil {
			return out
		}
		for _, f := range opt.Exclude.Fields {
			delete(out, f)
		}
		return out
	default:
		return clean()
	}
}

func withVectorsSelection(selector *qpb.WithVectorsSelector) (include bool, names []string) {
	if selector == nil {
		return false, nil
	}
	switch opt := selector.SelectorOptions.(type) {
	case *qpb.WithVectorsSelector_Enable:
		return opt.Enable, nil
	case *qpb.WithVectorsSelector_Include:
		if opt.Include == nil {
			return true, nil
		}
		return true, opt.Include.Names
	default:
		return false, nil
	}
}

func vectorsOutputFromNode(node *storage.Node, requestedNames []string) *qpb.VectorsOutput {
	if node == nil {
		return nil
	}

	// Get vectors from NamedEmbeddings
	if len(node.NamedEmbeddings) > 0 {
		// Determine which names to include
		includeNames := make([]string, 0)
		if len(requestedNames) > 0 {
			// Include only requested names
			for _, reqName := range requestedNames {
				effectiveName := reqName
				if effectiveName == "" {
					effectiveName = "default"
				}
				if _, ok := node.NamedEmbeddings[effectiveName]; ok {
					includeNames = append(includeNames, reqName) // Keep original name for output
				}
			}
		} else {
			// Include all names (map keys)
			for name := range node.NamedEmbeddings {
				// Map "default" back to empty string for unnamed vector
				if name == "default" {
					includeNames = append(includeNames, "")
				} else {
					includeNames = append(includeNames, name)
				}
			}
		}

		if len(includeNames) == 0 {
			return nil
		}

		// Single unnamed vector
		if len(includeNames) == 1 && includeNames[0] == "" {
			vec, ok := node.NamedEmbeddings["default"]
			if !ok || len(vec) == 0 {
				return nil
			}
			return &qpb.VectorsOutput{
				VectorsOptions: &qpb.VectorsOutput_Vector{
					Vector: &qpb.VectorOutput{
						Vector: &qpb.VectorOutput_Dense{Dense: &qpb.DenseVector{Data: vec}},
					},
				},
			}
		}

		// Multiple named vectors
		out := make(map[string]*qpb.VectorOutput, len(includeNames))
		for _, name := range includeNames {
			effectiveName := name
			if effectiveName == "" {
				effectiveName = "default"
			}
			vec, ok := node.NamedEmbeddings[effectiveName]
			if !ok || len(vec) == 0 {
				continue
			}
			out[name] = &qpb.VectorOutput{
				Vector: &qpb.VectorOutput_Dense{Dense: &qpb.DenseVector{Data: vec}},
			}
		}
		if len(out) == 0 {
			return nil
		}
		return &qpb.VectorsOutput{
			VectorsOptions: &qpb.VectorsOutput_Vectors{
				Vectors: &qpb.NamedVectorsOutput{Vectors: out},
			},
		}
	}

	// No NamedEmbeddings found
	return nil
}

func payloadToProperties(payload map[string]*qpb.Value) map[string]any {
	if payload == nil {
		return nil
	}
	props := make(map[string]any, len(payload))
	for k, v := range payload {
		props[k] = valueToAny(v)
	}
	return props
}

func propertiesToPayload(props map[string]any) map[string]*qpb.Value {
	if props == nil {
		return nil
	}
	out := make(map[string]*qpb.Value, len(props))
	for k, v := range props {
		out[k] = anyToValue(v)
	}
	return out
}

func valueToAny(v *qpb.Value) any {
	if v == nil {
		return nil
	}
	switch k := v.Kind.(type) {
	case *qpb.Value_NullValue:
		return nil
	case *qpb.Value_BoolValue:
		return k.BoolValue
	case *qpb.Value_IntegerValue:
		return k.IntegerValue
	case *qpb.Value_DoubleValue:
		return k.DoubleValue
	case *qpb.Value_StringValue:
		return k.StringValue
	case *qpb.Value_ListValue:
		out := make([]any, 0, len(k.ListValue.Values))
		for _, item := range k.ListValue.Values {
			out = append(out, valueToAny(item))
		}
		return out
	case *qpb.Value_StructValue:
		m := make(map[string]any, len(k.StructValue.Fields))
		for fk, fv := range k.StructValue.Fields {
			m[fk] = valueToAny(fv)
		}
		return m
	default:
		return nil
	}
}

func anyToValue(v any) *qpb.Value {
	switch x := v.(type) {
	case nil:
		return &qpb.Value{Kind: &qpb.Value_NullValue{NullValue: qpb.NullValue_NULL_VALUE}}
	case bool:
		return &qpb.Value{Kind: &qpb.Value_BoolValue{BoolValue: x}}
	case int:
		return &qpb.Value{Kind: &qpb.Value_IntegerValue{IntegerValue: int64(x)}}
	case int64:
		return &qpb.Value{Kind: &qpb.Value_IntegerValue{IntegerValue: x}}
	case float64:
		return &qpb.Value{Kind: &qpb.Value_DoubleValue{DoubleValue: x}}
	case float32:
		return &qpb.Value{Kind: &qpb.Value_DoubleValue{DoubleValue: float64(x)}}
	case string:
		return &qpb.Value{Kind: &qpb.Value_StringValue{StringValue: x}}
	case []any:
		values := make([]*qpb.Value, 0, len(x))
		for _, item := range x {
			values = append(values, anyToValue(item))
		}
		return &qpb.Value{Kind: &qpb.Value_ListValue{ListValue: &qpb.ListValue{Values: values}}}
	case map[string]any:
		fields := make(map[string]*qpb.Value, len(x))
		for k, v := range x {
			fields[k] = anyToValue(v)
		}
		return &qpb.Value{Kind: &qpb.Value_StructValue{StructValue: &qpb.Struct{Fields: fields}}}
	}
	// Storage returns a homogeneous list as a typed slice and a number in the
	// width its codec keeps.
	rv := reflect.ValueOf(v)
	switch {
	case rv.CanInt():
		return &qpb.Value{Kind: &qpb.Value_IntegerValue{IntegerValue: rv.Int()}}
	case rv.CanUint():
		return &qpb.Value{Kind: &qpb.Value_IntegerValue{IntegerValue: int64(rv.Uint())}}
	case rv.Kind() == reflect.Slice:
		values := make([]*qpb.Value, 0, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			values = append(values, anyToValue(rv.Index(i).Interface()))
		}
		return &qpb.Value{Kind: &qpb.Value_ListValue{ListValue: &qpb.ListValue{Values: values}}}
	}
	return &qpb.Value{Kind: &qpb.Value_NullValue{NullValue: qpb.NullValue_NULL_VALUE}}
}

func matchesFilter(node *storage.Node, filter *qpb.Filter) bool {
	if filter == nil {
		return true
	}

	for _, cond := range filter.Must {
		if !matchesCondition(node, cond) {
			return false
		}
	}
	for _, cond := range filter.MustNot {
		if matchesCondition(node, cond) {
			return false
		}
	}
	if len(filter.Should) > 0 {
		anyMatch := false
		for _, cond := range filter.Should {
			if matchesCondition(node, cond) {
				anyMatch = true
				break
			}
		}
		if !anyMatch {
			return false
		}
	}
	return true
}

func matchesCondition(node *storage.Node, cond *qpb.Condition) bool {
	if cond == nil {
		return true
	}
	switch opt := cond.ConditionOneOf.(type) {
	case *qpb.Condition_Field:
		return matchesFieldCondition(node, opt.Field)
	case *qpb.Condition_HasId:
		for _, id := range opt.HasId.HasId {
			if id == nil {
				continue
			}
			nodePointID := nodeIDToPointID(node.ID)
			if nodePointID != nil && pointIDsEqual(nodePointID, id) {
				return true
			}
		}
		return false
	case *qpb.Condition_Filter:
		return matchesFilter(node, opt.Filter)
	default:
		// Unsupported condition kinds are treated as non-matching.
		return false
	}
}

func pointIDsEqual(a, b *qpb.PointId) bool {
	if a == nil || b == nil {
		return false
	}
	switch av := a.PointIdOptions.(type) {
	case *qpb.PointId_Num:
		bv, ok := b.PointIdOptions.(*qpb.PointId_Num)
		return ok && bv.Num == av.Num
	case *qpb.PointId_Uuid:
		bv, ok := b.PointIdOptions.(*qpb.PointId_Uuid)
		return ok && bv.Uuid == av.Uuid
	default:
		return false
	}
}

func matchesFieldCondition(node *storage.Node, cond *qpb.FieldCondition) bool {
	if node == nil || cond == nil {
		return false
	}
	if node.Properties == nil {
		return false
	}
	value, ok := node.Properties[cond.Key]
	if !ok {
		return false
	}

	if cond.Match != nil && !matchesMatch(value, cond.Match) {
		return false
	}
	if cond.Range != nil && !matchesRange(value, cond.Range) {
		return false
	}
	return true
}

func matchesMatch(v any, m *qpb.Match) bool {
	if m == nil {
		return true
	}
	switch mv := m.MatchValue.(type) {
	case *qpb.Match_Keyword:
		s, ok := v.(string)
		return ok && s == mv.Keyword
	case *qpb.Match_Integer:
		n, ok := v.(int64)
		return ok && n == mv.Integer
	case *qpb.Match_Boolean:
		b, ok := v.(bool)
		return ok && b == mv.Boolean
	default:
		return false
	}
}

func matchesRange(v any, r *qpb.Range) bool {
	if r == nil {
		return true
	}

	f, ok := storedNumber(v)
	if !ok {
		return false
	}

	if r.Lt != nil && !(f < *r.Lt) {
		return false
	}
	if r.Gt != nil && !(f > *r.Gt) {
		return false
	}
	if r.Gte != nil && !(f >= *r.Gte) {
		return false
	}
	if r.Lte != nil && !(f <= *r.Lte) {
		return false
	}
	return true
}

func ptrString(v string) *string { return &v }
