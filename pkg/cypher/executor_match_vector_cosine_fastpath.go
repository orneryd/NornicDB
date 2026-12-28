package cypher

import (
	"container/heap"
	"context"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

type parsedSimpleMatchRelationshipPattern struct {
	leftVar     string
	leftLabels  []string
	rightVar    string
	rightLabels []string
	relVar      string
	relType     string
	isReverse   bool
}

// tryFastPathMatchVectorCosine handles a strict vector-search shape:
//
//	MATCH (n:Label)
//	RETURN ..., vector.similarity.cosine(n.<prop>, <query>) AS <scoreAlias>, ...
//	ORDER BY <scoreAlias|same_expression> DESC
//	LIMIT <k>
//
// It requires a matching VECTOR index on (Label, prop) using cosine similarity.
// If any requirement is not met, it cleanly falls back to normal Cypher execution.
func (e *StorageExecutor) tryFastPathMatchVectorCosine(ctx context.Context, cypher string, upperQuery string) (*ExecuteResult, bool) {
	trimmed := strings.TrimSpace(cypher)
	if !strings.HasPrefix(strings.TrimSpace(upperQuery), "MATCH") {
		return nil, false
	}

	// Keep this shape intentionally narrow to avoid semantic drift.
	for _, kw := range []string{
		"SKIP", "WITH", "UNWIND", "OPTIONAL MATCH", "CALL",
		"CREATE", "MERGE", "DELETE", "DETACH DELETE", "SET", "REMOVE", "UNION",
	} {
		if topLevelKeywordIndex(ctx, trimmed, kw) > 0 {
			return nil, false
		}
	}

	returnIdx := topLevelKeywordIndex(ctx, trimmed, "RETURN")
	orderIdx := topLevelKeywordIndex(ctx, trimmed, "ORDER BY")
	limitIdx := topLevelKeywordIndex(ctx, trimmed, "LIMIT")
	if returnIdx <= 0 || orderIdx <= returnIdx || limitIdx <= orderIdx {
		return nil, false
	}

	matchPart := strings.TrimSpace(trimmed[len("MATCH"):returnIdx])
	preWhereClause := ""
	if preWhereIdx := topLevelKeywordIndex(ctx, matchPart, "WHERE"); preWhereIdx > 0 {
		preWhereClause = strings.TrimSpace(matchPart[preWhereIdx+len("WHERE"):])
		matchPart = strings.TrimSpace(matchPart[:preWhereIdx])
		if preWhereClause == "" {
			return nil, false
		}
	}
	if !e.isSingleNodePattern(matchPart) {
		return nil, false
	}
	if !patternMapsAreConstant(matchPart) {
		return nil, false
	}
	var varName string
	var label string
	var matchProps map[string]interface{}
	if strings.Contains(matchPart, "{") {
		nodePattern, shapeErr := readNodePattern(ctx, matchPart, patternPropertyKeys)
		if shapeErr != nil {
			recordExpressionFailure(ctx, shapeErr)
			return nil, true
		}
		varName = strings.TrimSpace(nodePattern.variable)
		if varName == "" || len(nodePattern.labels) != 1 {
			return nil, false
		}
		label = nodePattern.labels[0]
		matchProps = nodePattern.properties
	} else {
		parsedVar, labels, ok := parseSimpleMatchSingleNodePattern(matchPart)
		if !ok || len(labels) != 1 {
			return nil, false
		}
		varName = parsedVar
		label = labels[0]
	}

	returnPart := strings.TrimSpace(trimmed[returnIdx+len("RETURN") : orderIdx])
	returnItems := e.parseReturnItems(ctx, returnPart)
	if len(returnItems) == 0 {
		return nil, false
	}

	cosineIdx, vectorProp, queryExpr, scoreRef, ok := parseCosineReturnShape(returnItems, varName)
	if !ok {
		return nil, false
	}
	preWhereNotNullProp := ""
	if preWhereClause != "" {
		if prop, ok := parseFastPathPropertyNotNullPredicate(preWhereClause, varName); ok {
			preWhereNotNullProp = prop
		}
	}

	orderPart := strings.TrimSpace(trimmed[orderIdx+len("ORDER BY") : limitIdx])
	orderDesc, ok := parseOrderByScoreDirection(orderPart, scoreRef)
	if !ok {
		return nil, false
	}

	limitPart := strings.TrimSpace(trimmed[limitIdx+len("LIMIT"):])
	limit, ok := parseFastPathLimit(ctx, limitPart)
	if !ok || limit < 0 {
		return nil, false
	}
	if limit == 0 {
		columns := make([]string, len(returnItems))
		for i, item := range returnItems {
			columns[i] = item.column()
		}
		e.markCosineVectorIndexFastPathUsed()
		return &ExecuteResult{Columns: columns, Rows: [][]interface{}{}, Stats: &QueryStats{}}, true
	}

	indexName, hasIndex := findCosineVectorIndexName(ctx, e.storage.GetSchema(), label, vectorProp, storage.ConstraintEntityNode, e.vectorIndexCanPlanRead)
	if !hasIndex {
		return nil, false
	}

	scoreExprIsAlias := make([]bool, len(returnItems))
	scoreExprIsAlias[cosineIdx] = true
	projectedProps, projectionOK := nodeProjectionPropertiesForVectorFastPath(ctx, varName, vectorProp, returnItems, scoreExprIsAlias, preWhereClause, preWhereNotNullProp, matchProps)
	if !projectionOK {
		projectedProps = nil
	}
	needsExactCandidates := len(matchProps) > 0 || (preWhereClause != "" && preWhereNotNullProp != vectorProp)
	candidateLimit := chooseVectorCandidateLimit(limit, needsExactCandidates)
	var nodeScores []vectorNodeScore
	var hitErr error
	if needsExactCandidates {
		nodeScores, ok = e.fetchCosineNodeScoresNoIndexExact(ctx, label, vectorProp, int(^uint(0)>>1), queryExpr, orderDesc)
	} else {
		nodeScores, ok, hitErr = e.fetchCosineNodeScores(ctx, indexName, candidateLimit, queryExpr, orderDesc, projectedProps)
	}
	if hitErr != nil {
		recordExpressionFailure(ctx, hitErr)
		return nil, true
	}
	if !ok {
		return nil, false
	}

	if len(matchProps) > 0 {
		var propertyErr error
		ctx, matchProps, propertyErr = e.preparePatternNodeProperties(ctx, matchPart)
		if propertyErr != nil {
			recordExpressionFailure(ctx, propertyErr)
			return nil, true
		}
	}
	columns := make([]string, len(returnItems))
	for i, item := range returnItems {
		columns[i] = item.column()
	}

	rows := make([][]interface{}, 0, len(nodeScores))
	nodeCtx := map[string]*storage.Node{varName: nil}
	hasMatchProps := len(matchProps) > 0
	var preWhereFilter func(*storage.Node) bool
	if preWhereClause != "" && preWhereNotNullProp == "" {
		preWhereFilter = e.compileNodeWhereFilter(ctx, varName, preWhereClause)
	}
	for _, hit := range nodeScores {
		if hasMatchProps && !e.nodeMatchesProps(hit.node, matchProps) {
			continue
		}
		if preWhereClause != "" {
			if preWhereNotNullProp != "" {
				if preWhereNotNullProp != vectorProp {
					if value, exists := hit.node.Properties[preWhereNotNullProp]; !exists || value == nil {
						continue
					}
				}
			} else if !preWhereFilter(hit.node) {
				continue
			}
		}
		nodeCtx[varName] = hit.node
		row := make([]interface{}, len(returnItems))
		for i, item := range returnItems {
			if i == cosineIdx {
				row[i] = hit.score
				continue
			}
			row[i] = e.evaluateExpressionWithContext(ctx, item.expr, nodeCtx, nil)
		}
		rows = append(rows, row)
		if len(rows) >= limit {
			break
		}
	}

	e.markCosineVectorIndexFastPathUsed()
	return &ExecuteResult{Columns: columns, Rows: rows, Stats: &QueryStats{}}, true
}

// tryFastPathMatchWithVectorCosineProjection handles Graphiti-style projection shape:
//
//	MATCH (n:Label)
//	WITH [DISTINCT] n, vector.similarity.cosine(n.<prop>, <query>) AS <scoreAlias>
//	[WHERE <scoreAlias> <op> <number|$param>]
//	RETURN ...
//	ORDER BY <scoreAlias> DESC|ASC
//	LIMIT <k>
func (e *StorageExecutor) tryFastPathMatchWithVectorCosineProjection(ctx context.Context, cypher string, upperQuery string) (*ExecuteResult, bool) {
	trimmed := strings.TrimSpace(cypher)
	if !strings.HasPrefix(strings.TrimSpace(upperQuery), "MATCH") {
		return nil, false
	}
	for _, kw := range []string{
		"SKIP", "UNWIND", "OPTIONAL MATCH", "CALL",
		"CREATE", "MERGE", "DELETE", "DETACH DELETE", "SET", "REMOVE", "UNION",
	} {
		if topLevelKeywordIndex(ctx, trimmed, kw) > 0 {
			return nil, false
		}
	}

	withIdx := topLevelKeywordIndex(ctx, trimmed, "WITH")
	returnIdx := topLevelKeywordIndex(ctx, trimmed, "RETURN")
	orderIdx := topLevelKeywordIndex(ctx, trimmed, "ORDER BY")
	limitIdx := topLevelKeywordIndex(ctx, trimmed, "LIMIT")
	if withIdx <= 0 || returnIdx <= withIdx || orderIdx <= withIdx || limitIdx <= orderIdx {
		return nil, false
	}
	orderBeforeReturn := orderIdx < returnIdx
	if (!orderBeforeReturn && orderIdx <= returnIdx) || (orderBeforeReturn && limitIdx >= returnIdx) {
		return nil, false
	}
	preWithSegment := strings.TrimSpace(trimmed[len("MATCH"):withIdx])
	preWhereClause := ""
	if preWhereIdx := topLevelKeywordIndex(ctx, preWithSegment, "WHERE"); preWhereIdx > 0 {
		preWhereClause = strings.TrimSpace(preWithSegment[preWhereIdx+len("WHERE"):])
		preWithSegment = strings.TrimSpace(preWithSegment[:preWhereIdx])
		if preWhereClause == "" {
			return nil, false
		}
	}

	if strings.Count(preWithSegment, "(") != 1 || strings.Count(preWithSegment, ")") != 1 || strings.Contains(preWithSegment, "-") || strings.Contains(preWithSegment, ",") {
		return nil, false
	}
	if !e.isSingleNodePattern(preWithSegment) {
		return nil, false
	}
	if !patternMapsAreConstant(preWithSegment) {
		return nil, false
	}
	var varName string
	var label string
	var matchProps map[string]interface{}
	if strings.Contains(preWithSegment, "{") {
		nodePattern, shapeErr := readNodePattern(ctx, preWithSegment, patternPropertyKeys)
		if shapeErr != nil {
			recordExpressionFailure(ctx, shapeErr)
			return nil, true
		}
		varName = strings.TrimSpace(nodePattern.variable)
		if varName == "" || len(nodePattern.labels) != 1 {
			return nil, false
		}
		label = nodePattern.labels[0]
		matchProps = nodePattern.properties
	} else {
		parsedVar, labels, ok := parseSimpleMatchSingleNodePattern(preWithSegment)
		if !ok || len(labels) != 1 {
			return nil, false
		}
		varName = parsedVar
		label = labels[0]
	}

	withEndIdx := returnIdx
	if orderBeforeReturn {
		withEndIdx = orderIdx
	}
	withToReturn := strings.TrimSpace(trimmed[withIdx+len("WITH") : withEndIdx])
	postWhereClause := ""
	withProjectionRaw := withToReturn
	if postWhereIdx := topLevelKeywordIndex(ctx, withToReturn, "WHERE"); postWhereIdx > 0 {
		postWhereClause = strings.TrimSpace(withToReturn[postWhereIdx+len("WHERE"):])
		withProjectionRaw = strings.TrimSpace(withToReturn[:postWhereIdx])
		if postWhereClause == "" {
			return nil, false
		}
	}

	withProjectionEnd := returnIdx
	_ = withProjectionEnd
	withProjection := strings.TrimSpace(withProjectionRaw)
	withProjection, _ = cutDistinct(withProjection)
	withItems := e.parseReturnItems(ctx, withProjection)
	if len(withItems) < 2 {
		return nil, false
	}
	if !withProjectionContainsVariable(withItems, varName) {
		return nil, false
	}

	_, vectorProp, queryExpr, scoreRef, ok := parseCosineReturnShape(withItems, varName)
	if !ok {
		return nil, false
	}
	if scoreRef == "" {
		return nil, false
	}

	scoreOp := ""
	scoreCmp := float64(0)
	if postWhereClause != "" {
		op, cmp, ok := e.parseScoreComparisonPredicate(ctx, postWhereClause, scoreRef)
		if !ok {
			return nil, false
		}
		scoreOp = op
		scoreCmp = cmp
	}
	preWhereNotNullProp := ""
	if preWhereClause != "" {
		if prop, ok := parseFastPathPropertyNotNullPredicate(preWhereClause, varName); ok {
			preWhereNotNullProp = prop
		}
	}

	returnEndIdx := orderIdx
	if orderBeforeReturn {
		returnEndIdx = len(trimmed)
	}
	returnPart := strings.TrimSpace(trimmed[returnIdx+len("RETURN") : returnEndIdx])
	returnItems := e.parseReturnItems(ctx, returnPart)
	if len(returnItems) == 0 {
		return nil, false
	}

	orderPart := strings.TrimSpace(trimmed[orderIdx+len("ORDER BY") : limitIdx])
	orderDesc, ok := parseOrderByScoreDirection(orderPart, scoreRef)
	if !ok {
		return nil, false
	}

	limitPart := strings.TrimSpace(trimmed[limitIdx+len("LIMIT"):])
	limit, ok := parseFastPathLimit(ctx, limitPart)
	if !ok || limit < 0 {
		return nil, false
	}

	columns := make([]string, len(returnItems))
	for i, item := range returnItems {
		columns[i] = item.column()
	}
	if limit == 0 {
		e.markCosineVectorIndexFastPathUsed()
		return &ExecuteResult{Columns: columns, Rows: [][]interface{}{}, Stats: &QueryStats{}}, true
	}

	svc := e.search()
	needsExactCandidates := (svc == nil || svc.IsReady()) &&
		(len(matchProps) > 0 ||
			(preWhereClause != "" && preWhereNotNullProp != vectorProp) ||
			scorePredicateRejectsLeadingResults(orderDesc, scoreOp))
	candidateLimit := chooseVectorCandidateLimit(limit, preWhereClause != "" || len(matchProps) > 0 || scoreOp != "")
	if needsExactCandidates && svc != nil && candidateLimit >= svc.CountPropertyVectorEntries(vectorProp) {
		needsExactCandidates = false
	}
	scoreExprIsAlias := make([]bool, len(returnItems))
	hasMatchProps := len(matchProps) > 0
	for i := range returnItems {
		scoreExprIsAlias[i] = strings.EqualFold(strings.TrimSpace(returnItems[i].expr), scoreRef)
	}
	projectedProps, projectionOK := nodeProjectionPropertiesForVectorFastPath(ctx, varName, vectorProp, returnItems, scoreExprIsAlias, preWhereClause, preWhereNotNullProp, matchProps)
	if !projectionOK {
		projectedProps = nil
	}
	indexName, hasIndex := findCosineVectorIndexName(ctx, e.storage.GetSchema(), label, vectorProp, storage.ConstraintEntityNode, e.vectorIndexCanPlanRead)
	var nodeScores []vectorNodeScore
	var hitErr error
	if needsExactCandidates {
		if preWhereClause != "" && preWhereNotNullProp == "" {
			preWhereFilter := e.compileNodeWhereFilter(ctx, varName, preWhereClause)
			exactProjectedProps := projectedProps
			if projectionOK {
				exactProjectedProps = appendProjectedProperty(exactProjectedProps, vectorProp)
			}
			nodeScores, ok = e.fetchCosineNodeScoresNoIndexExactFiltered(ctx, label, vectorProp, limit, queryExpr, orderDesc, exactProjectedProps, preWhereFilter)
		} else {
			nodeScores, ok = e.fetchCosineNodeScoresNoIndexExact(ctx, label, vectorProp, int(^uint(0)>>1), queryExpr, orderDesc)
		}
	} else if hasIndex {
		nodeScores, ok, hitErr = e.fetchCosineNodeScores(ctx, indexName, candidateLimit, queryExpr, orderDesc, projectedProps)
	} else {
		nodeScores, ok = e.fetchCosineNodeScoresNoIndexExact(ctx, label, vectorProp, candidateLimit, queryExpr, orderDesc)
	}
	if hitErr != nil {
		recordExpressionFailure(ctx, hitErr)
		return nil, true
	}
	if !ok {
		return nil, false
	}

	if len(matchProps) > 0 {
		var propertyErr error
		ctx, matchProps, propertyErr = e.preparePatternNodeProperties(ctx, preWithSegment)
		if propertyErr != nil {
			recordExpressionFailure(ctx, propertyErr)
			return nil, true
		}
	}
	rows := make([][]interface{}, 0, util.SafePreallocCap(len(nodeScores)))
	nodeCtx := map[string]*storage.Node{varName: nil}
	var preWhereFilter func(*storage.Node) bool
	if preWhereClause != "" && preWhereNotNullProp == "" {
		preWhereFilter = e.compileNodeWhereFilter(ctx, varName, preWhereClause)
	}
	for _, hit := range nodeScores {
		if hasMatchProps && !e.nodeMatchesProps(hit.node, matchProps) {
			continue
		}
		if preWhereClause != "" {
			if preWhereNotNullProp != "" {
				if preWhereNotNullProp == vectorProp {
					// The vector index only returns nodes that have an indexed
					// value for vectorProp, so this predicate does not require
					// materializing the vector property itself.
				} else if val, exists := hit.node.Properties[preWhereNotNullProp]; !exists || val == nil {
					continue
				}
			} else if !preWhereFilter(hit.node) {
				continue
			}
		}
		if scoreOp != "" && !compareScore(hit.score, scoreOp, scoreCmp) {
			continue
		}
		nodeCtx[varName] = hit.node
		row := make([]interface{}, len(returnItems))
		for i, item := range returnItems {
			if scoreExprIsAlias[i] {
				row[i] = hit.score
				continue
			}
			row[i] = e.evaluateExpressionWithContext(ctx, item.expr, nodeCtx, nil)
		}
		rows = append(rows, row)
		if len(rows) >= limit {
			break
		}
	}

	e.markCosineVectorIndexFastPathUsed()
	return &ExecuteResult{Columns: columns, Rows: rows, Stats: &QueryStats{}}, true
}

func (e *StorageExecutor) fetchCosineNodeScoresNoIndexExact(ctx context.Context, label string, property string, limit int, queryExpr string, orderDesc bool) ([]vectorNodeScore, bool) {
	queryVector, ok := e.resolveCosineQueryVector(ctx, queryExpr)
	if !ok || len(queryVector) == 0 {
		return nil, false
	}
	return e.fetchCosineNodeScoresExact(ctx, label, property, "cosine", limit, queryVector, orderDesc, len(queryVector))
}

func (e *StorageExecutor) fetchCosineNodeScoresNoIndexExactFiltered(ctx context.Context, label string, property string, limit int, queryExpr string, orderDesc bool, projectedProps []string, filter func(*storage.Node) bool) ([]vectorNodeScore, bool) {
	queryVector, ok := e.resolveCosineQueryVector(ctx, queryExpr)
	if !ok || len(queryVector) == 0 {
		return nil, false
	}
	if reader, ok := e.storage.(storage.ProjectedLabelNodeReader); ok {
		return e.fetchCosineNodeScoresProjectedLabel(ctx, reader, label, property, limit, queryVector, orderDesc, projectedProps, filter)
	}
	return e.fetchCosineNodeScoresExactFiltered(ctx, label, property, queryVector, orderDesc, filter)
}

func (e *StorageExecutor) fetchCosineNodeScoresProjectedLabel(ctx context.Context, reader storage.ProjectedLabelNodeReader, label string, property string, limit int, queryVector []float32, orderDesc bool, projectedProps []string, filter func(*storage.Node) bool) ([]vectorNodeScore, bool) {
	if limit <= 0 {
		return []vectorNodeScore{}, true
	}
	candidates := vectorNodeScoreHeap{orderDesc: orderDesc}
	heap.Init(&candidates)
	err := reader.StreamNodesByLabelProjected(ctx, label, projectedProps, func(node *storage.Node) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if !filter(node) {
			return nil
		}
		score, ok := scoreNodeVectorForFastPath(node, property, "cosine", queryVector)
		if !ok {
			return nil
		}
		heap.Push(&candidates, vectorNodeScore{node: node, score: score})
		if candidates.Len() > limit {
			heap.Pop(&candidates)
		}
		return nil
	})
	if err != nil {
		return nil, false
	}
	out := candidates.scores
	sort.Slice(out, func(i, j int) bool { return vectorNodeScoreBetter(out[i], out[j], orderDesc) })
	return out, true
}

// tryFastPathMatchRelationshipVectorCosine handles relationship direct-return shape:
//
//	MATCH ()-[e:TYPE]->()
//	RETURN ..., vector.similarity.cosine(e.<prop>, <query>) AS <scoreAlias>, ...
//	ORDER BY <scoreAlias> DESC|ASC
//	LIMIT <k>
func (e *StorageExecutor) tryFastPathMatchRelationshipVectorCosine(ctx context.Context, cypher string, upperQuery string) (*ExecuteResult, bool) {
	trimmed := strings.TrimSpace(cypher)
	if !strings.HasPrefix(strings.TrimSpace(upperQuery), "MATCH") {
		return nil, false
	}
	for _, kw := range []string{
		"SKIP", "WITH", "UNWIND", "OPTIONAL MATCH", "CALL",
		"CREATE", "MERGE", "DELETE", "DETACH DELETE", "SET", "REMOVE", "UNION",
	} {
		if findKeywordIndex(ctx, trimmed, kw) > 0 {
			return nil, false
		}
	}

	returnIdx := findKeywordIndex(ctx, trimmed, "RETURN")
	orderIdx := findKeywordIndex(ctx, trimmed, "ORDER BY")
	limitIdx := findKeywordIndex(ctx, trimmed, "LIMIT")
	if returnIdx <= 0 || orderIdx <= returnIdx || limitIdx <= orderIdx {
		return nil, false
	}

	matchSegment := strings.TrimSpace(trimmed[len("MATCH"):returnIdx])
	preWhereClause := ""
	if preWhereIdx := findKeywordIndex(ctx, matchSegment, "WHERE"); preWhereIdx > 0 {
		preWhereClause = strings.TrimSpace(matchSegment[preWhereIdx+len("WHERE"):])
		matchSegment = strings.TrimSpace(matchSegment[:preWhereIdx])
		if preWhereClause == "" {
			return nil, false
		}
	}

	pattern, ok := e.parseSimpleMatchRelationshipPattern(matchSegment)
	if !ok || strings.TrimSpace(pattern.relVar) == "" || strings.TrimSpace(pattern.relType) == "" {
		return nil, false
	}

	returnPart := strings.TrimSpace(trimmed[returnIdx+len("RETURN") : orderIdx])
	returnItems := e.parseReturnItems(ctx, returnPart)
	if len(returnItems) == 0 {
		return nil, false
	}

	cosineIdx, vectorProp, queryExpr, scoreRef, ok := parseCosineReturnShape(returnItems, pattern.relVar)
	if !ok {
		return nil, false
	}

	orderPart := strings.TrimSpace(trimmed[orderIdx+len("ORDER BY") : limitIdx])
	orderDesc, ok := parseOrderByScoreDirection(orderPart, scoreRef)
	if !ok {
		return nil, false
	}

	limitPart := strings.TrimSpace(trimmed[limitIdx+len("LIMIT"):])
	limit, ok := parseFastPathLimit(ctx, limitPart)
	if !ok || limit < 0 {
		return nil, false
	}

	columns := make([]string, len(returnItems))
	for i, item := range returnItems {
		columns[i] = item.column()
	}
	if limit == 0 {
		e.markCosineVectorIndexFastPathUsed()
		return &ExecuteResult{Columns: columns, Rows: [][]interface{}{}, Stats: &QueryStats{}}, true
	}

	indexName, hasIndex := findCosineVectorIndexName(ctx, e.storage.GetSchema(), pattern.relType, vectorProp, storage.ConstraintEntityRelationship, e.vectorIndexCanPlanRead)
	if !hasIndex {
		return nil, false
	}

	candidateLimit := chooseVectorCandidateLimit(limit, preWhereClause != "")
	edgeScores, ok, hitErr := e.fetchCosineRelationshipScores(ctx, indexName, candidateLimit, queryExpr, orderDesc)
	if hitErr != nil {
		recordExpressionFailure(ctx, hitErr)
		return nil, true
	}
	if !ok {
		return nil, false
	}

	rows := make([][]interface{}, 0, util.SafePreallocCap(len(edgeScores)))
	nodeCtx := make(map[string]*storage.Node, 2)
	edgeCtx := make(map[string]*storage.Edge, 1)
	for _, hit := range edgeScores {
		matched, err := e.buildCosineHitContext(ctx, pattern, hit, nodeCtx, edgeCtx)
		if err != nil {
			recordExpressionFailure(ctx, err)
			return nil, true
		}
		if !matched {
			continue
		}
		if preWhereClause != "" && !evaluateExpressionBoolWithContext(e, ctx, preWhereClause, nodeCtx, edgeCtx) {
			continue
		}

		row := make([]interface{}, len(returnItems))
		for i, item := range returnItems {
			if i == cosineIdx {
				row[i] = hit.score
				continue
			}
			row[i] = e.evaluateExpressionWithContext(ctx, item.expr, nodeCtx, edgeCtx)
		}
		rows = append(rows, row)
		if len(rows) >= limit {
			break
		}
	}

	e.markCosineVectorIndexFastPathUsed()
	return &ExecuteResult{Columns: columns, Rows: rows, Stats: &QueryStats{}}, true
}

// tryFastPathMatchWithRelationshipVectorCosineProjection handles Graphiti relationship shape:
//
//	MATCH (n)-[e:TYPE]->(m) [WHERE ...]
//	WITH [DISTINCT] e[, n, m], vector.similarity.cosine(e.<prop>, <query>) AS <scoreAlias>
//	[WHERE <scoreAlias> <op> <number|$param>]
//	RETURN ...
//	ORDER BY <scoreAlias> DESC|ASC
//	LIMIT <k>
func (e *StorageExecutor) tryFastPathMatchWithRelationshipVectorCosineProjection(ctx context.Context, cypher string, upperQuery string) (*ExecuteResult, bool) {
	trimmed := strings.TrimSpace(cypher)
	if !strings.HasPrefix(strings.TrimSpace(upperQuery), "MATCH") {
		return nil, false
	}
	for _, kw := range []string{
		"SKIP", "UNWIND", "OPTIONAL MATCH", "CALL",
		"CREATE", "MERGE", "DELETE", "DETACH DELETE", "SET", "REMOVE", "UNION",
	} {
		if findKeywordIndex(ctx, trimmed, kw) > 0 {
			return nil, false
		}
	}

	withIdx := findKeywordIndex(ctx, trimmed, "WITH")
	returnIdx := findKeywordIndex(ctx, trimmed, "RETURN")
	orderIdx := findKeywordIndex(ctx, trimmed, "ORDER BY")
	limitIdx := findKeywordIndex(ctx, trimmed, "LIMIT")
	if withIdx <= 0 || returnIdx <= withIdx || orderIdx <= returnIdx || limitIdx <= orderIdx {
		return nil, false
	}

	preWithSegment := strings.TrimSpace(trimmed[len("MATCH"):withIdx])
	preWhereClause := ""
	if preWhereIdx := findKeywordIndex(ctx, preWithSegment, "WHERE"); preWhereIdx > 0 {
		preWhereClause = strings.TrimSpace(preWithSegment[preWhereIdx+len("WHERE"):])
		preWithSegment = strings.TrimSpace(preWithSegment[:preWhereIdx])
		if preWhereClause == "" {
			return nil, false
		}
	}

	pattern, ok := e.parseSimpleMatchRelationshipPattern(preWithSegment)
	if !ok || strings.TrimSpace(pattern.relVar) == "" || strings.TrimSpace(pattern.relType) == "" {
		return nil, false
	}

	withToReturn := strings.TrimSpace(trimmed[withIdx+len("WITH") : returnIdx])
	postWhereClause := ""
	withProjectionRaw := withToReturn
	if postWhereIdx := findKeywordIndex(ctx, withToReturn, "WHERE"); postWhereIdx > 0 {
		postWhereClause = strings.TrimSpace(withToReturn[postWhereIdx+len("WHERE"):])
		withProjectionRaw = strings.TrimSpace(withToReturn[:postWhereIdx])
		if postWhereClause == "" {
			return nil, false
		}
	}

	withProjection, _ := cutDistinct(withProjectionRaw)
	withItems := e.parseReturnItems(ctx, withProjection)
	if len(withItems) < 2 || !withProjectionContainsVariable(withItems, pattern.relVar) {
		return nil, false
	}

	_, vectorProp, queryExpr, scoreRef, ok := parseCosineReturnShape(withItems, pattern.relVar)
	if !ok || scoreRef == "" {
		return nil, false
	}

	scoreOp := ""
	scoreCmp := float64(0)
	if postWhereClause != "" {
		op, cmp, ok := e.parseScoreComparisonPredicate(ctx, postWhereClause, scoreRef)
		if !ok {
			return nil, false
		}
		scoreOp = op
		scoreCmp = cmp
	}

	returnPart := strings.TrimSpace(trimmed[returnIdx+len("RETURN") : orderIdx])
	returnItems := e.parseReturnItems(ctx, returnPart)
	if len(returnItems) == 0 {
		return nil, false
	}

	orderPart := strings.TrimSpace(trimmed[orderIdx+len("ORDER BY") : limitIdx])
	orderDesc, ok := parseOrderByScoreDirection(orderPart, scoreRef)
	if !ok {
		return nil, false
	}

	limitPart := strings.TrimSpace(trimmed[limitIdx+len("LIMIT"):])
	limit, ok := parseFastPathLimit(ctx, limitPart)
	if !ok || limit < 0 {
		return nil, false
	}

	columns := make([]string, len(returnItems))
	for i, item := range returnItems {
		columns[i] = item.column()
	}
	if limit == 0 {
		e.markCosineVectorIndexFastPathUsed()
		return &ExecuteResult{Columns: columns, Rows: [][]interface{}{}, Stats: &QueryStats{}}, true
	}

	indexName, hasIndex := findCosineVectorIndexName(ctx, e.storage.GetSchema(), pattern.relType, vectorProp, storage.ConstraintEntityRelationship, e.vectorIndexCanPlanRead)
	if !hasIndex {
		return nil, false
	}

	candidateLimit := chooseVectorCandidateLimit(limit, preWhereClause != "" || scorePredicateRejectsLeadingResults(orderDesc, scoreOp))
	edgeScores, ok, hitErr := e.fetchCosineRelationshipScores(ctx, indexName, candidateLimit, queryExpr, orderDesc)
	if hitErr != nil {
		recordExpressionFailure(ctx, hitErr)
		return nil, true
	}
	if !ok {
		return nil, false
	}

	rows := make([][]interface{}, 0, util.SafePreallocCap(len(edgeScores)))
	nodeCtx := make(map[string]*storage.Node, 2)
	edgeCtx := make(map[string]*storage.Edge, 1)
	scoreExprIsAlias := make([]bool, len(returnItems))
	for i := range returnItems {
		scoreExprIsAlias[i] = strings.EqualFold(strings.TrimSpace(returnItems[i].expr), scoreRef)
	}
	for _, hit := range edgeScores {
		matched, err := e.buildCosineHitContext(ctx, pattern, hit, nodeCtx, edgeCtx)
		if err != nil {
			recordExpressionFailure(ctx, err)
			return nil, true
		}
		if !matched {
			continue
		}
		if preWhereClause != "" && !evaluateExpressionBoolWithContext(e, ctx, preWhereClause, nodeCtx, edgeCtx) {
			continue
		}
		if scoreOp != "" && !compareScore(hit.score, scoreOp, scoreCmp) {
			continue
		}

		row := make([]interface{}, len(returnItems))
		for i, item := range returnItems {
			if scoreExprIsAlias[i] {
				row[i] = hit.score
				continue
			}
			row[i] = e.evaluateExpressionWithContext(ctx, item.expr, nodeCtx, edgeCtx)
		}
		rows = append(rows, row)
		if len(rows) >= limit {
			break
		}
	}

	e.markCosineVectorIndexFastPathUsed()
	return &ExecuteResult{Columns: columns, Rows: rows, Stats: &QueryStats{}}, true
}

type vectorNodeScore struct {
	node  *storage.Node
	score float64
}

type vectorNodeScoreHeap struct {
	scores    []vectorNodeScore
	orderDesc bool
}

func (h vectorNodeScoreHeap) Len() int { return len(h.scores) }

func (h vectorNodeScoreHeap) Less(i, j int) bool {
	return vectorNodeScoreBetter(h.scores[j], h.scores[i], h.orderDesc)
}

func (h vectorNodeScoreHeap) Swap(i, j int) { h.scores[i], h.scores[j] = h.scores[j], h.scores[i] }

func (h *vectorNodeScoreHeap) Push(value any) {
	h.scores = append(h.scores, value.(vectorNodeScore))
}

func (h *vectorNodeScoreHeap) Pop() any {
	last := len(h.scores) - 1
	value := h.scores[last]
	h.scores = h.scores[:last]
	return value
}

func vectorNodeScoreBetter(left, right vectorNodeScore, orderDesc bool) bool {
	return vectorScoreBetter(left.score, string(left.node.ID), right.score, string(right.node.ID), orderDesc)
}

// vectorScoreBetter is the order of the hits of every vector search (search.HitBefore), or
// with the lower score first; equal scores come in the order of their IDs in both.
func vectorScoreBetter(score float64, id string, otherScore float64, otherID string, orderDesc bool) bool {
	if !orderDesc {
		score, otherScore = -score, -otherScore
	}
	return search.HitBefore(score, id, otherScore, otherID)
}

type vectorEdgeScore struct {
	edgeID storage.EdgeID
	edge   *storage.Edge
	score  float64
}

// fetchCosineNodeScores is the best nodes of a vector index. It returns false when
// it does not apply and the statement takes another way, and an error when a node
// the index found cannot be read: no other way may answer then.
func (e *StorageExecutor) fetchCosineNodeScores(ctx context.Context, indexName string, limit int, queryExpr string, orderDesc bool, projectedProps []string) ([]vectorNodeScore, bool, error) {
	queryVector, ok := e.resolveCosineQueryVector(ctx, queryExpr)
	if !ok || len(queryVector) == 0 {
		return nil, false, nil
	}
	exact := func(label, property, similarity string, dims int) ([]vectorNodeScore, bool, error) {
		scores, ok := e.fetchCosineNodeScoresExact(ctx, label, property, similarity, limit, queryVector, orderDesc, dims)
		return scores, ok, nil
	}

	var targetLabel, targetProperty string
	similarityFunc := "cosine"
	wantDims := len(queryVector)
	if schema := e.storage.GetSchema(); schema != nil {
		if vectorIdx, exists := schema.GetVectorIndex(indexName); exists {
			targetLabel = vectorIdx.Label
			targetProperty = vectorIdx.Property
			similarityFunc = vectorIdx.SimilarityFunc
		}
	}
	if !orderDesc {
		return exact(targetLabel, targetProperty, similarityFunc, wantDims)
	}
	svc := e.search()
	if svc != nil && !svc.VectorEnabled() {
		return []vectorNodeScore{}, true, nil
	}
	if served, _ := e.vectorIndexServiceAnswers(ctx, svc, indexName, search.VectorIndexTarget{Label: targetLabel, Property: targetProperty}, wantDims, vectorReadPassive); !served {
		return exact(targetLabel, targetProperty, similarityFunc, wantDims)
	}
	if !svc.VectorEnabled() {
		return []vectorNodeScore{}, true, nil
	}
	hits, err := svc.VectorQueryNodes(ctx, queryVector, search.VectorQuerySpec{
		IndexName:  indexName,
		Label:      targetLabel,
		Property:   targetProperty,
		Similarity: similarityFunc,
		Limit:      limit,
	})
	if search.IsHitReadError(err) {
		return nil, false, err
	}
	if err != nil {
		return nil, false, nil
	}

	_, canProject := e.storage.(storage.ProjectedNodeReader)
	project := projectedProps != nil && canProject
	// Projected transaction reads can retain chunk vectors even when the
	// indexed property was omitted. Keep the index score in that case: a
	// missing property in a projection cannot establish vector precedence.
	rescore := !project || targetProperty == "" || slices.Contains(projectedProps, targetProperty)
	nodes, err := e.readScoredHitNodes(ctx, vectorHitIDs(hits), projectedProps, project, targetProperty != "")
	if err != nil {
		return nil, false, err
	}
	out := make([]vectorNodeScore, 0, len(hits))
	for index, hit := range hits {
		node := nodes[index]
		if node == nil {
			continue
		}
		// The index's score is on Neo4j's scale; the node's own vector gives
		// the exact value vector.similarity.* returns for it.
		score := hit.Score
		if rescore {
			if exact, ok := scoreNodeVectorForFastPath(node, targetProperty, similarityFunc, queryVector); ok {
				score = exact
			}
		}
		out = append(out, vectorNodeScore{node: node, score: score})
	}
	return out, true, nil
}

// readScoredHitNodes reads the nodes of the hits ids, in their order: only properties when
// project is set, else whole and with their vectors. One that is gone or hidden is
// nil. selectable is whether the vector scored is among what a selection returns.
func (e *StorageExecutor) readScoredHitNodes(ctx context.Context, ids []storage.NodeID, properties []string, project, selectable bool) ([]*storage.Node, error) {
	if !project {
		return e.readHitImages(ctx, ids)
	}
	if selectable {
		if nodes, answered, err := search.ReadHitNodes(ctx, e.storage, ids, search.HitNodeProperties, properties); answered || err != nil {
			return nodes, err
		}
	}
	// The vector may be a managed one that is stored inside the node: only a read of
	// one node by itself keeps it.
	reader := e.storage.(storage.ProjectedNodeReader)
	return search.ReadHitsSingly(ctx, ids, func(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
		return reader.GetNodeProjected(ctx, id, properties)
	})
}

func nodeProjectionPropertiesForVectorFastPath(ctx context.Context, varName string, vectorProp string, returnItems []returnItem, scoreExprIsAlias []bool, preWhereClause string, preWhereNotNullProp string, matchProps map[string]interface{}) ([]string, bool) {
	props := make(map[string]struct{}, util.SafePreallocSum(len(matchProps), len(returnItems)))
	for prop := range matchProps {
		props[prop] = struct{}{}
	}
	if preWhereNotNullProp != "" {
		if preWhereNotNullProp != vectorProp {
			props[preWhereNotNullProp] = struct{}{}
		}
	} else if preWhereClause != "" {
		if !collectNodePropertyRefsForProjection(ctx, varName, preWhereClause, props) {
			return nil, false
		}
	}
	for i, item := range returnItems {
		if i < len(scoreExprIsAlias) && scoreExprIsAlias[i] {
			continue
		}
		if !collectNodePropertyRefsForProjection(ctx, varName, item.expr, props) {
			return nil, false
		}
	}

	out := make([]string, 0, len(props))
	for prop := range props {
		out = append(out, prop)
	}
	sort.Strings(out)
	return out, true
}

func appendProjectedProperty(properties []string, property string) []string {
	if property == "" {
		return properties
	}
	for _, existing := range properties {
		if existing == property {
			return properties
		}
	}
	properties = append(properties, property)
	sort.Strings(properties)
	return properties
}

func collectNodePropertyRefsForProjection(ctx context.Context, varName string, expr string, props map[string]struct{}) bool {
	if strings.TrimSpace(expr) == "*" {
		return false
	}
	// Use MATCH's read proof for nested expressions too. Passing a node
	// through a map or function can require its entire property map.
	properties := pipelineNodePredicateProperties(ctx, varName, expr, nil)
	if properties == nil {
		return false
	}
	for _, property := range properties {
		props[property] = struct{}{}
	}
	return true
}

// vectorQueryRead is how a query bound to a schema vector index reads the
// wired search service. Both are deliberate contracts and stay distinct:
//   - vectorReadWarm: the vector query procedures warm a lazy service and
//     read it once it is ready.
//   - vectorReadPassive: a scalar vector.similarity read in MATCH never warms
//     the service. Unbound reads can use vectors it already holds before
//     full readiness; schema-bound reads use storage until startup completes.
type vectorQueryRead uint8

const (
	vectorReadWarm vectorQueryRead = iota
	vectorReadPassive
)

// vectorQueryReads is every read of the service by a query bound to a schema
// vector index. The publication populates the service for each of them
// (populateVectorIndexPublication).
var vectorQueryReads = [...]vectorQueryRead{vectorReadWarm, vectorReadPassive}

// vectorIndexServiceAnswers is the one decision of whether the wired search
// service answers a query bound to the vector index named index, reading
// target with vectors of dims dimensions, or storage does. Every
// schema-bound vector query asks it: the publication, the node and
// relationship query procedures, and the node and relationship MATCH
// paths. Storage answers through the exact fallbacks, which read a node's
// vector by search.VectorSourcePrecedence as the service does.
//   - The index must be ONLINE: its population state, which the search
//     service owns. The publication, which establishes
//     that state, passes no index.
//   - The service must hold vectors of the requested dimensions; relationship
//     reads also require entries of the requested type and property.
//   - For nodes, the service must have the index's dimensions and be ready:
//     a warm read warms it first; a passive read also accepts the
//     property's vectors the service already holds when no schema index is bound.
//   - A schema-bound read requires the service ready, so a pre-existing
//     schema cannot expose a partial startup population; storage answers
//     until startup succeeds.
func (e *StorageExecutor) vectorIndexServiceAnswers(ctx context.Context, svc *search.Service, index string, target search.VectorIndexTarget, dims int, read vectorQueryRead) (bool, error) {
	if svc == nil {
		return false, nil
	}
	if err := vectorQueryBuildGate(svc, read); err != nil {
		return false, err
	}
	if index != "" {
		// Gate the service this caller resolved, not a second resolver result.
		state, _ := readVectorIndexState(ctx, svc, index)
		if state == search.VectorIndexPopulating && read == vectorReadWarm && svc.VectorIndexDimensions() == dims && readVectorIndexPopulation(ctx, svc, index) == nil {
			// An existing index can await this service's lazy startup rather
			// than its own population. Warm that source before rejecting it;
			// never start a global build for an index still being populated.
			if err := svc.EnsureWarm(ctx); err != nil {
				return false, err
			}
			state, _ = readVectorIndexState(ctx, svc, index)
		}
		if state != search.VectorIndexOnline {
			return false, nil
		}
	}
	if svc.VectorIndexDimensions() != dims {
		return false, nil
	}
	// A published schema can outlive a failed startup build. Held entries
	// alone are not a complete population of that existing index. Warm
	// readers may finish startup; otherwise its queries read storage until
	// the service is ready. Publication passes no index and still accounts
	// for every passive reader while establishing the new population.
	ready := svc.IsReady()
	if !ready && read == vectorReadWarm && (!target.Relationship || index != "") {
		if err := svc.EnsureWarm(ctx); err != nil {
			return false, err
		}
		ready = svc.IsReady()
	}
	if index != "" && !ready {
		return false, nil
	}
	if target.Relationship {
		return target.Property != "" && svc.HasRelationshipVectorEntries(target.Label, target.Property), nil
	}
	if read == vectorReadPassive {
		return ready || (target.Property != "" && svc.CountPropertyVectorEntries(target.Property) > 0), nil
	}
	return ready, nil
}

// A warm procedure read must refuse an incomplete service before any fallback
// population scan. Passive scalar MATCH reads keep their snapshot fallback.
func vectorQueryBuildGate(svc *search.Service, read vectorQueryRead) error {
	if svc != nil && read == vectorReadWarm && svc.BuildInProgress() {
		return localizedError(localization.SearchIndexBuilding(), search.ErrSearchIndexBuilding)
	}
	return nil
}

func (e *StorageExecutor) fetchCosineNodeScoresExact(ctx context.Context, label string, property string, similarity string, limit int, queryVector []float32, orderDesc bool, wantDims int) ([]vectorNodeScore, bool) {
	if limit <= 0 {
		return []vectorNodeScore{}, true
	}
	if wantDims > 0 && len(queryVector) != wantDims {
		return []vectorNodeScore{}, true
	}
	var nodes []*storage.Node
	var err error
	if label == "" {
		nodes, err = e.storage.AllNodes(ctx)
	} else {
		nodes, err = e.storage.GetNodesByLabel(ctx, label)
	}
	if err != nil {
		return nil, false
	}
	kind, detail := queryprofile.KindAllNodesScan, ""
	if label != "" {
		kind, detail = queryprofile.KindNodeByLabelScan, label
	}
	queryprofile.EntityPopulation(ctx, kind, detail, nodes)
	out := make([]vectorNodeScore, 0, util.SafePreallocCap(len(nodes)))
	for _, node := range nodes {
		select {
		case <-ctx.Done():
			return nil, false
		default:
		}
		score, ok := scoreNodeVectorForFastPath(node, property, similarity, queryVector)
		if !ok {
			continue
		}
		out = append(out, vectorNodeScore{node: node, score: score})
	}
	sort.Slice(out, func(i, j int) bool { return vectorNodeScoreBetter(out[i], out[j], orderDesc) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, true
}

func (e *StorageExecutor) fetchCosineNodeScoresExactFiltered(ctx context.Context, label string, property string, queryVector []float32, orderDesc bool, filter func(*storage.Node) bool) ([]vectorNodeScore, bool) {
	var nodes []*storage.Node
	var err error
	if label == "" {
		nodes, err = e.storage.AllNodes(ctx)
	} else {
		nodes, err = e.storage.GetNodesByLabel(ctx, label)
	}
	if err != nil {
		return nil, false
	}
	out := make([]vectorNodeScore, 0, util.SafePreallocCap(len(nodes)))
	for _, node := range nodes {
		select {
		case <-ctx.Done():
			return nil, false
		default:
		}
		if !filter(node) {
			continue
		}
		score, ok := scoreNodeVectorForFastPath(node, property, "cosine", queryVector)
		if !ok {
			continue
		}
		out = append(out, vectorNodeScore{node: node, score: score})
	}
	sort.Slice(out, func(i, j int) bool { return vectorNodeScoreBetter(out[i], out[j], orderDesc) })
	return out, true
}

func scoreNodeVectorForFastPath(node *storage.Node, property string, similarity string, queryVector []float32) (float64, bool) {
	if node == nil {
		return 0, false
	}
	vectorName := property
	if vectorName == "" {
		vectorName = "default"
	}

	// The vector that represents the node is the search service's decision
	// (search.VectorSourcePrecedence), read here from the stored node.
	bestScore := -2.0
	for _, source := range search.VectorSourcePrecedence(property) {
		switch source {
		case search.VectorSourceNamed:
			if embedding, ok := node.NamedEmbeddings[vectorName]; ok {
				if score, ok := scoreVectorForFastPath(queryVector, embedding, similarity); ok {
					bestScore = score
				}
			}
		case search.VectorSourceAnyNamed:
			for _, embedding := range node.NamedEmbeddings {
				if score, ok := scoreVectorForFastPath(queryVector, embedding, similarity); ok && score > bestScore {
					bestScore = score
				}
			}
		case search.VectorSourceProperty:
			if score, ok := scoreVectorForFastPath(queryVector, toFloat32Slice(node.Properties[property]), similarity); ok {
				bestScore = score
			}
		case search.VectorSourceChunks:
			for _, embedding := range node.ChunkEmbeddings {
				if score, ok := scoreVectorForFastPath(queryVector, embedding, similarity); ok && score > bestScore {
					bestScore = score
				}
			}
		}
		if bestScore >= -1.0 {
			break
		}
	}
	if bestScore < -1.0 {
		return 0, false
	}
	return bestScore, true
}

// scoreVectorForFastPath is embedding's score against queryVector, as
// vector.similarity.cosine / .euclidean compute it (Neo4j's scale, #907) or
// the dot product for NornicDB's dot similarity; ok is false for a vector of
// another length or one that isn't valid for the similarity.
func scoreVectorForFastPath(queryVector []float32, embedding []float32, similarity string) (float64, bool) {
	if len(embedding) == 0 || len(embedding) != len(queryVector) {
		return 0, false
	}
	switch lowerASCII(strings.TrimSpace(similarity)) {
	case "euclidean":
		return vector.Neo4jEuclideanSimilarity(queryVector, embedding)
	case "dot":
		return vector.DotProduct(queryVector, embedding), true
	default:
		return vector.Neo4jCosineSimilarity(queryVector, embedding)
	}
}

// fetchCosineRelationshipScores is fetchCosineNodeScores for relationships.
func (e *StorageExecutor) fetchCosineRelationshipScores(ctx context.Context, indexName string, limit int, queryExpr string, orderDesc bool) ([]vectorEdgeScore, bool, error) {
	vec, ok := e.resolveCosineQueryVector(ctx, queryExpr)
	if !ok || len(vec) == 0 {
		return nil, false, nil
	}
	var targetRelType, targetProperty string
	similarityFunc := "cosine"
	if schema := e.storage.GetSchema(); schema != nil {
		if vectorIdx, exists := schema.GetVectorIndex(indexName); exists {
			targetRelType = vectorIdx.Label
			targetProperty = vectorIdx.Property
			similarityFunc = vectorIdx.SimilarityFunc
		}
	}
	svc := e.search()
	served, _ := e.vectorIndexServiceAnswers(ctx, svc, indexName, search.VectorIndexTarget{Label: targetRelType, Property: targetProperty, Relationship: true}, len(vec), vectorReadPassive)
	if orderDesc && served {
		hits, err := svc.VectorQueryRelationships(ctx, vec, search.RelationshipVectorQuerySpec{
			IndexName:  indexName,
			Type:       targetRelType,
			Property:   targetProperty,
			Similarity: similarityFunc,
			Limit:      limit,
		})
		if search.IsHitReadError(err) {
			return nil, false, err
		}
		if err == nil {
			out := make([]vectorEdgeScore, 0, util.SafePreallocCap(len(hits)))
			for _, hit := range hits {
				out = append(out, vectorEdgeScore{edgeID: storage.EdgeID(hit.ID), score: hit.Score})
			}
			return out, true, nil
		}
	}
	edges, err := e.storage.AllEdges(ctx)
	if err != nil {
		return nil, false, nil
	}
	out := make([]vectorEdgeScore, 0, util.SafePreallocCap(len(edges)))
	for _, edge := range edges {
		if targetRelType != "" && edge.Type != targetRelType {
			continue
		}
		if targetProperty == "" {
			continue
		}
		score, ok := scoreVectorForFastPath(vec, toFloat32Slice(edge.Properties[targetProperty]), similarityFunc)
		if !ok {
			continue
		}
		out = append(out, vectorEdgeScore{edge: edge, score: score})
	}
	sort.Slice(out, func(i, j int) bool {
		return vectorScoreBetter(out[i].score, string(out[i].edge.ID), out[j].score, string(out[j].edge.ID), orderDesc)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, true, nil
}

func parseCosineReturnShape(items []returnItem, varName string) (cosineIdx int, vectorProp string, queryExpr string, scoreRef string, ok bool) {
	cosineIdx = -1
	for i, item := range items {
		expr := strings.TrimSpace(item.expr)
		if !matchFuncStartAndSuffix(expr, "vector.similarity.cosine") {
			continue
		}
		inner := extractFuncArgs(expr, "vector.similarity.cosine")
		args := splitTopLevelComma(inner)
		if len(args) != 2 {
			return -1, "", "", "", false
		}

		left := strings.TrimSpace(args[0])
		right := strings.TrimSpace(args[1])

		leftVar, leftProp, leftIsVarProp := parseVarPropertyRef(left)
		rightVar, rightProp, rightIsVarProp := parseVarPropertyRef(right)

		var property string
		var query string
		switch {
		case leftIsVarProp && leftVar == varName && !rightIsVarProp:
			property = leftProp
			query = right
		case rightIsVarProp && rightVar == varName && !leftIsVarProp:
			property = rightProp
			query = left
		default:
			return -1, "", "", "", false
		}

		if strings.Contains(query, varName+".") || strings.EqualFold(strings.TrimSpace(query), varName) {
			return -1, "", "", "", false
		}
		if cosineIdx >= 0 {
			// Only one cosine expression is supported by this strict fast path.
			return -1, "", "", "", false
		}

		cosineIdx = i
		vectorProp = property
		queryExpr = query
		scoreRef = item.column()
	}

	if cosineIdx < 0 || strings.TrimSpace(vectorProp) == "" || strings.TrimSpace(queryExpr) == "" {
		return -1, "", "", "", false
	}
	return cosineIdx, vectorProp, queryExpr, scoreRef, true
}

func parseVarPropertyRef(expr string) (string, string, bool) {
	expr = strings.TrimSpace(expr)
	dot := strings.IndexByte(expr, '.')
	if dot <= 0 || dot == len(expr)-1 {
		return "", "", false
	}
	v := strings.TrimSpace(expr[:dot])
	rawProperty := strings.TrimSpace(expr[dot+1:])
	p := normalizePropertyKey(rawProperty)
	delimited := len(rawProperty) >= 2 && isCypherBacktickByte(rawProperty[0]) && isCypherBacktickByte(rawProperty[len(rawProperty)-1])
	if v == "" || p == "" || strings.Contains(v, " ") || (!delimited && (strings.Contains(p, " ") || strings.Contains(p, "."))) {
		return "", "", false
	}
	return v, p, true
}

func parseOrderByScoreDirection(orderPart string, scoreRef string) (bool, bool) {
	terms := splitTopLevelComma(orderPart)
	if len(terms) != 1 {
		return false, false
	}
	fields := strings.Fields(strings.TrimSpace(terms[0]))
	if len(fields) == 0 || len(fields) > 2 {
		return false, false
	}
	if !strings.EqualFold(strings.TrimSpace(fields[0]), strings.TrimSpace(scoreRef)) {
		return false, false
	}
	if len(fields) == 1 {
		return true, true
	}
	if strings.EqualFold(fields[1], "DESC") {
		return true, true
	}
	if strings.EqualFold(fields[1], "ASC") {
		return false, true
	}
	return false, false
}

func parseFastPathLimit(ctx context.Context, limitPart string) (int, bool) {
	fields := strings.Fields(strings.TrimSpace(limitPart))
	if len(fields) == 0 {
		return 0, false
	}
	return resolveIntLiteralOrParam(ctx, fields[0])
}

// findCosineVectorIndexName is the cosine vector index on property of label
// (of the relationship type) that may answer a MATCH: answers, when set, is
// whether an index may answer now (StorageExecutor.vectorIndexOnline). With
// none, the MATCH reads storage.
func findCosineVectorIndexName(ctx context.Context, schema *storage.SchemaManager, label string, property string, entityType storage.ConstraintEntityType, answers func(context.Context, string) bool) (string, bool) {
	if schema == nil {
		return "", false
	}
	if entityType == "" {
		entityType = storage.ConstraintEntityNode
	}
	indexes := readSchemaIndexCatalog(ctx, schema)
	matches := make([]string, 0, 2)
	for _, raw := range indexes {
		idx, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		typ, _ := idx["type"].(string)
		if !strings.EqualFold(strings.TrimSpace(typ), "VECTOR") {
			continue
		}
		idxLabel, _ := idx["label"].(string)
		if strings.TrimSpace(idxLabel) != strings.TrimSpace(label) {
			continue
		}
		idxProp, _ := idx["property"].(string)
		if !strings.EqualFold(strings.TrimSpace(idxProp), strings.TrimSpace(property)) {
			continue
		}
		idxEntityType, _ := idx["entityType"].(string)
		if idxEntityType == "" {
			idxEntityType = string(storage.ConstraintEntityNode)
		}
		if !strings.EqualFold(strings.TrimSpace(idxEntityType), string(entityType)) {
			continue
		}

		similarity := "cosine"
		if simRaw, ok := idx["similarityFunc"].(string); ok && strings.TrimSpace(simRaw) != "" {
			similarity = strings.TrimSpace(simRaw)
		}
		if !strings.EqualFold(similarity, "cosine") {
			continue
		}

		if name, ok := idx["name"].(string); ok && strings.TrimSpace(name) != "" && (answers == nil || answers(ctx, name)) {
			matches = append(matches, name)
		}
	}
	if len(matches) == 0 {
		return "", false
	}
	sort.Strings(matches)
	return matches[0], true
}

func (e *StorageExecutor) buildNegatedCosineQueryExpr(ctx context.Context, queryExpr string) (string, bool) {
	vector, ok := e.resolveCosineQueryVector(ctx, queryExpr)
	if !ok || len(vector) == 0 {
		return "", false
	}
	vector = append([]float32(nil), vector...)
	if len(vector) == 0 {
		return "", false
	}
	for i := range vector {
		vector[i] = -vector[i]
	}
	return formatInlineFloat32Vector(vector), true
}

func (e *StorageExecutor) resolveCosineQueryVector(ctx context.Context, queryExpr string) ([]float32, bool) {
	value, err := e.parseValue(ctx, strings.TrimSpace(queryExpr))
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil, false
	}
	if text, isText := value.(string); isText {
		if strings.TrimSpace(text) == "" || e.queryEmbedderForStatement(ctx) == nil {
			return nil, false
		}
		embedded, err := e.embedVectorQueryText(ctx, text)
		if err != nil {
			return nil, false
		}
		return embedded, len(embedded) > 0
	}
	vector := valueconvert.ToFloat32Slice(value)
	return append([]float32(nil), vector...), len(vector) > 0
}

func formatInlineFloat32Vector(vec []float32) string {
	if len(vec) == 0 {
		return "[]"
	}
	var b strings.Builder
	b.Grow(len(vec) * 8)
	b.WriteByte('[')
	for i, v := range vec {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(v), 'f', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}

func (e *StorageExecutor) parseSimpleMatchRelationshipPattern(pattern string) (parsedSimpleMatchRelationshipPattern, bool) {
	sourceContent, relContent, targetContent, isReverse, remainder, err := e.parseCreateRelPatternWithVars(pattern)
	if err != nil || strings.TrimSpace(remainder) != "" {
		return parsedSimpleMatchRelationshipPattern{}, false
	}
	relVar, relType, relPropsStr, err := parseCreateRelationshipContent(relContent)
	if err != nil || strings.TrimSpace(relPropsStr) != "" || strings.TrimSpace(relType) == "" {
		return parsedSimpleMatchRelationshipPattern{}, false
	}

	leftVar, leftLabels, ok := parseSimpleEndpointRef(sourceContent)
	if !ok {
		return parsedSimpleMatchRelationshipPattern{}, false
	}
	rightVar, rightLabels, ok := parseSimpleEndpointRef(targetContent)
	if !ok {
		return parsedSimpleMatchRelationshipPattern{}, false
	}

	return parsedSimpleMatchRelationshipPattern{
		leftVar:     leftVar,
		leftLabels:  leftLabels,
		rightVar:    rightVar,
		rightLabels: rightLabels,
		relVar:      strings.TrimSpace(relVar),
		relType:     strings.TrimSpace(relType),
		isReverse:   isReverse,
	}, true
}

func parseSimpleEndpointRef(content string) (string, []string, bool) {
	content = strings.TrimSpace(content)
	if content == "" {
		return "", nil, true
	}
	if strings.Contains(content, "{") || strings.Contains(content, "}") || strings.Contains(content, "-") {
		return "", nil, false
	}
	return strictNodeHeadLabels(content)
}

// buildCosineHitContext is buildRelationshipContextInto for a relationship the
// shortcut found, which the index names only by its ID.
func (e *StorageExecutor) buildCosineHitContext(ctx context.Context, pattern parsedSimpleMatchRelationshipPattern, hit vectorEdgeScore, nodeCtx map[string]*storage.Node, edgeCtx map[string]*storage.Edge) (bool, error) {
	edge := hit.edge
	if edge == nil && hit.edgeID != "" {
		var err error
		if edge, err = search.ReadHit(ctx, hit.edgeID, e.storage.GetEdge); err != nil {
			return false, err
		}
	}
	return e.buildRelationshipContextInto(ctx, pattern, edge, nodeCtx, edgeCtx)
}

func (e *StorageExecutor) buildRelationshipContextInto(ctx context.Context, pattern parsedSimpleMatchRelationshipPattern, edge *storage.Edge, nodeCtx map[string]*storage.Node, edgeCtx map[string]*storage.Edge) (bool, error) {
	if edge == nil {
		return false, nil
	}
	for k := range nodeCtx {
		delete(nodeCtx, k)
	}
	for k := range edgeCtx {
		delete(edgeCtx, k)
	}
	startID := storage.EnsureNodeIDDatabasePrefixForEngine(e.storage, edge.StartNode)
	endID := storage.EnsureNodeIDDatabasePrefixForEngine(e.storage, edge.EndNode)

	startNode, err := e.readHitNode(ctx, startID)
	if err != nil || startNode == nil {
		return false, err
	}
	endNode, err := e.readHitNode(ctx, endID)
	if err != nil || endNode == nil {
		return false, err
	}

	var leftNode, rightNode *storage.Node
	if pattern.isReverse {
		leftNode = endNode
		rightNode = startNode
	} else {
		leftNode = startNode
		rightNode = endNode
	}

	if len(pattern.leftLabels) > 0 && !mergeNodeHasLabels(leftNode, pattern.leftLabels) {
		return false, nil
	}
	if len(pattern.rightLabels) > 0 && !mergeNodeHasLabels(rightNode, pattern.rightLabels) {
		return false, nil
	}
	if pattern.leftVar != "" {
		nodeCtx[pattern.leftVar] = leftNode
	}
	if pattern.rightVar != "" {
		nodeCtx[pattern.rightVar] = rightNode
	}
	if pattern.relVar != "" {
		edgeCtx[pattern.relVar] = edge
	}
	return true, nil
}

func evaluateExpressionBoolWithContext(e *StorageExecutor, ctx context.Context, expr string, nodeCtx map[string]*storage.Node, edgeCtx map[string]*storage.Edge) bool {
	raw := e.evaluateExpressionWithContext(ctx, expr, nodeCtx, edgeCtx)
	if b, ok := raw.(bool); ok {
		return b
	}
	if b, ok := toBool(raw); ok {
		return b
	}
	return false
}

func withProjectionContainsVariable(items []returnItem, variable string) bool {
	for _, item := range items {
		if strings.EqualFold(strings.TrimSpace(item.expr), variable) {
			return true
		}
	}
	return false
}

func parseFastPathPropertyNotNullPredicate(whereClause string, variable string) (string, bool) {
	fields := strings.Fields(strings.TrimSpace(whereClause))
	if len(fields) != 4 {
		return "", false
	}
	if !strings.EqualFold(fields[1], "IS") || !strings.EqualFold(fields[2], "NOT") || !strings.EqualFold(fields[3], "NULL") {
		return "", false
	}
	refVar, prop, ok := parseVarPropertyRef(fields[0])
	if !ok || !strings.EqualFold(refVar, variable) {
		return "", false
	}
	return prop, true
}

func (e *StorageExecutor) parseScoreComparisonPredicate(ctx context.Context, whereClause string, scoreAlias string) (string, float64, bool) {
	clause := strings.TrimSpace(whereClause)
	if clause == "" {
		return "", 0, false
	}
	if hasTopLevelLogicalOperator(clause) || topLevelKeywordIndex(ctx, clause, " NOT ") >= 0 {
		return "", 0, false
	}

	op := ""
	opIdx := -1
	for _, candidate := range []string{">=", "<=", ">", "<"} {
		if idx := strings.Index(clause, candidate); idx > 0 {
			op = candidate
			opIdx = idx
			break
		}
	}
	if opIdx <= 0 {
		return "", 0, false
	}

	left := strings.TrimSpace(clause[:opIdx])
	right := strings.TrimSpace(clause[opIdx+len(op):])
	if left == "" || right == "" {
		return "", 0, false
	}

	normalizedOp := op
	cmpExpr := ""
	if strings.EqualFold(left, scoreAlias) {
		cmpExpr = right
	} else if strings.EqualFold(right, scoreAlias) {
		cmpExpr = left
		switch op {
		case ">":
			normalizedOp = "<"
		case ">=":
			normalizedOp = "<="
		case "<":
			normalizedOp = ">"
		case "<=":
			normalizedOp = ">="
		default:
			return "", 0, false
		}
	} else {
		return "", 0, false
	}

	raw, err := e.parseValue(ctx, cmpExpr)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return "", 0, false
	}
	f, ok := toFloat64(raw)
	if !ok {
		return "", 0, false
	}
	return normalizedOp, f, true
}

func compareScore(score float64, op string, target float64) bool {
	switch op {
	case ">":
		return score > target
	case ">=":
		return score >= target
	case "<":
		return score < target
	case "<=":
		return score <= target
	default:
		return false
	}
}

func scorePredicateRejectsLeadingResults(orderDesc bool, op string) bool {
	switch op {
	case "<", "<=":
		return orderDesc
	case ">", ">=":
		return !orderDesc
	default:
		return false
	}
}

func chooseVectorCandidateLimit(limit int, filtered bool) int {
	if limit <= 0 {
		return 0
	}
	if !filtered {
		return limit
	}
	over, ok := util.SafeIntProduct(limit, 20)
	if !ok {
		over = 5000
	}
	if over < 200 {
		over = 200
	}
	if over > 5000 {
		over = 5000
	}
	return over
}
