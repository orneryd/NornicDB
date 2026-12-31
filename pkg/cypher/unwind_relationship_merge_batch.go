package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"sort"
	"strconv"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

type unwindRelationshipMergeBatchPlan struct {
	matches       []matchClauseSpec
	merge         relationshipMergeSpec
	setRelVar     string
	setRowVar     string
	vectorSetters []relationshipVectorSetterSpec
	returns       []rowFieldReturnSpec
}

type relationshipMergeSpec struct {
	startVar     string
	endVar       string
	relVar       string
	relType      string
	rowFieldRefs map[string]string
	literals     map[string]interface{}
	keyProps     []relationshipMergeKeyProp
}

type relationshipMergeKeyProp struct {
	propName   string
	rowField   string
	literal    interface{}
	literalSet bool
}

type relationshipVectorSetterSpec struct {
	relVar   string
	propName string
	rowField string
}

type rowFieldReturnSpec struct {
	rowField string
	alias    string
}

type nodeBatchMatchKey struct {
	label string
	prop  string
}

func (e *StorageExecutor) executeUnwindRelationshipMergeBatch(
	ctx context.Context, unwindVar string, items []interface{}, restQuery string,
) (*ExecuteResult, bool, error) {
	plan, ok, err := parseUnwindRelationshipMergeBatchPlan(ctx, restQuery, unwindVar)
	if err != nil {
		return nil, true, err
	}
	if !ok {
		return nil, false, nil
	}
	rows := make([]map[string]interface{}, 0, len(items))
	for _, item := range items {
		row, ok := toStringAnyMap(item)
		if !ok || !relationshipBatchRowHasRequiredFields(row, plan) {
			return nil, false, nil
		}
		properties, storable := normalizeRelationshipBatchRowProperties(row, plan.vectorSetters)
		if !storable || !relationshipBatchPropertiesPreserveMatch(properties, plan.merge, row) || relationshipBatchEdgeKeyFromRow("", "", plan.merge, row) == "" {
			return nil, false, nil
		}
		rows = append(rows, row)
	}
	prefetched, unique, err := e.prefetchBatchNodes(ctx, rows, plan.matches, false)
	if err != nil {
		return nil, true, err
	}
	if !unique {
		// Not this batch: it needs one node per value. The rows still read
		// the candidates the prefetch verified.
		return e.executeUnwindRowsWithBatchCandidates(ctx, prefetched, unwindVar, items, restQuery)
	}
	ctx = context.WithValue(ctx, pipelinePrefetchedNodeCandidatesKey{}, prefetched)
	result, handled, err := e.executeUnwindRowsPipeline(ctx, unwindVar, items, restQuery)
	if handled && err == nil {
		e.markUnwindRelationshipMergeBatchUsed()
	}
	return result, handled, err
}

func parseUnwindRelationshipMergeBatchPlan(ctx context.Context, restQuery, unwindVar string) (unwindRelationshipMergeBatchPlan, bool, error) {
	plan := unwindRelationshipMergeBatchPlan{}
	trimmed := strings.TrimSpace(restQuery)
	if trimmed == "" || !startsWithKeywordFold(trimmed, "MATCH") {
		return plan, false, ctx.Err()
	}

	returnIdx := findKeywordIndexInContext(ctx, trimmed, "RETURN")
	if returnIdx < 0 {
		return plan, false, ctx.Err()
	}
	returns, ok := parseRelationshipBatchReturn(ctx, strings.TrimSpace(trimmed[returnIdx+len("RETURN"):]), unwindVar)
	if !ok {
		return plan, false, ctx.Err()
	}

	body := strings.TrimSpace(trimmed[:returnIdx])
	withIdx := findKeywordIndexInContext(ctx, body, "WITH")
	if withIdx < 0 {
		return plan, false, ctx.Err()
	}
	vectorSetters, ok := parseRelationshipBatchVectorSetters(ctx, strings.TrimSpace(body[withIdx:]), unwindVar)
	if !ok {
		return plan, false, ctx.Err()
	}
	mutationPart := strings.TrimSpace(body[:withIdx])

	setIdx := findKeywordIndexInContext(ctx, mutationPart, "SET")
	if setIdx < 0 {
		return plan, false, ctx.Err()
	}
	setRelVar, setRowVar, ok := parseRelationshipBatchSetClause(strings.TrimSpace(mutationPart[setIdx+len("SET"):]), unwindVar)
	if !ok {
		return plan, false, ctx.Err()
	}

	preSet := strings.TrimSpace(mutationPart[:setIdx])
	mergeIdx := findKeywordIndexInContext(ctx, preSet, "MERGE")
	if mergeIdx < 0 {
		return plan, false, ctx.Err()
	}
	merge, ok := parseRelationshipBatchMergeClause(strings.TrimSpace(preSet[mergeIdx:]), unwindVar)
	if !ok {
		return plan, false, ctx.Err()
	}

	matchClauses := make([]string, 0, 4)
	parts, err := SplitByMatch(ctx, strings.TrimSpace(preSet[:mergeIdx]))
	if err != nil {
		return unwindRelationshipMergeBatchPlan{}, false, err
	}
	for _, clause := range parts {
		clause = strings.TrimSpace(clause)
		if clause != "" {
			matchClauses = append(matchClauses, "MATCH "+clause)
		}
	}
	if len(matchClauses) == 0 {
		return plan, false, ctx.Err()
	}
	matches := make([]matchClauseSpec, 0, len(matchClauses))
	vars := make(map[string]struct{}, len(matchClauses))
	for _, clause := range matchClauses {
		match, ok := parseSimpleMatchClause(ctx, clause, unwindVar)
		if !ok {
			return plan, false, ctx.Err()
		}
		if _, exists := vars[match.variable]; exists {
			return plan, false, ctx.Err()
		}
		vars[match.variable] = struct{}{}
		matches = append(matches, match)
	}
	if _, ok := vars[merge.startVar]; !ok {
		return plan, false, ctx.Err()
	}
	if _, ok := vars[merge.endVar]; !ok {
		return plan, false, ctx.Err()
	}
	if setRelVar != merge.relVar || setRowVar != unwindVar {
		return plan, false, ctx.Err()
	}
	for _, setter := range vectorSetters {
		if setter.relVar != merge.relVar {
			return plan, false, ctx.Err()
		}
	}

	plan.matches = matches
	plan.merge = merge
	plan.setRelVar = setRelVar
	plan.setRowVar = setRowVar
	plan.vectorSetters = vectorSetters
	plan.returns = returns
	return plan, true, ctx.Err()
}

func parseRelationshipBatchMergeClause(clause, unwindVar string) (relationshipMergeSpec, bool) {
	spec := relationshipMergeSpec{}
	body := strings.TrimSpace(clause)
	if !startsWithKeywordFold(body, "MERGE") {
		return spec, false
	}
	body = pipelineClauseBody(body, "MERGE")
	arrowIdx := strings.Index(body, "]->")
	if arrowIdx < 0 {
		return spec, false
	}
	lBracketIdx := strings.LastIndex(body[:arrowIdx], "-[")
	if lBracketIdx < 0 {
		return spec, false
	}
	startPart := strings.TrimSpace(body[:lBracketIdx])
	if !strings.HasPrefix(startPart, "(") || !strings.HasSuffix(startPart, ")") {
		return spec, false
	}
	startVar := strings.TrimSpace(startPart[1 : len(startPart)-1])
	if !isSimpleIdentifier(startVar) {
		return spec, false
	}

	endPart := strings.TrimSpace(body[arrowIdx+3:])
	if !strings.HasPrefix(endPart, "(") || !strings.HasSuffix(endPart, ")") {
		return spec, false
	}
	endVar := strings.TrimSpace(endPart[1 : len(endPart)-1])
	if !isSimpleIdentifier(endVar) {
		return spec, false
	}

	rel := strings.TrimSpace(body[lBracketIdx+2 : arrowIdx])
	braceIdx := strings.Index(rel, "{")
	closeBrace := strings.LastIndex(rel, "}")
	if braceIdx <= 0 || closeBrace <= braceIdx || strings.TrimSpace(rel[closeBrace+1:]) != "" {
		return spec, false
	}
	head := strings.TrimSpace(rel[:braceIdx])
	propsBody := strings.TrimSpace(rel[braceIdx+1 : closeBrace])
	headParts := strings.SplitN(head, ":", 2)
	if len(headParts) != 2 {
		return spec, false
	}
	relVar := strings.TrimSpace(headParts[0])
	relType := strings.TrimSpace(headParts[1])
	if !isSimpleIdentifier(relVar) || !isSimpleIdentifier(relType) {
		return spec, false
	}
	rowRefs, literals, ok := parsePropsBodyForUnwindFastPath(propsBody, unwindVar)
	if !ok || len(rowRefs)+len(literals) == 0 {
		return spec, false
	}
	spec.startVar = startVar
	spec.endVar = endVar
	spec.relVar = relVar
	spec.relType = relType
	spec.rowFieldRefs = rowRefs
	spec.literals = literals
	spec.keyProps = relationshipMergeKeyProps(rowRefs, literals)
	return spec, true
}

func relationshipMergeKeyProps(rowRefs map[string]string, literals map[string]interface{}) []relationshipMergeKeyProp {
	props := make([]relationshipMergeKeyProp, 0, len(rowRefs)+len(literals))
	for propName, rowField := range rowRefs {
		props = append(props, relationshipMergeKeyProp{propName: propName, rowField: rowField})
	}
	for propName, literal := range literals {
		props = append(props, relationshipMergeKeyProp{propName: propName, literal: literal, literalSet: true})
	}
	sort.Slice(props, func(i, j int) bool { return props[i].propName < props[j].propName })
	return props
}

func parseRelationshipBatchSetClause(clause, unwindVar string) (relVar, rowVar string, ok bool) {
	parts := strings.SplitN(strings.TrimSpace(clause), "=", 2)
	if len(parts) != 2 {
		return "", "", false
	}
	left := strings.TrimSpace(parts[0])
	right := strings.TrimSpace(parts[1])
	if !isSimpleIdentifier(left) || right != unwindVar {
		return "", "", false
	}
	return left, right, true
}

func parseRelationshipBatchVectorSetters(ctx context.Context, clause, unwindVar string) ([]relationshipVectorSetterSpec, bool) {
	trimmed := strings.TrimSpace(clause)
	if !startsWithKeywordFold(trimmed, "WITH") {
		return nil, false
	}
	afterWith := strings.TrimSpace(trimmed[len("WITH"):])
	callIdx := findKeywordIndexInContext(ctx, afterWith, "CALL")
	if callIdx < 0 {
		return nil, false
	}
	withItems := splitTopLevelComma(strings.TrimSpace(afterWith[:callIdx]))
	if len(withItems) < 2 {
		return nil, false
	}
	relVar := strings.TrimSpace(withItems[0])
	rowVar := strings.TrimSpace(withItems[1])
	if !isSimpleIdentifier(relVar) || rowVar != unwindVar {
		return nil, false
	}
	for _, extra := range withItems[2:] {
		if strings.TrimSpace(extra) != "" {
			return nil, false
		}
	}

	callPart := strings.TrimSpace(afterWith[callIdx+len("CALL"):])
	setters := make([]relationshipVectorSetterSpec, 0, 1)
	for callPart != "" {
		if !strings.HasPrefix(lowerASCII(callPart), "db.create.setrelationshipvectorproperty") {
			return nil, false
		}
		openParen := strings.Index(callPart, "(")
		if openParen < 0 {
			return nil, false
		}
		closeParen := findMatchingParenAt(callPart, openParen)
		if closeParen <= openParen {
			return nil, false
		}
		args := splitTopLevelComma(callPart[openParen+1 : closeParen])
		if len(args) != 3 || strings.TrimSpace(args[0]) != relVar {
			return nil, false
		}
		propName := strings.Trim(strings.TrimSpace(args[1]), "'\"")
		rowField, ok := parseRelationshipBatchRowFieldExpr(strings.TrimSpace(args[2]), unwindVar)
		if !isSimpleIdentifier(propName) || !ok {
			return nil, false
		}
		setters = append(setters, relationshipVectorSetterSpec{relVar: relVar, propName: propName, rowField: rowField})
		callPart = strings.TrimSpace(callPart[closeParen+1:])
		if callPart == "" {
			break
		}
		if !startsWithKeywordFold(callPart, "CALL") {
			return nil, false
		}
		callPart = strings.TrimSpace(callPart[len("CALL"):])
	}
	if len(setters) == 0 {
		return nil, false
	}
	return setters, true
}

func parseRelationshipBatchReturn(ctx context.Context, returnPart, unwindVar string) ([]rowFieldReturnSpec, bool) {
	plan := returnProjectionPlanFor(ctx, "RETURN "+returnPart)
	if !plan.valid || plan.star || plan.distinct || plan.hasAggregate || plan.modifiers != "" {
		return nil, false
	}
	returns := make([]rowFieldReturnSpec, 0, len(plan.projections))
	for index, projection := range plan.projections {
		rowField, ok := parseRelationshipBatchRowFieldExpr(projection.expr, unwindVar)
		if !ok || plan.columns[index] == "" {
			return nil, false
		}
		returns = append(returns, rowFieldReturnSpec{rowField: rowField, alias: plan.columns[index]})
	}
	return returns, true
}

func parseRelationshipBatchRowFieldExpr(expr, unwindVar string) (string, bool) {
	dotIdx := strings.Index(expr, ".")
	if dotIdx <= 0 {
		return "", false
	}
	base := strings.TrimSpace(expr[:dotIdx])
	field := strings.TrimSpace(expr[dotIdx+1:])
	if base != unwindVar || !isSimpleIdentifier(field) {
		return "", false
	}
	return field, true
}

func relationshipBatchRowHasRequiredFields(row map[string]interface{}, plan unwindRelationshipMergeBatchPlan) bool {
	for _, match := range plan.matches {
		if match.rowField == "" {
			continue
		}
		if _, ok := row[match.rowField]; !ok {
			return false
		}
	}
	for _, field := range plan.merge.rowFieldRefs {
		if _, ok := row[field]; !ok {
			return false
		}
	}
	for _, setter := range plan.vectorSetters {
		if _, ok := row[setter.rowField]; !ok {
			return false
		}
	}
	for _, ret := range plan.returns {
		if _, ok := row[ret.rowField]; !ok {
			return false
		}
	}
	return true
}

// nodeBatchCandidates is a batch prefetch's answer: for each (label,
// property) key of the batch's MATCH patterns, the nodes that hold each
// looked-up value.
type nodeBatchCandidates map[nodeBatchMatchKey]map[string][]*storage.Node

// prefetchBatchNodes is buildRelationshipBatchNodeMatchIndex as a lookup: the rows
// bind the nodes that they take of it.
func (e *StorageExecutor) prefetchBatchNodes(ctx context.Context, rows []map[string]interface{}, matches []matchClauseSpec, lookupOnly bool) (index nodeBatchCandidates, unique bool, err error) {
	store := e.getStorage(ctx)
	index, err = lookedUp(ctx, store, func(ctx context.Context) (found nodeBatchCandidates, err error) {
		found, unique, err = e.buildRelationshipBatchNodeMatchIndex(ctx, store, rows, matches, lookupOnly)
		return found, err
	}, func(found nodeBatchCandidates, visit func(node *storage.Node)) {
		for _, values := range found {
			for _, nodes := range values {
				eachNode(nodes, visit)
			}
		}
	})
	return index, unique, err
}

// buildRelationshipBatchNodeMatchIndex resolves every distinct lookup value of
// a batch's single-label, single-property MATCH patterns, for the rows to
// read instead of seeking per row. The lookup is the release's: the key's own
// property index is an accelerator, never proof of which nodes hold a value.
// A value it lists for exactly one node is resolved from it; every other
// value (none listed, or several) is resolved by one scan of the label for
// the batch. unique reports whether every value has at most one node, which
// the batch routes need. Unlike the release, the answer keeps every node the
// scan found for a value, so the rows of a batch that is not unique read
// them (executeUnwindRowsWithBatchCandidates) instead of the index again.
func (e *StorageExecutor) buildRelationshipBatchNodeMatchIndex(ctx context.Context, store storage.Engine, rows []map[string]interface{}, matches []matchClauseSpec, lookupOnly bool) (nodeBatchCandidates, bool, error) {
	index := make(nodeBatchCandidates, len(matches))
	schema := store.GetSchema()
	unique := true
	matchGroups := make(map[nodeBatchMatchKey][]matchClauseSpec, len(matches))
	for _, match := range matches {
		key := nodeBatchMatchKey{label: match.label, prop: match.propName}
		matchGroups[key] = append(matchGroups[key], match)
	}
	for key, group := range matchGroups {
		idx := make(map[string][]*storage.Node, len(rows))
		distinct := make(map[string]interface{}, len(rows))
		for _, match := range group {
			for _, row := range rows {
				if value, ok := e.evaluateRelationshipBatchLookupExpr(ctx, match, row); ok {
					distinct[propEqKeyBatch(value)] = value
				}
			}
		}
		var scalarHint *storage.PropertyIndex
		var indexed bool
		if schema != nil {
			var indexErr error
			scalarHint, indexed, indexErr = schema.GetPropertyIndex(ctx, key.label, key.prop)
			if indexErr != nil {
				return nil, false, indexErr
			}
		}
		unresolved := distinct
		if indexed {
			var projection []string
			if lookupOnly {
				projection = []string{key.prop}
			}
			unresolved = make(map[string]interface{})
			// resolved backs the one-node lists of the values the index resolves.
			resolved := make([]*storage.Node, 0, len(distinct))
			keep := func(valueKey string, node *storage.Node) {
				if node == nil {
					unresolved[valueKey] = distinct[valueKey]
					return
				}
				resolved = append(resolved, node)
				idx[valueKey] = resolved[len(resolved)-1 : len(resolved) : len(resolved)]
			}
			resolve := func(valueKey string, ids []storage.NodeID) error {
				matched := 0
				var found *storage.Node
				for _, id := range ids {
					if err := ctx.Err(); err != nil {
						return err
					}
					node, err := e.getQueryNode(ctx, store, id, projection)
					if err == nil && nodeBatchMatchesKey(node, key, valueKey) {
						matched++
						found = node
					}
				}
				if matched != 1 {
					found = nil
				}
				keep(valueKey, found)
				return nil
			}
			// Independent endpoints can share a bounded captured overlay.
			// Point reads own any transaction that cannot use a window.
			type endpoint struct {
				id       storage.NodeID
				valueKey string
			}
			var window [storage.NodeProjectionBatchSize]endpoint
			pending := window[:0]
			wrapper, native := store.(*transactionStorageWrapper)
			batch := native && lookupOnly && len(distinct) >= len(window) &&
				profileRuntimeFromContext(ctx) == nil && e.queryNodeReader(ctx, store) != nil
			if batch {
				var err error
				batch, err = wrapper.tx.ReadBufferedNodeProjection(ctx, nil, projection, nil)
				if err != nil {
					return nil, false, err
				}
			}
			flush := func() error {
				if len(pending) == 0 {
					return nil
				}
				var ids [len(window)]storage.NodeID
				var nodes [len(window)]*storage.Node
				for i, candidate := range pending {
					ids[i] = wrapper.prefixNodeID(candidate.id)
				}
				answered, err := wrapper.tx.ReadBufferedNodeProjection(ctx, ids[:len(pending)], projection, nodes[:len(pending)])
				if err != nil {
					return err
				}
				if !answered {
					batch = false
				}
				for i, candidate := range pending {
					if !answered {
						if err := resolve(candidate.valueKey, []storage.NodeID{candidate.id}); err != nil {
							return err
						}
						continue
					}
					node := nodes[i]
					if !nodeBatchMatchesKey(node, key, candidate.valueKey) {
						node = nil
					}
					keep(candidate.valueKey, wrapper.toUserNode(node))
				}
				pending = window[:0]
				return nil
			}
			read := nodeIndexRead{label: key.label, property: key.prop, scalarHint: scalarHint}
			for valueKey, value := range distinct {
				// A value the index cannot answer joins the one label scan below.
				ids, _, err := readNodeIndex(ctx, store, schema, read, value)
				if err != nil {
					return nil, false, err
				}
				if batch && len(ids) == 1 {
					pending = append(pending, endpoint{ids[0], valueKey})
					if len(pending) == cap(pending) {
						if err := flush(); err != nil {
							return nil, false, err
						}
					}
				} else if err := resolve(valueKey, ids); err != nil {
					return nil, false, err
				}
			}
			if err := flush(); err != nil {
				return nil, false, err
			}
		}
		if len(unresolved) > 0 {
			scanned, err := buildNodeBatchLabelMatchIndex(ctx, store, key, unresolved)
			if err != nil {
				return nil, false, err
			}
			for valueKey, nodes := range scanned {
				if len(nodes) > 1 {
					unique = false
				}
				idx[valueKey] = nodes
			}
		}
		index[key] = idx
	}
	return index, unique, nil
}

// executeUnwindRowsWithBatchCandidates runs a batch statement's rows through
// the row pipeline with the candidates its prefetch resolved
// (buildRelationshipBatchNodeMatchIndex), for a batch a route declined
// because a value has several nodes. The rows read the nodes the label scan
// verified, so a node an index omits is not lost to a second index read.
func (e *StorageExecutor) executeUnwindRowsWithBatchCandidates(ctx context.Context, candidates nodeBatchCandidates, unwindVar string, items []interface{}, restQuery string) (*ExecuteResult, bool, error) {
	return e.executeUnwindRowsPipeline(context.WithValue(ctx, pipelinePrefetchedNodeCandidatesKey{}, candidates), unwindVar, items, restQuery)
}

// buildNodeBatchLabelMatchIndex scans key's label once and returns, for each
// of the wanted values, every node that holds it.
func buildNodeBatchLabelMatchIndex(ctx context.Context, store storage.Engine, key nodeBatchMatchKey, distinct map[string]interface{}) (map[string][]*storage.Node, error) {
	idx := make(map[string][]*storage.Node, len(distinct))
	nodes, err := store.GetNodesByLabel(ctx, key.label)
	if err != nil {
		return nil, localizedError(localization.CypherMergeGetNodesByLabelFailed(key.label, err), err)
	}
	for _, node := range nodes {
		if node == nil || node.Properties == nil {
			continue
		}
		value, ok := node.Properties[key.prop]
		if !ok {
			continue
		}
		valueKey := propEqKeyBatch(value)
		wantedValue, wanted := distinct[valueKey]
		if !wanted || !nodeBatchMatchesValue(node, key, wantedValue) {
			continue
		}
		idx[valueKey] = append(idx[valueKey], node)
	}
	return idx, nil
}

func nodeBatchMatchesValue(node *storage.Node, key nodeBatchMatchKey, value interface{}) bool {
	return nodeBatchMatchesKey(node, key, propEqKeyBatch(value))
}

func nodeBatchMatchesKey(node *storage.Node, key nodeBatchMatchKey, valueKey string) bool {
	if node == nil || node.Properties == nil || !mergeNodeHasLabels(node, []string{key.label}) {
		return false
	}
	nodeValue, ok := node.Properties[key.prop]
	if !ok {
		return false
	}
	return propEqKeyBatch(nodeValue) == valueKey
}

func (e *StorageExecutor) lookupRelationshipBatchMatchedNode(ctx context.Context, index nodeBatchCandidates, match matchClauseSpec, row map[string]interface{}) *storage.Node {
	value, ok := e.evaluateRelationshipBatchLookupExpr(ctx, match, row)
	if !ok {
		return nil
	}
	if nodes := index[nodeBatchMatchKey{label: match.label, prop: match.propName}][propEqKeyBatch(value)]; len(nodes) == 1 {
		return nodes[0]
	}
	return nil
}

func (e *StorageExecutor) evaluateRelationshipBatchLookupExpr(ctx context.Context, match matchClauseSpec, row map[string]interface{}) (interface{}, bool) {
	return e.evaluateBatchLookupExpr(ctx, match, row, row)
}

// normalizeRelationshipBatchRowProperties builds the property map written by
// SET rel = row (plus the vector setters) with the same semantics as every
// other SET route: null values are left out (setPropertyMap). It returns
// false when the row holds a value a property cannot store, so the caller
// falls back to the row-wise executor, which reports the error.
func normalizeRelationshipBatchRowProperties(row map[string]interface{}, vectorSetters []relationshipVectorSetterSpec) (map[string]interface{}, bool) {
	props := make(map[string]interface{}, util.SafePreallocSum(len(row), len(vectorSetters)))
	for key, value := range row {
		stored, _, err := storablePropertyValue(value)
		if err != nil {
			return nil, false
		}
		if stored != nil {
			props[key] = stored
		}
	}
	for _, setter := range vectorSetters {
		if setter.propName == setter.rowField {
			continue
		}
		// The row's values were checked above: a setter writes a copy of its
		// field's stored value.
		if stored, ok := props[setter.rowField]; ok {
			props[setter.propName] = copyStoredPropertyValue(stored)
		}
	}
	return props, true
}

func relationshipBatchMatchProperties(
	merge relationshipMergeSpec,
	row map[string]interface{},
) map[string]interface{} {
	props := make(map[string]interface{}, len(merge.keyProps))
	for _, prop := range merge.keyProps {
		if prop.literalSet {
			props[prop.propName] = normalizePropValue(prop.literal)
			continue
		}
		props[prop.propName] = normalizePropValue(row[prop.rowField])
	}
	return props
}

func relationshipBatchPropertiesPreserveMatch(
	props map[string]interface{},
	merge relationshipMergeSpec,
	row map[string]interface{},
) bool {
	for _, prop := range merge.keyProps {
		want := prop.literal
		if !prop.literalSet {
			want = row[prop.rowField]
		}
		got, ok := props[prop.propName]
		if !ok || !relationshipMergeValuesEqual(got, want) {
			return false
		}
	}
	return true
}

func buildRelationshipBatchReturnRow(row map[string]interface{}, returns []rowFieldReturnSpec) []interface{} {
	out := make([]interface{}, len(returns))
	for i, ret := range returns {
		out[i] = row[ret.rowField]
	}
	return out
}

func lookupRelationshipBatchExistingEdge(
	ctx context.Context,
	store storage.Engine,
	startID storage.NodeID,
	endID storage.NodeID,
	merge relationshipMergeSpec,
	row map[string]interface{},
	edgeKey string,
	existingByKey map[string]*storage.Edge,
	scannedPairs map[string]struct{},
) (*storage.Edge, error) {
	if edge := existingByKey[edgeKey]; edge != nil {
		return edge, nil
	}
	pairKey := string(startID) + "\x00" + string(endID)
	if _, scanned := scannedPairs[pairKey]; scanned {
		return nil, nil
	}
	edges, err := store.ReadAdjacentEdges(ctx, statementAdjacentRead(ctx, storage.AdjacentEdgeRead{Direction: storage.AdjacentBetween, Node: startID, Other: endID}))
	if err != nil {
		return nil, localizedError(localization.CypherMergeGetEdgesBetweenFailed(string(startID), string(endID), err), err)
	}
	for _, edge := range edges {
		if edge == nil || edge.Type != merge.relType || edge.Properties == nil {
			continue
		}
		key, ok := relationshipBatchEdgeKeyFromProperties(startID, endID, merge, edge.Properties)
		if ok {
			existingByKey[key] = edge
		}
	}
	scannedPairs[pairKey] = struct{}{}
	return existingByKey[edgeKey], nil
}

func relationshipBatchEdgeKeyFromRow(startID storage.NodeID, endID storage.NodeID, merge relationshipMergeSpec, row map[string]interface{}) string {
	if key, ok := relationshipBatchScalarEdgeKey(startID, endID, merge.relType, merge.keyProps, func(prop relationshipMergeKeyProp) (interface{}, bool) {
		if prop.literalSet {
			return prop.literal, true
		}
		value, ok := row[prop.rowField]
		return value, ok
	}); ok {
		return key
	}
	return relationshipBatchEdgeKey(startID, endID, merge.relType, buildPropsFromSpec(row, merge.rowFieldRefs, merge.literals))
}

func relationshipBatchEdgeKey(startID storage.NodeID, endID storage.NodeID, relType string, mergeProps map[string]interface{}) string {
	normalized := make(map[string]interface{}, len(mergeProps))
	for key, value := range mergeProps {
		normalized[key] = normalizeRelationshipMergeIdentityValue(value)
	}
	return string(startID) + "\x00" + string(endID) + "\x00" + relType + "\x00" + unwindMergeKey("", normalized)
}

func relationshipBatchEdgeKeyFromProperties(startID storage.NodeID, endID storage.NodeID, merge relationshipMergeSpec, edgeProps map[string]interface{}) (string, bool) {
	if key, ok := relationshipBatchScalarEdgeKey(startID, endID, merge.relType, merge.keyProps, func(prop relationshipMergeKeyProp) (interface{}, bool) {
		value, ok := edgeProps[prop.propName]
		return value, ok
	}); ok {
		return key, true
	}

	keyProps := make(map[string]interface{}, len(merge.keyProps))
	for _, prop := range merge.keyProps {
		value, ok := edgeProps[prop.propName]
		if !ok {
			return "", false
		}
		keyProps[prop.propName] = value
	}
	return relationshipBatchEdgeKey(startID, endID, merge.relType, keyProps), true
}

func relationshipBatchScalarEdgeKey(
	startID storage.NodeID,
	endID storage.NodeID,
	relType string,
	keyProps []relationshipMergeKeyProp,
	valueFor func(relationshipMergeKeyProp) (interface{}, bool),
) (string, bool) {
	if len(keyProps) == 0 {
		return "", false
	}
	var b strings.Builder
	b.Grow(len(startID) + len(endID) + len(relType) + len(keyProps)*32)
	b.WriteString(string(startID))
	b.WriteByte('\x00')
	b.WriteString(string(endID))
	b.WriteByte('\x00')
	b.WriteString(relType)
	b.WriteByte('\x00')
	for _, prop := range keyProps {
		value, ok := valueFor(prop)
		if !ok {
			return "", false
		}
		value = normalizeRelationshipMergeIdentityValue(value)
		b.WriteString(strconv.Itoa(len(prop.propName)))
		b.WriteByte(':')
		b.WriteString(prop.propName)
		b.WriteByte('=')
		if !appendRelationshipBatchScalarKeyValue(&b, value) {
			return "", false
		}
		b.WriteByte(';')
	}
	return b.String(), true
}

func appendRelationshipBatchScalarKeyValue(b *strings.Builder, value interface{}) bool {
	switch v := value.(type) {
	case nil:
		b.WriteString("nil")
	case string:
		b.WriteString("string:")
		b.WriteString(strconv.Itoa(len(v)))
		b.WriteByte(':')
		b.WriteString(v)
	case bool:
		b.WriteString("bool:")
		b.WriteString(strconv.FormatBool(v))
	case int:
		b.WriteString("int:")
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case int8:
		b.WriteString("int8:")
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case int16:
		b.WriteString("int16:")
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case int32:
		b.WriteString("int32:")
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case int64:
		b.WriteString("int64:")
		b.WriteString(strconv.FormatInt(v, 10))
	case uint:
		b.WriteString("uint:")
		b.WriteString(strconv.FormatUint(uint64(v), 10))
	case uint8:
		b.WriteString("uint8:")
		b.WriteString(strconv.FormatUint(uint64(v), 10))
	case uint16:
		b.WriteString("uint16:")
		b.WriteString(strconv.FormatUint(uint64(v), 10))
	case uint32:
		b.WriteString("uint32:")
		b.WriteString(strconv.FormatUint(uint64(v), 10))
	case uint64:
		b.WriteString("uint64:")
		b.WriteString(strconv.FormatUint(v, 10))
	case float32:
		b.WriteString("float32:")
		b.WriteString(strconv.FormatFloat(float64(v), 'g', -1, 32))
	case float64:
		if math.IsNaN(v) {
			b.WriteString("float64:NaN")
			return true
		}
		b.WriteString("float64:")
		b.WriteString(strconv.FormatFloat(v, 'g', -1, 64))
	default:
		return false
	}
	return true
}

func findMatchingParenAt(s string, openIdx int) int {
	return cyphertext.FindMatchingDelimiter(s, openIdx, '(', ')', cyphertext.OpeningDelimiter)
}
