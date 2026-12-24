package cypher

// Pipeline mutation owns row-scoped DELETE, SET, CREATE, MERGE and FOREACH writes.

import (
	"context"
	"errors"
	"fmt"
	"github.com/orneryd/nornicdb/internal/contextslot"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"reflect"
	"strings"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

// pipelineApplyDelete collects every entity target before validation and
// mutation, preserving statement atomicity while retaining input rows for
// subsequent WITH and RETURN clauses.
func (e *StorageExecutor) pipelineApplyDelete(ctx context.Context, rows []pipelineRow, scope map[string]struct{}, clause string, admitted ...[]pipelineClause) (*QueryStats, bool, error) {
	ctx = withExpressionFailureSlot(ctx)
	targets, detach, ok := deleteClauseTargets(clause)
	if !ok || len(targets) == 0 {
		return nil, false, nil
	}
	for _, expression := range targets {
		if hasTopLevelDeleteLabelQualifier(expression) {
			return nil, true, newSemanticError(
				"Neo.ClientError.Statement.SyntaxError",
				"InvalidDelete",
				"DELETE accepts nodes, relationships, and paths, not labels or relationship types",
			)
		}
		references := expressionFreeVariables(ctx, expression)
		for _, name := range references {
			if _, bound := scope[name]; !bound {
				return nil, true, deleteUndefinedVariableError(name)
			}
		}
		// Targets that depend on row bindings or statement execution state are
		// evaluated only for reached rows, never against an empty planning row.
		if len(references) > 0 || rowContextShapeOf(ctx, expression).statementContext {
			continue
		}
		if value, evaluated, err := e.evaluateRowValue(ctx, strings.TrimSpace(expression), pipelineRow{}); err != nil {
			return nil, true, err
		} else if evaluated && !isDeleteTargetValue(value) {
			return nil, true, newSemanticError(
				"Neo.ClientError.Statement.SyntaxError",
				"InvalidArgumentType",
				fmt.Sprintf("DELETE expression %q does not evaluate to a node, relationship, or path", strings.TrimSpace(expression)),
			)
		}
	}
	projected := &ExecuteResult{Columns: targets, Rows: make([][]interface{}, 0, len(rows))}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, true, err
		}
		values := make([]interface{}, 0, len(targets))
		rowCtx, observations := pipelineBeginMutationValueScope(ctx, row, targets, false)
		for _, expression := range targets {
			value, ok := e.evaluateRowExpressionWithContext(rowCtx, strings.TrimSpace(expression), row)
			if err := getExpressionFailure(ctx); err != nil {
				observations.finish()
				return nil, true, err
			}
			if !ok {
				return nil, true, deleteUndefinedVariableError(expression)
			}
			if !isDeleteTargetValue(value) {
				return nil, true, newSemanticError(
					"Neo.ClientError.Statement.TypeError",
					"InvalidArgumentType",
					fmt.Sprintf("DELETE expression %q does not evaluate to a node, relationship, or path", strings.TrimSpace(expression)),
				)
			}
			values = append(values, value)
		}
		if err := pipelineDeliverMutationValueSources(rowCtx, row, targets, observations); err != nil {
			return nil, true, err
		}
		projected.Rows = append(projected.Rows, values)
	}
	store := e.getStorage(ctx)
	nodeIDs, edgeIDs := collectDeleteMutationTargets(store, projected)
	// A node relationships still connect is deleted for now and checked at
	// commit, when the transaction can hold it (connectedNodeDeletes); a
	// store without transactions checks here.
	var connected map[storage.NodeID]struct{}
	if !detach {
		if _, deferred := store.(storage.ConnectedNodeDeleter); deferred {
			var err error
			if connected, err = connectedDeleteTargets(ctx, store, nodeIDs, edgeIDs); err != nil {
				return nil, true, err
			}
		} else if err := validateNoResidualRelationships(ctx, store, nodeIDs, edgeIDs); err != nil {
			return nil, true, err
		}
	}

	// Rows are deleted as they stream, so an entity an earlier row of the
	// statement deleted reaches storage again: it is already gone
	// (storage.ErrNotFound) and counts once, as in Neo4j (#827).
	deletedEdges := make(map[storage.EdgeID]struct{}, len(edgeIDs))
	if locker, ok := store.(storage.EntityWriteLocker); ok {
		// Deleted entities are locked first, so a concurrent writer of one
		// waits for this transaction and the delete follows its commit.
		for _, edgeID := range edgeIDs {
			if _, err := locker.LockEdgeForWrite(ctx, edgeID); err != nil {
				return nil, true, err
			}
		}
		for _, nodeID := range nodeIDs {
			if _, err := locker.LockNodeForWrite(ctx, nodeID); err != nil {
				return nil, true, err
			}
		}
	}
	if pipelineMutationSourcesEnabled(ctx) {
		var prior []pipelineClause
		if len(admitted) != 0 {
			prior = admitted[0]
		}
		guards := e.pipelineWriteGuardsFor(ctx, store, prior, targets)
		for _, row := range rows {
			// Reuse SET's canonical admission proof after the ordered DELETE
			// locks. A current peer-created target is admissible; an old alias
			// or a predicate whose refreshed target no longer matches is not.
			refreshed, err := lockSetTargets(ctx, store, row, targets, guards)
			if err != nil {
				return nil, true, err
			}
			if len(refreshed) != 0 {
				variables := make([]string, 0, len(refreshed))
				for _, target := range refreshed {
					variables = append(variables, target.variable)
				}
				guards := guards.decidable(row, variables, false)
				holds, err := e.pipelineWriteGuardsHold(ctx, row, variables, guards)
				if err != nil {
					return nil, true, err
				}
				if !holds {
					return nil, true, fmt.Errorf("DELETE admission changed: %w", storage.ErrConflict)
				}
				if err := e.pipelineMarkRefreshedTargetsLatest(ctx, row, refreshed, guards); err != nil {
					return nil, true, err
				}
			}
			if err := recordPipelineMutationSources(ctx, store, row, nil, writtenTargets{expressions: targets}); err != nil {
				return nil, true, err
			}
		}
	}
	for _, edgeID := range edgeIDs {
		if err := store.DeleteEdge(ctx, edgeID); err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				continue
			}
			return nil, true, err
		}
		deletedEdges[edgeID] = struct{}{}
	}
	if detach {
		written := pipelineRecordedSourcesFor(ctx, store)
		for _, nodeID := range nodeIDs {
			incident, err := connectingRelationships(ctx, store, nodeID)
			if err != nil {
				return nil, true, err
			}
			for _, edge := range incident {
				id := deleteEdgeLookupID(store, edge)
				deletedEdges[id] = struct{}{}
				// The transaction deletes these with their node.
				written.wrote(ctx, pipelineEntitySourceKey{isEdge: true, id: string(id)})
			}
		}
	}
	stats := &QueryStats{RelationshipsDeleted: len(deletedEdges)}
	for _, nodeID := range nodeIDs {
		deleteNode := store.DeleteNode
		if _, stillConnected := connected[nodeID]; stillConnected {
			deleteNode = func(ctx context.Context, id storage.NodeID) error {
				return store.(storage.ConnectedNodeDeleter).DeleteGraphNode(ctx, id, storage.RejectConnected)
			}
		}
		if err := deleteNode(ctx, nodeID); err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				continue
			}
			return nil, true, err
		}
		stats.NodesDeleted++
		e.removeNodeFromSearch(ctx, string(nodeID))
	}
	// Incident relationships of detached nodes were deleted with them.
	for edgeID := range deletedEdges {
		e.notifyEdgeMutated(ctx, string(edgeID))
	}
	deleted := contextslot.Get[deletedEntities](ctx)
	if deleted == nil {
		deleted = &deletedEntities{}
	}
	deleted.addFromStorage(store, nodeIDs, deletedEdges)
	e.replaceDeletedEntityViews(ctx, rows, deleted)
	return stats, true, nil
}

// pipelineApplySet mutates entities already bound in each pipeline row. Scalar
// and map bindings are attached as typed context values so assignments such as
// SET target = row retain their original Go/Cypher types.
func (e *StorageExecutor) pipelineApplySet(ctx context.Context, rows []pipelineRow, clause string) (*QueryStats, bool, error) {
	stats, _, handled, err := e.pipelineApplyAdmittedSet(ctx, rows, clause, nil)
	return stats, handled, err
}

// pipelineApplyAdmittedSet is pipelineApplySet for a SET clause a statement
// admitted: admitted are the clauses the statement ran before this one. A
// written entity whose write lock hands back a commit the statement's read
// already predated is written only while the row still satisfies the
// admission that bound it, and the row is dropped otherwise, as a statement
// reading that committed image would not produce it (pipelineWriteGuards,
// S54). A commit a waited-for writer publishes afterwards keeps the row: it
// was current when the statement admitted it, and the change applies on top
// of that commit, as Neo4j's lock wait does. The returned rows are the rows
// that remain, and equal the input rows when no admission is given.
func (e *StorageExecutor) pipelineApplyAdmittedSet(ctx context.Context, rows []pipelineRow, clause string, admitted []pipelineClause) (*QueryStats, []pipelineRow, bool, error) {
	// body may chain SET clauses (SET a SET b); the applicators keep their
	// boundaries, which properties_set depends on (setWrites).
	body := strings.TrimSpace(clause[len("SET"):])
	assignments := splitSetAssignments(collapseChainedSetClauses(ctx, body))
	if body == "" || len(assignments) == 0 {
		return nil, rows, false, nil
	}

	store := e.getStorage(ctx)
	stats := &QueryStats{}
	if err := validatePipelineSetAssignments(assignments); err != nil {
		return nil, rows, true, err
	}
	simpleTarget, simpleProperty, simpleExpression, simplePropertyAssignment := pipelineSimplePropertyAssignment(assignments)
	targets := pipelineSetTargetVariables(assignments)
	var runBuffer [4]setRun
	runs := appendSetClauseRuns(ctx, runBuffer[:0], body, assignments)
	var stateBuffer [4]setEntityState
	wrapSetError := func(state setEntityState, err error) error {
		return fmt.Errorf("SET %s: %w", pipelineSetOperation(state.variable, assignments), err)
	}
	if len(targets) == 0 {
		return nil, rows, false, nil
	}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, rows, true, err
		}
		for _, target := range targets {
			value, bound := row[target]
			if !bound || value == nil {
				continue
			}
			switch value.(type) {
			case *storage.Node, *storage.Edge:
			default:
				return nil, rows, true, newSemanticError("Neo.ClientError.Statement.TypeError", "InvalidType", fmt.Sprintf("Type mismatch: expected Node or Relationship but was %s", cypherTypeName(value)))
			}
		}
	}
	useSimplePropertyPath := simplePropertyAssignment && auth.FineGrainedRequestFromContext(ctx) == nil
	// The admission each written variable's rows passed decides whether a
	// refreshed row still belongs to the statement; a variable without one is
	// never re-checked, and none is derived for a view that cannot lock.
	guards := e.pipelineWriteGuardsFor(ctx, store, admitted, targets)
	setExpressions, _ := pipelineSetValueExpressions(ctx, assignments)
	var mapExpressions []string
	for _, assignment := range assignments {
		_, property, operator, expression := splitSetAssignment(assignment)
		if operator == "+=" || operator == "=" && property == "" {
			mapExpressions = append(mapExpressions, expression)
		}
	}
	kept := rows[:0]
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, rows, true, err
		}
		rowCtx, nodes, rels := e.pipelineRowWriteContext(ctx, row)
		// Each written entity is locked before its assignments are evaluated:
		// a row whose entity a waited-for writer committed reads that commit.
		refreshed, err := lockSetTargets(ctx, store, row, targets, guards)
		if err != nil {
			return nil, rows, true, err
		}
		// A commit the statement's read already predated can invalidate the
		// admission that bound the row: a guarded row the committed image no
		// longer satisfies is dropped before anything is written for it
		// (S54). A commit a waited-for writer publishes afterwards keeps the
		// row: it was current when the statement admitted it, and the change
		// applies on top of that commit, as Neo4j's lock wait does.
		guards := guards
		if len(refreshed) != 0 {
			var recheck []string
			for _, target := range refreshed {
				if target.staleBefore {
					recheck = append(recheck, target.variable)
				}
			}
			if len(recheck) != 0 {
				guards = guards.decidable(row, recheck, len(kept) != 0)
				admittedRow, guardErr := e.pipelineWriteGuardsHold(rowCtx, row, recheck, guards)
				if guardErr == nil && !admittedRow {
					guardErr = e.recordDroppedRowSources(ctx, store, row, targets, refreshed, guards)
				}
				if guardErr != nil {
					return nil, rows, true, guardErr
				}
				if !admittedRow {
					continue
				}
			}
		}
		kept = append(kept, row)
		if pipelineMutationSourcesEnabled(ctx) && len(refreshed) != 0 {
			if err := e.pipelineMarkRefreshedTargetsLatest(ctx, row, refreshed, guards); err != nil {
				return nil, rows, true, err
			}
		}
		bodyRead := false
		for _, expression := range mapExpressions {
			switch entity := row[expression].(type) {
			case *storage.Node:
				bodyRead = bodyRead || entity != nil && !entity.IsVirtual()
			case *storage.Edge:
				bodyRead = bodyRead || entity != nil && !entity.IsVirtual()
			}
		}
		rowCtx, observations := pipelineBeginMutationValueScope(rowCtx, row, setExpressions, bodyRead)
		recordSources := func() error {
			if err := pipelineDeliverMutationValueSources(rowCtx, row, setExpressions, observations); err != nil {
				return err
			}
			return recordPipelineMutationSources(ctx, store, row, setExpressions, writtenTargets{expressions: targets})
		}
		evalNodes := nodes
		if useSimplePropertyPath {
			if node := nodes[simpleTarget]; node != nil {
				value, err := e.setPropertyValue(rowCtx, simpleExpression, evalNodes, rels)
				if err != nil {
					observations.finish()
					return nil, rows, true, err
				}
				if err := recordSources(); err != nil {
					return nil, rows, true, err
				}
				before := cloneStringAnyMap(node.Properties)
				written := simplePropertyWrites(node.Properties, simpleProperty, value)
				setNodeProperty(node, simpleProperty, value)
				if err := e.persistSetEntities(ctx, store, []setEntityState{{variable: simpleTarget, node: node, properties: before, labels: node.Labels, written: written}}, stats, wrapSetError); err != nil {
					return nil, rows, true, err
				}
				continue
			}
			if relationship := rels[simpleTarget]; relationship != nil {
				value, err := e.setPropertyValue(rowCtx, simpleExpression, evalNodes, rels)
				if err != nil {
					observations.finish()
					return nil, rows, true, err
				}
				if err := recordSources(); err != nil {
					return nil, rows, true, err
				}
				before := cloneStringAnyMap(relationship.Properties)
				written := simplePropertyWrites(relationship.Properties, simpleProperty, value)
				setRelationshipProperty(relationship, simpleProperty, value)
				if err := e.persistSetEntities(ctx, store, []setEntityState{{variable: simpleTarget, relationship: relationship, properties: before, written: written}}, stats, wrapSetError); err != nil {
					return nil, rows, true, err
				}
				continue
			}
		}
		states, handled, err := e.applySetRuns(rowCtx, runs, evalNodes, rels, func(variable string) bool {
			_, bound := row[variable]
			return bound
		}, stateBuffer[:0])
		if !handled || err != nil {
			observations.finish()
			return nil, rows, handled, err
		}
		if err := recordSources(); err != nil {
			restoreSetEntities(states)
			return nil, rows, true, err
		}
		if err := e.persistSetEntities(ctx, store, states, stats, wrapSetError); err != nil {
			return nil, rows, true, err
		}
	}
	return stats, kept, true, nil
}

// pipelineSimplePropertyAssignment recognizes the single x.p = <expr> SET
// (the common case) so pipelineApplySet can skip re-splitting per row.
func pipelineSimplePropertyAssignment(assignments []string) (target, property, expression string, ok bool) {
	if len(assignments) != 1 {
		return "", "", "", false
	}
	target, property, operator, expression := splitSetAssignment(assignments[0])
	if operator != "=" || property == "" || expression == "" {
		return "", "", "", false
	}
	return target, property, expression, true
}

// validatePipelineSetAssignments statically checks SET assignment shapes for
// every route (it runs from validateSetClauseScope before execution): x = v,
// x.p = v, x[key] = v, x += map and x:L1:$(expr) with a bound-identifier
// target, a non-empty right-hand side, a parseable inline map for += and a
// valid label chain (setLabelChainItems). The source type of x = and x += is checked after the
// variables (setSourceTypeError, validateSetClauseScope). Forms are split by
// splitSetAssignment, the splitter the applicators use.
func validatePipelineSetAssignments(assignments []string) error {
	for _, raw := range assignments {
		assignment := strings.TrimSpace(raw)
		if assignment == "" {
			return localizedError(localization.CypherMutationsSetAssignmentRequired(), nil)
		}
		target, _, operator, right := splitSetAssignment(assignment)
		if operator == "" || !cyphertext.IsIdentifier(target) || right == "" {
			return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "invalid SET assignment: "+assignment)
		}
		if right == "$" {
			return localizedError(localization.CypherMutationsSetAssignmentParameterNameRequired(), nil)
		}
		switch operator {
		case "+=":
			if strings.HasPrefix(right, "{") {
				if _, err := parseSetMergeMapExpressionsStrict(right); err != nil {
					return localizedError(localization.CypherMutationsSetMergeParseFailed(err), err)
				}
			}
		case ":":
			// Static labels are checked here; a $(expr) item's value is read
			// at run time (chainLabelNames).
			if _, err := setLabelChainItems(right); err != nil {
				return err
			}
		}
	}
	return nil
}

func pipelineSetOperation(variable string, assignments []string) string {
	for _, assignment := range assignments {
		assignment = strings.TrimSpace(assignment)
		if strings.HasPrefix(assignment, variable+" +=") || strings.HasPrefix(assignment, variable+"+=") {
			return variable + " +="
		}
		if strings.HasPrefix(assignment, variable+" =") || strings.HasPrefix(assignment, variable+"=") {
			return variable + " ="
		}
		if strings.HasPrefix(assignment, variable+".") {
			return variable + ".property ="
		}
	}
	return variable
}

func addedLabelCount(before, after []string) int {
	known := make(map[string]struct{}, len(before))
	for _, label := range before {
		known[label] = struct{}{}
	}
	added := 0
	for _, label := range after {
		if _, exists := known[label]; !exists {
			added++
		}
	}
	return added
}

// pipelineSetTargetVariables lists the variables a SET clause writes, in
// first-appearance order, using the shared splitSetAssignment.
func pipelineSetTargetVariables(assignments []string) []string {
	seen := make(map[string]struct{})
	var targets []string
	for _, assignment := range assignments {
		target, _, operator, _ := splitSetAssignment(assignment)
		if operator == "" || !cyphertext.IsIdentifier(target) {
			continue
		}
		if _, exists := seen[target]; exists {
			continue
		}
		seen[target] = struct{}{}
		targets = append(targets, target)
	}
	return targets
}

// lockSetTargets prepares only entities that the SET owner will mutate. Bound
// MERGE actions use the same preparation before deciding whether to create, so
// waiting for an action's writer cannot leave that decision stale. Bare MERGE
// does not acquire unrelated endpoint body locks. For each entity it reports
// whether the lock replaced the row image with a peer's commit, and, for a
// variable whose admission can be re-checked (guarded), whether that commit
// was already published before the lock was requested (pipelineWriteGuards).
func lockSetTargets(ctx context.Context, store storage.Engine, row pipelineRow, targets []string, guards pipelineWriteGuards) ([]setTargetLock, error) {
	var locks []setTargetLock
	mutationReadsOf(ctx).beginRow()
	for _, target := range targets {
		recheck := len(guards[target]) != 0
		var state entityWriteLockState
		var read *storage.MutationRead
		var err error
		switch entity := row[target].(type) {
		case *storage.Node:
			read = storage.MutationReadOf(entity, nil)
			state, err = lockNodeForWrite(ctx, store, entity, recheck)
		case *storage.Edge:
			read = storage.MutationReadOf(nil, entity)
			state, err = lockEdgeForWrite(ctx, store, entity, recheck)
		}
		if err != nil {
			return nil, err
		}
		if state.refreshed {
			locks = append(locks, setTargetLock{variable: target, staleBefore: state.staleBefore, read: read, targets: targets})
		}
	}
	return locks, nil
}

// setTargetLock is one written variable whose write lock replaced its row
// image with a peer's commit, and whether that commit was already published
// before the lock was requested.
type setTargetLock struct {
	variable    string
	staleBefore bool
	// read is the hand-out of the image that the commit replaced, and targets are all
	// that the clause locks for a row before it reads anything of it.
	read    *storage.MutationRead
	targets []string
}

// changedPropertyCount is the SET counting rule: the number of properties
// added, replaced with a different value or removed between before and after.
func changedPropertyCount(before, after map[string]interface{}) int {
	changed := 0
	for key, value := range after {
		if old, exists := before[key]; !exists || !samePropertyValue(old, value) {
			changed++
		}
	}
	for key := range before {
		if _, exists := after[key]; !exists {
			changed++
		}
	}
	return changed
}

// samePropertyValue is reflect.DeepEqual for stored property values, with the
// common scalar types compared directly.
func samePropertyValue(a, b interface{}) bool {
	switch av := a.(type) {
	case string:
		bv, ok := b.(string)
		return ok && av == bv
	case int64:
		bv, ok := b.(int64)
		return ok && av == bv
	case float64:
		bv, ok := b.(float64)
		return ok && av == bv
	case bool:
		bv, ok := b.(bool)
		return ok && av == bv
	}
	return reflect.DeepEqual(a, b)
}

func (e *StorageExecutor) tryExecutePipelineCreatePlan(ctx context.Context, clauses, originalClauses []pipelineClause) (*ExecuteResult, bool, error) {
	end := 0
	for end < len(clauses) && clauses[end].kind == pipelineClauseCreate {
		end++
	}
	if end == 0 {
		return nil, false, nil
	}
	for index := end; index < len(clauses); index++ {
		if clauses[index].kind != pipelineClauseSet &&
			!(clauses[index].kind == pipelineClauseReturn && index == len(clauses)-1) {
			return nil, false, nil
		}
	}
	initial := pipelineRow{}
	for name, value := range e.fabricRecordBindings {
		initial[name] = value
	}
	for name, value := range valueBindingsFromContext(ctx) {
		initial[name] = value
	}
	bindParameterRow(ctx, initial)
	createCtx, createRecord := profileRuntimeInvocation(ctx, profileClauseOperator(pipelineClauseCreate), clauses[0].text, 0)
	rows, result, _, err := e.pipelineApplyCreateClauses(createCtx, []pipelineRow{initial}, clauses[:end])
	if err != nil {
		return nil, true, err
	}
	// PROFILE: this route fuses the leading CREATE clauses into one operator
	// and runs them itself, so the clause row pipeline never reported them. The
	// operator keeps the stretch's first source clause as its identity and the
	// rows it handed on; the fused clauses have no record of their own.
	createRecord.invocationRows(len(rows))
	for index := end; index < len(clauses); index++ {
		if clauses[index].kind == pipelineClauseSet {
			setCtx, setRecord := profileRuntimeInvocation(ctx, profileClauseOperator(pipelineClauseSet), clauses[index].text, index)
			stats, _, err := e.pipelineApplySet(setCtx, rows, clauses[index].text)
			if err != nil {
				return nil, true, err
			}
			setRecord.invocationRows(len(rows))
			addQueryStats(result.Stats, stats)
			continue
		}
		projectionCtx, projectionRecord := profileRuntimeInvocation(ctx, profileClauseOperator(pipelineClauseReturn), originalClauses[index].text, index)
		projected, err := e.projectMergeReturn(projectionCtx, rows, originalClauses[index].text)
		if err != nil {
			return nil, true, err
		}
		projectionRecord.invocationRows(len(projected.Rows))
		result.Columns, result.Rows = projected.Columns, projected.Rows
	}
	return result, true, nil
}

type pipelineIndependentCreateBatchKey struct{}

func (e *StorageExecutor) pipelineApplyCreateClauses(ctx context.Context, rows []pipelineRow, clauses []pipelineClause) ([]pipelineRow, *ExecuteResult, bool, error) {
	created := &ExecuteResult{Stats: &QueryStats{}}
	if independent, _ := ctx.Value(pipelineIndependentCreateBatchKey{}).(bool); len(rows) > 1 && (independent || pipelineWriteStretchConflicts(ctx, clauses, nil)) {
		// Evaluate graph-dependent CREATE inputs for every row before any
		// newly created entity becomes visible to those expressions.
		return e.pipelineCreateSource(ctx, pipelineRowsSource(rows), clauses)
	}
	var out []pipelineRow
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, err
		}
		newRow, err := e.pipelineCreateRow(ctx, row, clauses, created)
		if err != nil {
			return nil, nil, true, err
		}
		if err := e.recordPipelineClausePatternSources(ctx, newRow, clauses, "CREATE"); err != nil {
			return nil, nil, true, err
		}
		out = append(out, newRow)
	}
	return out, created, true, nil
}

func (e *StorageExecutor) pipelineCreateRow(ctx context.Context, row pipelineRow, clauses []pipelineClause, created *ExecuteResult) (pipelineRow, error) {
	plan := acquireCreatePlan()
	defer plan.release()
	newRow, err := e.pipelinePlanCreateRow(ctx, row, clauses, plan)
	if err != nil {
		return nil, err
	}
	if err := e.applyCreatePlan(ctx, plan, created); err != nil {
		return nil, localizedError(localization.CypherInvariantsPipelineCreateFailed(err), err)
	}
	return newRow, nil
}

func (e *StorageExecutor) pipelinePlanCreateRow(ctx context.Context, row pipelineRow, clauses []pipelineClause, plan *createPlan) (out pipelineRow, planErr error) {
	nodes, edges := plan.bindings()
	newRow := make(pipelineRow, len(row))
	for name, value := range row {
		newRow[name] = value
		switch typed := value.(type) {
		case *storage.Node:
			if typed != nil {
				nodes[name] = typed
			}
		case *storage.Edge:
			if typed != nil {
				edges[name] = typed
			}
		}
	}
	// Factories evaluate on private rows. Keep their actual consumed reads in
	// one local scope and deliver that metadata with the completed planning row.
	// Constant and simple bound/property inputs retain their static fast path.
	if pipelineMutationSourcesEnabled(ctx) {
		var observationScope *pipelineObservationScope
		for _, clause := range clauses {
			ctx, observationScope = pipelineBeginMutationValueScope(ctx, newRow, e.pipelinePatternValueExpressions(ctx, pipelineClauseBody(clause.text, "CREATE")), false)
			if observationScope != nil {
				break
			}
		}
		if observationScope != nil {
			defer func() {
				observations := observationScope.finish()
				if planErr != nil {
					return
				}
				if failure := getExpressionFailure(ctx); failure != nil {
					out, planErr = nil, failure
					return
				}
				// Every created property is consumed. Their actual-read union is
				// valid for the factory, alongside inherited required lineage.
				for _, clause := range clauses {
					for _, expression := range e.pipelinePatternValueExpressions(ctx, pipelineClauseBody(clause.text, "CREATE")) {
						pipelineAttachExpressionObservations(out, expression, observations)
					}
				}
			}()
		}
	}
	for _, clause := range clauses {
		rowCtx := withValueBindings(ctx, newRow)
		pattern := pipelineClauseBody(clause.text, "CREATE")
		dynamic := hasDynamicToken(pattern)
		if dynamic {
			// Labels and types whose values depend on the row.
			resolved, err := e.resolveRowDynamicTokens(rowCtx, pattern, nodes, edges)
			if err != nil {
				return nil, err
			}
			pattern = resolved
		}
		var paths map[string]PathResult
		planned := false
		if !dynamic {
			// Parse-once template: the clause's pattern structure is fixed
			// per statement; only the property expressions are per-row. The
			// template is parsed from the clause text, so a clause with
			// row-dependent dynamic labels or types keeps the general route,
			// which plans the resolved pattern instead.
			if template := e.pipelineCreateTemplateFor(ctx, clause.text); template != nil && template.usable {
				var err error
				paths, planned, err = template.plan(ctx, e, newRow, nodes, edges, plan)
				if err != nil {
					if failure := getExpressionFailure(rowCtx); failure != nil {
						return nil, failure
					}
					return nil, localizedError(localization.CypherInvariantsPipelineCreateFailed(err), err)
				}
			}
		}
		if !planned {
			var err error
			paths, err = e.planCreatePatterns(rowCtx, pattern, nodes, edges, plan)
			if err != nil {
				if failure := getExpressionFailure(rowCtx); failure != nil {
					return nil, failure
				}
				return nil, localizedError(localization.CypherInvariantsPipelineCreateFailed(err), err)
			}
		}
		for name, node := range nodes {
			newRow[name] = node
		}
		for name, edge := range edges {
			newRow[name] = edge
		}
		for name, path := range paths {
			newRow[name] = e.pathToMapContext(ctx, path)
		}
	}
	return newRow, nil
}

// pipelineApplyMerge executes one MERGE per input row while retaining the row
// bindings for subsequent clauses. This preserves Cypher's row-at-a-time
// mutation semantics after UNWIND/WITH without duplicating MERGE behavior.
func (e *StorageExecutor) pipelineApplyMerge(ctx context.Context, rows []pipelineRow, clause string, admitted ...[]pipelineClause) ([]pipelineRow, *QueryStats, error) {
	if body := strings.TrimSpace(clause); hasDynamicToken(body) && startsWithKeywordFold(body, "MERGE") {
		if actions := splitMergeClauseActions(ctx, pipelineClauseBody(body, "MERGE"), nil); hasDynamicToken(actions.pattern) {
			pattern := actions.pattern
			expressions := e.pipelinePatternValueExpressions(ctx, pattern)
			stats := &QueryStats{}
			out := make([]pipelineRow, 0, len(rows))
			at := strings.Index(clause, pattern)
			for _, row := range rows {
				rowCtx, nodes, rels := e.pipelineRowWriteContext(ctx, row)
				rowCtx, observations := pipelineBeginMutationValueScope(rowCtx, row, expressions, false)
				resolved, err := e.resolveRowDynamicTokens(rowCtx, pattern, nodes, rels)
				if err != nil {
					observations.finish()
					return nil, nil, err
				}
				if err := pipelineDeliverMutationValueSources(rowCtx, row, expressions, observations); err != nil {
					return nil, nil, err
				}
				if err := recordPipelineMutationSources(ctx, e.getStorage(ctx), row, expressions, writtenTargets{none: writesNewEntitiesOnly}); err != nil {
					return nil, nil, err
				}
				produced, rowStats, err := e.pipelineApplyMerge(ctx, []pipelineRow{row}, clause[:at]+resolved+clause[at+len(pattern):], admitted...)
				if err != nil {
					return nil, nil, err
				}
				addQueryStats(stats, rowStats)
				out = append(out, produced...)
			}
			return out, stats, nil
		}
	}
	stats := &QueryStats{}
	out := make([]pipelineRow, 0, len(rows))
	// The relationship lookups of this MERGE over its rows share one read
	// per endpoint pair (relationshipMergeIdentityCache); one row looks up
	// directly.
	var identities *relationshipMergeIdentityCache
	if len(rows) > 1 {
		identities = newRelationshipMergeIdentityCache()
	}
	template := e.pipelineMergeTemplateFor(ctx, clause)
	// The clause's pattern and actions (each action clause a SET of its own,
	// in order) are the same for every row.
	clauseBody := strings.TrimSpace(clause)
	isMerge := startsWithKeywordFold(clauseBody, "MERGE")
	var clausePattern, onCreateSet, onMatchSet string
	var actionTargets []string
	multiRelationship := false
	if isMerge {
		parts := splitMergeClauseActions(ctx, pipelineClauseBody(clauseBody, "MERGE"), nil)
		clausePattern, onCreateSet, onMatchSet = parts.pattern, parts.onCreate.setText(), parts.onMatch.setText()
		multiRelationship = e.isMultiRelationshipPattern(clausePattern)
		actionTargets = pipelineSetTargetVariables(append(mergeActionAssignments(parts.onCreate), mergeActionAssignments(parts.onMatch)...))
	}
	// Templates contain syntax only; row values stay in each prepared context.
	// Reuse the statement template until preparation changes that syntax.
	preparedTemplate, templatePattern := template, clausePattern
	// A MERGE property value derived from a row binding is a commit
	// dependency of the row's merge decision (N152-1039 / N152-1062).
	track := pipelineMutationSourcesEnabled(ctx)
	var patternExpressions []string
	if track {
		source := clausePattern
		if !isMerge {
			source = clauseBody
		}
		patternExpressions = e.pipelinePatternValueExpressions(ctx, source)
	}
	store := e.getStorage(ctx)
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		ctx := withValueBindings(ctx, row)
		preparedPattern := clausePattern
		rowTemplate := template
		if isMerge && (!containsRelationshipPattern(clausePattern) || template.usable && pipelineBoundMergeEndpoints(template, row)) {
			var prepareErr error
			ctx, preparedPattern, prepareErr = e.bindPatternProperties(ctx, clausePattern, row)
			if prepareErr != nil {
				return nil, nil, prepareErr
			}
			if track {
				if err := recordPipelineMutationSources(ctx, store, row, patternExpressions, writtenTargets{none: writesNewEntitiesOnly}); err != nil {
					return nil, nil, err
				}
			}
			if template.usable {
				if preparedPattern != templatePattern {
					preparedTemplate = e.pipelineMergeTemplateFor(ctx, "MERGE "+preparedPattern)
					templatePattern = preparedPattern
				}
				rowTemplate = preparedTemplate
			}
		}
		// The clause parsed once: a row whose relationship already exists
		// is its matches, without rendering and parsing the row's text.
		pattern, startNode, endNode, templated, templateErr := rowTemplate.pattern(ctx, e, row)
		if templateErr != nil {
			return nil, nil, templateErr
		}
		if templated {
			matches, findErr := findParsedMergeRelationships(ctx, e.getStorage(ctx), identities, pattern, startNode, endNode)
			if findErr != nil {
				return nil, nil, findErr
			}
			if len(matches) > 0 {
				if err := recordMergeFound(ctx, store, nil, pattern.properties, nil, matches); err != nil {
					return nil, nil, err
				}
				out = append(out, e.mergeRelationshipRows(ctx, row, nil, nil, pattern, startNode, endNode, matches)...)
				continue
			}
		}
		nodeContext := make(map[string]*storage.Node)
		relContext := make(map[string]*storage.Edge)
		for name, value := range row {
			switch typed := value.(type) {
			case *storage.Node:
				nodeContext[name] = typed
			case *storage.Edge:
				relContext[name] = typed
			}
		}
		var relationshipPattern *mergeRelationshipPattern
		var nodePathVariable string
		var nodePathBinding string
		mergePattern := clauseBody
		if isMerge {
			mergePattern = preparedPattern
			// A whole-path MERGE: the pattern's matches with the row's
			// bindings, every one a row, or the whole pattern created,
			// reusing the bound nodes, as in Neo4j. Every relationship
			// pattern with an endpoint the row doesn't bind takes it (#509:
			// two matching paths are two rows); one with both endpoints
			// bound keeps the relationship route below.
			mergeWholePath := func() error {
				produced, pathStats, created, err := e.pipelineMergePath(ctx, row, mergePattern, nodeContext, relContext)
				if err != nil {
					return err
				}
				addQueryStats(stats, pathStats)
				actions := onMatchSet
				if created {
					actions = onCreateSet
				}
				if err := e.applyMergeActions(ctx, produced, actions, stats); err != nil {
					return err
				}
				// It may have written between any pair of nodes.
				identities.reset()
				out = append(out, produced...)
				return nil
			}
			if multiRelationship {
				if err := mergeWholePath(); err != nil {
					return nil, nil, err
				}
				continue
			}
			if open, _ := readRelationshipBracket(mergePattern, 0, requireClosedRelationship); open >= 0 {
				shape, shapeErr := e.parseMergeRelationshipShape(mergePattern)
				if shapeErr != nil {
					return nil, nil, shapeErr
				}
				start := nodePatternStructure(shape.startContent).variable
				end := nodePatternStructure(shape.endContent).variable
				for _, variable := range [...]string{start, end} {
					if missingRelationshipEndpoint(row, variable) {
						return nil, nil, relationshipEndpointMissingError(variable)
					}
				}
				if nodeContext[start] == nil || nodeContext[end] == nil {
					if err := mergeWholePath(); err != nil {
						return nil, nil, err
					}
					continue
				}
				var parseErr error
				ctx, mergePattern, parseErr = e.bindPatternProperties(ctx, mergePattern, row)
				if parseErr != nil {
					return nil, nil, parseErr
				}
				if track {
					if err := recordPipelineMutationSources(ctx, store, row, patternExpressions, writtenTargets{none: writesNewEntitiesOnly}); err != nil {
						return nil, nil, err
					}
				}
				relationshipPattern, parseErr = e.parseMergeRelationshipPattern(ctx, mergePattern, nodeContext, relContext)
				if parseErr != nil {
					return nil, nil, parseErr
				}
			} else if nodePathVariable = extractPathAssignmentVariable(mergePattern); nodePathVariable != "" {
				mergePattern = strings.TrimSpace(mergePattern[strings.Index(mergePattern, "=")+1:])
				nodePathBinding = e.extractVarName(mergePattern)
			}
		}
		if relationshipPattern == nil {
			nodePattern := mergePattern
			variable, labels, properties, parseErr := e.parseMergeNodePattern(ctx, nodePattern, nodeContext, relContext)
			if parseErr == nil {
				_, alreadyBound := nodeContext[variable]
				if variable == "" || !alreadyBound {
					if err := e.prepareMergeKeys(ctx, e.getStorage(ctx), labels, properties, mergeNodeWritesFromContext(ctx).writes(variable)); err != nil {
						return nil, nil, err
					}
					matches, scanned, findErr := e.findMergeNodesScanned(ctx, e.getStorage(ctx), labels, properties)
					if findErr != nil {
						return nil, nil, findErr
					}
					if len(matches) > 0 {
						if err := recordMergeFound(ctx, store, labels, properties, matches, nil); err != nil {
							return nil, nil, err
						}
						matchedRows := make([]pipelineRow, 0, len(matches))
						for _, node := range matches {
							expanded := make(pipelineRow, util.SafePreallocSum(len(row), 2))
							for name, value := range row {
								expanded[name] = value
							}
							if variable != "" {
								expanded[variable] = node
							}
							if nodePathVariable != "" {
								path := PathResult{Nodes: []*storage.Node{node}}
								expanded[nodePathVariable] = e.pathToMapContext(ctx, path)
							}
							matchedRows = append(matchedRows, expanded)
						}
						// ON MATCH SET applies to every matched row, through
						// the shared SET applicator.
						if err := e.applyMergeActions(ctx, matchedRows, onMatchSet, stats); err != nil {
							return nil, nil, err
						}
						out = append(out, matchedRows...)
						continue
					}
					if scanned {
						ctx = withMergeNodeAbsent(ctx)
					}
				}
			}
		}
		if relationshipPattern != nil {
			if len(actionTargets) != 0 {
				var prior []pipelineClause
				if len(admitted) != 0 {
					prior = admitted[0]
				}
				guards := e.pipelineWriteGuardsFor(ctx, store, prior, actionTargets)
				refreshed, err := lockSetTargets(ctx, store, row, actionTargets, guards)
				if err != nil {
					return nil, nil, err
				}
				var recheck []string
				for _, target := range refreshed {
					if target.staleBefore {
						recheck = append(recheck, target.variable)
					}
				}
				if len(recheck) != 0 {
					guards = guards.decidable(row, recheck, len(out) != 0)
					holds, err := e.pipelineWriteGuardsHold(ctx, row, recheck, guards)
					if err == nil && !holds {
						err = e.recordDroppedRowSources(ctx, store, row, actionTargets, refreshed, guards)
					}
					if err != nil {
						return nil, nil, err
					}
					if !holds {
						continue
					}
				}
				if err := e.pipelineMarkRefreshedTargetsLatest(ctx, row, refreshed, guards); err != nil {
					return nil, nil, err
				}
				// A waited-for publisher may also have changed this pair's edges.
				identities.reset()
			}
			// Bound endpoints: every existing relationship that matches the
			// pattern is a row, and ON MATCH SET applies to each, as in
			// Neo4j. One lookup decides; only a pattern with no match reaches
			// the create path below.
			startNode := nodeContext[relationshipPattern.startVariable]
			endNode := nodeContext[relationshipPattern.endVariable]
			if startNode != nil && endNode != nil {
				matches, findErr := findParsedMergeRelationships(ctx, e.getStorage(ctx), identities, relationshipPattern, startNode, endNode)
				if findErr != nil {
					return nil, nil, findErr
				}
				if len(matches) > 0 {
					if err := recordMergeFound(ctx, store, nil, relationshipPattern.properties, nil, matches); err != nil {
						return nil, nil, err
					}
					matchedRows := e.mergeRelationshipRows(ctx, row, nodeContext, relContext, relationshipPattern, startNode, endNode, matches)
					if onMatchSet != "" {
						// It can change identity values.
						identities.reset()
					}
					if err := e.applyMergeActions(ctx, matchedRows, onMatchSet, stats); err != nil {
						return nil, nil, err
					}
					out = append(out, matchedRows...)
					continue
				}
			}
		}
		boundEndpoints := relationshipPattern != nil &&
			nodeContext[relationshipPattern.startVariable] != nil && nodeContext[relationshipPattern.endVariable] != nil
		if track {
			if err := recordPipelineMutationSources(ctx, store, row, patternExpressions, writtenTargets{none: writesNewEntitiesOnly}); err != nil {
				return nil, nil, err
			}
		}
		merged, err := e.executeMergeWithContext(ctx, "MERGE "+mergePattern, nodeContext, relContext)
		if err != nil {
			return nil, nil, err
		}
		if relationshipPattern != nil && !boundEndpoints {
			// The MERGE bound or created endpoints itself: it may have
			// written between any pair.
			identities.reset()
		}
		patternCreated := false
		patternNoOp := false
		if merged != nil && merged.Stats != nil {
			addQueryStats(stats, merged.Stats)
			patternCreated = merged.Stats.NodesCreated > 0 || merged.Stats.RelationshipsCreated > 0
			patternNoOp = merged.Stats.relationshipMergeNoOp
		}
		// The MERGE created its pattern (ON CREATE) or found it (ON MATCH).
		actions := onMatchSet
		actionStats := stats
		if patternCreated {
			actions = onCreateSet
		} else if patternNoOp {
			// Storage found a hidden predecessor, so ON CREATE completes the
			// transaction-visible candidate before the commit owner decides
			// semantic identity. The candidate stages no publication, and an
			// identical final image reports no CREATE/SET work; a different
			// image makes commit return a permanent client error.
			actions = onCreateSet
			actionStats = &QueryStats{}
		}
		var produced []pipelineRow
		newRow := make(pipelineRow, util.SafePreallocSum(len(row), len(nodeContext), len(relContext)))
		for name, value := range row {
			newRow[name] = value
		}
		for name, node := range nodeContext {
			newRow[name] = node
		}
		for name, relationship := range relContext {
			newRow[name] = relationship
		}
		if nodePathVariable != "" {
			if node := nodeContext[nodePathBinding]; node != nil {
				path := PathResult{Nodes: []*storage.Node{node}}
				newRow[nodePathVariable] = e.pathToMapContext(ctx, path)
			}
		}
		if relationshipPattern != nil {
			// The create path made the relationship (and any endpoint the
			// pattern didn't bind): its row carries it.
			startNode := nodeContext[relationshipPattern.startVariable]
			endNode := nodeContext[relationshipPattern.endVariable]
			if startNode != nil && endNode != nil {
				created := relContext[relationshipPattern.relVariable]
				var matches []*storage.Edge
				if created != nil && relationshipPattern.relVariable != "" {
					matches = []*storage.Edge{created}
					if patternNoOp {
						// A hidden candidate is a binding for this MERGE row only,
						// never a visible relationship match for a later row.
						identities.reset()
					} else if onCreateSet == "" {
						identities.created(created)
					} else {
						identities.reset()
					}
				} else {
					identities.reset()
					found, findErr := findParsedMergeRelationships(ctx, e.getStorage(ctx), identities, relationshipPattern, startNode, endNode)
					if findErr != nil {
						return nil, nil, findErr
					}
					matches = found
				}
				if len(matches) > 0 {
					produced = e.mergeRelationshipRows(ctx, newRow, nil, nil, relationshipPattern, startNode, endNode, matches)
				}
			}
		}
		if produced == nil {
			produced = []pipelineRow{newRow}
		}
		if actions != "" {
			// It can change identity values.
			identities.reset()
		}
		if err := e.applyMergeActions(ctx, produced, actions, actionStats); err != nil {
			return nil, nil, err
		}
		out = append(out, produced...)
	}
	return out, stats, nil
}

// mergeRelationshipRows returns one row per relationship a MERGE matched or
// created: row with the MERGE's node and relationship bindings, the pattern's
// relationship variable and its path variable.
func (e *StorageExecutor) mergeRelationshipRows(ctx context.Context, row pipelineRow, nodeContext map[string]*storage.Node, relContext map[string]*storage.Edge, pattern *mergeRelationshipPattern, startNode, endNode *storage.Node, relationships []*storage.Edge) []pipelineRow {
	rows := make([]pipelineRow, 0, len(relationships))
	for _, relationship := range relationships {
		expanded := make(pipelineRow, util.SafePreallocSum(len(row), len(nodeContext), len(relContext), 2))
		for name, value := range row {
			expanded[name] = value
		}
		for name, node := range nodeContext {
			expanded[name] = node
		}
		for name, edge := range relContext {
			expanded[name] = edge
		}
		if pattern.relVariable != "" {
			expanded[pattern.relVariable] = relationship
		}
		if pattern.pathVariable != "" {
			path := PathResult{Nodes: []*storage.Node{startNode, endNode}, Relationships: []*storage.Edge{relationship}, Length: 1}
			expanded[pattern.pathVariable] = e.pathToMapContext(ctx, path)
		}
		rows = append(rows, expanded)
	}
	return rows
}

// containsRemoveClauseAnywhere reports a REMOVE keyword outside strings,
// including one nested in a FOREACH body or subquery.
func containsRemoveClauseAnywhere(ctx context.Context, cypher string) bool {
	opts := defaultKeywordScanOpts()
	opts.SkipParens = false
	opts.SkipBrackets = false
	return keywordIndexFrom(ctx, cypher, "REMOVE", 0, opts) >= 0
}

func (e *StorageExecutor) pipelineApplyForeach(ctx context.Context, rows []pipelineRow, clause pipelineClause) (*QueryStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	body := queryBodyFromSyntax(clause.syntax)
	if body.status != queryBodyRead || body.foreach == nil {
		return nil, invalidForeachError()
	}
	update := body.foreach
	stats := &QueryStats{}
	track := pipelineMutationSourcesEnabled(ctx)
	trackList := track && pipelineExpressionHasMutationSources(ctx, update.listExpression)
	for _, row := range rows {
		items, ok := e.evaluateListForPipelineWithContext(ctx, update.listExpression, row)
		if !ok {
			return nil, invalidForeachError()
		}
		for _, item := range items {
			// The loop is a mutation boundary: a cancellation between items
			// stops the remaining writes (the MERGE branch probes too).
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			child := make(pipelineRow, len(row)+1)
			for name, value := range row {
				child[name] = value
			}
			child[update.variable] = item
			if trackList {
				// Carry the list decision to actual mutation consumers. An empty
				// loop, including a nested one, creates no write dependency.
				pipelineAttachPredicateSources(ctx, child, row, update.listExpression)
			}
			scope := make(map[string]struct{}, len(child))
			for name := range child {
				scope[name] = struct{}{}
			}
			result, handled, err := e.runPipelineClauseRows(ctx, []pipelineRow{child}, scope, update.updates, update.updates, nil, nil)
			if err != nil {
				return nil, err
			}
			if !handled {
				return nil, invalidForeachError()
			}
			addQueryStats(stats, result.Stats)
		}
	}
	return stats, nil
}

// setSourceTypeError rejects SET x = <source> and SET x += <source>
// (property "") whose source operand is proven to be no map, node or
// relationship. The shared clause validator passes the source's operand in
// the statement's one type scope (staticSetItemsTokenError), so a CALL,
// UNION or RETURN * result reaches it. Neo4j 5.26 types it before the
// statement runs ("Type mismatch: expected Map, Node or Relationship"). A
// source of unknown type, null included, is checked when the SET runs
// (setPropertyMapValue), as in Neo4j (#907).
func setSourceTypeError(property, operator string, source staticOperand) error {
	if property != "" || (operator != "=" && operator != "+=") {
		return nil
	}
	// The operand owner decides: a union is rejected only when none of its
	// alternatives is a map, node or relationship.
	if !source.excludes(isMapNodeOrRelationshipTypeName) {
		return nil
	}
	return typeNameMismatchError("Map, Node or Relationship", source.display)
}

// setClauseSourceTypeError is setSourceTypeError for the assignments of a
// SET clause with the statement's parameter values (the per-execution
// check, validateStaticPropertyAccessParameters). Literal sources are checked
// with each item's scope check (validateSetClauseScope), in item order, as
// Neo4j reports them.
func setClauseSourceTypeError(ctx context.Context, clause string, types map[string]string, params map[string]interface{}) error {
	body := strings.TrimSpace(clause)
	if startsWithKeywordFold(body, "SET") {
		body = body[len("SET"):]
	}
	for _, assignment := range splitSetAssignments(body) {
		_, property, operator, source := splitSetAssignment(assignment)
		if staticLiteralType(ctx, source, literalLedExpression) != "" {
			continue
		}
		// Parameter values are the run's facts (the per-execution check).
		var operand staticOperand
		if typeName := propertyAccessExpressionType(ctx, source, types, params); typeName != "" {
			operand = typedOperand(typeName).proved()
		}
		if err := setSourceTypeError(property, operator, operand); err != nil {
			return err
		}
	}
	return nil
}
