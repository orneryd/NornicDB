package cypher

// Pipeline mutation owns row-scoped DELETE, SET, CREATE, MERGE and FOREACH writes.

import (
	"context"
	"errors"
	"fmt"
	"github.com/orneryd/nornicdb/internal/contextslot"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"reflect"
	"strings"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

// deleteClausePlan is what the operator reads from a DELETE clause: its targets,
// and for each the variables it reads and whether it names a label.
type deleteClausePlan struct {
	targets    []string
	detach     bool
	references [][]string
	labelled   []bool
}

func deleteClausePlanFor(ctx context.Context, clause string) *deleteClausePlan {
	return clauseAnalysisFor(ctx, clauseAnalysisDelete, clause, func(clause string) *deleteClausePlan {
		plan := &deleteClausePlan{}
		plan.targets, plan.detach, _ = deleteClauseTargets(clause)
		for _, target := range plan.targets {
			plan.references = append(plan.references, expressionFreeVariables(ctx, target))
			plan.labelled = append(plan.labelled, hasTopLevelDeleteLabelQualifier(target))
		}
		return plan
	})
}

// pipelineApplyDelete collects every entity target before validation and
// mutation, preserving statement atomicity while retaining input rows for
// subsequent WITH and RETURN clauses.
func (e *StorageExecutor) pipelineApplyDelete(ctx context.Context, rows []pipelineRow, scope map[string]struct{}, clause string, admitted ...[]pipelineClause) (*QueryStats, bool, error) {
	ctx = withExpressionFailureSlot(ctx)
	plan := deleteClausePlanFor(ctx, clause)
	targets, detach := plan.targets, plan.detach
	if len(targets) == 0 {
		return nil, false, nil
	}
	for index, expression := range targets {
		if plan.labelled[index] {
			return nil, true, newSemanticError(
				"Neo.ClientError.Statement.SyntaxError",
				"InvalidDelete",
				"DELETE accepts nodes, relationships, and paths, not labels or relationship types",
			)
		}
		references := plan.references[index]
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
		for _, expression := range targets {
			value, ok := e.evaluateRowExpressionWithContext(ctx, strings.TrimSpace(expression), row)
			if err := getExpressionFailure(ctx); err != nil {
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
		projected.Rows = append(projected.Rows, values)
	}
	store := e.getStorage(ctx)
	nodeIDs, edgeIDs := collectDeleteMutationTargets(store, projected)
	if detach || len(edgeIDs) > 1 {
		var err error
		edgeIDs, err = orderedRelationshipDeletes(ctx, store, nodeIDs, edgeIDs, detach)
		if err != nil {
			return nil, true, err
		}
	}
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
			// A row whose condition no longer holds is refused and not left out: the
			// other rows of the statement can have been matched with what it deletes.
			if _, _, err := e.lockRowForWrite(ctx, store, row, targets, guards, false, errDeleteAdmissionChanged); err != nil {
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
		for _, nodeID := range nodeIDs {
			incident, err := connectingRelationships(ctx, store, nodeID)
			if err != nil {
				return nil, true, err
			}
			for _, edge := range incident {
				deletedEdges[deleteEdgeLookupID(store, edge)] = struct{}{}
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
	statementImagesOf(ctx).forget(store, nodeIDs, deletedEdges)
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

// setClausePlan is what the operator reads from a SET clause.
type setClausePlan struct {
	assignments []setAssignment
	err         error // of an assignment's shape
	targets     []string
	runs        []setRun
	// simple is a clause of one x.p = <expr>.
	simple bool
}

func setClausePlanFor(ctx context.Context, clause string) *setClausePlan {
	return clauseAnalysisFor(ctx, clauseAnalysisSet, clause, func(clause string) *setClausePlan {
		return readSetClauses(ctx, expressionPart(clause).window(len("SET"), len(clause)).trimmed())
	})
}

// readSetClauses reads assignment lists as the SET clauses of one operator, applied
// in order. A list may chain SET clauses itself (a SET b). The applicators keep their
// boundaries, which properties_set depends on (setWrites). What is evaluated keeps
// where it starts in the clause that the lists are parts of.
func readSetClauses(ctx context.Context, lists ...expressionFragment) *setClausePlan {
	plan := &setClausePlan{}
	for _, list := range lists {
		for clause, next, ok := nextChainedSetClause(ctx, list, 0); ok; clause, next, ok = nextChainedSetClause(ctx, list, next) {
			plan.assignments = appendSetAssignments(plan.assignments, clause)
		}
	}
	for _, assignment := range plan.assignments {
		if plan.err = assignment.shapeError(); plan.err != nil {
			return plan
		}
	}
	plan.runs = setClauseRuns(plan.assignments)
	if len(plan.assignments) == 1 {
		only := plan.assignments[0]
		plan.simple = only.operator == "=" && only.property.text != ""
	}
	for _, run := range plan.runs {
		if !containsString(plan.targets, run.variable) {
			plan.targets = append(plan.targets, run.variable)
		}
	}
	return plan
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
	return e.pipelineApplySetPlan(ctx, rows, setClausePlanFor(ctx, clause), admitted)
}

func (e *StorageExecutor) pipelineApplySetPlan(ctx context.Context, rows []pipelineRow, plan *setClausePlan, admitted []pipelineClause) (*QueryStats, []pipelineRow, bool, error) {
	assignments := plan.assignments
	if len(assignments) == 0 {
		return nil, rows, false, nil
	}

	store := e.getStorage(ctx)
	stats := &QueryStats{}
	if plan.err != nil {
		return nil, rows, true, plan.err
	}
	simpleTarget, simpleProperty, simpleExpression := assignments[0].target, assignments[0].property.text, assignments[0].right
	targets, runs := plan.targets, plan.runs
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
	useSimplePropertyPath := plan.simple && auth.FineGrainedRequestFromContext(ctx) == nil
	// The admission each written variable's rows passed decides whether a
	// refreshed row still belongs to the statement; a variable without one is
	// never re-checked, and none is derived for a view that cannot lock.
	guards := e.pipelineWriteGuardsFor(ctx, store, admitted, targets)
	kept := rows[:0]
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, rows, true, err
		}
		// Each written entity is locked before its assignments are evaluated.
		stored, admittedRow, err := e.lockRowForWrite(ctx, store, row, targets, guards, len(kept) != 0, nil)
		if err != nil {
			return nil, rows, true, err
		}
		if !admittedRow {
			continue
		}
		rowCtx, nodes, rels := e.pipelineRowWriteContext(ctx, row)
		kept = append(kept, row)
		evalNodes := nodes
		if useSimplePropertyPath && len(stored) == 0 {
			if node := nodes[simpleTarget]; node != nil {
				value, err := e.setPropertyValue(rowCtx, simpleExpression, evalNodes, rels)
				if err != nil {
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
		states, handled, err := e.applySetRuns(rowCtx, runs, evalNodes, rels, stored, func(variable string) bool {
			_, bound := row[variable]
			return bound
		}, stateBuffer[:0])
		if !handled || err != nil {
			return nil, rows, handled, err
		}
		if err := e.persistSetEntities(ctx, store, states, stats, wrapSetError); err != nil {
			return nil, rows, true, err
		}
	}
	return stats, kept, true, nil
}

// validatePipelineSetAssignments statically checks SET assignment shapes for
// every route (it runs from validateSetClauseScope before execution): x = v,
// x.p = v, x[key] = v, x += map and x:L1:$(expr) with a bound-identifier
// target, a non-empty right-hand side, a parseable inline map for += and a
// valid label chain (setLabelChainItems). The source type of x = and x += is checked after the
// variables (setSourceTypeError, validateSetClauseScope). Forms are split by
// splitSetAssignment, the splitter the applicators use.
func validatePipelineSetAssignments(assignments []string) error {
	for _, assignment := range assignments {
		if err := readSetAssignment(expressionPart(assignment)).shapeError(); err != nil {
			return err
		}
	}
	return nil
}

// shapeError is the error of one assignment (validatePipelineSetAssignments).
func (assignment setAssignment) shapeError() error {
	if assignment.text == "" {
		return localizedError(localization.CypherMutationsSetAssignmentRequired(), nil)
	}
	right := assignment.right.text
	if assignment.operator == "" || !cyphertext.IsIdentifier(assignment.target) || right == "" {
		return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "invalid SET assignment: "+assignment.text)
	}
	if right == "$" {
		return localizedError(localization.CypherMutationsSetAssignmentParameterNameRequired(), nil)
	}
	switch assignment.operator {
	case "+=":
		if strings.HasPrefix(right, "{") {
			if _, err := parseSetMergeMapExpressionsStrict(right); err != nil {
				return localizedError(localization.CypherMutationsSetMergeParseFailed(err), err)
			}
		}
	case ":":
		// Static labels are checked here; a $(expr) item's value is read
		// at run time (chainLabelNames).
		if _, err := setLabelChainItems(assignment.right); err != nil {
			return err
		}
	}
	return nil
}

func pipelineSetOperation(variable string, assignments []setAssignment) string {
	for _, item := range assignments {
		assignment := item.text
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

// lockRowForWrite is what every clause and procedure that writes does with a row before
// it evaluates and writes: it locks what the row holds under targets, checks again what
// admitted the row, and settles what was read of the targets before.
//
// A commit that the statement's read already predated can make the admission false. The
// row is left out then, before anything is written for it (S54), or, with refuse, the
// statement ends with that error. A commit that a waited-for writer publishes afterwards
// keeps the row: it was current when the statement admitted it, and the change applies
// on top of that commit, as Neo4j's lock wait does. With refuse the condition is checked
// after a wait, too. wrote tells that the clause has written for an earlier row.
func (e *StorageExecutor) lockRowForWrite(ctx context.Context, store storage.Engine, row pipelineRow, targets []string, guards pipelineWriteGuards, wrote bool, refuse error) (stored storedImages, admitted bool, err error) {
	// A DELETE, which comes with refuse, stores nothing of what it locks.
	refreshed, stored, err := e.lockSetTargets(ctx, store, row, targets, guards, refuse == nil)
	if err != nil || len(refreshed) == 0 {
		return stored, err == nil, err
	}
	var recheck []string
	for _, target := range refreshed {
		// What was does not change, so a condition on an older version still holds.
		if (target.staleBefore || refuse != nil) && stored[target.variable] == nil {
			recheck = append(recheck, target.variable)
		}
	}
	admitted = true
	if len(recheck) != 0 {
		guards = guards.decidable(row, recheck, wrote)
		rowCtx, _, _ := e.pipelineRowWriteContext(ctx, row)
		if admitted, err = e.pipelineWriteGuardsHold(rowCtx, row, recheck, guards); err != nil {
			return stored, false, err
		}
		if !admitted && refuse != nil {
			return stored, false, refuse
		}
	}
	for _, target := range refreshed {
		if err := settleLockedTarget(ctx, store, row, target, guards[target.variable]); err != nil {
			return stored, false, err
		}
	}
	return stored, admitted, nil
}

// errDeleteAdmissionChanged refuses a DELETE whose condition no longer holds.
var errDeleteAdmissionChanged = fmt.Errorf("DELETE admission changed: %w", storage.ErrConflict)

// lockSetTargets prepares only entities that the SET owner will mutate. Bound
// MERGE actions use the same preparation before deciding whether to create, so
// waiting for an action's writer cannot leave that decision stale. Bare MERGE
// does not acquire unrelated endpoint body locks. For each entity it reports
// whether the lock replaced the row image with a peer's commit, and, for a
// variable whose admission can be re-checked (guarded), whether that commit
// was already published before the lock was requested (pipelineWriteGuards). With stores the
// clause stores what it locks, and gets whole images: those that the names hold, but for a
// name of an older version the present one, in stored.
func (e *StorageExecutor) lockSetTargets(ctx context.Context, store storage.Engine, row pipelineRow, targets []string, guards pipelineWriteGuards, stores bool) (locks []setTargetLock, stored storedImages, err error) {
	mutationReadsOf(ctx).beginRow()
	// The older versions come last: if the entity has a present name, too, that one is told
	// of a peer's commit.
	for _, older := range [...]bool{false, true} {
		for _, target := range targets {
			value, bound := row[target]
			if isHistoric(value) != older {
				continue
			}
			recheck := len(guards[target]) != 0 && !older
			// What is written is an image that the statement holds, never one beside it.
			if older {
				value = holdValue(ctx, store, presentImage(value))
				if stored == nil {
					stored = make(storedImages, 1)
				}
				stored[target] = value
			} else if bound {
				value = holdValue(ctx, store, value)
				row[target] = value
			}
			var state entityWriteLockState
			switch entity := value.(type) {
			case *storage.Node:
				state, err = lockNodeForWrite(ctx, store, entity, recheck)
			case *storage.Edge:
				state, err = lockEdgeForWrite(ctx, store, entity, recheck)
			}
			if err == nil && stores {
				err = e.readWholeForWrite(ctx, store, value)
			}
			if err != nil {
				return nil, nil, err
			}
			if state.refreshed {
				locks = append(locks, setTargetLock{variable: target, staleBefore: state.staleBefore, targets: targets})
			}
		}
	}
	return locks, stored, nil
}

// storedImages are what a clause stores for the names of a row that show an older version
// (db.temporal.asOf). Such a name goes on showing what was then, with what the statement
// assigns through it. What is stored is the present state with these assignments, and
// nothing else of the older one (N152-1502).
type storedImages map[string]interface{}

// node is what is stored for a name that shows shown.
func (stored storedImages) node(name string, shown *storage.Node) *storage.Node {
	if node, _ := entityOf(stored[name]); node != nil {
		return node
	}
	return shown
}

// edge is the same for a relationship.
func (stored storedImages) edge(name string, shown *storage.Edge) *storage.Edge {
	if _, edge := entityOf(stored[name]); edge != nil {
		return edge
	}
	return shown
}

func isHistoric(value interface{}) bool {
	node, edge := entityOf(value)
	return node.IsHistoric() || edge.IsHistoric()
}

func presentImage(older interface{}) interface{} {
	node, edge := entityOf(older)
	if node != nil {
		return node.Present()
	}
	return edge.Present()
}

// readWholeForWrite gives an image that is not whole, and every other one of its entity, what
// is stored. A name can hold such a one: MATCH reads no more than the statement asks for, a
// view leaves out what decay hides, and a search answers from what it has indexed, which
// knows nothing of this transaction. A write would take what is missing for removed
// (N152-1502). The statement has the write lock, so this is the state that its other reads
// show. What it has deleted has nothing to lose, and the clause itself says what becomes of
// it.
func (e *StorageExecutor) readWholeForWrite(ctx context.Context, store storage.Engine, value interface{}) error {
	switch entity := value.(type) {
	case *storage.Node:
		if entity == nil || entity.IsWhole() {
			return nil
		}
		whole, err := e.getQueryNode(ctx, store, entity.ID)
		if errors.Is(err, storage.ErrNotFound) {
			return nil
		} else if err != nil {
			return err
		}
		entity.TakeImage(whole)
		statementImagesOf(ctx).changedNode(entity)
	case *storage.Edge:
		if entity == nil || entity.IsWhole() {
			return nil
		}
		whole, err := store.GetEdge(ctx, entity.ID)
		queryprofile.EntityReadResult(queryprofile.Access(ctx, queryprofile.KindRelationshipByIDSeek, ""), whole, err)
		if errors.Is(err, storage.ErrNotFound) {
			return nil
		} else if err != nil {
			return err
		}
		entity.TakeImage(whole)
		statementImagesOf(ctx).changedEdge(entity)
	}
	return nil
}

// setTargetLock is one written variable whose write lock replaced its row
// image with a peer's commit, and whether that commit was already published
// before the lock was requested.
type setTargetLock struct {
	variable    string
	staleBefore bool
	// targets are all that the clause locks for a row before it reads anything of it.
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

// clauseDistance is how far after first a later clause of its statement starts, 0
// for clauses that no statement holds.
func clauseDistance(first, later pipelineClause) int {
	if !first.syntax.Valid() || !later.syntax.Valid() {
		return 0
	}
	from, _ := first.syntax.Span()
	to, _ := later.syntax.Span()
	return to - from
}

func (e *StorageExecutor) pipelinePlanCreateRow(ctx context.Context, row pipelineRow, clauses []pipelineClause, plan *createPlan) (pipelineRow, error) {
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
	for _, clause := range clauses {
		rowCtx := withValueBindings(ctx, newRow)
		written := pipelineClauseBodyPart(clause.text, "CREATE")
		pattern := written.text
		dynamic := hasDynamicToken(pattern)
		if dynamic {
			// Labels and types whose values depend on the row.
			// The places of a stretch of CREATE clauses count from its first one.
			written.start += clauseDistance(clauses[0], clause)
			resolved, err := e.resolveRowDynamicTokens(rowCtx, written, nodes, edges)
			if err != nil {
				return nil, err
			}
			pattern = resolved.Text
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

// mergeClausePlan is what the operator reads from a MERGE clause: its pattern and
// actions.
type mergeClausePlan struct {
	merge   bool // a MERGE clause
	dynamic bool // labels or types of the pattern have values of the row
	pattern expressionFragment
	// named is the pattern with the names that a row gave its computed labels and
	// types, over the one that was written; nil when both are the same.
	named *cyphertext.Source
	// onCreate and onMatch are the actions as one SET each, targets the
	// variables they write.
	onCreate, onMatch *mergeActionPlan
	targets           []string
	// relationship is a pattern with any, multiRelationship with several.
	relationship, multiRelationship bool
}

// placeInClause returns where the part of the pattern from start to end was written
// in the clause.
func (plan *mergeClausePlan) placeInClause(start, end int) int {
	if plan.named != nil {
		span, written := plan.named.OriginalSpan(cyphertext.Span{Start: start, End: end}, cyphertext.SourceExactBoundaries)
		if !written {
			return unplacedExpression
		}
		start = span.Start
	}
	return plan.pattern.startOf(start)
}

func (e *StorageExecutor) mergeClausePlanFor(ctx context.Context, clause string) *mergeClausePlan {
	return clauseAnalysisFor(ctx, clauseAnalysisMerge, clause, func(clause string) *mergeClausePlan {
		if !startsWithKeywordFold(strings.TrimSpace(clause), "MERGE") {
			return &mergeClausePlan{}
		}
		body := pipelineClauseBodyPart(clause, "MERGE")
		parts := mergeActionsFor(ctx, clause)
		return &mergeClausePlan{
			merge: true, dynamic: hasDynamicToken(parts.pattern), pattern: body.window(parts.spans.pattern.Start, parts.spans.pattern.End), relationship: containsRelationshipPattern(parts.pattern),
			onCreate: newMergeActionPlan(body, parts.spans.onCreate, parts.onCreate.len()), onMatch: newMergeActionPlan(body, parts.spans.onMatch, parts.onMatch.len()),
			targets:           pipelineSetTargetVariables(append(mergeActionAssignments(parts.onCreate), mergeActionAssignments(parts.onMatch)...)),
			multiRelationship: e.isMultiRelationshipPattern(parts.pattern),
		}
	})
}

// pipelineApplyMerge executes one MERGE per input row while retaining the row
// bindings for subsequent clauses. This preserves Cypher's row-at-a-time
// mutation semantics after UNWIND/WITH without duplicating MERGE behavior.
func (e *StorageExecutor) pipelineApplyMerge(ctx context.Context, rows []pipelineRow, clause string, admitted ...[]pipelineClause) ([]pipelineRow, *QueryStats, error) {
	return e.pipelineApplyMergePlan(ctx, rows, clause, e.mergeClausePlanFor(ctx, clause), admitted...)
}

func (e *StorageExecutor) pipelineApplyMergePlan(ctx context.Context, rows []pipelineRow, clause string, plan *mergeClausePlan, admitted ...[]pipelineClause) ([]pipelineRow, *QueryStats, error) {
	if plan.dynamic {
		start, end := plan.pattern.start, plan.pattern.start+len(plan.pattern.text)
		stats := &QueryStats{}
		out := make([]pipelineRow, 0, len(rows))
		for _, row := range rows {
			rowCtx, nodes, rels := e.pipelineRowWriteContext(ctx, row)
			resolved, err := e.resolveRowDynamicTokens(rowCtx, plan.pattern, nodes, rels)
			if err != nil {
				return nil, nil, err
			}
			// The actions stay those of the clause that was written, in its places.
			text := clause[:start] + resolved.Text + clause[end:]
			named := *e.mergeClausePlanFor(ctx, text)
			named.onCreate, named.onMatch, named.named = plan.onCreate, plan.onMatch, resolved
			produced, rowStats, err := e.pipelineApplyMergePlan(ctx, []pipelineRow{row}, text, &named, admitted...)
			if err != nil {
				return nil, nil, err
			}
			addQueryStats(stats, rowStats)
			out = append(out, produced...)
		}
		return out, stats, nil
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
	isMerge := plan.merge
	clausePattern, onCreate, onMatch := plan.pattern.text, plan.onCreate, plan.onMatch
	actionTargets, multiRelationship := plan.targets, plan.multiRelationship
	// Templates contain syntax only; row values stay in each prepared context.
	// Reuse the statement template until preparation changes that syntax.
	preparedTemplate, templatePattern := template, clausePattern
	store := e.getStorage(ctx)
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		ctx := withValueBindings(ctx, row)
		preparedPattern := clausePattern
		rowTemplate := template
		if isMerge && (!plan.relationship || template.usable && pipelineBoundMergeEndpoints(template, row)) {
			var prepareErr error
			ctx, preparedPattern, prepareErr = e.bindPatternProperties(ctx, clausePattern, row)
			if prepareErr != nil {
				return nil, nil, prepareErr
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
				if err := settleFound(ctx, store, nil, matches); err != nil {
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
		mergePattern := strings.TrimSpace(clause)
		if isMerge {
			mergePattern = preparedPattern
			// A whole-path MERGE: the pattern's matches with the row's
			// bindings, every one a row, or the whole pattern created,
			// reusing the bound nodes, as in Neo4j. Every relationship
			// pattern with an endpoint the row doesn't bind takes it (#509:
			// two matching paths are two rows); one with both endpoints
			// bound keeps the relationship route below.
			mergeWholePath := func() error {
				produced, pathStats, created, err := e.pipelineMergePath(ctx, row, mergePattern, plan.placeInClause, nodeContext, relContext)
				if err != nil {
					return err
				}
				addQueryStats(stats, pathStats)
				actions := onMatch
				if created {
					actions = onCreate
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
				startBound, err := mergeEndpointBinding(shape.startContent, row)
				if err != nil {
					return nil, nil, err
				}
				endBound, err := mergeEndpointBinding(shape.endContent, row)
				if err != nil {
					return nil, nil, err
				}
				if !startBound || !endBound {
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
						if err := settleFound(ctx, store, matches, nil); err != nil {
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
						if err := e.applyMergeActions(ctx, matchedRows, onMatch, stats); err != nil {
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
				_, holds, err := e.lockRowForWrite(ctx, store, row, actionTargets, guards, len(out) != 0, nil)
				if err != nil {
					return nil, nil, err
				}
				if !holds {
					continue
				}
				// A waited-for publisher may also have changed this pair's edges.
				identities.reset()
			}
			// Bound endpoints: every existing relationship that matches the
			// pattern is a row, and ON MATCH SET applies to each, as in
			// Neo4j. One lookup decides; only a pattern with no match reaches
			// the create path below.
			startNode := relationshipPattern.startNode
			endNode := relationshipPattern.endNode
			if startNode != nil && endNode != nil {
				matches, findErr := findParsedMergeRelationships(ctx, e.getStorage(ctx), identities, relationshipPattern, startNode, endNode)
				if findErr != nil {
					return nil, nil, findErr
				}
				if len(matches) > 0 {
					if err := settleFound(ctx, store, nil, matches); err != nil {
						return nil, nil, err
					}
					matchedRows := e.mergeRelationshipRows(ctx, row, nodeContext, relContext, relationshipPattern, startNode, endNode, matches)
					if onMatch != nil {
						// It can change identity values.
						identities.reset()
					}
					if err := e.applyMergeActions(ctx, matchedRows, onMatch, stats); err != nil {
						return nil, nil, err
					}
					out = append(out, matchedRows...)
					continue
				}
			}
		}
		boundEndpoints := relationshipPattern != nil &&
			relationshipPattern.startNode != nil && relationshipPattern.endNode != nil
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
		actions := onMatch
		actionStats := stats
		if patternCreated {
			actions = onCreate
		} else if patternNoOp {
			// Storage found a hidden predecessor, so ON CREATE completes the
			// transaction-visible candidate before the commit owner decides
			// semantic identity. The candidate stages no publication, and an
			// identical final image reports no CREATE/SET work; a different
			// image makes commit return a permanent client error.
			actions = onCreate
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
			startNode := relationshipPattern.startNode
			endNode := relationshipPattern.endNode
			if startNode != nil && endNode != nil {
				created := relContext[relationshipPattern.relVariable]
				var matches []*storage.Edge
				if created != nil && relationshipPattern.relVariable != "" {
					matches = []*storage.Edge{created}
					if patternNoOp {
						// A hidden candidate is a binding for this MERGE row only,
						// never a visible relationship match for a later row.
						identities.reset()
					} else if onCreate == nil {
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
		if actions != nil {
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
