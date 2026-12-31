package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// removeItem is one item of a REMOVE clause (parseRemoveItems): labels of a
// node (n:A:$(expr)), a property (n.p), or a dynamic property key (n[expr]).
type removeItem struct {
	variable string
	labels   []labelChainItem
	property string
	// key is the expression of n[expr]; its value names the property at run
	// time (dynamicPropertyKeyOf).
	key expressionFragment
}

// removeClausePlan is the reading of a REMOVE clause.
type removeClausePlan struct {
	items []removeItem
	err   error
}

// parseRemoveItems splits a REMOVE body at its top-level commas into items.
// Labels are read by the one label-chain reader (setLabelChainItems), so a
// malformed chain is an error, as is text that is none of the item forms
// (REMOVE n): Neo4j's SyntaxError. Expressions keep where they start in the
// clause that body is a part of.
func parseRemoveItems(body expressionFragment) ([]removeItem, error) {
	parts := appendExpressionParts(nil, body.text, false)
	items := make([]removeItem, 0, len(parts))
	for _, part := range parts {
		item := part.text
		if item == "" {
			continue
		}
		part.start = body.startOf(part.start)
		if variable, chain, hasLabels := splitNodeHead(item); hasLabels && cyphertext.IsIdentifier(variable) {
			labels, err := setLabelChainItems(part.window(len(item)-len(chain), len(item)))
			if err != nil {
				return nil, err
			}
			items = append(items, removeItem{variable: variable, labels: labels})
			continue
		}
		if receiver, key, ok := subscriptKey(part); ok {
			variable, _, _ := parseSetAssignmentTarget(receiver)
			if !cyphertext.IsIdentifier(variable) || key.text == "" {
				return nil, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidSyntax", localization.CypherMutationsRemoveItemInvalid(item))
			}
			items = append(items, removeItem{variable: variable, key: key})
			continue
		}
		receiver, inner, _, ok := staticPostfixSplit(item)
		variable := ""
		if ok {
			variable, _, _ = parseSetAssignmentTarget(receiver)
		}
		if !cyphertext.IsIdentifier(variable) {
			return nil, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidSyntax", localization.CypherMutationsRemoveItemInvalid(item))
		}
		items = append(items, removeItem{variable: variable, property: normalizePropertyKey(inner)})
	}
	return items, nil
}

// pipelineRemoveTargetVariables lists the variables a REMOVE clause writes, in
// first-appearance order. They are the write-locked targets of the clause,
// the same form SET's pipelineSetTargetVariables supplies.
func pipelineRemoveTargetVariables(items []removeItem) []string {
	seen := make(map[string]struct{}, len(items))
	targets := make([]string, 0, len(items))
	for _, item := range items {
		if item.variable == "" {
			continue
		}
		if _, duplicate := seen[item.variable]; duplicate {
			continue
		}
		seen[item.variable] = struct{}{}
		targets = append(targets, item.variable)
	}
	return targets
}

// pipelineApplyRemove applies a REMOVE clause to every row: each item's
// labels and dynamic keys are evaluated in the row's context
// (pipelineRowWriteContext), and each entity the clause names is stored once
// per row. A variable bound to null is skipped; a label item on a
// relationship is a TypeError (labelTargetTypeError). A removed property
// counts in properties_set when the entity had it, a removed label in
// labels_removed.
//
// Each row retains an immutable record header and rollback copies of the
// properties and labels it can change. Embedding arrays are shared.
func (e *StorageExecutor) pipelineApplyRemove(ctx context.Context, rows []pipelineRow, clause string, result *ExecuteResult) error {
	_, err := e.pipelineApplyAdmittedRemove(ctx, rows, clause, result, nil)
	return err
}

// pipelineApplyAdmittedRemove is pipelineApplyRemove for a REMOVE clause a
// statement admitted. The written entities are the clause's write-locked
// targets: the same lock, admission guard and refreshed-current-image owner
// that SET and DELETE use. A stale committed image the admission no longer
// admits drops that row before anything is removed for it.
func (e *StorageExecutor) pipelineApplyAdmittedRemove(ctx context.Context, rows []pipelineRow, clause string, result *ExecuteResult, admitted []pipelineClause) ([]pipelineRow, error) {
	plan := clauseAnalysisFor(ctx, clauseAnalysisRemove, clause, func(clause string) (plan removeClausePlan) {
		plan.items, plan.err = parseRemoveItems(expressionPart(clause).window(len("REMOVE"), len(clause)).trimmed())
		return plan
	})
	if plan.err != nil {
		return rows, plan.err
	}
	items := plan.items
	store := e.getStorage(ctx)
	// Only a dynamic label or key reads the row's other values.
	dynamic := false
	for _, item := range items {
		dynamic = dynamic || item.key.text != ""
		for _, label := range item.labels {
			dynamic = dynamic || label.expression != ""
		}
	}
	fineGrained := auth.FineGrainedRequestFromContext(ctx) != nil
	targets := pipelineRemoveTargetVariables(items)
	guards := e.pipelineWriteGuardsFor(ctx, store, admitted, targets)
	images := statementImagesOf(ctx)
	touched := make([]interface{}, 0, len(items))
	kept := rows[:0]
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return rows, err
		}
		// Each written entity is locked before its items are evaluated.
		stored, admittedRow, err := e.lockRowForWrite(ctx, store, row, targets, guards, len(kept) != 0, nil)
		if err != nil {
			return rows, err
		}
		if !admittedRow {
			// It removes nothing and leaves no row for later clauses.
			continue
		}
		rowCtx, nodes, rels := ctx, map[string]*storage.Node(nil), map[string]*storage.Edge(nil)
		if dynamic {
			rowCtx, nodes, rels = e.pipelineRowWriteContext(ctx, row)
		}
		kept = append(kept, row)
		removals := removeObservations{}
		touched = touched[:0]
		for _, item := range items {
			propertiesBefore, labelsBefore := result.Stats.PropertiesSet, result.Stats.LabelsRemoved
			switch entity := row[item.variable].(type) {
			case *storage.Node:
				if entity == nil {
					continue
				}
				node, state := removals.mutableNode(row, item.variable, stored.node(item.variable, entity))
				key, err := e.removeFromNode(rowCtx, store, node, entity, item, nodes, rels, result.Stats)
				if err != nil {
					restoreSetEntities(removals.states)
					return rows, err
				}
				if fineGrained && key != "" {
					state.recordProperty(key, false)
				}
				if fineGrained && key != "" || result.Stats.PropertiesSet != propertiesBefore || result.Stats.LabelsRemoved != labelsBefore {
					state.written += result.Stats.PropertiesSet - propertiesBefore
					touched = appendTouchedEntity(touched, node)
				}
				if entity != node && key != "" { // an older version shows it, too
					delete(entity.Properties, key)
				}
				images.changedNode(node)
			case *storage.Edge:
				if entity == nil {
					continue
				}
				if len(item.labels) > 0 {
					return rows, labelTargetTypeError("Relationship")
				}
				relationship, state := removals.mutableEdge(row, item.variable, stored.edge(item.variable, entity))
				key, err := e.removeProperty(rowCtx, relationship.Properties, item, nodes, rels, result.Stats)
				if err != nil {
					restoreSetEntities(removals.states)
					return rows, err
				}
				if fineGrained && key != "" {
					state.recordProperty(key, false)
				}
				if fineGrained && key != "" || result.Stats.PropertiesSet != propertiesBefore {
					state.written += result.Stats.PropertiesSet - propertiesBefore
					touched = appendTouchedEntity(touched, relationship)
				}
				if entity != relationship && key != "" {
					delete(entity.Properties, key)
				}
				images.changedEdge(relationship)
			}
		}
		for _, entity := range touched {
			switch typed := entity.(type) {
			case *storage.Node:
				state := removals.stateOfNode(typed)
				if err := mutateNodeWithObservation(ctx, store, state.before, typed, state.propertyWrites); err != nil {
					restoreSetEntities(removals.states)
					return rows, err
				}
				e.notifyNodeMutated(ctx, string(typed.ID))
			case *storage.Edge:
				state := removals.stateOfEdge(typed)
				if err := mutateEdgeWithObservation(ctx, store, state.beforeEdge, typed, state.propertyWrites); err != nil {
					restoreSetEntities(removals.states)
					return rows, err
				}
				e.notifyEdgeMutated(ctx, string(typed.ID))
			}
		}
	}
	return kept, nil
}

// removeObservations retains one pre-clause image per row entity. Its property
// map and labels are also the failure rollback fields.
type removeObservations struct {
	states []setEntityState
}

// mutableNode captures the row's existing entity once before REMOVE changes
// it. Rollback fields also form the immutable observation; embeddings are shared.
func (removals *removeObservations) mutableNode(row pipelineRow, variable string, entity *storage.Node) (*storage.Node, *setEntityState) {
	for index := range removals.states {
		if state := &removals.states[index]; state.node == entity {
			return entity, state
		}
	}
	before := observeNode(entity)
	before.Properties = cloneStringAnyMap(entity.Properties)
	before.Labels = append([]string(nil), entity.Labels...)
	removals.states = append(removals.states, setEntityState{
		variable: variable, node: entity, properties: before.Properties,
		labels: before.Labels, before: before,
	})
	return entity, &removals.states[len(removals.states)-1]
}

// mutableEdge captures only the relationship properties REMOVE can change.
func (removals *removeObservations) mutableEdge(row pipelineRow, variable string, entity *storage.Edge) (*storage.Edge, *setEntityState) {
	for index := range removals.states {
		if state := &removals.states[index]; state.relationship == entity {
			return entity, state
		}
	}
	before := observeEdge(entity)
	before.Properties = cloneStringAnyMap(entity.Properties)
	removals.states = append(removals.states, setEntityState{
		variable: variable, relationship: entity, properties: before.Properties,
		beforeEdge: before,
	})
	return entity, &removals.states[len(removals.states)-1]
}

func (removals *removeObservations) stateOfNode(node *storage.Node) *setEntityState {
	for index := range removals.states {
		if state := &removals.states[index]; state.node == node {
			return state
		}
	}
	return &setEntityState{node: node}
}

func (removals *removeObservations) stateOfEdge(edge *storage.Edge) *setEntityState {
	for index := range removals.states {
		if state := &removals.states[index]; state.relationship == edge {
			return state
		}
	}
	return &setEntityState{relationship: edge}
}

// appendTouchedEntity appends entity to touched unless it is there already.
func appendTouchedEntity(touched []interface{}, entity interface{}) []interface{} {
	for _, existing := range touched {
		if existing == entity {
			return touched
		}
	}
	return append(touched, entity)
}

// removeFromNode applies one REMOVE item to node: its labels (checked
// against the label policies) or one property. shown is what the name of node holds: node
// itself, or an older version of it.
func (e *StorageExecutor) removeFromNode(ctx context.Context, store storage.Engine, node, shown *storage.Node, item removeItem, nodes map[string]*storage.Node, rels map[string]*storage.Edge, stats *QueryStats) (string, error) {
	if len(item.labels) == 0 {
		return e.removeProperty(ctx, node.Properties, item, nodes, rels, stats)
	}
	labels, err := e.chainLabelNames(ctx, item.labels, nodes, rels)
	if err != nil {
		return "", err
	}
	if shown != node {
		shown.Labels, _ = removeNodeLabels(shown.Labels, labels)
	}
	before := node.Labels
	next, removed := removeNodeLabels(node.Labels, labels)
	if removed == 0 {
		return "", nil
	}
	node.Labels = next
	if err := validatePolicyOnLabelChange(ctx, store, node, before); err != nil {
		node.Labels = before
		return "", err
	}
	stats.LabelsRemoved += int(removed)
	return "", nil
}

// removeProperty removes the property one REMOVE item names (n.p, or the
// value of n[expr]) from properties.
func (e *StorageExecutor) removeProperty(ctx context.Context, properties map[string]interface{}, item removeItem, nodes map[string]*storage.Node, rels map[string]*storage.Edge, stats *QueryStats) (string, error) {
	name := item.property
	if item.key.text != "" {
		key, err := e.dynamicPropertyKeyOf(ctx, item.key, nodes, rels, true)
		if err != nil {
			return "", err
		}
		name = key
	}
	if _, exists := properties[name]; exists && name != "" {
		delete(properties, name)
		stats.PropertiesSet++
	}
	return name, nil
}

// pipelineRowWriteContext is the context a write clause (SET, REMOVE)
// evaluates a row's expressions in: the row's nodes and relationships as
// entity scopes, and its other values as variables. Request parameters keep
// their own namespace even when a row binds a variable with the same name.
func (e *StorageExecutor) pipelineRowWriteContext(ctx context.Context, row pipelineRow) (context.Context, map[string]*storage.Node, map[string]*storage.Edge) {
	nodes := make(map[string]*storage.Node)
	rels := make(map[string]*storage.Edge)
	var values map[string]interface{}
	for name, value := range row {
		switch entity := value.(type) {
		case *storage.Node:
			nodes[name] = entity
		case *storage.Edge:
			rels[name] = entity
		default:
			if values == nil {
				values = valueBindingsLayer(ctx, len(row))
			}
			values[name] = value
		}
	}
	rowCtx := ctx
	if values != nil {
		rowCtx = withValueBindings(rowCtx, values)
	}
	return rowCtx, nodes, rels
}
