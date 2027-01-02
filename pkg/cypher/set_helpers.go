// SET clause helpers for NornicDB Cypher.
//
// This file contains helper functions for processing SET clauses in Cypher queries.
// These functions handle property assignments, expression evaluation, and string
// operations used during SET operations.
//
// # SET Clause Syntax
//
// SET operations modify node and relationship properties:
//
//	SET n.name = 'Alice'           - Single property
//	SET n.name = 'Alice', n.age = 30  - Multiple properties
//	SET n += {name: 'Alice'}       - Map merge
//	SET n:Label                    - Add label
//
// # Expression Evaluation
//
// SET clauses can use various expressions:
//
//	SET n.id = randomUUID()                    - Function call
//	SET n.ts = timestamp()                     - Built-in function
//	SET n.name = 'prefix-' + toString(n.id)   - String concatenation
//	SET n.list = [1, 2, 3]                     - Array literal
//
// # ELI12
//
// Think of SET like filling out a form:
//
//	SET n.name = 'Alice'
//
// You're writing "Alice" in the "name" box on the form. These helper
// functions make sure the value goes in the right format:
//   - Strings stay as strings: 'hello' → "hello"
//   - Numbers become numbers: 42 → 42
//   - Arrays become lists: [1,2] → [1, 2]
//   - Functions run and give results: timestamp() → 1234567890
//
// # Neo4j Compatibility
//
// These helpers ensure SET clauses work identically to Neo4j.

package cypher

import (
	"context"
	"crypto/rand"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/orneryd/nornicdb/internal/contextslot"
	"github.com/orneryd/nornicdb/internal/cyphertext"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// applySetMapMergeToNode applies SET n += <expr>: every key of the map (or of
// the node / relationship) is written, and a null value removes the key.
// Row bindings from UNWIND / WITH are visible in the value scope.
// Non-map values are an error (setSourceMap). shown are images that get the same.
func (e *StorageExecutor) applySetMapMergeToNode(ctx context.Context, node *storage.Node, varName string, rightExpr expressionFragment, nodes map[string]*storage.Node, rels map[string]*storage.Edge, writes *setWrites, shown ...*storage.Node) error {
	if node == nil {
		return nil
	}
	if err := requireSetParameter(ctx, rightExpr.text); err != nil {
		return err
	}
	props, err := e.setSourceMap(ctx, &setEntityState{node: node}, rightExpr, "+=", nodes, rels)
	if err != nil {
		return err
	}
	writes.mapEntries(node.Properties, props, false)
	for k, v := range props {
		setNodeProperty(node, k, v)
		for _, image := range shown {
			if image != node {
				setNodeProperty(image, k, v)
			}
		}
	}
	return nil
}

// setNodeProperty sets a property on a node.
//
// setNodeProperty sets a property on a node.
//
// The "embedding" property is treated like any other property — it is stored in
// node.Properties and indexed normally. Managed embeddings (from WITH EMBEDDING
// or the background worker) are stored separately in node.ChunkEmbeddings via
// ApplyManagedEmbedding; storage keeps or invalidates them when the node is
// updated, by whether the change touches the embedding source (#963).
//
// # Parameters
//
//   - node: The node to update
//   - propName: The property name
//   - value: The value to set
func setNodeProperty(node *storage.Node, propName string, value interface{}) {
	if node.Properties == nil {
		node.Properties = make(map[string]interface{})
	}
	value = copyStoredPropertyValue(value)
	if value == nil {
		delete(node.Properties, propName)
		return
	}
	node.Properties[propName] = value
}

func setRelationshipProperty(relationship *storage.Edge, propName string, value interface{}) {
	if relationship.Properties == nil {
		relationship.Properties = make(map[string]interface{})
	}
	value = copyStoredPropertyValue(value)
	if value == nil {
		delete(relationship.Properties, propName)
		return
	}
	relationship.Properties[propName] = value
}

// refillProperties gives an entity other properties in the map that its images share.
func refillProperties(properties *map[string]interface{}, now map[string]interface{}) {
	if *properties == nil {
		*properties = now
		return
	}
	clear(*properties)
	maps.Copy(*properties, now)
}

func setPropertyMap(properties map[string]interface{}) map[string]interface{} {
	result := make(map[string]interface{}, len(properties))
	for key, value := range properties {
		if value != nil {
			result[key] = copyStoredPropertyValue(value)
		}
	}
	return result
}

// copyStoredPropertyValue gives a writer ownership of a generic property list.
// Its elements were already normalized and validated by storablePropertyValue;
// storage copies typed slices at its own boundary, as before.
func copyStoredPropertyValue(value interface{}) interface{} {
	if list, ok := value.([]interface{}); ok {
		copied := make([]interface{}, len(list))
		copy(copied, list)
		return copied
	}
	return value
}

// propertyMapForSetValue implements Cypher's entity-as-property-map semantics
// for SET target = source while keeping general map coercion strict elsewhere.
func propertyMapForSetValue(value interface{}) (map[string]interface{}, bool) {
	switch entity := value.(type) {
	case *storage.Node:
		if entity == nil {
			return nil, false
		}
		return entity.Properties, true
	case *storage.Edge:
		if entity == nil {
			return nil, false
		}
		return entity.Properties, true
	default:
		return toStringAnyMap(value)
	}
}

func parseSetAssignmentTarget(target string) (variable string, property string, hasProperty bool) {
	target = strings.TrimSpace(target)
	if base, prop, ok := splitPostfixPropertyAccess(target); ok {
		for {
			inner, wrapped := stripEnclosingExpressionParentheses(base)
			if !wrapped {
				break
			}
			base = strings.TrimSpace(inner)
		}
		return strings.TrimSpace(base), prop, true
	}
	for {
		inner, wrapped := stripEnclosingExpressionParentheses(target)
		if !wrapped {
			break
		}
		target = strings.TrimSpace(inner)
	}
	return target, "", false
}

// splitSetAssignments splits a SET clause into individual assignments,
// respecting quotes and nesting in (), [] and {} (function calls, list literals
// such as embeddings, and map literals).
//
// # Parameters
//
//   - setClause: The SET clause string (without "SET" keyword)
//
// # Returns
//
//   - Slice of individual assignments
//
// # Example
//
//	splitSetAssignments("n.name = 'Alice', n.age = 30")
//	// Returns: ["n.name = 'Alice'", "n.age = 30"]
//
//	splitSetAssignments("n.name = concat('a', 'b'), n.x = 1")
//	// Returns: ["n.name = concat('a', 'b')", "n.x = 1"]
//
//	splitSetAssignments("n.embedding = [0.1, 0.2], n.dim = 4")
//	// Returns: ["n.embedding = [0.1, 0.2]", "n.dim = 4"]
func splitSetAssignments(setClause string) []string {
	return splitTopLevelCommaKeepEmpty(setClause)
}

// appendSetAssignments reads the assignments of one SET clause, list, and appends
// them. What they evaluate keeps where it starts in the clause that list is a part of.
func appendSetAssignments(assignments []setAssignment, list expressionFragment) []setAssignment {
	parts, first := newTopLevelCommaIterator(list.text, true), true
	for part, ok := parts.next(); ok; part, ok = parts.next() {
		part.start = list.startOf(part.start)
		assignment := readSetAssignment(part)
		assignment.first, first = first, false
		assignments = append(assignments, assignment)
	}
	return assignments
}

// hasConcatOperator checks if the expression has a + operator outside of quotes.
// This prevents infinite recursion when property values contain " + " in text.
//
// # Parameters
//
//   - expr: The expression to check
//
// # Returns
//
//   - true if + operator exists at top level
func (e *StorageExecutor) hasConcatOperator(expr string) bool {
	parenDepth := 0

	for i := 0; i < len(expr); i++ {
		if end, quoted := skipCypherLexicalToken(expr, i); quoted {
			i = end - 1
			continue
		}
		c := rune(expr[i])
		switch {
		case c == '(':
			parenDepth++
		case c == ')':
			parenDepth--
		case c == '+' && parenDepth == 0:
			// Check for space before and after (to avoid matching ++ or += etc)
			hasBefore := i > 0 && cyphertext.IsWhitespaceAt(expr, i-1)
			hasAfter := i < len(expr)-1 && cyphertext.IsWhitespaceAt(expr, i+1)
			if hasBefore && hasAfter {
				return true
			}
		}
	}
	return false
}

// splitFunctionArgs splits a function call's argument text at its top-level
// commas with the shared splitter (splitTopLevelComma): a comma inside
// quotes, a quoted name or a (), [] or {} group belongs to its argument, so
// a map literal with several keys is one argument. The arguments are
// trimmed; an empty last one is dropped.
func (e *StorageExecutor) splitFunctionArgs(args string) []string {
	return splitTopLevelComma(args)
}

// generateUUID generates a simple UUID-like string.
//
// Uses crypto/rand for cryptographically secure random bytes.
//
// # Returns
//
//   - A UUID-formatted string
func (e *StorageExecutor) generateUUID() string {
	// Use crypto/rand for proper UUID
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// persistSetEntities stores the entities a SET clause wrote (applySetRuns)
// and counts what it wrote in stats (which may be nil): every route stores
// SET's writes this one way. An entity the clause left as it was isn't
// stored, though its writes count (Neo4j counts writes, not changes); a
// node whose labels changed is checked against the label policies first.
// On an error the entity is restored and the error is wrapped by its caller
// (wrap).
//
// Every entity is stored as an update observed from its state before the
// clause (setEntityState.before and beforeEdge): the label policy check reads
// that state's labels, and storage receives that observation instead of
// reconstructing it from the entity the clause already changed.
func (e *StorageExecutor) persistSetEntities(ctx context.Context, store storage.Engine, states []setEntityState, stats *QueryStats, wrap func(state setEntityState, err error) error) error {
	deleted := contextslot.Get[deletedEntities](ctx)
	for index := range states {
		state := &states[index]
		if stats != nil {
			stats.PropertiesSet += state.written
		}
		if node := state.node; node != nil {
			labelsAdded := addedLabelCount(state.labels, node.Labels)
			if labelsAdded == 0 && len(state.propertyWrites.Keys) == 0 && !state.propertyWrites.Replace && changedPropertyCount(state.properties, node.Properties) == 0 {
				continue
			}
			if deleted.contains(node) {
				// The statement deleted this node itself: Neo4j counts the
				// assignments but stores nothing on it, and the row keeps the
				// deleted node's empty view (deletedEntities). Adding a label
				// reads the deleted node's labels, so it is the statement's
				// deleted-entity error.
				refillProperties(&node.Properties, state.properties)
				node.Labels = state.labels
				if labelsAdded > 0 {
					return deletedEntityReadFailure(ctx, node, deletedEntityLabels)
				}
				continue
			}
			state.before = observeNode(node)
			state.before.Properties = state.properties
			state.before.Labels = state.labels
			restore := func() {
				refillProperties(&node.Properties, state.properties)
				node.Labels = state.labels
			}
			if labelsAdded > 0 {
				if err := validatePolicyOnLabelChange(ctx, store, node, state.before.Labels); err != nil {
					restore()
					return err
				}
			}
			if stats != nil {
				stats.LabelsAdded += labelsAdded
			}
			if err := mutateNodeWithObservation(ctx, store, state.before, node, state.propertyWrites); err != nil {
				restore()
				return wrap(*state, err)
			}
			e.notifyNodeMutated(ctx, string(node.ID))
			continue
		}
		relationship := state.relationship
		if len(state.propertyWrites.Keys) == 0 && !state.propertyWrites.Replace && changedPropertyCount(state.properties, relationship.Properties) == 0 {
			continue
		}
		if deleted.contains(relationship) {
			// A deleted relationship keeps its identity, type and endpoints
			// but no properties: the assignment is counted and dropped
			// (deletedEntities).
			refillProperties(&relationship.Properties, state.properties)
			continue
		}
		state.beforeEdge = observeEdge(relationship)
		state.beforeEdge.Properties = state.properties
		if err := mutateEdgeWithObservation(ctx, store, state.beforeEdge, relationship, state.propertyWrites); err != nil {
			refillProperties(&relationship.Properties, state.properties)
			return wrap(*state, err)
		}
		e.notifyEdgeMutated(ctx, string(relationship.ID))
	}
	return nil
}

// setRun is what Neo4j applies at once of a SET clause: consecutive property
// assignments to one variable, or one assignment of another kind. What an
// assignment evaluates keeps where it starts in the clause: a reading of the
// clause is shared by every clause with that text, and each has its own place in
// the statement.
type setRun struct {
	variable    string
	assignments []setAssignment
}

// setClauseRuns are the runs of the SET clauses that assignments are of, in order, and the
// only place that divides them. Neo4j applies a SET clause's items in order, a run of
// property assignments to one variable at once (setPropertyRun): SET n.a = 1, m.b = n.a
// reads the new n.a, while SET n.a = 1, n.b = n.a reads the old one (#907). A map, a whole
// entity and a label chain are a run each. A chained SET clause (SET a SET b) starts a new
// one.
func setClauseRuns(assignments []setAssignment) []setRun {
	var runs []setRun
	for start, end := 0, 0; start < len(assignments); start = end {
		target, properties := assignments[start].target, assignments[start].property.text != ""
		for end = start + 1; properties && end < len(assignments) && assignments[end].target == target && assignments[end].property.text != "" && !assignments[end].first; end++ {
		}
		runs = append(runs, setRun{variable: target, assignments: assignments[start:end:end]})
	}
	return runs
}

// setEntityState retains the fields a SET clause may change. Its immutable
// observation reuses the existing rollback copies rather than copying embeddings.
type setEntityState struct {
	variable       string
	node           *storage.Node
	relationship   *storage.Edge
	properties     map[string]interface{}
	labels         []string
	before         *storage.Node
	beforeEdge     *storage.Edge
	written        int
	propertyWrites storage.PropertyWriteIntent
}

// applySetRuns applies a SET clause's runs (setClauseRuns) in order to the
// nodes and relationships they name, and returns the entities written,
// first written first, appended to states (a caller's buffer). A run on a variable bound to null does nothing; a
// run on a variable that names no entity reports ok false. On an error,
// every entity is restored to its state before the clause.
func (state *setEntityState) recordProperty(key string, set bool) {
	if state.propertyWrites.Keys == nil {
		state.propertyWrites.Keys = make(map[string]bool)
	}
	state.propertyWrites.Keys[key] = state.propertyWrites.Keys[key] || set
}

// holds reports whether state is that of the entity that a name holds.
func (state *setEntityState) holds(node *storage.Node, relationship *storage.Edge) bool {
	switch {
	case node != nil && state.node != nil:
		return node == state.node || node.ID == state.node.ID && sameImageDatabase(node.RuntimeMetadata().Database, state.node.RuntimeMetadata().Database)
	case relationship != nil && state.relationship != nil:
		return relationship == state.relationship || relationship.ID == state.relationship.ID && sameImageDatabase(relationship.Database, state.relationship.Database)
	}
	return false
}

func (e *StorageExecutor) applySetRuns(ctx context.Context, runs []setRun, nodes map[string]*storage.Node, rels map[string]*storage.Edge, stored storedImages, isNull func(variable string) bool, states []setEntityState) ([]setEntityState, bool, error) {
	images := statementImagesOf(ctx)
	for _, run := range runs {
		node, relationship := nodes[run.variable], rels[run.variable]
		if node == nil && relationship == nil {
			if isNull(run.variable) {
				continue
			}
			restoreSetEntities(states)
			return nil, false, nil
		}
		shownNode, shownRelationship := node, relationship
		node, relationship = stored.node(run.variable, node), stored.edge(run.variable, relationship)
		older := node != shownNode || relationship != shownRelationship
		target := -1
		for index := range states {
			// Two names can hold one entity: it is stored once, with all that the
			// clause gives it.
			if states[index].holds(node, relationship) {
				target = index
				node, relationship = states[index].node, states[index].relationship
				break
			}
		}
		if target < 0 {
			state := setEntityState{variable: run.variable, node: node, relationship: relationship}
			if node != nil {
				state.properties = cloneStringAnyMap(node.Properties)
				state.labels = append([]string(nil), node.Labels...)
			} else {
				state.properties = cloneStringAnyMap(relationship.Properties)
			}
			states = append(states, state)
			target = len(states) - 1
		}
		if !older {
			shownNode, shownRelationship = node, relationship
		}
		var written int
		var err error
		if node != nil {
			written, err = e.applySetToNodeWithContext(ctx, shownNode, run.variable, run.assignments, nodes, rels, &states[target])
		} else {
			written, err = e.applySetToRelationshipWithContext(ctx, shownRelationship, run.variable, run.assignments, nodes, rels, &states[target])
		}
		states[target].written += written
		if err != nil {
			restoreSetEntities(states)
			return nil, true, err
		}
		// The next assignment reads it under every name.
		images.changedNode(node)
		images.changedEdge(relationship)
	}
	return states, true, nil
}

// restoreSetEntities puts the entities a SET clause wrote back as they were
// before it, also in the images that share their maps.
func restoreSetEntities(states []setEntityState) {
	// Two names can hold one image: the first state is the one before the clause.
	for _, written := range slices.Backward(states) {
		if written.node != nil {
			refillProperties(&written.node.Properties, written.properties)
			written.node.Labels = written.labels
		} else {
			refillProperties(&written.relationship.Properties, written.properties)
		}
	}
}
