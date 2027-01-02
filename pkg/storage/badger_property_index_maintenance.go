package storage

// Property-index maintenance: deterministic, DDL-driven.
//
// The SchemaManager keeps a map of (label, property) → PropertyIndex
// populated by the user's `CREATE INDEX … FOR (n:Label) ON (n.prop)` DDL.
// Every node mutation — CreateNode, UpdateNode (with a known old node),
// DeleteNode — must be reflected in the indexes synchronously. Without
// that, reads that consult the index silently return empty — NOT because
// the value is absent, but because the maintenance path never ran.
//
// Rules:
//   - Walk each label on the node and each property present on the node.
//   - Consult `MaintainsPropertyIndex(label, property)` to decide whether
//     the (label, property) pair is indexed (filled or not, #875).
//   - Every write moves the node from its old entries to its new ones with
//     one CompositeIndex.ReplaceNode per index (replaceNodeIndexEntries), so
//     a concurrent seek never misses a node in between, and an unchanged key
//     is never removed.
//   - Namespace is derived from the node ID prefix (see
//     extractNamespaceFromID) so the correct SchemaManager is used.
//   - A value with no index key (null, byte arrays, ...) is simply not
//     filed, so a bulk CREATE is never blocked. A failed replacement is
//     logged (via the engine logger) and NOT returned; the caller can still
//     detect failure via end-to-end correctness checks.
//   - ReplaceNode's keys belong to the write the engine already accepted, so
//     maintenance passes context.Background() rather than a request's
//     context.
//
// This file deliberately stays storage-local — it references only
// *BadgerEngine / *SchemaManager / *Node, no cypher / knowledgepolicy
// imports.

import (
	"context"
	"log/slog"
	"slices"
)

// publishIndexMembership consumes the canonical before/final frame once per
// entity. The operation stream is reserved for counts and notifications.
func (b *BadgerEngine) publishIndexMembership(states commitStates) {
	b.publishNodeIndexMembership(states)
	b.publishRelationshipIndexMembership(states)
}

func (b *BadgerEngine) publishNodeIndexMembership(states commitStates) {
	if len(states.nodes) == 0 {
		return
	}
	changes := b.nodeIndexHistory.changesOf(states)
	for id, pair := range states.nodes {
		schema := b.schemaForNodeID(id)
		if schema == nil {
			continue
		}
		b.replaceNodeIndexEntries(id, pair.before, pair.after, schema, changes)
	}
}

// replaceNodeIndexEntries is the one index-maintenance step of every node
// write: for each equality index covering a label of the old or the new body,
// it replaces the node's old entries with its new ones in one
// CompositeIndex.ReplaceNode. A nil body is no entries (create: no old body;
// delete: no new body); an index whose label only one body carries gets only
// that side. changes keeps the old entries for older open transactions.
func (b *BadgerEngine) replaceNodeIndexEntries(id NodeID, oldNode, newNode *Node, sm *SchemaManager, changes nodeIndexChanges) {
	var oldLabels, newLabels []string
	var oldProperties, newProperties map[string]interface{}
	if oldNode != nil {
		oldLabels, oldProperties = oldNode.Labels, oldNode.Properties
	}
	if newNode != nil {
		newLabels, newProperties = newNode.Labels, newNode.Properties
	}
	replace := func(label string) {
		before := oldProperties
		if !slices.Contains(oldLabels, label) {
			before = nil
		}
		after := newProperties
		if !slices.Contains(newLabels, label) {
			after = nil
		}
		for _, idx := range sm.GetCompositeIndexesForLabel(label) {
			if idx == nil {
				continue
			}
			// The keys belong to a write the engine already accepted, so the
			// replacement has that write's lifetime: it cannot cancel.
			if err := idx.replaceNode(context.Background(), id, before, after, changes); err != nil {
				b.log.Warn("composite index replace failed",
					slog.String("component", "storage"),
					slog.String("label", label),
					slog.String("index", idx.Name),
					slog.String("error", err.Error()))
			}
		}
	}
	for _, label := range newLabels {
		replace(label)
	}
	for _, label := range oldLabels {
		if !slices.Contains(newLabels, label) {
			replace(label)
		}
	}
}

// schemaForNodeID returns the SchemaManager for the namespace extracted
// from a node ID (e.g. "nornic:abc" → "nornic"). Unnamespaced IDs fall
// back to the default namespace.
func (b *BadgerEngine) schemaForNodeID(id NodeID) *SchemaManager {
	ns := extractNamespaceFromID(string(id))
	if ns == "" {
		return nil
	}
	b.schemasMu.RLock()
	sm := b.schemas[ns]
	b.schemasMu.RUnlock()
	return sm
}
