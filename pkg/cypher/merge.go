// MERGE clause implementation for NornicDB.
// This file contains MERGE execution, compound queries, and context-aware operations.

package cypher

import (
	"context"
	"errors"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"sort"

	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

func mergeNodeHasLabels(node *storage.Node, labels []string) bool {
	for _, label := range labels {
		found := false
		for _, nodeLabel := range node.Labels {
			if nodeLabel == label {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func mergeNodeMatches(node *storage.Node, labels []string, props map[string]interface{}) bool {
	if node == nil {
		return false
	}
	if len(labels) > 0 && !mergeNodeHasLabels(node, labels) {
		return false
	}
	return nodePropertiesMatch(node, props)
}

func mergeCreateConflict(err error) bool {
	if errors.Is(err, storage.ErrAlreadyExists) {
		return true
	}
	return strings.Contains(lowerASCII(err.Error()), "already exists")
}

func cloneNodePropertiesMap(in map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// prepareMergeKeys readies a transaction for a MERGE lookup of a node with
// labels and props, so concurrent MERGEs of a uniquely constrained key behave
// as in Neo4j: one creates the node and the others wait for it and match it
// (#961). It uses the storage.MergeNodePreparer capability of the statement's
// storage, so every transactional view admits keys the same way. A MERGE whose
// statement writes the node it matches (write) also waits for a concurrent
// writer of the node, then writes on top of its commit
// (PrepareMergeNodeForWrite, NOR-117). Storage without a transaction admits
// nothing.
func (e *StorageExecutor) prepareMergeKeys(ctx context.Context, store storage.Engine, labels []string, props map[string]interface{}, write bool) error {
	if err := validateUserNodeLabels(labels); err != nil {
		return err
	}
	preparer, ok := store.(storage.MergeNodePreparer)
	if !ok || len(labels) == 0 || len(props) == 0 {
		return nil
	}
	if write {
		if err := preparer.PrepareMergeNodeForWrite(ctx, labels, props); err != nil {
			return err
		}
	} else if err := preparer.PrepareMergeNode(ctx, labels, props); err != nil {
		return err
	}
	if !write {
		// A MERGE that already matches the transaction's visible population
		// must keep that population pinned. Peer-created matches are admitted
		// only when this MERGE would otherwise create a duplicate node.
		if w, ok := nativeTransactionView(store); ok && w.owner != nil && w.tx != nil {
			current, err := w.tx.CurrentNodeIndexMatchesSnapshot(ctx)
			if err != nil {
				return err
			}
			if !current {
				matches, _, err := e.findMergeNodesScanned(ctx, store, labels, props)
				if err != nil {
					return err
				}
				if len(matches) > 0 {
					return nil
				}
			}
		}
	}
	return e.prepareNewPropertyTargets(ctx, store, labels, props)
}

func (e *StorageExecutor) loadMergeCandidateNodes(ctx context.Context, store storage.Engine, ids []storage.NodeID) ([]*storage.Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	out := make([]*storage.Node, 0, len(ids))
	seen := make(map[storage.NodeID]struct{}, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		n, err := e.getQueryNode(ctx, store, id)
		if err != nil || n == nil {
			continue
		}
		out = append(out, n)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func mergePropertyNamesSorted(props map[string]interface{}) []string {
	names := make([]string, 0, len(props))
	for prop := range props {
		names = append(names, prop)
	}
	sort.Strings(names)
	return names
}

func mergeIndexMatchesAllProperties(idx *storage.CompositeIndex, props map[string]interface{}) bool {
	if idx == nil || len(idx.Properties) != len(props) {
		return false
	}
	for _, prop := range idx.Properties {
		if _, ok := props[prop]; !ok {
			return false
		}
	}
	return true
}

func compositeLookupValues(idx *storage.CompositeIndex, props map[string]interface{}) []interface{} {
	values := make([]interface{}, 0, len(idx.Properties))
	for _, prop := range idx.Properties {
		values = append(values, props[prop])
	}
	return values
}

// mergeCandidatePopulation reads the node population a MERGE compares its
// pattern against when no index answers for it - the smallest written label's
// nodes, or every node for a pattern without labels - and reports it before the
// residual pattern matching narrows it. The record is the canonical scan it is,
// under the same kind and label the clause scanner reports, so a MERGE that
// admitted one node of five reports the five it read.
func mergeCandidatePopulation(ctx context.Context, store storage.Engine, labels []string) ([]*storage.Node, error) {
	kind, detail := profileKindAllNodesScan, ""
	var (
		candidates []*storage.Node
		err        error
	)
	if len(labels) > 0 {
		kind, detail = profileKindNodeByLabelScan, nodeScanLabels(ctx, store, labels)[0]
		candidates, err = store.GetNodesByLabel(ctx, detail)
	} else {
		candidates, err = store.AllNodes(ctx)
	}
	if err != nil {
		return nil, err
	}
	queryprofile.EntityPopulation(ctx, kind, detail, candidates)
	return candidates, nil
}

// findMergeNode is the last read of a MERGE before it creates the node: the
// first match, nil if there is none. An index that lists none is checked against
// the pattern's other indexes (mergeNodeIndexedCandidateIDs).
func (e *StorageExecutor) findMergeNode(ctx context.Context, store storage.Engine, labels []string, props map[string]interface{}) (*storage.Node, error) {
	matches, _, err := e.readMergeNodes(ctx, store, labels, props, true)
	if err != nil || len(matches) == 0 {
		return nil, err
	}
	return matches[0], nil
}

// findMergeNodesScanned returns every node that matches a MERGE node pattern in
// store's view, and whether it read the pattern's whole label (or its complete
// pinned equality population) for that. After an index answered that there is
// none, the MERGE asks once more before it creates the node, for one that
// another client has committed meanwhile; after a scan it does not.
//
// There is no global AllNodes() fallback for a pattern with labels (#640,
// #694): the label index and the schema lookups are transactionally maintained
// and authoritative. Scanning every node for each creating MERGE row made bulk
// MERGE ingestion quadratic (85 ms per row at 20k nodes), while Neo4j bounds
// the lookup to the label's own scan.
func (e *StorageExecutor) findMergeNodesScanned(ctx context.Context, store storage.Engine, labels []string, props map[string]interface{}) (matches []*storage.Node, scanned bool, err error) {
	return e.readMergeNodes(ctx, store, labels, props, false)
}

func (e *StorageExecutor) readMergeNodes(ctx context.Context, store storage.Engine, labels []string, props map[string]interface{}, beforeCreate bool) (matches []*storage.Node, scanned bool, err error) {
	matches, err = lookedUp(ctx, store, func(ctx context.Context) (found []*storage.Node, err error) {
		found, scanned, err = e.scanMergeNodes(ctx, store, labels, props, beforeCreate)
		return found, err
	}, eachNode)
	return matches, scanned, err
}

func (e *StorageExecutor) scanMergeNodes(ctx context.Context, store storage.Engine, labels []string, props map[string]interface{}, beforeCreate bool) (matches []*storage.Node, scanned bool, err error) {
	ids, indexed, err := e.mergeNodeIndexedCandidateIDs(ctx, store, labels, props, beforeCreate)
	if err != nil {
		return nil, false, err
	}
	if indexed {
		matches = make([]*storage.Node, 0, len(ids))
		candidates, err := e.loadMergeCandidateNodes(ctx, store, ids)
		if err != nil {
			return nil, false, err
		}
		for _, n := range candidates {
			if mergeNodeMatches(n, labels, props) {
				matches = append(matches, n)
			}
		}
		return matches, false, nil
	}
	lookup, hasEqualityLookup := store.(storage.TransactionEqualityLookup)
	wrapper, transactional := store.(*transactionStorageWrapper)
	if transactional {
		lookup, hasEqualityLookup = wrapper.tx, true
	}
	if hasEqualityLookup && len(labels) > 0 && len(props) > 0 {
		// Resolve the same native transaction owner used by property/composite
		// lookups; namespace binding and user projection belong to this query.
		if transactional && wrapper.namespace != "" {
			if err := wrapper.tx.SetNamespace(wrapper.namespace); err != nil {
				return nil, false, err
			}
		}
		// The read's population is the pattern label's own: the same label the
		// scan below would read.
		label := nodeScanLabels(ctx, store, labels)[0]
		candidates, complete, lookupErr := lookup.LookupNodesByEquality(ctx, label, props)
		if lookupErr != nil {
			return nil, false, lookupErr
		}
		if complete {
			if transactional && wrapper.namespace != "" {
				candidates, lookupErr = projectTransactionRead(ctx, wrapper, candidates, nil, readScanned)
				if lookupErr != nil {
					return nil, false, lookupErr
				}
			}
			e.markMergeScanFallbackUsed()
			// This equality lookup returned candidates, not the whole label.
			// Count the delivered population before the language predicate;
			// do not describe the selective lookup as a label scan.
			queryprofile.EntityPopulation(ctx, "NodeEqualityLookup", label, candidates)
			for _, candidate := range candidates {
				if mergeNodeMatches(candidate, labels, props) {
					matches = append(matches, candidate)
				}
			}
			return matches, true, nil
		}
	}
	if len(labels) > 0 && len(props) > 0 {
		e.markMergeScanFallbackUsed()
	}
	candidates, err := mergeCandidatePopulation(ctx, store, labels)
	if err != nil {
		return nil, false, err
	}

	matches = make([]*storage.Node, 0, len(candidates))
	for _, candidate := range candidates {
		if mergeNodeMatches(candidate, labels, props) {
			matches = append(matches, candidate)
		}
	}
	return matches, true, nil
}

// mergeIndexRead is readNodeIndex for a MERGE. A property index and a constraint
// file a duration under a key of its own for every value they are given, so that
// no lookup finds one: their miss is no answer. A composite index files it by its
// text.
func mergeIndexRead(ctx context.Context, store storage.Engine, schema *storage.SchemaManager, read nodeIndexRead, values ...interface{}) ([]storage.NodeID, bool, error) {
	ids, answered, err := readNodeIndex(ctx, store, schema, read, values...)
	if read.composite == nil && len(ids) == 0 && cypherValueKindOf(values[0]) == valueKindDuration {
		answered = false
	}
	return ids, answered, err
}

// mergeNodeIndexedCandidateIDs returns the candidate node IDs for a MERGE node
// pattern from the schema, and whether the schema answered: a unique
// constraint on one of the pattern's properties (at most one node holds a
// value), a composite index covering every pattern property, or the smallest
// single-property index result. When it answers, every node matching the
// pattern is among the candidates, so findMergeNodesScanned needs no label scan
// (#640, #694). It answers nothing for a pattern without labels or properties,
// and nothing when no index keeps the pattern's values.
//
// The first index that answers decides. beforeCreate asks on after one that
// lists no node, so that an index that was declared after the nodes and lists
// none of them makes no duplicate.
func (e *StorageExecutor) mergeNodeIndexedCandidateIDs(ctx context.Context, store storage.Engine, labels []string, props map[string]interface{}, beforeCreate bool) ([]storage.NodeID, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if len(labels) == 0 || len(props) == 0 {
		return nil, false, nil
	}
	schema := store.GetSchema()
	if schema == nil {
		return nil, false, nil
	}
	// A uniqueness constraint answers for any pattern label, an ordinary index
	// for the first.
	answered := false
	for _, uniqueLabel := range labels {
		for _, prop := range mergePropertyNamesSorted(props) {
			ids, answers, err := mergeIndexRead(ctx, store, schema, nodeIndexRead{label: uniqueLabel, property: prop, unique: true}, props[prop])
			if err != nil {
				return nil, false, err
			}
			if answers {
				e.markMergeSchemaLookupUsed()
				if len(ids) > 0 || !beforeCreate {
					return ids, true, nil
				}
				answered = true
			}
		}
	}
	label := labels[0]
	indexes, err := schema.SeekableCompositeIndexesForLabel(ctx, label)
	if err != nil {
		return nil, false, err
	}
	for _, idx := range indexes {
		if len(idx.Properties) == 1 || !mergeIndexMatchesAllProperties(idx, props) {
			continue // the loop below reads the indexes of one property
		}
		ids, answers, err := mergeIndexRead(ctx, store, schema, nodeIndexRead{label: label, composite: idx, full: true}, compositeLookupValues(idx, props)...)
		if err != nil {
			return nil, false, err
		}
		if answers {
			e.markMergeSchemaLookupUsed()
			if len(ids) > 0 || !beforeCreate {
				return ids, true, nil
			}
			answered = true
		}
	}
	var best []storage.NodeID
	found := false
	for _, prop := range mergePropertyNamesSorted(props) {
		ids, answers, err := mergeIndexRead(ctx, store, schema, nodeIndexRead{label: label, property: prop}, props[prop])
		if err != nil {
			return nil, false, err
		}
		if answers && (!found || len(ids) < len(best)) {
			best, found = ids, true
			if len(best) <= 1 {
				break
			}
		}
	}
	if found {
		e.markMergeSchemaLookupUsed()
	}
	return best, found || answered, nil
}

// parseMergePattern parses a MERGE pattern like "(n:Label {prop: value})"
