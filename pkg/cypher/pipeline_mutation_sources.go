package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// pipelineRowSourcesKey is the internal row-slot that carries the entity
// observations each binding's value derives from (N152-1039 / N152-1062).
//
// The slot is not a Cypher variable and is never a result column: the "$"
// prefix keeps it out of wildcard and scope columns, and the NUL byte makes
// the name unrepresentable as a Cypher identifier or parameter. Row copies
// across MATCH/UNWIND/WITH carry the immutable provenance record with them.
// It never appears in user-visible properties or result data.
const pipelineRowSourcesKey = "$\x00nornic_mutation_sources"

// pipelineMutationSourcesKey marks a statement whose pipeline tracks mutation
// value-expression lineage. Read-only statements carry no flag and pay no
// provenance cost.
type pipelineMutationSourcesKey struct{}

func withPipelineMutationSources(ctx context.Context) context.Context {
	if pipelineMutationSourcesEnabled(ctx) {
		return ctx
	}
	return context.WithValue(ctx, pipelineMutationSourcesKey{}, true)
}

func pipelineMutationSourcesEnabled(ctx context.Context) bool {
	enabled, _ := ctx.Value(pipelineMutationSourcesKey{}).(bool)
	return enabled
}

func pipelineClausesRequestMutationSources(clauses []pipelineClause) bool {
	return pipelineHasClauseKind(clauses, pipelineClauseSet) ||
		pipelineHasClauseKind(clauses, pipelineClauseMerge) ||
		pipelineHasClauseKind(clauses, pipelineClauseForeach)
}

// pipelineEntitySource is one entity image observation whose value flowed
// into a row binding. The observation carries identity and currentness only,
// never a copied node or relationship payload.
type pipelineEntitySource struct {
	isEdge bool
	id     string
	// latest marks an image read as last committed under the entity's write
	// lock; such an observation is current for the transaction's lifetime and
	// needs no snapshot conflict guard.
	latest bool
}

type pipelineEntitySourceKey struct {
	isEdge bool
	id     string
}

func (source pipelineEntitySource) key() pipelineEntitySourceKey {
	return pipelineEntitySourceKey{isEdge: source.isEdge, id: source.id}
}

// pipelineRowSources is the immutable provenance record attached to one row
// under pipelineRowSourcesKey.
type pipelineRowSources struct {
	bindings map[string][]pipelineEntitySource
}

func pipelineRowSourcesOf(row pipelineRow) *pipelineRowSources {
	if row == nil {
		return nil
	}
	sources, _ := row[pipelineRowSourcesKey].(*pipelineRowSources)
	return sources
}

func pipelineAttachRowSources(row pipelineRow, sources *pipelineRowSources) {
	if row == nil {
		return
	}
	if sources == nil || len(sources.bindings) == 0 {
		delete(row, pipelineRowSourcesKey)
		return
	}
	row[pipelineRowSourcesKey] = sources
}

// pipelineEntitySourceSet deduplicates identity metadata. Small sets use the
// existing slice; large sets acquire one index and grow linearly. Snapshot
// observations dominate latest observations of the same source.
type pipelineEntitySourceSet struct {
	list      []pipelineEntitySource
	positions map[pipelineEntitySourceKey]int
}

func (set *pipelineEntitySourceSet) add(source pipelineEntitySource) bool {
	key := source.key()
	if set.positions == nil && len(set.list) >= 8 {
		set.positions = make(map[pipelineEntitySourceKey]int, len(set.list)+1)
		for index, existing := range set.list {
			set.positions[existing.key()] = index
		}
	}
	if set.positions != nil {
		if index, found := set.positions[key]; found {
			if !source.latest {
				set.list[index].latest = false
			}
			return false
		}
		set.positions[key] = len(set.list)
	} else {
		for index, existing := range set.list {
			if existing.key() == key {
				if !source.latest {
					set.list[index].latest = false
				}
				return false
			}
		}
	}
	set.list = append(set.list, source)
	return true
}

// mergeUnique consumes ordered, already-deduplicated lists produced by
// the source builder. The first list needs an owned copy, not a second index.
func (set *pipelineEntitySourceSet) mergeUnique(sources []pipelineEntitySource) {
	if len(set.list) == 0 {
		set.list = append(set.list, sources...)
		return
	}
	for _, source := range sources {
		set.add(source)
	}
}

// Aggregate metadata belongs to a group's already-owned row, rather than a
// field every read-only aggregate group must allocate. It is removed before
// the first row becomes an ORDER BY scope.
const pipelineAggregateSourcesKey = "$\x00nornic_aggregate_sources"

func pipelineAggregateSourceSets(group *pipelineAggregateGroup) []pipelineEntitySourceSet {
	sets, _ := group.first[pipelineAggregateSourcesKey].([]pipelineEntitySourceSet)
	return sets
}

// The estimate includes spare slice capacity and membership-index overhead;
// both the streaming and partition merge accounts charge the same metadata.
func pipelineAggregateSourcesBytes(sets []pipelineEntitySourceSet) int64 {
	if len(sets) == 0 {
		return 0
	}
	retained := int64(64 + len(sets)*32)
	for _, set := range sets {
		for _, source := range set.list {
			retained += 128 + int64(len(source.id))
		}
	}
	return retained
}

func pipelineMergeAggregateSources(group *pipelineAggregateGroup, index, columns int, sources []pipelineEntitySource) int64 {
	if len(sources) == 0 {
		return 0
	}
	sets := pipelineAggregateSourceSets(group)
	var retained int64
	if sets == nil {
		sets = make([]pipelineEntitySourceSet, columns)
		group.first[pipelineAggregateSourcesKey] = sets
		retained = 64 + int64(columns)*32
	}
	for _, source := range sources {
		if sets[index].add(source) {
			retained += 128 + int64(len(source.id))
		}
	}
	return retained
}

// pipelineMergeAggregateProvenance promotes an earlier first row without
// dropping either partition's source set. Capture both sets before replacing
// the row: the row also owns the mutable accumulator during grouping.
func pipelineMergeAggregateProvenance(group, partial *pipelineAggregateGroup, earlier bool) int64 {
	left, right := pipelineAggregateSourceSets(group), pipelineAggregateSourceSets(partial)
	if earlier {
		group.first = partial.first
		if left != nil {
			group.first[pipelineAggregateSourcesKey] = left
		} else {
			delete(group.first, pipelineAggregateSourcesKey)
		}
	}
	var retained int64
	for index := range right {
		retained += pipelineMergeAggregateSources(group, index, len(group.projections), right[index].list)
	}
	return retained
}

// pipelineEntitySourceLatest reports whether binding name observed this entity
// as last committed under its write lock.
func (sources *pipelineRowSources) entitySourceLatest(name string, isEdge bool, id string) bool {
	if sources == nil {
		return false
	}
	target := pipelineEntitySourceKey{isEdge: isEdge, id: id}
	for _, source := range sources.bindings[name] {
		if source.key() == target {
			return source.latest
		}
	}
	return false
}

// pipelineExpressionEntitySources resolves the entity observations an
// expression reads through the row's current bindings and their provenance.
// lockedTargets names the row's write-locked target bindings; their entity
// images are current at the transaction, so a read of one needs no snapshot
// guard. Pointer identity also covers an alias that shares the locked image.
func pipelineExpressionEntitySources(expression string, row pipelineRow, sources *pipelineRowSources, lockedTargets []string) []pipelineEntitySource {
	if strings.TrimSpace(expression) == "" {
		return nil
	}
	var result pipelineEntitySourceSet
	forEachSemanticExpressionReference(expression, func(name, _ string, _ bool, _ int) bool {
		value, bound := row[name]
		if !bound {
			return true
		}
		switch entity := value.(type) {
		case *storage.Node:
			if entity != nil {
				latest := pipelineRowImageLocked(row, name, lockedTargets, entity, nil) ||
					sources.entitySourceLatest(name, false, string(entity.ID))
				result.add(pipelineEntitySource{id: string(entity.ID), latest: latest})
			}
			return true
		case *storage.Edge:
			if entity != nil {
				latest := pipelineRowImageLocked(row, name, lockedTargets, nil, entity) ||
					sources.entitySourceLatest(name, true, string(entity.ID))
				result.add(pipelineEntitySource{isEdge: true, id: string(entity.ID), latest: latest})
			}
			return true
		}
		if sources != nil {
			result.mergeUnique(sources.bindings[name])
		}
		return true
	})
	return result.list
}

// pipelineCloneRowSourcesWithBinding copies an immutable provenance record and
// replaces one binding's sources.
func pipelineCloneRowSourcesWithBinding(input *pipelineRowSources, alias string, sources []pipelineEntitySource) *pipelineRowSources {
	bindings := make(map[string][]pipelineEntitySource)
	if input != nil {
		for name, list := range input.bindings {
			bindings[name] = list
		}
	}
	if len(sources) != 0 {
		bindings[alias] = sources
	} else {
		delete(bindings, alias)
	}
	if len(bindings) == 0 {
		return nil
	}
	return &pipelineRowSources{bindings: bindings}
}

// pipelineProjectedRowSources combines a star projection's inherited
// provenance with the provenance of each projected binding.
func pipelineProjectedRowSources(input pipelineRow, star bool, inputSources *pipelineRowSources, projected map[string][]pipelineEntitySource) *pipelineRowSources {
	bindings := make(map[string][]pipelineEntitySource)
	if star && inputSources != nil {
		for name, list := range inputSources.bindings {
			bindings[name] = list
		}
	}
	for name, list := range projected {
		if len(list) == 0 {
			delete(bindings, name)
			continue
		}
		bindings[name] = list
	}
	if len(bindings) == 0 {
		return nil
	}
	return &pipelineRowSources{bindings: bindings}
}

// pipelineSetValueExpressions lists the value expressions a SET clause
// evaluates. Literal-only SET clauses return no references so a write with no
// value dependency acquires no source validation.
func pipelineSetValueExpressions(assignments []string) (expressions []string, references bool) {
	add := func(expression string) {
		expression = strings.TrimSpace(expression)
		if expression == "" {
			return
		}
		expressions = append(expressions, expression)
		if pipelineExpressionReadsRowValue(expression) {
			references = true
		}
	}
	for _, assignment := range assignments {
		_, property, operator, right := splitSetAssignment(assignment)
		switch operator {
		case "=", "+=":
			add(right)
		case "[]=":
			add(property)
			add(right)
		case ":":
			items, err := setLabelChainItems(right)
			if err != nil {
				continue
			}
			for _, item := range items {
				add(item.expression)
			}
		}
	}
	if !references {
		return nil, false
	}
	return expressions, true
}

func pipelineExpressionReadsRowValue(expression string) bool {
	found := false
	forEachSemanticExpressionReference(expression, func(string, string, bool, int) bool {
		found = true
		return false
	})
	return found
}

// pipelineRowImageLocked reports whether row's binding name carries a
// write-locked target image (the target binding itself or an alias sharing
// its entity pointer).
func pipelineRowImageLocked(row pipelineRow, name string, lockedTargets []string, node *storage.Node, edge *storage.Edge) bool {
	for _, target := range lockedTargets {
		if target == name {
			return true
		}
		switch other := row[target].(type) {
		case *storage.Node:
			if node != nil && other == node {
				return true
			}
		case *storage.Edge:
			if edge != nil && other == edge {
				return true
			}
		}
	}
	return false
}

// pipelineSetSourceExpressions resolves every entity observation the SET
// clause's value expressions read from row.
func pipelineSetSourceExpressions(row pipelineRow, expressions []string, lockedTargets []string) []pipelineEntitySource {
	if len(expressions) == 0 {
		return nil
	}
	sources := pipelineRowSourcesOf(row)
	var result pipelineEntitySourceSet
	for _, expression := range expressions {
		result.mergeUnique(pipelineExpressionEntitySources(expression, row, sources, lockedTargets))
	}
	return result.list
}

// recordPipelineSetSources submits the row's snapshot source observations to
// the transaction's conflict owner. Latest observations are current under the
// row's write-locked targets and need no dependency.
func recordPipelineSetSources(ctx context.Context, store storage.Engine, row pipelineRow, expressions []string, recorded map[pipelineEntitySourceKey]struct{}, lockedTargets []string) error {
	recorder, ok := store.(storage.MutationSourceRecorder)
	if !ok {
		return nil
	}
	for _, source := range pipelineSetSourceExpressions(row, expressions, lockedTargets) {
		if source.latest {
			continue
		}
		key := source.key()
		if _, done := recorded[key]; done {
			continue
		}
		var err error
		if source.isEdge {
			err = recorder.RecordMutationReadEdge(ctx, storage.EdgeID(source.id), false)
		} else {
			err = recorder.RecordMutationReadNode(ctx, storage.NodeID(source.id), false)
		}
		if err != nil {
			return err
		}
		recorded[key] = struct{}{}
	}
	return nil
}

// pipelineMarkRefreshedTargetsLatest records that the write lock replaced the
// image of a target binding with a peer's latest committed image. The
// transaction holds that entity's write lock until it ends, so row values
// later derived from the refreshed image are current and need no snapshot
// source dependency. Aliases sharing the refreshed entity pointer read the
// same replaced image; scalar aliases keep their earlier snapshot lineage.
func pipelineMarkRefreshedTargetsLatest(row pipelineRow, refreshed []setTargetLock) bool {
	if len(refreshed) == 0 {
		return false
	}
	input := pipelineRowSourcesOf(row)
	var bindings map[string][]pipelineEntitySource
	mark := func(name string, source pipelineEntitySource) {
		if bindings == nil {
			bindings = make(map[string][]pipelineEntitySource, len(refreshed)+1)
			if input != nil {
				for key, list := range input.bindings {
					bindings[key] = list
				}
			}
		}
		bindings[name] = pipelineMarkEntitySourceLatest(bindings[name], source)
	}
	for _, target := range refreshed {
		switch entity := row[target.variable].(type) {
		case *storage.Node:
			if entity == nil {
				continue
			}
			source := pipelineEntitySource{id: string(entity.ID), latest: true}
			for name, value := range row {
				if other, ok := value.(*storage.Node); ok && other == entity {
					mark(name, source)
				}
			}
		case *storage.Edge:
			if entity == nil {
				continue
			}
			source := pipelineEntitySource{isEdge: true, id: string(entity.ID), latest: true}
			for name, value := range row {
				if other, ok := value.(*storage.Edge); ok && other == entity {
					mark(name, source)
				}
			}
		}
	}
	if bindings == nil {
		return false
	}
	pipelineAttachRowSources(row, &pipelineRowSources{bindings: bindings})
	return true
}

// pipelineMarkEntitySourceLatest copies list and marks source's entity latest.
func pipelineMarkEntitySourceLatest(list []pipelineEntitySource, source pipelineEntitySource) []pipelineEntitySource {
	key := source.key()
	out := make([]pipelineEntitySource, len(list), len(list)+1)
	copy(out, list)
	for index := range out {
		if out[index].key() == key {
			out[index].latest = true
			return out
		}
	}
	return append(out, source)
}
