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

func withPipelineMutationSources(ctx context.Context, stores ...storage.Engine) context.Context {
	if pipelineMutationSourcesEnabled(ctx) {
		return ctx
	}
	state := &pipelineRecordedSources{}
	if len(stores) != 0 {
		if wrapper, ok := stores[0].(*transactionStorageWrapper); ok {
			state.owner = wrapper.tx
		}
	}
	return context.WithValue(ctx, pipelineMutationSourcesKey{}, state)
}

func pipelineMutationSourcesEnabled(ctx context.Context) bool {
	state, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	return state != nil
}

// pipelineClausesRequestMutationSources reports whether any clause of the list
// writes. Every writing clause kind requests mutation sources: a mutation
// derives from the entity images its value expressions read and from the
// predicates that admitted its row.
func pipelineClausesRequestMutationSources(clauses []pipelineClause) bool {
	return pipelineHasClauseKind(clauses, pipelineClauseSet) ||
		pipelineHasClauseKind(clauses, pipelineClauseMerge) ||
		pipelineHasClauseKind(clauses, pipelineClauseForeach) ||
		pipelineHasClauseKind(clauses, pipelineClauseCreate) ||
		pipelineHasClauseKind(clauses, pipelineClauseDelete) ||
		pipelineHasClauseKind(clauses, pipelineClauseRemove)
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
	// bindings holds the observations each binding's value derives from.
	bindings map[string][]pipelineEntitySource
	// gates holds the observations the predicates that admitted this row read,
	// by the criterion that read them (MATCH WHERE, WITH
	// WHERE, FILTER, a FOREACH list expression). A projection carries them
	// even when it drops the binding: the row exists because those
	// observations held.
	gates map[string][]pipelineEntitySource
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
	if sources == nil || len(sources.bindings) == 0 && len(sources.gates) == 0 {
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

// Predicate builders share the aggregate row's existing metadata owner. They
// add no field or allocation to read-only groups and never escape a projection.
const pipelineAggregateGatesKey = "$\x00nornic_aggregate_gates"

func pipelineAggregateGateSets(group *pipelineAggregateGroup) map[string]*pipelineEntitySourceSet {
	sets, _ := group.first[pipelineAggregateGatesKey].(map[string]*pipelineEntitySourceSet)
	return sets
}

func pipelineAggregateSourceSets(group *pipelineAggregateGroup) []pipelineEntitySourceSet {
	sets, _ := group.first[pipelineAggregateSourcesKey].([]pipelineEntitySourceSet)
	return sets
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

// pipelineMergeAggregateGates unions one aggregated row's controlling-predicate
// observations into the group: the group's existence depends on every row it
// aggregates.
func pipelineMergeAggregateGates(group *pipelineAggregateGroup, gates map[string][]pipelineEntitySource) int64 {
	if len(gates) == 0 {
		return 0
	}
	sets := pipelineAggregateGateSets(group)
	var retained int64
	if sets == nil {
		sets = make(map[string]*pipelineEntitySourceSet, len(gates))
		group.first[pipelineAggregateGatesKey] = sets
		retained += 64
	}
	for criterion, observations := range gates {
		set := sets[criterion]
		if set == nil {
			set = &pipelineEntitySourceSet{}
			sets[criterion] = set
			retained += 48 + int64(len(criterion))
		}
		for _, source := range observations {
			if set.add(source) {
				retained += 128 + int64(len(source.id))
			}
		}
	}
	return retained
}

// pipelineAggregateGateSources is the controlling-predicate provenance of the
// rows a group aggregates.
func pipelineAggregateGateSources(group *pipelineAggregateGroup) map[string][]pipelineEntitySource {
	sets := pipelineAggregateGateSets(group)
	if len(sets) == 0 {
		return nil
	}
	gates := make(map[string][]pipelineEntitySource, len(sets))
	for criterion, set := range sets {
		if len(set.list) != 0 {
			gates[criterion] = set.list
		}
	}
	if len(gates) == 0 {
		return nil
	}
	return gates
}

// pipelineMergeAggregateGateProvenance merges a consumed partial group's
// controlling-predicate observations. An unowned destination adopts the
// partial's already-charged builder rather than copying it.
func pipelineMergeAggregateGateProvenance(group *pipelineAggregateGroup, left, right map[string]*pipelineEntitySourceSet) int64 {
	if len(left) == 0 {
		if len(right) != 0 {
			group.first[pipelineAggregateGatesKey] = right
		} else {
			delete(group.first, pipelineAggregateGatesKey)
		}
		return 0
	}
	group.first[pipelineAggregateGatesKey] = left
	var retained int64
	for criterion, set := range right {
		merged := left[criterion]
		if merged == nil {
			left[criterion] = set
			retained += 48 + int64(len(criterion))
			continue
		}
		for _, source := range set.list {
			if merged.add(source) {
				retained += 128 + int64(len(source.id))
			}
		}
	}
	return retained
}

// pipelineMergeAggregateProvenance promotes an earlier first row without
// dropping either partition's source set. Capture both sets before replacing
// the row: the row also owns the mutable accumulator during grouping.
func pipelineMergeAggregateProvenance(group, partial *pipelineAggregateGroup, earlier bool) int64 {
	left, right := pipelineAggregateSourceSets(group), pipelineAggregateSourceSets(partial)
	leftGates, rightGates := pipelineAggregateGateSets(group), pipelineAggregateGateSets(partial)
	if earlier {
		group.first = partial.first
	}
	// A partial group is consumed here. If the destination has no builder,
	// transfer its existing, already-charged builder rather than copying it.
	if left == nil {
		if right != nil {
			group.first[pipelineAggregateSourcesKey] = right
		}
		return pipelineMergeAggregateGateProvenance(group, leftGates, rightGates)
	}
	if earlier {
		group.first[pipelineAggregateSourcesKey] = left
	}
	var retained int64
	for index := range right {
		retained += pipelineMergeAggregateSources(group, index, len(group.projections), right[index].list)
	}
	return retained + pipelineMergeAggregateGateProvenance(group, leftGates, rightGates)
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

// pipelineBindingEntitySources resolves the entity observations one row
// binding's value reads: the entity the binding names itself, and the
// observations its provenance records for it. An unbound name reads nothing.
func pipelineBindingEntitySources(name string, row pipelineRow, sources *pipelineRowSources, lockedTargets []string) []pipelineEntitySource {
	value, bound := row[name]
	if !bound {
		return nil
	}
	var result pipelineEntitySourceSet
	switch entity := value.(type) {
	case *storage.Node:
		if entity != nil && !entity.IsVirtual() {
			latest := pipelineRowImageLocked(row, name, lockedTargets, entity, nil) ||
				sources.entitySourceLatest(name, false, string(entity.ID))
			result.add(pipelineEntitySource{id: string(entity.ID), latest: latest})
		}
	case *storage.Edge:
		if entity != nil && !entity.IsVirtual() {
			latest := pipelineRowImageLocked(row, name, lockedTargets, nil, entity) ||
				sources.entitySourceLatest(name, true, string(entity.ID))
			result.add(pipelineEntitySource{isEdge: true, id: string(entity.ID), latest: latest})
		}
	}
	if sources != nil {
		result.mergeUnique(sources.bindings[name])
	}
	return result.list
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
		result.mergeUnique(pipelineBindingEntitySources(name, row, sources, lockedTargets))
		return true
	})
	return result.list
}

// pipelineCloneRowSourcesWithBinding copies an immutable provenance record and
// replaces one binding's sources.
func pipelineCloneRowSourcesWithBinding(input *pipelineRowSources, alias string, sources []pipelineEntitySource) *pipelineRowSources {
	bindings := make(map[string][]pipelineEntitySource)
	var gates map[string][]pipelineEntitySource
	if input != nil {
		for name, list := range input.bindings {
			bindings[name] = list
		}
		gates = input.gates
	}
	if len(sources) != 0 {
		bindings[alias] = sources
	} else {
		delete(bindings, alias)
	}
	if len(bindings) == 0 && len(gates) == 0 {
		return nil
	}
	return &pipelineRowSources{bindings: bindings, gates: gates}
}

// pipelineProjectedRowSources combines a star projection's inherited
// provenance with the provenance of each projected binding. The controlling
// predicates' observations are carried whether or not the projection keeps the
// binding they read: the row exists because they held.
func pipelineProjectedRowSources(input pipelineRow, star bool, inputSources *pipelineRowSources, projected map[string][]pipelineEntitySource) *pipelineRowSources {
	bindings := make(map[string][]pipelineEntitySource)
	var gates map[string][]pipelineEntitySource
	if inputSources != nil {
		gates = inputSources.gates
		if star {
			for name, list := range inputSources.bindings {
				bindings[name] = list
			}
		}
	}
	for name, list := range projected {
		if len(list) == 0 {
			delete(bindings, name)
			continue
		}
		bindings[name] = list
	}
	if len(bindings) == 0 && len(gates) == 0 {
		return nil
	}
	return &pipelineRowSources{bindings: bindings, gates: gates}
}

// pipelineMergeGateObservations merges the observations one predicate read of
// a binding into the row's controlling-predicate provenance. Existing lists
// are immutable and shared, so a merge never appends into an inherited
// observation.
func pipelineMergeGateObservations(existing, added []pipelineEntitySource) []pipelineEntitySource {
	if len(added) == 0 {
		return existing
	}
	if len(existing) == 0 {
		return added
	}
	copied := make([]pipelineEntitySource, len(existing), len(existing)+len(added))
	copy(copied, existing)
	set := pipelineEntitySourceSet{list: copied}
	set.mergeUnique(added)
	return set.list
}

// pipelineAttachPredicateSources records on row the entity observations that
// the controlling predicates read from scope, keyed by the original criterion.
// A binding name can be reused after projection; it is not a decision identity. scope resolves the predicate's variables: for a WITH it is the
// clause's whole scope (the incoming row and its projections), so a predicate
// whose binding the projection drops is still attributed to the row it
// admitted. A predicate reading only literals or parameters records nothing.
func pipelineAttachPredicateSources(ctx context.Context, row, scope pipelineRow, predicates ...string) {
	if row == nil || scope == nil || len(predicates) == 0 {
		return
	}
	scopeSources := pipelineRowSourcesOf(scope)
	var gates map[string][]pipelineEntitySource
	own := func() {
		if gates != nil {
			return
		}
		input := pipelineRowSourcesOf(row)
		gates = make(map[string][]pipelineEntitySource, 4)
		if input != nil {
			for key, list := range input.gates {
				gates[key] = list
			}
		}
		if scopeSources != nil && scopeSources != input {
			for key, list := range scopeSources.gates {
				gates[key] = pipelineMergeGateObservations(gates[key], list)
			}
		}
	}
	for _, predicate := range predicates {
		if strings.TrimSpace(predicate) == "" {
			continue
		}
		for _, name := range pipelinePredicateMutationReads(ctx, predicate) {
			observations := pipelineBindingEntitySources(name, scope, scopeSources, nil)
			if len(observations) == 0 {
				continue
			}
			own()
			gates[predicate] = pipelineMergeGateObservations(gates[predicate], observations)
		}
	}
	if gates == nil {
		return
	}
	merged := &pipelineRowSources{gates: gates}
	if input := pipelineRowSourcesOf(row); input != nil {
		merged.bindings = input.bindings
	}
	pipelineAttachRowSources(row, merged)
}

// pipelinePredicateMutationReads excludes identity-only relationship subqueries.
// Their topology decisions belong to the existing current-relationship and
// adjacency guard owner, not to a snapshot dependency on endpoint properties.
// Scalar predicates and property-bearing patterns keep their source checks.
func pipelinePredicateMutationReads(ctx context.Context, expression string) []string {
	if !mayContainSubqueryExpression(expression) {
		return pipelinePredicateReads(expression)
	}
	var topology []subqueryExpression
	for _, subquery := range findSubqueryExpressions(expression) {
		if subquery.kind != "EXISTS" && subquery.kind != "COUNT" {
			continue
		}
		body := strings.TrimSpace(StripComments(subquery.body))
		if startsWithKeywordFold(body, "MATCH") {
			body = strings.TrimSpace(body[len("MATCH"):])
		}
		if !strings.HasPrefix(body, "(") {
			continue
		}
		end, chain := relationshipChainEnd(body, 0, len(body))
		if !chain || strings.TrimSpace(body[end:]) != "" {
			continue
		}
		onlyIdentity := true
		walk := labelExpressionRewriter{ctx: ctx, query: body}
		walk.visitElement = func(open, close int, relationship bool) error {
			inner := strings.TrimSpace(body[open+1 : close])
			if relationship {
				declaration := relationshipDeclarationHead(inner)
				chain, valid := scanLabelChain(declaration.typeText, true)
				if declaration.properties != "" || declaration.hasColon && (!valid || chain.dynamic) {
					onlyIdentity = false
				}
			} else if inner != "" && simpleSemanticIdentifier(inner) == "" {
				onlyIdentity = false
			}
			return nil
		}
		if _, err := walk.pattern(0, len(body), labelPatternMatch); err == nil && onlyIdentity {
			topology = append(topology, subquery)
		}
	}
	if len(topology) == 0 {
		return pipelinePredicateReads(expression)
	}
	return pipelinePredicateReads(expression, topology...)
}

// pipelineClauseWherePredicate is the controlling WHERE predicate of a MATCH
// or WITH clause body, or "" when the clause has none.
func pipelineClauseWherePredicate(ctx context.Context, clause pipelineClause, keyword string) string {
	body := pipelineClauseBody(clause.text, keyword)
	index := topLevelKeywordIndex(ctx, body, "WHERE")
	if index < 0 {
		return ""
	}
	return strings.TrimSpace(body[index+len("WHERE"):])
}

// pipelineControllingPredicateSource wraps input so each row it yields carries
// the entity observations the predicate that admitted it read.
func (e *StorageExecutor) pipelineControllingPredicateSource(ctx context.Context, input pipelineRowSource, predicate string) pipelineRowSource {
	if !pipelineMutationSourcesEnabled(ctx) || strings.TrimSpace(predicate) == "" {
		return input
	}
	return func(yield func(pipelineRow) bool) bool {
		return input(func(row pipelineRow) bool {
			pipelineAttachPredicateSources(ctx, row, row, predicate)
			return yield(row)
		})
	}
}

// pipelinePatternValueExpressions reuses the canonical compiled pattern's
// property syntax. Constant maps need neither a source nor a retained cache key.
func (e *StorageExecutor) pipelinePatternValueExpressions(ctx context.Context, pattern string) []string {
	if !strings.Contains(pattern, "{") || patternMapsAreConstant(pattern) {
		return nil
	}
	plan := e.patternRowPlanFor(ctx, pattern, nil)
	if plan.err != nil {
		return nil
	} // The pattern execution owner reports syntax errors.
	return plan.mutationSources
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

// pipelineRecordedSources deduplicates the source identities one statement has
// already submitted to the transaction's conflict owner, so a statement
// writing many rows from one source announces it once.
type pipelineRecordedSources struct {
	owner *storage.BadgerTransaction
	keys  map[pipelineEntitySourceKey]struct{}
}

// pipelineRecordedSourcesFor returns the statement's recorded-source set, or a
// private one when the statement's context was not prepared with a slot.
func pipelineRecordedSourcesFor(ctx context.Context, store storage.Engine) *pipelineRecordedSources {
	wrapper, native := store.(*transactionStorageWrapper)
	if !native {
		return &pipelineRecordedSources{}
	}
	if recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources); recorded != nil && recorded.owner == wrapper.tx {
		return recorded
	}
	// An independent nested transaction must not inherit another native owner's
	// deduplication verdict. Its storage recorder still owns complete validation.
	return &pipelineRecordedSources{}
}

func (recorded *pipelineRecordedSources) contains(key pipelineEntitySourceKey) bool {
	_, done := recorded.keys[key]
	return done
}

func (recorded *pipelineRecordedSources) add(key pipelineEntitySourceKey) {
	if recorded.keys == nil {
		recorded.keys = make(map[pipelineEntitySourceKey]struct{}, 4)
	}
	recorded.keys[key] = struct{}{}
}

// pipelineMutationSourceExpressions resolves every entity observation a
// mutation reads: the values its expressions derive from and the predicates
// that admitted its row. lockedTargets names the clause's write-locked target
// bindings: a target's own image is current under that lock, so a controlling
// predicate reading the target binding records no dependency (its re-check is
// the write guard's), while every other observation stays a dependency.
func pipelineMutationSourceExpressions(row pipelineRow, expressions []string, lockedTargets []string) []pipelineEntitySource {
	var result pipelineEntitySourceSet
	sources := pipelineRowSourcesOf(row)
	for _, expression := range expressions {
		result.mergeUnique(pipelineExpressionEntitySources(expression, row, sources, lockedTargets))
	}
	if sources != nil {
		for _, observations := range sources.gates {
			// A variable name is not an observation identity: WITH can reuse
			// the name for a different entity. Only a proven current image may
			// exempt a predicate source, never the target's spelling.
			result.mergeUnique(observations)
		}
	}
	return result.list
}

// recordPipelineMutationSources submits one row's mutation source
// observations to the transaction's conflict owner. The observations are the
// entity images the mutation's value expressions read and the entity images
// the predicates that admitted the row read; a latest observation is current
// under the row's write-locked targets and needs no dependency. The same
// observation recorded twice is submitted once.
func recordPipelineMutationSources(ctx context.Context, store storage.Engine, row pipelineRow, expressions []string, lockedTargets []string) error {
	recorder, ok := store.(storage.MutationSourceRecorder)
	if !ok {
		return nil
	}
	if pipelineRowSourcesOf(row) == nil {
		if len(expressions) == 0 {
			return nil
		}
		// Scalar-only UNWIND/parameter rows have observed no stored entity. Avoid
		// expression-lineage work until an entity or inherited provenance exists.
		stored := false
		for _, value := range row {
			switch entity := value.(type) {
			case *storage.Node:
				stored = entity != nil && !entity.IsVirtual()
			case *storage.Edge:
				stored = entity != nil && !entity.IsVirtual()
			}
			if stored {
				break
			}
		}
		if !stored {
			return nil
		}
	}
	var recorded *pipelineRecordedSources
	for _, source := range pipelineMutationSourceExpressions(row, expressions, lockedTargets) {
		if source.latest {
			continue
		}
		if recorded == nil {
			recorded = pipelineRecordedSourcesFor(ctx, store)
		}
		key := source.key()
		if recorded.contains(key) {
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
		if recorded != nil {
			recorded.add(key)
		}
	}
	return nil
}

// recordPipelineClausePatternSources submits the entity observations a
// CREATE pattern clause's property values derive from, and the observations
// the predicates that admitted the row read. No binding is write-locked: a
// created entity is new, so every observation of an existing entity is a
// snapshot dependency.
func (e *StorageExecutor) recordPipelineClausePatternSources(ctx context.Context, row pipelineRow, clauses []pipelineClause, keyword string) error {
	if !pipelineMutationSourcesEnabled(ctx) {
		return nil
	}
	store := e.getStorage(ctx)
	for _, clause := range clauses {
		expressions := e.pipelinePatternValueExpressions(ctx, pipelineClauseBody(clause.text, keyword))
		if err := recordPipelineMutationSources(ctx, store, row, expressions, nil); err != nil {
			return err
		}
	}
	return nil
}

// pipelineMarkRefreshedTargetsLatest records that the write lock replaced the
// image of a target binding with a peer's latest committed image. The
// transaction holds that entity's write lock until it ends, so row values
// later derived from the refreshed image are current and need no snapshot
// source dependency. Aliases sharing the refreshed entity pointer read the
// same replaced image; scalar aliases keep their earlier snapshot lineage.
// Controlling-predicate observations of the refreshed target binding read that
// same current image.
func pipelineMarkRefreshedTargetsLatest(row pipelineRow, refreshed []setTargetLock, guards pipelineWriteGuards) bool {
	if len(refreshed) == 0 {
		return false
	}
	input := pipelineRowSourcesOf(row)
	var bindings map[string][]pipelineEntitySource
	var gates map[string][]pipelineEntitySource
	own := func() {
		if bindings != nil {
			return
		}
		bindings = make(map[string][]pipelineEntitySource, len(refreshed)+1)
		if input != nil {
			for key, list := range input.bindings {
				bindings[key] = list
			}
			if len(input.gates) != 0 {
				gates = make(map[string][]pipelineEntitySource, len(input.gates))
				for key, list := range input.gates {
					gates[key] = list
				}
			}
		}
	}
	mark := func(name string, source pipelineEntitySource) {
		own()
		bindings[name] = pipelineMarkEntitySourceLatest(bindings[name], source)
	}
	markGate := func(predicate string, source pipelineEntitySource) {
		if input == nil || len(input.gates) == 0 {
			return
		}
		list, found := input.gates[predicate]
		if !found {
			return
		}
		own()
		gates[predicate] = pipelineMarkGateSourceLatest(list, source)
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
			for _, guard := range guards[target.variable] {
				if guard.predicate != "" && guard.readsVariable(target.variable) {
					// Only the canonical admission owner proves this criterion current.
					// A dropped/rebound variable or an earlier FOREACH decision has no
					// such guard and must retain its immutable snapshot dependency.
					markGate(guard.predicate, source)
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
			for _, guard := range guards[target.variable] {
				if guard.predicate != "" && guard.readsVariable(target.variable) {
					// Only the canonical admission owner proves this criterion current.
					// A dropped/rebound variable or an earlier FOREACH decision has no
					// such guard and must retain its immutable snapshot dependency.
					markGate(guard.predicate, source)
				}
			}
		}
	}
	if bindings == nil {
		return false
	}
	pipelineAttachRowSources(row, &pipelineRowSources{bindings: bindings, gates: gates})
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

// pipelineMarkGateSourceLatest copies a controlling-predicate observation list
// and marks source's entity current under the refreshed target's write lock.
func pipelineMarkGateSourceLatest(list []pipelineEntitySource, source pipelineEntitySource) []pipelineEntitySource {
	key := source.key()
	for index, existing := range list {
		if existing.key() != key || existing.latest {
			continue
		}
		out := make([]pipelineEntitySource, len(list))
		copy(out, list)
		out[index].latest = true
		return out
	}
	return list
}
