package cypher

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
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
// value-expression lineage. Read-only statements carry no flag and allocate no
// provenance records.
type pipelineMutationSourcesKey struct{}

func withPipelineMutationSources(ctx context.Context, stores ...storage.Engine) context.Context {
	var owner *storage.BadgerTransaction
	if len(stores) != 0 {
		if wrapper, ok := stores[0].(*transactionStorageWrapper); ok {
			owner = wrapper.tx
		}
	}
	if state, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources); state != nil && (len(stores) == 0 || state.owner == owner) {
		return ctx
	}
	return context.WithValue(ctx, pipelineMutationSourcesKey{}, &pipelineRecordedSources{owner: owner})
}

func pipelineMutationSourcesEnabled(ctx context.Context) bool {
	state, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	return state != nil
}

// pipelineClausesRequestMutationSources reports whether any clause of the list,
// a CALL's body or a procedure writes. Every writing clause kind requests
// mutation sources: a mutation derives from the entity images its value
// expressions read and from the predicates that admitted its row.
func (e *StorageExecutor) pipelineClausesRequestMutationSources(ctx context.Context, clauses []pipelineClause) bool {
	for _, clause := range clauses {
		switch clause.kind {
		case pipelineClauseCall:
			if name, err := extractProcedureName(ctx, clause.text); err == nil {
				if procedure, found := globalProcedureRegistry.Get(name); found && e.procedureCallMayWrite(ctx, procedure, clause.text) {
					return true
				}
			}
		case pipelineClauseCallSubquery:
			if info, err := e.analyzer.Analyze(ctx, clause.text); err != nil || info.Writes() {
				return true
			}
		}
	}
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
	// variable is the row's name the image was read through, or empty when
	// that was another way or several names. It decides which of the
	// properties and labels the statement names were read of it.
	variable string
	// latest marks an observation current for its present use: an own-write
	// protected read, or selectable current identity with the limit below.
	latest bool
	// currentReadOnly distinguishes selectable last-committed identity from
	// own-write protection. Materializing a scalar/control value from this
	// origin must retain its snapshot guard.
	currentReadOnly bool
	// required marks an observation that decided or computed the value (a
	// body, scalar or control read). A native entity value origin is
	// selectable instead: list or container selection replaces unused origins
	// with the actual consumed selection but never drops a required read.
	required bool
	// frozenSnapshot preserves a snapshot observation consumed to materialize a
	// retained scalar or control decision. Refreshing a native target cannot
	// re-evaluate that detached value, even when its entity ID is the same.
	frozenSnapshot bool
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
	// expressions holds the native entity observations one evaluated
	// expression consumed at its canonical property, label or map factory.
	// The map is keyed by the expression text and stays empty (nil) for
	// statements and expressions that did not capture runtime observations,
	// so an ordinary lookup allocates nothing.
	expressions map[string][]pipelineEntitySource
}

// pipelineStoredEntityKey is the stored node or relationship value is.
func pipelineStoredEntityKey(value interface{}) (pipelineEntitySourceKey, bool) {
	switch entity := value.(type) {
	case *storage.Node:
		if entity != nil && !entity.IsVirtual() {
			return pipelineEntitySourceKey{id: string(entity.ID)}, true
		}
	case *storage.Edge:
		if entity != nil && !entity.IsVirtual() {
			return pipelineEntitySourceKey{isEdge: true, id: string(entity.ID)}, true
		}
	}
	return pipelineEntitySourceKey{}, false
}

func pipelineRowSourcesOf(row pipelineRow) *pipelineRowSources {
	if row == nil {
		return nil
	}
	sources, _ := row[pipelineRowSourcesKey].(*pipelineRowSources)
	return sources
}

// expressionSources returns the captured observations of one evaluated
// expression. An empty map or an expression that captured nothing falls back
// to the static lineage path without allocating.
func (sources *pipelineRowSources) expressionSources(expression string) ([]pipelineEntitySource, bool) {
	if sources == nil || len(sources.expressions) == 0 {
		return nil, false
	}
	expression = strings.TrimSpace(expression)
	observations, found := sources.expressions[expression]
	if !found || len(observations) == 0 {
		return nil, false
	}
	return observations, true
}

func pipelineAttachRowSources(row pipelineRow, sources *pipelineRowSources) {
	if row == nil {
		return
	}
	if sources == nil || len(sources.bindings) == 0 && len(sources.gates) == 0 && len(sources.expressions) == 0 {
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
	// last is the first observation of the immutable list merged last, of size
	// lastSize (repeats).
	last     *pipelineEntitySource
	lastSize int
}

// repeats reports whether sources is the list that was merged last: the rows
// made from one aggregation share theirs.
func (set *pipelineEntitySourceSet) repeats(sources []pipelineEntitySource) bool {
	same := set.last == &sources[0] && set.lastSize == len(sources)
	set.last, set.lastSize = &sources[0], len(sources)
	return same
}

func (set *pipelineEntitySourceSet) add(source pipelineEntitySource) bool {
	key := source.key()
	read := func(known *pipelineEntitySource) {
		switch {
		case source.latest && !source.currentReadOnly:
			// What was read of a current image is no dependency.
		case known.variable == mutationWholeVariable && !(known.latest && !known.currentReadOnly):
		case known.latest && !known.currentReadOnly, known.variable == mutationPresenceVariable:
			known.variable = source.variable
		case source.variable == mutationWholeVariable:
			known.variable = source.variable
		case known.variable != source.variable && source.variable != mutationPresenceVariable:
			known.variable = ""
		}
	}
	if set.positions == nil && len(set.list) >= 8 {
		set.positions = make(map[pipelineEntitySourceKey]int, len(set.list)+1)
		for index, existing := range set.list {
			set.positions[existing.key()] = index
		}
	}
	if set.positions != nil {
		if index, found := set.positions[key]; found {
			read(&set.list[index])
			if !source.latest {
				set.list[index].latest = false
			}
			if source.required {
				set.list[index].required = true
			}
			set.list[index].frozenSnapshot = set.list[index].frozenSnapshot || source.frozenSnapshot
			set.list[index].currentReadOnly = set.list[index].currentReadOnly || source.currentReadOnly
			if set.list[index].required && set.list[index].currentReadOnly {
				set.list[index].latest = false
			}
			return false
		}
		set.positions[key] = len(set.list)
	} else {
		for index, existing := range set.list {
			if existing.key() == key {
				read(&set.list[index])
				if !source.latest {
					set.list[index].latest = false
				}
				if source.required {
					set.list[index].required = true
				}
				set.list[index].frozenSnapshot = set.list[index].frozenSnapshot || source.frozenSnapshot
				set.list[index].currentReadOnly = set.list[index].currentReadOnly || source.currentReadOnly
				if set.list[index].required && set.list[index].currentReadOnly {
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

// mergeRequired keeps only the required body, scalar or control observations.
func (set *pipelineEntitySourceSet) mergeRequired(sources []pipelineEntitySource) {
	for _, source := range sources {
		if source.required {
			set.add(source)
		}
	}
}

// mergeAsRequired promotes every observation to a required dependency of the
// consuming binding without mutating the shared input slice.
func (set *pipelineEntitySourceSet) mergeAsRequired(sources []pipelineEntitySource) {
	for _, source := range sources {
		source.required = true
		if source.currentReadOnly {
			source.latest = false
		}
		set.add(source)
	}
}

func pipelineHasRequiredSource(sources []pipelineEntitySource) bool {
	for _, source := range sources {
		if source.required {
			return true
		}
	}
	return false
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
		if len(observations) == 0 || set.repeats(observations) {
			continue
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

// pipelineRowPathValue reads the native path a row value carries. The
// canonical row path factory retains the native PathResult; public transport
// maps are not a second source of stored identities.
func pipelineRowPathValue(value interface{}) (PathResult, bool) {
	switch path := value.(type) {
	case PathResult:
		return path, true
	case *PathResult:
		if path != nil {
			return *path, true
		}
	case map[string]interface{}:
		switch inner := path["_pathResult"].(type) {
		case PathResult:
			return inner, true
		case *PathResult:
			if inner != nil {
				return *inner, true
			}
		}
	}
	return PathResult{}, false
}

// pipelineBindingEntitySources resolves the entity observations one row
// binding's value reads: the entity the binding names itself, and the
// observations its provenance records for it. An unbound name reads nothing.
func pipelineBindingEntitySources(name string, row pipelineRow, sources *pipelineRowSources, lockedTargets []string) []pipelineEntitySource {
	return pipelineBindingEntitySourcesForRead(name, row, sources, lockedTargets, false)
}

// Body reads need write protection of the delivered image. Current read
// authority alone (for example, a discovered relationship endpoint) protects
// identity/admission, but cannot make a detached property value current.
func pipelineBindingEntitySourcesForRead(name string, row pipelineRow, sources *pipelineRowSources, lockedTargets []string, bodyRead bool) []pipelineEntitySource {
	value, bound := row[name]
	if !bound {
		return nil
	}
	var result pipelineEntitySourceSet
	if path, isPath := pipelineRowPathValue(value); isPath {
		result.addPath(path, row, lockedTargets, bodyRead)
	} else {
		switch entity := value.(type) {
		case *storage.Node:
			if entity != nil && !entity.IsVirtual() {
				latest := pipelineRowImageLocked(row, name, lockedTargets, entity, nil, bodyRead)
				if !bodyRead {
					latest = latest || sources.entitySourceLatest(name, false, string(entity.ID))
				}
				result.add(pipelineEntitySource{id: string(entity.ID), variable: name, latest: latest,
					currentReadOnly: !bodyRead && entity.IsCurrentReadOrigin() && !pipelineRowImageLocked(row, name, lockedTargets, entity, nil, true)})
			}
		case *storage.Edge:
			if entity != nil && !entity.IsVirtual() {
				latest := pipelineRowImageLocked(row, name, lockedTargets, nil, entity, bodyRead)
				if !bodyRead {
					latest = latest || sources.entitySourceLatest(name, true, string(entity.ID))
				}
				result.add(pipelineEntitySource{isEdge: true, id: string(entity.ID), variable: name, latest: latest,
					currentReadOnly: !bodyRead && entity.IsCurrentReadOrigin() && !pipelineRowImageLocked(row, name, lockedTargets, nil, entity, true)})
			}
		default:
			// The sources of a list that an expression made are recorded.
			if sources == nil || len(sources.bindings[name]) == 0 {
				result.addList(value, name, row, lockedTargets, bodyRead)
			}
		}
	}
	if sources != nil && len(sources.bindings) != 0 {
		result.mergeUnique(sources.bindings[name])
	}
	return result.list
}

// pipelineListElementMayHoldEntity reports whether a borrowed list's element
// type can carry a native node or relationship pointer. Typed scalar lists
// cannot, so classification never boxes their elements.
func pipelineListElementMayHoldEntity(value interface{}) bool {
	valueType := reflect.TypeOf(value)
	if valueType == nil {
		return false
	}
	if valueType.Kind() != reflect.Slice && valueType.Kind() != reflect.Array {
		return false
	}
	element := valueType.Elem()
	if element.Kind() == reflect.Interface {
		return true
	}
	if element.Kind() != reflect.Ptr {
		return false
	}
	return element == reflect.TypeOf((*storage.Node)(nil)) || element == reflect.TypeOf((*storage.Edge)(nil))
}

// pipelineRowValueIsEntityContainer reports whether a row value carries a
// whole container of native entities: a path, a map, or a list of entities.
// It reads the borrowed convert list view, so a typed scalar list is classified
// by element eligibility without boxing its coordinates.
func pipelineRowValueIsEntityContainer(value interface{}) bool {
	// Plain expression maps may hold native values. Classify the container
	// without inspecting its fields; canonical access observes the selection.
	if _, plainMap := value.(map[string]interface{}); plainMap {
		return true
	}
	if _, isPath := pipelineRowPathValue(value); isPath {
		return true
	}
	list, isList := valueconvert.ReadList(value)
	if !isList || !pipelineListElementMayHoldEntity(value) {
		return false
	}
	for index := 0; index < list.Len(); index++ {
		switch entity := list.At(index).(type) {
		case *storage.Node:
			if entity != nil && !entity.IsVirtual() {
				return true
			}
		case *storage.Edge:
			if entity != nil && !entity.IsVirtual() {
				return true
			}
		}
	}
	return false
}

// pipelineBindingIsEntityContainer reports whether a row binding carries a
// whole container of native entities: a path, or a list holding entity values.
// Runtime observations of the entity an expression actually consumed replace
// that container's unused native member identities; required body/control reads
// stay with the binding.
func pipelineBindingIsEntityContainer(name string, row pipelineRow) bool {
	value, bound := row[name]
	if !bound {
		return false
	}
	return pipelineRowValueIsEntityContainer(value)
}

// pipelineBindingHoldsNativeEntity reports whether a row binding names a native
// entity, path or entity container: a selectable value origin rather than a
// computed scalar whose dependencies remain required.
func pipelineBindingHoldsNativeEntity(name string, row pipelineRow) bool {
	value, bound := row[name]
	if !bound {
		return false
	}
	switch entity := value.(type) {
	case *storage.Node:
		return entity != nil && !entity.IsVirtual()
	case *storage.Edge:
		return entity != nil && !entity.IsVirtual()
	}
	return pipelineRowValueIsEntityContainer(value)
}

// pipelineRetainedValueSources freezes the snapshot dependencies of a value
// retained across an execution horizon. Native value origins remain selectable;
// body/control reads that computed the selection remain detached dependencies.
func pipelineRetainedValueSources(value interface{}, sources []pipelineEntitySource) []pipelineEntitySource {
	if len(sources) == 0 {
		return sources
	}
	native := false
	switch entity := value.(type) {
	case *storage.Node:
		native = entity != nil && !entity.IsVirtual()
	case *storage.Edge:
		native = entity != nil && !entity.IsVirtual()
	default:
		native = pipelineRowValueIsEntityContainer(value)
	}
	return pipelineFreezeSnapshotSources(sources, native)
}

// pipelineFreezeSnapshotSources changes only provenance metadata and copies
// only when a newly detached snapshot read must be retained. A list execution
// boundary retains required construction reads once, before yielding members.
func pipelineFreezeSnapshotSources(sources []pipelineEntitySource, requiredOnly bool) []pipelineEntitySource {
	var retained []pipelineEntitySource
	for index, source := range sources {
		if source.latest && !source.currentReadOnly || source.frozenSnapshot || requiredOnly && !source.required {
			continue
		}
		if retained == nil {
			retained = append([]pipelineEntitySource(nil), sources...)
		}
		retained[index].frozenSnapshot = true
		retained[index].latest = false
	}
	if retained == nil {
		return sources
	}
	return retained
}

// pipelineExpressionEntitySources resolves the entity observations an
// expression reads through the row's current bindings and their provenance.
// An expression whose canonical evaluation captured actual native property,
// label, index, list-access or map-factory observations uses those observations
// instead of expanding every referenced entity container to all its members; a
// bare or uncaptured container reference conservatively keeps the whole
// container. lockedTargets names the
// row's write-locked target bindings; their entity images are current at the
// transaction, so a read of one needs no snapshot guard. Pointer identity also
// covers an alias that shares the locked image.
func pipelineExpressionEntitySources(expression string, row pipelineRow, sources *pipelineRowSources, lockedTargets []string) []pipelineEntitySource {
	expression = strings.TrimSpace(expression)
	if expression == "" {
		return nil
	}
	var result pipelineEntitySourceSet
	captured := false
	if observations, ok := sources.expressionSources(expression); ok {
		// Read origin was captured with this image. A later lock cannot
		// promote a detached expression value from the older snapshot.
		result.mergeUnique(observations)
		captured = true
	}
	forEachSemanticExpressionReference(expression, func(name, _ string, hasProperty bool, _ int) bool {
		bindingSources := pipelineBindingEntitySourcesForRead(name, row, sources, lockedTargets, hasProperty)
		if captured && pipelineBindingIsEntityContainer(name, row) {
			// Container selection replaces unused native member identities with
			// the consumed selection, never the required reads that constructed
			// the container.
			result.mergeRequired(bindingSources)
			return true
		}
		if hasProperty || !pipelineBindingHoldsNativeEntity(name, row) {
			// A body read or a scalar alias dependency stays required however the
			// resulting value is later placed into a container.
			result.mergeAsRequired(bindingSources)
			return true
		}
		result.mergeUnique(bindingSources)
		return true
	})
	return result.list
}

// pipelineCloneRowSourcesWithBinding copies an immutable provenance record and
// replaces one binding's sources.
func pipelineCloneRowSourcesWithBinding(input *pipelineRowSources, alias string, sources []pipelineEntitySource) *pipelineRowSources {
	bindings := make(map[string][]pipelineEntitySource)
	var gates map[string][]pipelineEntitySource
	var expressions map[string][]pipelineEntitySource
	if input != nil {
		for name, list := range input.bindings {
			bindings[name] = list
		}
		gates = input.gates
		expressions = input.expressions
	}
	if len(sources) != 0 {
		bindings[alias] = sources
	} else {
		delete(bindings, alias)
	}
	if len(bindings) == 0 && len(gates) == 0 && len(expressions) == 0 {
		return nil
	}
	return &pipelineRowSources{bindings: bindings, gates: gates, expressions: expressions}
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

// pipelineScopeSources is the record of the scope a WITH's own WHERE and ORDER BY
// read: the projected row over the input row. A value that the projection drops is
// still in that scope, with what it was read from.
func pipelineScopeSources(input *pipelineRowSources, projected pipelineRow, projections []pipelineRowProjection) *pipelineRowSources {
	output := pipelineRowSourcesOf(projected)
	if input == nil || len(input.bindings) == 0 {
		return output
	}
	merged := &pipelineRowSources{bindings: maps.Clone(input.bindings), gates: input.gates}
	for _, projection := range projections {
		delete(merged.bindings, projection.alias)
	}
	if output != nil {
		maps.Copy(merged.bindings, output.bindings)
		merged.gates = output.gates
	}
	return merged
}

// pipelineMergeGateObservations merges the observations one predicate read of
// a binding into the row's controlling-predicate provenance. Existing lists
// are immutable and shared, so a merge never appends into an inherited
// observation.
func pipelineMergeGateObservations(existing, added []pipelineEntitySource) []pipelineEntitySource {
	return pipelineMergeGateSourceSets(existing, added, false)
}

// pipelineMergeRequiredGateObservations retains only computed/body dependencies
// when a runtime selection narrows a container's native value origins.
func pipelineMergeRequiredGateObservations(existing, added []pipelineEntitySource) []pipelineEntitySource {
	return pipelineMergeGateSourceSets(existing, added, true)
}

// Both gate consumers extend immutable source sets through the same owner.
// The ordinary merge keeps its contiguous-copy fast path; narrowing only
// changes which added identities participate, not ownership or deduplication.
func pipelineMergeGateSourceSets(existing, added []pipelineEntitySource, requiredOnly bool) []pipelineEntitySource {
	if len(added) == 0 || requiredOnly && !pipelineHasRequiredSource(added) {
		return existing
	}
	if len(existing) == 0 {
		if !requiredOnly {
			return append([]pipelineEntitySource(nil), added...)
		}
		out := make([]pipelineEntitySource, 0, len(added))
		for _, source := range added {
			if source.required {
				out = append(out, source)
			}
		}
		return out
	}
	copied := make([]pipelineEntitySource, len(existing), len(existing)+len(added))
	copy(copied, existing)
	set := pipelineEntitySourceSet{list: copied}
	if requiredOnly {
		set.mergeRequired(added)
	} else {
		set.mergeUnique(added)
	}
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
		captured := false
		if observations, ok := scopeSources.expressionSources(predicate); ok {
			own()
			gates[predicate] = pipelineMergeGateObservations(gates[predicate], observations)
			captured = true
		}
		for _, name := range pipelinePredicateMutationReads(ctx, predicate) {
			observations := pipelineBindingEntitySources(name, scope, scopeSources, nil)
			if len(observations) == 0 {
				continue
			}
			if captured && pipelineBindingIsEntityContainer(name, scope) {
				if !pipelineHasRequiredSource(observations) {
					continue
				}
				own()
				gates[predicate] = pipelineMergeRequiredGateObservations(gates[predicate], observations)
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
		merged.expressions = input.expressions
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
func (e *StorageExecutor) pipelineControllingPredicateSource(ctx context.Context, input pipelineRowSource, pattern, predicate string) pipelineRowSource {
	if !pipelineMutationSourcesEnabled(ctx) || strings.TrimSpace(predicate) == "" {
		return input
	}
	observe := e.pipelinePredicateObserver(ctx, pattern, predicate)
	return func(yield func(pipelineRow) bool) bool {
		return input(func(row pipelineRow) bool {
			observe(row)
			pipelineAttachPredicateSources(ctx, row, row, predicate)
			return yield(row)
		})
	}
}

// pipelinePredicateObserver observes what a predicate of a relationship pattern
// reads of the graph by itself, in a subquery, a pattern or endNode(r): the
// traversal can evaluate it on a path of its own, before the row exists. Any
// other predicate is evaluated on the row, or reads its variables only.
func (e *StorageExecutor) pipelinePredicateObserver(ctx context.Context, pattern, predicate string) func(pipelineRow) {
	if !containsRelationshipPattern(pattern) || !expressionReadsGraphText(ctx, predicate) &&
		indexASCIIFold(predicate, "startNode") < 0 && indexASCIIFold(predicate, "endNode") < 0 {
		return func(pipelineRow) {}
	}
	return func(row pipelineRow) {
		if _, observed := pipelineRowSourcesOf(row).expressionSources(predicate); !observed {
			e.evaluateRowPredicate(ctx, predicate, row)
		}
	}
}

// pipelinePatternValueExpressions reuses the canonical compiled pattern's
// property syntax. Constant maps need neither a source nor a retained cache key.
func (e *StorageExecutor) pipelinePatternValueExpressions(ctx context.Context, pattern string) []string {
	if !hasDynamicToken(pattern) && (!strings.Contains(pattern, "{") || patternMapsAreConstant(pattern)) {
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
func pipelineSetValueExpressions(ctx context.Context, assignments []string) (expressions []string, references bool) {
	add := func(expression string) {
		expression = strings.TrimSpace(expression)
		if expression == "" {
			return
		}
		expressions = append(expressions, expression)
		if pipelineExpressionHasMutationSources(ctx, expression) {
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

// pipelineExpressionHasMutationSources uses the canonical graph-expression
// effect owner as well as row references: anonymous subqueries read storage too.
func pipelineExpressionHasMutationSources(ctx context.Context, expression string) bool {
	found := false
	forEachSemanticExpressionReference(expression, func(string, string, bool, int) bool {
		found = true
		return false
	})
	return found || expressionReadsGraphText(ctx, expression)
}

// pipelineRowImageLocked reports whether row's binding name carries a
// write-locked target image (the target binding itself or an alias sharing
// its entity pointer).
func pipelineRowImageLocked(row pipelineRow, name string, lockedTargets []string, node *storage.Node, edge *storage.Edge, bodyRead bool) bool {
	if bodyRead {
		if node != nil && node.IsWriteOwnedReadOrigin() || edge != nil && edge.IsWriteOwnedReadOrigin() {
			return true
		}
	} else if node != nil && node.IsCurrentReadOrigin() || edge != nil && edge.IsCurrentReadOrigin() {
		return true
	}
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
	owner        *storage.BadgerTransaction
	keys         map[pipelineRecordedSource]struct{}
	gateScope    bool
	pendingGates map[*pipelineEntitySource]bool
	// seenGates are the immutable lists that are pending as a whole, by their
	// first observation: rows made from one aggregation share one list.
	seenGates map[*pipelineEntitySource]pipelineSeenList
	// seenValues are the lists of values that were submitted as a whole.
	seenValues map[*pipelineEntitySource]pipelineSeenList
	// gateNames are what was read of each pending one.
	gateNames map[*pipelineEntitySource]*storage.MutationReadNames
	// written are the entities the statement has locked for a write, changed or
	// deleted, with the clause that did it first: what is read of one after that
	// is current.
	written map[pipelineEntitySourceKey]*mutationReads
	// returned are the old values of these that the statement returns, and
	// seenReturned the lists of admissions that were looked through for them.
	returned     map[pipelineRecordedSource]pipelineEntitySource
	seenReturned map[*pipelineEntitySource]pipelineSeenList
	gateMemory   memoryAccount
}

type pipelineSeenList struct {
	size  int
	reads *mutationReads
}

// pipelineRecordedSource is one entity with what was read of it (mutationReads).
type pipelineRecordedSource struct {
	pipelineEntitySourceKey
	names *storage.MutationReadNames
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

// wrote notes that the statement locks an entity for a write, changes or deletes
// it. The transaction's own view calls it for each (transactionStorageWrapper),
// whichever clause, procedure or text it is for.
func (recorded *pipelineRecordedSources) wrote(ctx context.Context, entity pipelineEntitySourceKey) {
	if !recorded.gateScope {
		return
	}
	if _, before := recorded.written[entity]; before {
		return
	}
	if recorded.written == nil {
		recorded.written = make(map[pipelineEntitySourceKey]*mutationReads)
	}
	recorded.written[entity] = mutationReadsOf(ctx)
}

func (recorded *pipelineRecordedSources) contains(key pipelineRecordedSource) bool {
	_, done := recorded.keys[key]
	return done
}

func (recorded *pipelineRecordedSources) add(key pipelineRecordedSource) {
	if recorded.keys == nil {
		recorded.keys = make(map[pipelineRecordedSource]struct{}, 4)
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

// writtenTargets says what a clause writes of its row: the expressions that
// give the entities it changes or deletes, or why there are none. It has to say
// one of them: a record without either fails the statement, so that no clause
// can leave its targets out unnoticed.
type writtenTargets struct {
	expressions []string
	none        string
}

const (
	writesNewEntitiesOnly = "what a pattern creates is new"
	writesOnItsOwn        = "a procedure finds what it writes by itself"
)

// recordPipelineMutationSources submits one row's mutation source
// observations to the transaction's conflict owner. Every clause and every
// procedure that writes makes it for each of its rows. The observations are the
// entity images the mutation's value expressions read, those that chose its
// targets, and the entity images the predicates that admitted the row read; a
// latest observation is current under the row's write-locked targets and needs
// no dependency. The same observation recorded twice is submitted once. Which
// entities the statement has written the transaction itself notes (wrote).
func recordPipelineMutationSources(ctx context.Context, store storage.Engine, row pipelineRow, expressions []string, targets writtenTargets) error {
	lockedTargets := targets.expressions
	if (len(lockedTargets) == 0) == (targets.none == "") {
		return errors.New("a clause that writes must name its targets, or why it has none")
	}
	if storageOwnsReads {
		return nil
	}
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
	recorded := pipelineRecordedSourcesFor(ctx, store)
	if !recorded.gateScope {
		return recorded.record(ctx, recorder, pipelineMutationSourceExpressions(row, expressions, lockedTargets))
	}
	var values pipelineEntitySourceSet
	sources := pipelineRowSourcesOf(row)
	unseen := recorded.unseenValues(ctx, sources)
	for _, expression := range expressions {
		values.mergeUnique(pipelineExpressionEntitySources(expression, row, unseen, lockedTargets))
	}
	if unseen != nil {
		for _, target := range lockedTargets {
			// What chose the target: WITH CASE WHEN n.x = 0 THEN m END AS target.
			if _, bound := row[target]; bound {
				values.mergeRequired(unseen.bindings[target])
			} else {
				values.mergeRequired(pipelineExpressionEntitySources(target, row, unseen, nil))
			}
		}
	}
	if err := recorded.record(ctx, recorder, values.list); err != nil {
		return err
	}
	recorded.seeValues(ctx, expressions, row, sources)
	if sources != nil {
		reads := mutationReadsOf(ctx)
		for _, list := range sources.gates {
			if len(list) == 0 {
				continue
			}
			seen := pipelineSeenList{size: len(list), reads: reads}
			if known, found := recorded.seenGates[&list[0]]; found && known == seen {
				continue
			}
			if recorded.seenGates == nil {
				recorded.seenGates = make(map[*pipelineEntitySource]pipelineSeenList)
			}
			recorded.seenGates[&list[0]] = seen
			for index := range list {
				if list[index].latest && !list[index].currentReadOnly {
					// Held by the transaction. An image that was only read as last
					// committed, of a node reached from a held one, can change.
					continue
				}
				before := reads
				if first, found := recorded.written[list[index].key()]; found {
					before = first
				}
				names := before.names(list[index].variable, true)
				if recorded.contains(pipelineRecordedSource{list[index].key(), names}) {
					continue
				}
				if recorded.pendingGates == nil {
					recorded.pendingGates = make(map[*pipelineEntitySource]bool)
					recorded.gateNames = make(map[*pipelineEntitySource]*storage.MutationReadNames)
				}
				if _, exists := recorded.pendingGates[&list[index]]; exists {
					recorded.gateNames[&list[index]] = recorded.gateNames[&list[index]].Union(names)
				} else {
					if err := recorded.gateMemory.grow(pipelineObservationSourceBytes(list[index].id)); err != nil {
						return err
					}
					recorded.pendingGates[&list[index]] = false
					recorded.gateNames[&list[index]] = names
				}
			}
		}
	}
	return nil
}

// recordDroppedRowSources submits what a row that a write guard dropped had
// read. The guard is false on the refreshed targets; anything else it was
// decided with is still that of the snapshot.
func (e *StorageExecutor) recordDroppedRowSources(ctx context.Context, store storage.Engine, row pipelineRow, targets []string, refreshed []setTargetLock, guards pipelineWriteGuards) error {
	if !pipelineMutationSourcesEnabled(ctx) {
		return nil
	}
	return e.pipelineMarkRefreshedTargetsLatest(ctx, row, refreshed, guards)
}

func recordMergeFound[V any](ctx context.Context, store storage.Engine, _ []string, _ map[string]V, nodes []*storage.Node, edges []*storage.Edge) error {
	return settleFound(ctx, store, nodes, edges)
}

// recordMergePathFound does so for every element of a path that a MERGE did not
// have in row and found in each of matched. The names that pipelineNamedMatch gave
// the anonymous elements are taken off matched again.
func (e *StorageExecutor) recordMergePathFound(ctx context.Context, row pipelineRow, matched []pipelineRow, pattern, _ string) error {
	if len(matched) == 0 || !pipelineMutationSourcesEnabled(ctx) {
		return nil
	}
	plan := e.patternRowPlanFor(ctx, pattern, nil)
	for _, match := range matched {
		var nodes []*storage.Node
		var edges []*storage.Edge
		for name, value := range match {
			if _, bound := row[name]; bound {
				continue
			}
			switch entity := value.(type) {
			case *storage.Node:
				nodes = append(nodes, entity)
			case *storage.Edge:
				edges = append(edges, entity)
			}
		}
		if err := settleFound(ctx, e.getStorage(ctx), nodes, edges); err != nil {
			return err
		}
		for _, element := range plan.hidden {
			delete(match, element.variable)
		}
	}
	return nil
}

// pipelineSharedSources is the length from which a list is worth remembering.
const pipelineSharedSources = 16

// unseenValues are sources without the long lists of values that the clause has
// submitted for an earlier row: rows made from one aggregation share them.
func (recorded *pipelineRecordedSources) unseenValues(ctx context.Context, sources *pipelineRowSources) *pipelineRowSources {
	if sources == nil || len(recorded.seenValues) == 0 {
		return sources
	}
	var unseen map[string][]pipelineEntitySource
	for name, list := range sources.bindings {
		if len(list) < pipelineSharedSources || recorded.seenValues[&list[0]] != (pipelineSeenList{size: len(list), reads: mutationReadsOf(ctx)}) {
			continue
		}
		if unseen == nil {
			unseen = maps.Clone(sources.bindings)
		}
		delete(unseen, name)
	}
	if unseen == nil {
		return sources
	}
	return &pipelineRowSources{bindings: unseen, gates: sources.gates, expressions: sources.expressions}
}

// seeValues notes the long lists that expressions submitted as a whole: those
// of a value that is no entity and holds none.
func (recorded *pipelineRecordedSources) seeValues(ctx context.Context, expressions []string, row pipelineRow, sources *pipelineRowSources) {
	if sources == nil {
		return
	}
	reads := func(name string) bool {
		return slices.ContainsFunc(expressions, func(expression string) bool {
			return !forEachSemanticExpressionReference(expression, func(read, _ string, _ bool, _ int) bool { return read != name })
		})
	}
	for name, list := range sources.bindings {
		if len(list) < pipelineSharedSources || pipelineBindingHoldsNativeEntity(name, row) || !reads(name) {
			continue
		}
		if recorded.seenValues == nil {
			recorded.seenValues = make(map[*pipelineEntitySource]pipelineSeenList)
		}
		recorded.seenValues[&list[0]] = pipelineSeenList{size: len(list), reads: mutationReadsOf(ctx)}
	}
}

// record submits strict value observations immediately. Admission observations
// instead stay attached to their immutable criterion until this statement has
// finished its write-lock refreshes. A later lock never clears a value read.
func (recorded *pipelineRecordedSources) record(ctx context.Context, recorder storage.MutationSourceRecorder, sources []pipelineEntitySource) error {
	reads := mutationReadsOf(ctx)
	for _, source := range sources {
		if source.latest {
			continue
		}
		if err := recorded.submit(ctx, recorder, source, reads.names(source.variable, false)); err != nil {
			return err
		}
	}
	return nil
}

// recordObservedSources submits what a call of a procedure that writes read in
// its arguments, and what the procedure, or a text it ran, read.
func recordObservedSources(ctx context.Context, store storage.Engine, observed []pipelineEntitySource) error {
	return nil
}

// pipelineReturningOldValues is the statement's record once it has written an
// entity: what it returns can then hold a value from before that.
func pipelineReturningOldValues(ctx context.Context) *pipelineRecordedSources {
	recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	if recorded == nil || len(recorded.written) == 0 {
		return nil
	}
	return recorded
}

// recordReturnedSources makes what a returned row still holds of an entity the
// statement has written since a dependency, when it was read before that:
// WITH n, n.x AS number SET n.x = n.x + 1 RETURN number. projections is nil for
// a row returned as it is. A row also depends on what admitted it after the
// write.
func recordReturnedSources(ctx context.Context, row pipelineRow, projections []returnProjection) {
	recorded, sources := pipelineReturningOldValues(ctx), pipelineRowSourcesOf(row)
	if recorded == nil || sources == nil {
		return
	}
	for _, list := range sources.gates {
		if len(list) == 0 {
			continue
		}
		seen := pipelineSeenList{size: len(list)}
		if len(list) < pipelineSharedSources || recorded.seenReturned[&list[0]] != seen {
			recorded.keepReturned(list)
		}
		if len(list) >= pipelineSharedSources {
			if recorded.seenReturned == nil {
				recorded.seenReturned = make(map[*pipelineEntitySource]pipelineSeenList)
			}
			recorded.seenReturned[&list[0]] = seen
		}
	}
	if len(sources.bindings) == 0 {
		return
	}
	if projections == nil {
		for name, list := range sources.bindings {
			if !pipelineBindingHoldsNativeEntity(name, row) {
				recorded.keepReturned(list)
			}
		}
		return
	}
	unseen, expressions := recorded.unseenValues(ctx, sources), make([]string, len(projections))
	for index, projection := range projections {
		expressions[index] = projection.expr
		recorded.keepReturned(pipelineExpressionEntitySources(projection.expr, row, unseen, nil))
	}
	recorded.seeValues(ctx, expressions, row, sources)
}

// keepReturned keeps those of a returned value's sources that were read before
// the statement wrote their entity.
func (recorded *pipelineRecordedSources) keepReturned(sources []pipelineEntitySource) {
	for _, source := range sources {
		first, written := recorded.written[source.key()]
		if source.latest || !source.frozenSnapshot || !written {
			continue
		}
		if recorded.returned == nil {
			recorded.returned = make(map[pipelineRecordedSource]pipelineEntitySource)
		}
		recorded.returned[pipelineRecordedSource{source.key(), first.names(source.variable, true)}] = source
	}
}

// submit hands one observation to the transaction with the properties and
// labels that were read of it, nil for the whole entity.
func (recorded *pipelineRecordedSources) submit(ctx context.Context, recorder storage.MutationSourceRecorder, source pipelineEntitySource, names *storage.MutationReadNames) error {
	key := pipelineRecordedSource{source.key(), names}
	if recorded.contains(key) {
		return nil
	}
	return nil
}

// storageOwnsReads: the sources on the rows go out in the next step.
const storageOwnsReads = true

// beginPipelineMutationSourceScope owns admission finalization only at the
// outermost pipeline for this native transaction. Nested row programs share
// that owner; independent transactions keep their own source state.
func beginPipelineMutationSourceScope(ctx context.Context, store storage.Engine) func() error {
	recorder, ok := store.(storage.MutationSourceRecorder)
	if !ok || !pipelineMutationSourcesEnabled(ctx) {
		return nil
	}
	wrapper, native := store.(*transactionStorageWrapper)
	recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	if !native || recorded == nil || recorded.owner != wrapper.tx || recorded.gateScope {
		return nil
	}
	recorded.gateScope = true
	recorded.gateMemory = memoryAccount{scope: memoryScopeFromContext(ctx)}
	endReads := beginMutationReads(ctx, recorder)
	return func() error {
		defer func() {
			recorded.gateMemory.close()
			recorded.gateScope, recorded.pendingGates, recorded.gateNames = false, nil, nil
			recorded.seenGates, recorded.seenValues, recorded.written = nil, nil, nil
			recorded.returned, recorded.seenReturned = nil, nil
		}()
		return endReads(ctx)
	}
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
		if err := recordPipelineMutationSources(ctx, store, row, expressions, writtenTargets{none: writesNewEntitiesOnly}); err != nil {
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
func (e *StorageExecutor) pipelineMarkRefreshedTargetsLatest(ctx context.Context, row pipelineRow, refreshed []setTargetLock, guards pipelineWriteGuards) error {
	for _, target := range refreshed {
		if err := settleLockedTarget(ctx, e.getStorage(ctx), row, target, guards[target.variable]); err != nil {
			return err
		}
	}
	return nil
}

func pipelineMarkRowSourcesLatest(ctx context.Context, row pipelineRow, refreshed []setTargetLock, guards pipelineWriteGuards) bool {
	if len(refreshed) == 0 {
		return false
	}
	input := pipelineRowSourcesOf(row)
	var bindings map[string][]pipelineEntitySource
	var gates map[string][]pipelineEntitySource
	var expressions map[string][]pipelineEntitySource
	own := func() {
		if bindings != nil {
			return
		}
		bindings = make(map[string][]pipelineEntitySource, len(refreshed)+1)
		if input != nil {
			for key, list := range input.bindings {
				bindings[key] = list
			}
			expressions = input.expressions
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
		// Another refreshed target can have marked its own observation before.
		gates[predicate] = pipelineMarkGateSourceLatest(gates[predicate], source)
		// Certify only this exact admission observation, after its canonical
		// guard accepted the refreshed image. Equal IDs in a scalar alias or
		// a different criterion remain independent dependencies.
		if recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources); recorded != nil && recorded.gateScope {
			for index := range list {
				if list[index].key() == source.key() && !list[index].frozenSnapshot {
					if _, pending := recorded.pendingGates[&list[index]]; pending {
						recorded.pendingGates[&list[index]] = true
					}
				}
			}
		}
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
				if guard.pattern != "" {
					markGate(pipelinePatternAdmissionKey(guard.pattern), source)
				}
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
				if guard.pattern != "" {
					markGate(pipelinePatternAdmissionKey(guard.pattern), source)
				}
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
	pipelineAttachRowSources(row, &pipelineRowSources{bindings: bindings, gates: gates, expressions: expressions})
	return true
}

// pipelineMarkEntitySourceLatest copies list and marks source's entity latest.
func pipelineMarkEntitySourceLatest(list []pipelineEntitySource, source pipelineEntitySource) []pipelineEntitySource {
	key := source.key()
	out := make([]pipelineEntitySource, len(list), len(list)+1)
	copy(out, list)
	for index := range out {
		if out[index].key() == key {
			if !out[index].frozenSnapshot {
				out[index].latest = true
				out[index].currentReadOnly = false
			}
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
		if existing.key() != key || existing.latest && !existing.currentReadOnly || existing.frozenSnapshot {
			continue
		}
		out := make([]pipelineEntitySource, len(list))
		copy(out, list)
		out[index].latest = true
		out[index].currentReadOnly = false
		return out
	}
	return list
}
