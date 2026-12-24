package cypher

import (
	"context"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// All syntax-bearing admission comes from the existing compiled pattern owner.
// An admission retains identity only, never a node body or an evaluated value.
type pipelinePatternAdmission struct {
	variable  string
	criterion string
}

func pipelinePatternAdmissionKey(pattern string) string { return "\x00pattern:" + pattern }

func (set *pipelineEntitySourceSet) addPath(path PathResult, row pipelineRow, locked []string, bodyRead bool) {
	for _, node := range path.Nodes {
		if node != nil && !node.IsVirtual() {
			latest := pipelineRowImageLocked(row, "", locked, node, nil, bodyRead)
			set.add(pipelineEntitySource{id: string(node.ID), latest: latest,
				currentReadOnly: !bodyRead && latest && !pipelineRowImageLocked(row, "", locked, node, nil, true)})
		}
	}
	for _, edge := range path.Relationships {
		if edge != nil && !edge.IsVirtual() {
			latest := pipelineRowImageLocked(row, "", locked, nil, edge, bodyRead)
			set.add(pipelineEntitySource{isEdge: true, id: string(edge.ID), latest: latest,
				currentReadOnly: !bodyRead && latest && !pipelineRowImageLocked(row, "", locked, nil, edge, true)})
		}
	}
}

// pipelineAttachGateObservations extends a row's immutable admission record.
// The criterion is the decision's identity, not a variable that WITH can rebind.
func pipelineAttachGateObservations(row pipelineRow, criterion string, observations []pipelineEntitySource) {
	if row == nil || len(observations) == 0 {
		return
	}
	input := pipelineRowSourcesOf(row)
	next := &pipelineRowSources{gates: make(map[string][]pipelineEntitySource)}
	if input != nil {
		next.bindings = input.bindings
		next.expressions = input.expressions
		for key, list := range input.gates {
			next.gates[key] = list
		}
	}
	next.gates[criterion] = pipelineMergeGateObservations(next.gates[criterion], observations)
	pipelineAttachRowSources(row, next)
}

func (e *StorageExecutor) pipelineAttachPatternSources(ctx context.Context, row pipelineRow, plan *patternRowPlan) {
	if !pipelineMutationSourcesEnabled(ctx) || plan == nil || plan.err != nil {
		return
	}
	for _, admission := range plan.admissions {
		if admission.variable == "" {
			// An anonymous element has no binding: the route that matched it
			// records its actual matched identity under the same criterion
			// (pipelineApplyMatchProduct).
			continue
		}
		sources := pipelineBindingEntitySources(admission.variable, row, pipelineRowSourcesOf(row), nil)
		pipelineAttachGateObservations(row, admission.criterion, sources)
	}
	if len(plan.mutationSources) != 0 {
		var observations pipelineEntitySourceSet
		for _, expression := range plan.mutationSources {
			observations.mergeUnique(pipelineExpressionEntitySources(expression, row, pipelineRowSourcesOf(row), nil))
		}
		pipelineAttachGateObservations(row, pipelinePatternAdmissionKey(plan.pattern), observations.list)
	}
}

// Every MATCH implementation returns through this clause adapter, so label and
// property admission survives projection independently of the physical seek,
// traversal, product or materialization route that supplied its rows.
func (e *StorageExecutor) pipelineMatchAdmissionSource(ctx context.Context, input pipelineRowSource, clause string) pipelineRowSource {
	if !pipelineMutationSourcesEnabled(ctx) {
		return input
	}
	body := pipelineClauseBody(clause, "MATCH")
	if where := topLevelKeywordIndex(ctx, body, "WHERE"); where >= 0 {
		body = strings.TrimSpace(body[:where])
	}
	plan := e.patternRowPlanFor(ctx, body, nil)
	if plan.err != nil || len(plan.admissions) == 0 && len(plan.mutationSources) == 0 {
		return input
	}
	return func(yield func(pipelineRow) bool) bool {
		return input(func(row pipelineRow) bool {
			e.pipelineAttachPatternSources(ctx, row, plan)
			return yield(row)
		})
	}
}

// pipelineObserveEntityRead reports the native entity image a canonical
// property, label, properties or map factory just read. The observation is a
// required body/scalar/control dependency of the expression. It runs only
// while an expression observation scope is active, so read-only statements and
// simple bound variable / property fast paths do no provenance work.
func pipelineObserveEntityRead(ctx context.Context, value interface{}) {
	pipelineObserveEntityValue(ctx, value, true)
}

// pipelineObserveEntitySelection reports a native entity that a list access
// (head, last, subscript) selected. It is a selectable value origin, not a
// construction decision of the container.
func pipelineObserveEntitySelection(ctx context.Context, value interface{}) {
	pipelineObserveEntityValue(ctx, value, false)
}

func pipelineObserveEntityValue(ctx context.Context, value interface{}, required bool) {
	if ctx == nil {
		return
	}
	scope, _ := ctx.Value(pipelineObservationScopeKey{}).(*pipelineObservationScope)
	if scope == nil {
		return
	}
	var source pipelineEntitySource
	switch entity := value.(type) {
	case *storage.Node:
		if entity == nil || entity.IsVirtual() {
			return
		}
		latest := entity.IsCurrentReadOrigin()
		if required {
			latest = entity.IsWriteOwnedReadOrigin()
		}
		source = pipelineEntitySource{id: string(entity.ID), latest: latest, required: required,
			currentReadOnly: !required && latest && !entity.IsWriteOwnedReadOrigin()}
	case *storage.Edge:
		if entity == nil || entity.IsVirtual() {
			return
		}
		latest := entity.IsCurrentReadOrigin()
		if required {
			latest = entity.IsWriteOwnedReadOrigin()
		}
		source = pipelineEntitySource{isEdge: true, id: string(entity.ID), latest: latest, required: required,
			currentReadOnly: !required && latest && !entity.IsWriteOwnedReadOrigin()}
	default:
		return
	}
	scope.observe(ctx, source)
}

// evaluateListAccessFunctionObserved evaluates head/last/reverse through the
// shared canonical list-access factory and reports a selectable entity it
// selects, so an alias of that selection keeps the consumed receiver instead
// of the whole source container.
func evaluateListAccessFunctionObserved(ctx context.Context, function string, value interface{}) (interface{}, error) {
	result, err := evaluateListAccessFunction(function, value)
	if err == nil {
		pipelineObserveEntitySelection(ctx, result)
	}
	return result, err
}

// A capture belongs to one executed scalar/subquery expression or one CALL
// body. Nested local bindings report their actual row observations through a
// child scope carried by that evaluation's context and propagated to every
// enclosing expression scope.
type pipelineObservationCaptureKey struct{}
type pipelineObservationScopeKey struct{}

// pipelineObservationScope is the local observation record of one expression
// evaluation. It is reached only through that evaluation's context; parallel
// workers evaluating other expressions receive their own scopes. Each scope is
// protected against concurrent use because a context carrying an enclosing
// scope can flow into parallel aggregation workers.
type pipelineObservationScope struct {
	mu          sync.Mutex
	capture     *pipelineObservationCapture
	parent      *pipelineObservationScope
	sources     pipelineEntitySourceSet
	sealed      bool
	ownsCapture bool
}

// observe adds source to this expression's local record and every enclosing
// expression's record, and charges the shared root capture once.
func (scope *pipelineObservationScope) observe(ctx context.Context, source pipelineEntitySource) {
	root := scope.capture
	if root != nil && !root.observeSource(ctx, source) {
		return
	}
	for current := scope; current != nil; current = current.parent {
		current.mu.Lock()
		if !current.sealed {
			current.sources.add(source)
		}
		current.mu.Unlock()
	}
}

// take transfers ownership of this expression's observations. The scope is
// sealed first, so a late observer cannot mutate the returned slice.
func (scope *pipelineObservationScope) take() []pipelineEntitySource {
	scope.mu.Lock()
	defer scope.mu.Unlock()
	scope.sealed = true
	sources := scope.sources.list
	scope.sources.list = nil
	scope.sources.positions = nil
	return sources
}

// pipelineScopeAdd propagates computed local observations (a returned
// subquery column, an admission gate, a lookup candidate) to the active
// expression scopes.
func pipelineScopeAdd(ctx context.Context, sources []pipelineEntitySource) {
	if len(sources) == 0 || ctx == nil {
		return
	}
	scope, _ := ctx.Value(pipelineObservationScopeKey{}).(*pipelineObservationScope)
	for current := scope; current != nil; current = current.parent {
		current.mu.Lock()
		if !current.sealed {
			for _, source := range sources {
				current.sources.add(source)
			}
		}
		current.mu.Unlock()
	}
}

// pipelineObservationCapture holds the root observations one expression scope
// or CALL body collected. The capture is local to the statement, is reached by
// parallel aggregation workers, and is charged to the statement's existing
// memory scope as it grows: an observation set that does not fit the
// transaction memory contract fails the statement.
type pipelineObservationCapture struct {
	mu        sync.Mutex
	sources   pipelineEntitySourceSet
	admission pipelineEntitySourceSet
	bindings  map[string]*pipelineEntitySourceSet
	memory    memoryAccount
	failed    bool
	sealed    bool
}

// pipelineObservationSourceBytes is the retained size of one observed entity
// identity, charged the way the aggregate provenance owner charges its own
// observation sets.
func pipelineObservationSourceBytes(id string) int64 { return 128 + int64(len(id)) }

// growLocked charges bytes to the statement's memory scope. A limit failure or
// a canceled statement records the failure on ctx and stops the capture.
func (capture *pipelineObservationCapture) growLocked(ctx context.Context, bytes int64) bool {
	if capture.failed {
		return false
	}
	if err := ctx.Err(); err != nil {
		capture.failed = true
		recordExpressionFailure(ctx, err)
		return false
	}
	if err := capture.memory.grow(bytes); err != nil {
		capture.failed = true
		recordExpressionFailure(ctx, err)
		return false
	}
	return true
}

// observeSourceLocked records one observed entity in the root union and
// charges its retained size once.
func (capture *pipelineObservationCapture) observeSourceLocked(ctx context.Context, source pipelineEntitySource) bool {
	if capture.sealed {
		return true
	}
	if capture.failed {
		return false
	}
	if err := ctx.Err(); err != nil {
		capture.failed = true
		recordExpressionFailure(ctx, err)
		return false
	}
	if !capture.sources.add(source) {
		return true
	}
	return capture.growLocked(ctx, pipelineObservationSourceBytes(source.id))
}

func (capture *pipelineObservationCapture) observeSource(ctx context.Context, source pipelineEntitySource) bool {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	return capture.observeSourceLocked(ctx, source)
}

func (capture *pipelineObservationCapture) add(ctx context.Context, sources []pipelineEntitySource) bool {
	if len(sources) == 0 {
		return true
	}
	capture.mu.Lock()
	ok := !capture.failed
	for _, source := range sources {
		if !capture.observeSourceLocked(ctx, source) {
			ok = false
			break
		}
	}
	capture.mu.Unlock()
	if ok {
		pipelineScopeAdd(ctx, sources)
	}
	return ok
}

func (capture *pipelineObservationCapture) admit(ctx context.Context, sources []pipelineEntitySource) bool {
	if len(sources) == 0 {
		return true
	}
	capture.mu.Lock()
	defer capture.mu.Unlock()
	if capture.sealed {
		return !capture.failed
	}
	if capture.failed {
		return false
	}
	if err := ctx.Err(); err != nil {
		capture.failed = true
		recordExpressionFailure(ctx, err)
		return false
	}
	for _, source := range sources {
		capture.admission.add(source)
	}
	return true
}

func (capture *pipelineObservationCapture) value(ctx context.Context, name string, sources []pipelineEntitySource) {
	if len(sources) == 0 {
		return
	}
	capture.mu.Lock()
	if capture.sealed || capture.failed {
		capture.mu.Unlock()
		return
	}
	for _, source := range sources {
		if !capture.observeSourceLocked(ctx, source) {
			capture.mu.Unlock()
			return
		}
	}
	if capture.bindings == nil {
		if !capture.growLocked(ctx, 64+int64(len(name))) {
			capture.mu.Unlock()
			return
		}
		capture.bindings = make(map[string]*pipelineEntitySourceSet)
	}
	set := capture.bindings[name]
	if set == nil {
		if !capture.growLocked(ctx, 48+int64(len(name))) {
			capture.mu.Unlock()
			return
		}
		set = &pipelineEntitySourceSet{}
		capture.bindings[name] = set
	}
	for _, source := range sources {
		set.add(source)
	}
	capture.mu.Unlock()
	pipelineScopeAdd(ctx, sources)
}

// snapshot returns the captured expression observations and bindings. A
// caller that shares these slices and maps across goroutines must first seal
// the capture after the workers have joined; seal proves no writer remains, so
// the returned values are immutable views rather than copies.
func (capture *pipelineObservationCapture) snapshot() ([]pipelineEntitySource, map[string]*pipelineEntitySourceSet, bool) {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	if capture.failed {
		return nil, nil, false
	}
	return capture.sources.list, capture.bindings, true
}

// admissionSnapshot returns the captured admission observations, guarded by
// the capture's lock against a parallel worker still reporting a row.
func (capture *pipelineObservationCapture) admissionSnapshot() []pipelineEntitySource {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	return capture.admission.list
}

// seal ends all writes to this capture. It is called after the evaluation or
// inner body whose workers may have reported observations has joined, so the
// capture's slices and maps become immutable views for their consumers.
func (capture *pipelineObservationCapture) seal() {
	capture.mu.Lock()
	capture.sealed = true
	capture.mu.Unlock()
}

// close releases the capture account's unspent credit. Bytes already spent on
// observations transferred to row provenance stay charged.
func (capture *pipelineObservationCapture) close() {
	capture.mu.Lock()
	capture.memory.close()
	capture.mu.Unlock()
}

func (capture *pipelineObservationCapture) observationFailed() bool {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	return capture.failed
}

// pipelineExpressionNeedsObservationCapture is the dispatch precheck for an
// expression evaluation that can consume native entities dynamically. Only the
// simple bound variable and simple property-chain fast paths keep their static
// lineage without an observation scope; every other expression in a writing
// statement evaluates under a cheap observation scope and the canonical
// property, index and list-access factories report the actual entities read.
// The precheck classifies no query spelling: an alias of a path-member list is
// the same runtime value as the list itself.
func pipelineExpressionNeedsObservationCapture(expression string, row pipelineRow) bool {
	trimmed := strings.TrimSpace(expression)
	if trimmed == "" {
		return false
	}
	if _, bound := row[trimmed]; bound && !isLiteralKeyword(trimmed) {
		return false
	}
	if variable, _, ok := rowPropertyChainShape(trimmed); ok {
		if value, bound := row[variable]; bound {
			switch value.(type) {
			case *storage.Node, *storage.Edge:
				return false
			default:
				// A plain parameter/scalar map has no stored lineage. Native
				// expression containers carry their origins in the row record.
				return pipelineRowSourcesOf(row) != nil && pipelineRowValueIsEntityContainer(value)
			}
		}
	}
	return true
}

// A value execution boundary owns local expression observations. It changes no
// read-only query and carries no body payload, and attaches lineage only to the
// expression result. Discarding that result therefore discards its sources.
func pipelineBeginExpressionCapture(ctx context.Context, expression string, row pipelineRow) (context.Context, func()) {
	if ctx == nil || !pipelineMutationSourcesEnabled(ctx) || !pipelineExpressionNeedsObservationCapture(expression, row) {
		return ctx, nil
	}
	ctx, scope := pipelineBeginObservationScope(ctx)
	return ctx, func() {
		pipelineAttachExpressionObservations(row, expression, scope.finish())
	}
}

// pipelineBeginObservationScope is the common local capture boundary for one
// expression or a mutation factory. Nested scopes collect their own reads and
// propagate them outward, never importing parent or sibling observations.
func pipelineBeginObservationScope(ctx context.Context) (context.Context, *pipelineObservationScope) {
	root := pipelineCaptureFromContext(ctx)
	ownsCapture := root == nil
	if ownsCapture {
		root = &pipelineObservationCapture{memory: memoryAccount{scope: memoryScopeFromContext(ctx)}}
		ctx = context.WithValue(ctx, pipelineObservationCaptureKey{}, root)
	}
	parent, _ := ctx.Value(pipelineObservationScopeKey{}).(*pipelineObservationScope)
	scope := &pipelineObservationScope{capture: root, parent: parent, ownsCapture: ownsCapture}
	return context.WithValue(ctx, pipelineObservationScopeKey{}, scope), scope
}

// pipelineBeginMutationValueScope preserves actual observations across private
// factory rows. Only expressions requiring runtime capture, or a native body
// coercion, open a scope; ordinary scalar/property/parameter paths stay direct.
func pipelineBeginMutationValueScope(ctx context.Context, row pipelineRow, expressions []string, bodyRead bool) (context.Context, *pipelineObservationScope) {
	if !pipelineMutationSourcesEnabled(ctx) {
		return ctx, nil
	}
	if bodyRead {
		return pipelineBeginObservationScope(ctx)
	}
	for _, expression := range expressions {
		if pipelineExpressionNeedsObservationCapture(expression, row) {
			return pipelineBeginObservationScope(ctx)
		}
	}
	return ctx, nil
}

// pipelineDeliverMutationValueSources transfers only this factory's consumed
// read union. Static resolution still retains inherited frozen/control lineage.
func pipelineDeliverMutationValueSources(ctx context.Context, row pipelineRow, expressions []string, scope *pipelineObservationScope) error {
	if scope == nil {
		return nil
	}
	observations := scope.finish()
	if err := getExpressionFailure(ctx); err != nil {
		return err
	}
	for _, expression := range expressions {
		pipelineAttachExpressionObservations(row, expression, observations)
	}
	return nil
}

// finish seals this local observation record and closes only a capture it
// created. An enclosing expression or CALL keeps ownership of its capture.
func (scope *pipelineObservationScope) finish() []pipelineEntitySource {
	if scope == nil {
		return nil
	}
	sources := scope.take()
	if scope.ownsCapture {
		scope.capture.close()
	}
	if scope.capture.observationFailed() {
		return nil
	}
	return sources
}

func pipelineCaptureFromContext(ctx context.Context) *pipelineObservationCapture {
	capture, _ := ctx.Value(pipelineObservationCaptureKey{}).(*pipelineObservationCapture)
	return capture
}

// pipelineRestoreProbeSources returns a reused row, a predicate's probe or the
// one row a MATCH source hands on for every candidate, to the input row's
// provenance record. It drops what was recorded for the candidate before, so
// that cannot outlive the candidate, and a row carries its own sources only.
func pipelineRestoreProbeSources(probe pipelineRow, input *pipelineRowSources) {
	if input == nil {
		delete(probe, pipelineRowSourcesKey)
		return
	}
	probe[pipelineRowSourcesKey] = input
}

func pipelineAttachExpressionObservations(row pipelineRow, expression string, observations []pipelineEntitySource) {
	if len(observations) == 0 || row == nil {
		return
	}
	expression = strings.TrimSpace(expression)
	if expression == "" {
		return
	}
	input := pipelineRowSourcesOf(row)
	expressions := make(map[string][]pipelineEntitySource)
	if input != nil {
		for name, list := range input.expressions {
			expressions[name] = list
		}
	}
	var set pipelineEntitySourceSet
	if existing := expressions[expression]; len(existing) != 0 {
		set.mergeUnique(existing)
	}
	set.mergeUnique(observations)
	expressions[expression] = set.list
	next := &pipelineRowSources{expressions: expressions}
	if input != nil {
		next.bindings = input.bindings
		next.gates = input.gates
	}
	pipelineAttachRowSources(row, next)
}

func pipelineObserveReturnedRow(ctx context.Context, row pipelineRow, projections []returnProjection) {
	capture := pipelineCaptureFromContext(ctx)
	if capture == nil {
		return
	}
	sources := pipelineRowSourcesOf(row)
	if sources != nil {
		for _, gate := range sources.gates {
			if !capture.add(ctx, gate) {
				return
			}
			if !capture.admit(ctx, gate) {
				return
			}
		}
	}
	if projections == nil {
		for name := range row {
			if !strings.HasPrefix(name, "$") {
				capture.value(ctx, name, pipelineBindingEntitySources(name, row, sources, nil))
			}
		}
	}
	for _, projection := range projections {
		name := projection.alias
		if name == "" {
			name = projection.expr
		}
		capture.value(ctx, name, pipelineExpressionEntitySources(projection.expr, row, pipelineRowSourcesOf(row), nil))
	}
}

// pipelineObserveLookupNode records one looked-up candidate whose admission
// and WHERE held. It reports false when the capture could not accept the
// observation (memory limit, cancellation), so the caller stops the read.
func pipelineObserveLookupNode(ctx context.Context, node *storage.Node) bool {
	capture := pipelineCaptureFromContext(ctx)
	if capture == nil || node == nil || node.IsVirtual() {
		return true
	}
	source := pipelineEntitySource{id: string(node.ID), latest: node.IsWriteOwnedReadOrigin(), required: true}
	if !capture.add(ctx, []pipelineEntitySource{source}) {
		return false
	}
	return capture.admit(ctx, []pipelineEntitySource{source})
}

func pipelineApplyCapturedCallSources(ctx context.Context, row pipelineRow, capture *pipelineObservationCapture, columns []string, criterion string) {
	if capture == nil {
		return
	}
	_, bindings, accepted := capture.snapshot()
	if !accepted {
		return
	}
	sources := pipelineRowSourcesOf(row)
	for _, name := range columns {
		var observations []pipelineEntitySource
		if set := bindings[name]; set != nil {
			observations = set.list
		}
		sources = pipelineCloneRowSourcesWithBinding(sources, name, pipelineRetainedValueSources(row[name], observations))
	}
	pipelineAttachRowSources(row, sources)
	pipelineAttachGateObservations(row, criterion, capture.admissionSnapshot())
}

func pipelineObserveAggregateSources(ctx context.Context, group *pipelineAggregateGroup, projections []returnProjection) {
	capture := pipelineCaptureFromContext(ctx)
	if capture == nil {
		return
	}
	for _, gate := range pipelineAggregateGateSources(group) {
		if !capture.add(ctx, gate) {
			return
		}
		if !capture.admit(ctx, gate) {
			return
		}
	}
	for index, set := range pipelineAggregateSourceSets(group) {
		name := projections[index].alias
		if name == "" {
			name = projections[index].expr
		}
		capture.value(ctx, name, set.list)
	}
}
