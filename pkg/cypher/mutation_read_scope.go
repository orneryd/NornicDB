package cypher

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// While a statement writes, storage makes every node and relationship that it
// hands out a dependency of the commit (storage.MutationSourceRecorder). This file
// tells it what only the statement knows: which properties and labels the text
// names, which images its rows hold under a name, which it turned away, and what a
// write lock decides again. Whatever is not told costs a needless conflict at the
// worst, never a write on an old value.

// A mutationReportFault is one thing that a test changes in what is told here
// (TestNoReportIsNeededAgainstAnOldValue). Leaving a report out costs conflicts, and
// nothing else.
type mutationReportFault uint32

const (
	// withoutNames counts whole entities, not what the text names, and withoutLastWrite
	// what is read after the last write, too.
	withoutNames mutationReportFault = 1 << iota
	withoutLastWrite
	withoutRows
	withoutFilter
	withoutLookup
	withoutCatalog
	withoutLock
	withoutFound
	// dropsFirst makes a MATCH drop its candidates before it binds those of a row, and
	// dropsAll those, too, that it is not certain of. That one costs a wrong write.
	dropsFirst
	dropsAll
)

var mutationReportFaults atomic.Uint32

func (fault mutationReportFault) on() bool { return mutationReportFaults.Load()&uint32(fault) != 0 }

// mutationScope is what a clause reads, or what is read through one name.
type mutationScope struct {
	plan *mutationReadPlan
	// from and to are the clause's text, and name is empty, or name is one that a
	// row holds something under. An anonymous element has both.
	from, to int
	name     string
	// since is where that begins to count: what was read before it is settled.
	since int
	// outer is the scope of the clause that runs this statement as a text of its
	// own, or nil, and nested then has the scopes of all such texts of it.
	outer  *storage.MutationReadScope
	nested *sync.Map
}

// reads reports whether a read can be of an entity that the scope was handed:
// through a name that the clause's patterns give, through a name whose value can
// be any entity, or in the clause's own text.
func (scope *mutationScope) reads(read mutationRead) bool {
	within := func(at int) bool { return at >= scope.from && at < scope.to }
	return within(read.at) || read.isOf(func(name string) bool {
		return name == scope.name || scope.name == "" && slices.ContainsFunc(scope.plan.bound[name], within)
	})
}

// names are the reads of the scope that count and that counts lets pass.
func (scope *mutationScope) names(counts func(read mutationRead) bool) (names *storage.MutationReadNames, any bool) {
	return scope.namesSelected(nil, true, counts)
}

func (scope *mutationScope) namesSelected(selected func(int) bool, includeOuter bool, counts func(mutationRead) bool) (names *storage.MutationReadNames, any bool) {
	return scope.namesAllocated(selected, includeOuter, counts, nil)
}

func (scope *mutationScope) namesAllocated(selected func(int) bool, includeOuter bool, counts func(mutationRead) bool, allocation *mutationNamesAllocation) (names *storage.MutationReadNames, any bool) {
	if withoutNames.on() {
		return nil, true
	}
	until := mutationStatementEnd
	if scope.outer == nil && !withoutLastWrite.on() {
		until = scope.plan.lastWrite
	}
	accepted := func(read mutationRead) bool {
		return read.at >= scope.since && read.at < until && scope.reads(read) && (counts == nil || counts(read))
	}
	if allocation == nil {
		names, any = scope.plan.collectSites(selected, accepted)
	} else {
		names, any = scope.plan.collectExactSites(allocation, accepted)
	}
	if allocation != nil && allocation.owner.check() != nil {
		return nil, true
	}
	// The statement that runs this text reads of the entity when the text has ended.
	if later := (mutationRead{at: mutationStatementEnd}); includeOuter && scope.outer != nil && (counts == nil || counts(later)) {
		if allocation == nil {
			names = names.Union(scope.outer.Names)
		} else {
			names = allocation.unionCollected(names, scope.outer.Names)
		}
		any = true
	}
	return names, any
}

// A nestedScopeKey is a scope of a text that another statement runs. The statement keeps
// it, and not the plan of the text: the plan outlives every statement that runs it.
type nestedScopeKey struct {
	plan *mutationReadPlan
	key  mutationScopeKey
}

type mutationScopeKey struct {
	from, to int
	name     string
	since    int
	outer    *storage.MutationReadScope
	// lookup is the scope of a search for candidates (lookedUp).
	lookup bool
	// faults is mutationReportFaults.
	faults uint32
}

// scope is the one of a clause's text or of a name. nested has those with an outer one.
func (plan *mutationReadPlan) scope(key mutationScopeKey, nested *sync.Map) *storage.MutationReadScope {
	key.faults = mutationReportFaults.Load()
	scopes, kept := &plan.scopes, any(key)
	if key.outer != nil {
		if nested == nil {
			nested = &sync.Map{}
		}
		scopes, kept = nested, nestedScopeKey{plan, key}
	} else {
		nested = nil
	}
	if known, found := scopes.Load(kept); found {
		return known.(*storage.MutationReadScope)
	}
	scope := &mutationScope{plan: plan, from: key.from, to: key.to, name: key.name, since: key.since, outer: key.outer, nested: nested}
	// A text that another statement runs can be the body of a subquery that answers an
	// expression, too.
	named, matches := plan.matches[[2]int{key.from, key.to}]
	made := &storage.MutationReadScope{Of: scope, Name: key.name, After: key.outer == nil && key.name == "" && key.from >= plan.lastWrite && !withoutLastWrite.on(),
		Candidates: key.lookup || key.name == "" && matches, Weighs: !key.lookup && (!named || key.outer != nil || plan.weighs(key.from))}
	if dropsAll.on() && key.name == "" {
		made.Candidates, made.Weighs = true, false
	}
	made.Names, _ = scope.names(nil)
	known, _ := scopes.LoadOrStore(kept, made)
	return known.(*storage.MutationReadScope)
}

// mutationScopeOf is the scope that ctx reads in, or nil.
func mutationScopeOf(ctx context.Context) *mutationScope {
	view, err := mutationScopeViewOf(storage.MutationReadScopeOf(ctx))
	if err != nil {
		recordExpressionFailure(ctx, err)
	}
	return view.mutationScope
}

// nestedScopesOf has the scopes of the texts that the statement of ctx runs.
func nestedScopesOf(ctx context.Context) *sync.Map {
	if state, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources); state != nil {
		return state.nested
	}
	return nil
}

// withStatementReadScope is ctx for the reads of a statement of its own.
func withStatementReadScope(ctx context.Context, plan *mutationReadPlan) context.Context {
	outer := storage.MutationReadScopeOf(ctx)
	if plan == nil {
		return storage.WithMutationReadScope(ctx, &storage.MutationReadScope{})
	}
	return storage.WithMutationReadScope(ctx, plan.scope(mutationScopeKey{to: mutationStatementEnd, outer: outer}, nestedScopesOf(ctx)))
}

// withClauseReadScope is ctx for the reads of a clause.
func withClauseReadScope(ctx context.Context, clause pipelineClause) context.Context {
	if !pipelineMutationSourcesEnabled(ctx) {
		return ctx
	}
	current := mutationScopeOf(ctx)
	if current == nil || !clause.syntax.Valid() || clause.syntax.Identity() != current.plan.identity {
		return ctx
	}
	from, to := clause.syntax.Span()
	if reads := mutationReadsOf(ctx); reads != nil && reads.plan == current.plan {
		if clause.kind == pipelineClauseCallSubquery || clause.kind == pipelineClauseForeach {
			reads.run.enter(from) // The clauses in it tell how far they come.
		} else {
			reads.run.enter(to)
		}
	}
	scope := current.plan.scope(mutationScopeKey{from: from, to: to, outer: current.outer}, current.nested)
	return withDerivedMutationReadScope(ctx, scope)
}

var (
	mutationReadOfAProcedure  = &storage.MutationReadScope{}
	mutationReadOfTheCatalog  = &storage.MutationReadScope{After: true}
	mutationCatalogProcedures = map[string]struct{}{"db.labels": {}, "db.relationshiptypes": {}, "db.propertykeys": {}}
)

// withProcedureReadScope is ctx for what a procedure reads by itself. The text does
// not tell what that is. One that describes the schema depends on no node.
func withProcedureReadScope(ctx context.Context, procedure string) context.Context {
	if scope := storage.MutationReadScopeOf(ctx); scope == nil || scope.After {
		return ctx
	}
	procedure = strings.ToLower(procedure)
	if _, catalog := mutationCatalogProcedures[procedure]; (catalog || strings.HasPrefix(procedure, "db.schema.")) && !withoutCatalog.on() {
		return storage.WithMutationReadScope(ctx, mutationReadOfTheCatalog)
	}
	return storage.WithMutationReadScope(ctx, mutationReadOfAProcedure)
}

// lookedUp runs find, which reads nodes only to look for those it returns: what else
// it was handed was turned away.
func lookedUp[T any](ctx context.Context, store storage.Engine, find func(ctx context.Context) (T, error), nodes func(found T, visit func(node *storage.Node))) (T, error) {
	recorder, ok := store.(storage.MutationSourceRecorder)
	scope := storage.MutationReadScopeOf(ctx)
	if !ok || scope == nil || scope.After || !pipelineMutationSourcesEnabled(ctx) || withoutLookup.on() {
		return find(ctx)
	}
	lookup := &storage.MutationReadScope{Names: scope.Names, Of: scope.Of, Candidates: true}
	held, scopeErr := mutationScopeViewOf(scope)
	if scopeErr != nil {
		var zero T
		return zero, scopeErr
	}
	if held.mutationScope != nil && held.name == "" {
		lookup, scopeErr = held.derive(held.plan.scope(mutationScopeKey{from: held.from, to: held.to, outer: held.outer, lookup: true}, held.nested))
		if scopeErr != nil {
			var zero T
			return zero, scopeErr
		}
	}
	found, err := find(storage.WithMutationReadScope(ctx, lookup))
	if err != nil {
		return found, err
	}
	known := true
	nodes(found, func(node *storage.Node) {
		if storage.MutationReadOf(node, nil) != nil {
			recorder.TakeMutationCandidate(node, nil, scope)
		} else {
			known = known && imageIsOwn(node, nil)
		}
	})
	if known {
		recorder.DropMutationCandidates(lookup)
	}
	return found, nil
}

func eachNode(nodes []*storage.Node, visit func(node *storage.Node)) {
	for _, node := range nodes {
		if node != nil {
			visit(node)
		}
	}
}

// withTailReadScope is ctx for the clauses after a leading CALL … YIELD or UNWIND,
// when they run as a text of their own: they are the statement's.
func withTailReadScope(ctx context.Context) context.Context {
	if scope := mutationScopeOf(ctx); scope != nil {
		return storage.WithMutationReadScope(ctx, scope.outer)
	}
	return ctx
}

// valuesLookedThrough counts them for a test: they have to grow with the rows of a
// statement, and not with their square.
var valuesLookedThrough atomic.Pointer[atomic.Int64]

func countLookedThrough(values int64) {
	if looked := valuesLookedThrough.Load(); looked != nil {
		looked.Add(values)
	}
}

// eachHeldImage visits the images that a value of a row is or holds.
func eachHeldImage(value interface{}, visit func(node *storage.Node, edge *storage.Edge)) {
	switch held := value.(type) {
	case nil:
		return
	case *storage.Node:
		visit(held, nil)
		return
	case *storage.Edge:
		visit(nil, held)
		return
	}
	if valuesLookedThrough.Load() != nil {
		items, _ := value.([]interface{})
		countLookedThrough(1 + int64(len(items)))
	}
	if items, is := value.([]interface{}); is {
		for _, item := range items {
			switch item.(type) {
			case nil, string, bool, int64, int, float64:
			default:
				eachHeldImage(item, visit)
			}
		}
	} else if path, is := pipelineRowPathValue(value); is {
		for _, node := range path.Nodes {
			visit(node, nil)
		}
		for _, edge := range path.Relationships {
			visit(nil, edge)
		}
	} else if entries, is := value.(map[string]interface{}); is {
		for _, entry := range entries {
			eachHeldImage(entry, visit)
		}
	} else if pipelineListElementMayHoldEntity(value) {
		list, _ := valueconvert.ReadList(value)
		for index := 0; index < list.Len(); index++ {
			eachHeldImage(list.At(index), visit)
		}
	}
}

// entityOf is the node or the relationship that a value is.
func entityOf(value interface{}) (node *storage.Node, edge *storage.Edge) {
	node, _ = value.(*storage.Node)
	edge, _ = value.(*storage.Edge)
	return node, edge
}

// imageIsOwn reports whether an image is no peer's to change: the transaction holds
// or made its entity, or the entity is stored nowhere.
func imageIsOwn(node *storage.Node, edge *storage.Edge) bool {
	if node != nil {
		return node.IsVirtual() || node.IsWriteOwnedReadOrigin()
	}
	return edge == nil || edge.IsVirtual() || edge.IsWriteOwnedReadOrigin()
}

// matchedRowScope is what a MATCH with the pattern of plan does with a row that it
// hands on, and end what after the last one. It binds what the row holds to the
// names it is held under; what the clause was handed and no row holds, it turned
// away. That is so when every element that a row needs has a name there, and when
// nothing but the pattern reads the graph (mutationReadPlan.matches). Otherwise only
// a node that is no match of its pattern was turned away for sure (rejectCandidate).
func (e *StorageExecutor) matchedRowScope(ctx context.Context, plan *patternRowPlan) (bind func(row pipelineRow), end func()) {
	store := e.getStorage(ctx)
	recorder, ok := store.(storage.MutationSourceRecorder)
	scope := mutationScopeOf(ctx)
	if !ok || scope == nil || !pipelineMutationSourcesEnabled(ctx) || withoutRows.on() {
		images := statementImagesOf(ctx)
		return func(row pipelineRow) {
			for name, value := range row {
				switch value.(type) {
				case *storage.Node, *storage.Edge:
					row[name] = holdValue(ctx, store, value)
				default:
					images.lookThrough(name, nil, value, func() bool { holdValue(ctx, store, value); return true })
				}
			}
		}, func() {}
	}
	images, by := statementImagesOf(ctx), &imageHolder{}
	handed := storage.MutationReadScopeOf(ctx)
	anonymous := 0
	for _, element := range plan.admissions {
		if element == "" {
			anonymous++
		}
	}
	// Nothing is said of the candidates when a row lacks an element of the pattern,
	// or holds an image that its hand-out is not known of: it could be one of them.
	named := plan.err == nil && anonymous == len(plan.hidden)
	end = func() {
		if handed.Candidates && (named || handed.Weighs || dropsAll.on()) {
			recorder.DropMutationCandidates(handed)
		}
	}
	names := make(map[string]*storage.MutationReadScope, 4)
	// The body of a subquery hands on what its row held before, too. That is for the
	// statement around it to bind, which can read more of it.
	var reader *storage.MutationReadScope
	if scope.outer != nil {
		reader = handed
	}
	return func(row pipelineRow) {
		for _, elements := range [2][]string{plan.admissions, plan.hidden} {
			for _, element := range elements {
				if _, held := row[element]; !held && element != "" {
					named = false
				}
			}
		}
		if dropsFirst.on() {
			end()
		}
		for name, value := range row {
			switch value.(type) {
			case nil, string, bool, int64, int, float64:
				continue
			}
			through := names[name]
			if through == nil {
				var err error
				through, err = deriveMutationReadScope(handed, scope.nameScope(name))
				if err != nil {
					recordExpressionFailure(ctx, err)
					return
				}
				names[name] = through
			}
			node, edge := entityOf(value)
			if node == nil && edge == nil {
				known := images.lookThrough(name, through, value, func() bool {
					known := true
					eachHeldImage(value, func(node *storage.Node, edge *storage.Edge) {
						images.holdNode(node, by, false)
						images.holdEdge(edge, by, false)
						if storage.MutationReadOf(node, edge) == nil {
							known = known && imageIsOwn(node, edge)
							return
						}
						recorder.BindMutationRead(node, edge, through, reader)
					})
					return known
				})
				named = named && known
				continue
			}
			// The row gets the image that the statement holds already.
			read := storage.MutationReadOf(node, edge)
			var kept interface{}
			var again bool
			if node != nil {
				kept, again = images.holdNode(node, by, true)
			} else {
				kept, again = images.holdEdge(edge, by, true)
			}
			if read == nil {
				named = named && imageIsOwn(node, edge)
			}
			if kept == value {
				if read != nil {
					recorder.BindMutationRead(node, edge, through, reader)
				}
				continue
			}
			row[name] = kept
			if held := storage.MutationReadOf(entityOf(kept)); read != nil && held != nil {
				recorder.JoinMutationRead(node, edge, held, through, again)
			} else if read != nil {
				recorder.BindMutationRead(node, edge, through, reader)
			}
		}
		end()
		recordMutationDerivedBindings(ctx, store, row)
	}, end
}

// A mutationFilter follows the rows through a clause that turns some away: a WITH
// with WHERE, SKIP or LIMIT, or a FILTER. What goes in under one of names and does
// not come out was turned away.
type mutationFilter struct {
	recorder storage.MutationSourceRecorder
	images   *statementImages
	names    map[string]struct{}
	went     []*storage.MutationRead
	// unknown: a row that came out holds an image that its hand-out is not known of.
	unknown bool
}

// mutationFilterFor is that of clause, or nil. own are the names that the clauses
// before it have matched at the same level. One that the clause does not hand on
// says nothing about its row.
func (e *StorageExecutor) mutationFilterFor(ctx context.Context, clause pipelineClause, own map[string]string) *mutationFilter {
	recorder, ok := e.getStorage(ctx).(storage.MutationSourceRecorder)
	if !ok || len(own) == 0 || !pipelineMutationSourcesEnabled(ctx) || withoutFilter.on() {
		return nil
	}
	names := make(map[string]struct{}, len(own))
	switch clause.kind {
	case pipelineClauseFilter:
		for name := range own {
			names[name] = struct{}{}
		}
	case pipelineClauseWith:
		filters := false
		for _, keyword := range [...]string{"WHERE", "SKIP", "LIMIT"} {
			filters = filters || topLevelKeywordIndex(ctx, clause.text, keyword) >= 0
		}
		if !filters || pipelineClauseAggregates(ctx, clause) {
			return nil
		}
		for name, handedOn := range carriedNames(ctx, clause, own) {
			if handedOn != "" {
				names[name] = struct{}{}
			}
		}
	}
	if len(names) == 0 {
		return nil
	}
	return &mutationFilter{recorder: recorder, images: statementImagesOf(ctx), names: names}
}

// carriedNames are the names of own and what a WITH hands each on as, or empty.
func carriedNames(ctx context.Context, clause pipelineClause, own map[string]string) map[string]string {
	carried := make(map[string]string, len(own))
	projection := projectionPlanFromSyntax(clause.syntax)
	if !projection.valid || projection.distinct {
		return carried
	}
	for name := range own {
		if projection.star {
			carried[name] = name
		}
	}
	for _, item := range projection.projections {
		if source := simpleSemanticIdentifier(item.expr); source != "" {
			if _, mine := own[source]; mine && carried[source] == "" {
				carried[source] = item.alias
			}
		}
	}
	return carried
}

// ownNames are own with the names that a MATCH gives anew.
func ownNames(ctx context.Context, e *StorageExecutor, own map[string]string, scope map[string]struct{}, clause, keyword string) map[string]string {
	if !pipelineMutationSourcesEnabled(ctx) {
		return own
	}
	given := make(map[string]struct{})
	addPipelinePatternBindings(ctx, e, given, clause, keyword)
	for name := range given {
		if _, known := scope[name]; !known {
			if own == nil {
				own = make(map[string]string)
			}
			own[name] = name
		}
	}
	return own
}

func (filter *mutationFilter) in(row pipelineRow) {
	for name := range filter.names {
		eachHeldImage(row[name], func(node *storage.Node, edge *storage.Edge) {
			if read := storage.MutationReadOf(node, edge); read != nil {
				filter.went = append(filter.went, read)
			}
		})
	}
}

func (filter *mutationFilter) out(row pipelineRow) {
	for name, value := range row {
		// What was kept once stays.
		known := filter.images.lookThrough(name, mutationReadKept, value, func() bool {
			known := true
			eachHeldImage(value, func(node *storage.Node, edge *storage.Edge) {
				if read := storage.MutationReadOf(node, edge); read != nil {
					filter.recorder.KeepMutationRead(read)
				} else {
					known = known && imageIsOwn(node, edge)
				}
			})
			return known
		})
		filter.unknown = filter.unknown || !known
	}
}

// mutationReadKept is the use of a value that a filter looks through.
var mutationReadKept = &storage.MutationReadScope{}

func (filter *mutationFilter) end() {
	for _, read := range filter.went {
		if !filter.unknown {
			filter.recorder.DropMutationRead(read)
		}
	}
	filter.went = nil
}

// follow is a source, or rows, with step for each row and end after the last one.
func (filter *mutationFilter) follow(source pipelineRowSource, rows []pipelineRow, step func(row pipelineRow), end func()) pipelineRowSource {
	if source == nil {
		for _, row := range rows {
			step(row)
		}
		end()
		return nil
	}
	return func(yield func(pipelineRow) bool) bool {
		defer end()
		return source(func(row pipelineRow) bool {
			step(row)
			return yield(row)
		})
	}
}

// nameScope is what is read through a name of a row. That of an anonymous element
// (patternRowPlan.hidden) no text can read, but its clause has.
func (scope *mutationScope) nameScope(name string) *storage.MutationReadScope {
	if strings.HasPrefix(name, scope.plan.elements) {
		return scope.plan.scope(mutationScopeKey{from: scope.from, to: scope.to, name: name, outer: scope.outer}, scope.nested)
	}
	return scope.plan.scope(mutationScopeKey{name: name, outer: scope.outer}, scope.nested)
}

// rejectCandidate tells whether a node is a match of a pattern, for a subquery that
// answers an expression.
func (e *StorageExecutor) rejectCandidate(ctx context.Context, node *storage.Node, matches bool) bool {
	if scope := storage.MutationReadScopeOf(ctx); scope != nil && scope.Weighs && scope.Candidates && storage.MutationReadOf(node, nil) != nil {
		if recorder, ok := e.getStorage(ctx).(storage.MutationSourceRecorder); ok {
			recorder.RejectMutationCandidate(node, nil, !matches)
		}
	}
	return matches
}

// settleLockedTarget tells that the entity row holds under variable is locked and
// read again for the clause that now writes it: what the clause reads through that
// name, and what the conditions read that guards has checked again. Everything
// else that was read of it, before or under another name, is compared now. After a
// wait the conditions are not checked again, and the clause writes for the row that
// they chose; they are compared when an earlier clause has written for it, too.
func settleLockedTarget(ctx context.Context, store storage.Engine, row pipelineRow, target setTargetLock, guards []pipelineWriteGuardPart) error {
	variable := target.variable
	recorder, ok := store.(storage.MutationSourceRecorder)
	writer := mutationReadsOf(ctx)
	if !ok || writer == nil || withoutLock.on() {
		return nil
	}
	var node storage.NodeID
	var edge storage.EdgeID
	switch entity := row[variable].(type) {
	case *storage.Node:
		node = entity.ID
	case *storage.Edge:
		edge = entity.ID
	default:
		return nil
	}
	var failure error
	var session mutationNamesSession
	defer session.close()
	err := recorder.SettleMutationRead(ctx, node, edge, func(handed []*storage.MutationReadScope, held bool) storage.MutationReadSplit {
		defer func() {
			if failure == nil {
				failure = mutationProjectionFailure(handed)
			}
		}()
		return splitScopes(handed, func(scope mutationScopeView) (*storage.MutationReadNames, bool) {
			if scope.plan != writer.plan {
				return nil, false
			}
			names, _ := scope.names(func(read mutationRead) bool {
				through := read.through()
				own := slices.Contains(target.targets, through) && len(scope.plan.bound[through]) <= 1
				if writer.readsAfterLock(read.at, own, held) {
					return false
				}
				return !slices.ContainsFunc(guards, func(part pipelineWriteGuardPart) bool {
					return (target.staleBefore || !part.written) && read.at >= part.from && read.at < part.to && part.boundName(through) == variable
				})
			})
			return names, true
		}, &session)
	})
	if err != nil {
		return err
	}
	return failure
}

// splitScopes decides all that was read for handed, or what decided makes of it.
func splitScopes(handed []*storage.MutationReadScope, decided func(scope mutationScopeView) (*storage.MutationReadNames, bool), sessions ...*mutationNamesSession) (split storage.MutationReadSplit) {
	split.Decided = mutationPresence
	owner := mutationProjectionOwner(handed)
	for _, known := range handed {
		names := known.Names
		if scope, err := mutationScopeViewOf(known); err == nil && scope.mutationScope != nil && scope.plan != nil {
			if scope.projection != nil && len(sessions) != 0 {
				scope.work = sessions[0].forOwner(scope.projection.owner)
			}
			if less, told := decided(scope); told {
				names = less
			}
		}
		if owner != nil {
			allocation := mutationNamesAllocation{owner: owner}
			if len(sessions) != 0 {
				allocation.work = sessions[0].forOwner(owner)
			}
			split.Decided = allocation.union(split.Decided, names)
		} else {
			split.Decided = split.Decided.Union(names)
		}
	}
	return split
}

// settleFound tells that a MERGE creates nothing because it found these: they had
// to be there when it ran. What the statement reads of them after the pattern
// counts until the commit.
func settleFound(ctx context.Context, store storage.Engine, nodes []*storage.Node, edges []*storage.Edge) error {
	recorder, ok := store.(storage.MutationSourceRecorder)
	writer := mutationReadsOf(ctx)
	if !ok || writer == nil || withoutFound.on() {
		return nil
	}
	// merges reports whether a scope is of the MERGE itself, or of a name it gives.
	merges := func(scope mutationScopeView) bool {
		if scope.mutationScope == nil || scope.plan == nil || scope.plan != writer.plan {
			return false
		}
		if scope.name == "" || scope.to != 0 {
			return scope.from <= writer.decided && scope.to >= writer.decided
		}
		return !slices.ContainsFunc(scope.plan.bound[scope.name], func(at int) bool { return at < writer.start || at >= writer.decided })
	}
	var failure error
	var session mutationNamesSession
	defer session.close()
	split := func(handed []*storage.MutationReadScope, _ bool) storage.MutationReadSplit {
		defer func() {
			if err := mutationProjectionFailure(handed); err != nil {
				failure = err
			}
		}()
		result := splitScopes(handed, func(scope mutationScopeView) (*storage.MutationReadNames, bool) {
			if !merges(scope) {
				return mutationPresence, true
			}
			names, _ := scope.names(func(read mutationRead) bool { return read.at < writer.decided })
			return names, true
		}, &session)
		for _, known := range handed {
			if scope, err := mutationScopeViewOf(known); err == nil && merges(scope) {
				if scope.projection != nil {
					scope.work = session.forOwner(scope.projection.owner)
				}
				if _, any := scope.names(func(read mutationRead) bool { return read.at >= writer.decided }); !any {
					continue
				}
				var err error
				known, err = scope.derive(scope.plan.scope(mutationScopeKey{from: scope.from, to: scope.to, name: scope.name, since: max(scope.since, writer.decided), outer: scope.outer}, scope.nested))
				if err != nil {
					failure = err
					continue
				}
			}
			if !slices.Contains(result.Later, known) {
				if owner := mutationProjectionOwner(handed); owner != nil {
					allocation := mutationNamesAllocation{owner: owner, work: session.forOwner(owner)}
					var err error
					result.Later, err = allocation.appendLater(result.Later, known, len(handed))
					if err != nil {
						failure = err
						return result
					}
				} else {
					result.Later = append(result.Later, known)
				}
			}
		}
		return result
	}
	for _, node := range nodes {
		if err := recorder.SettleMutationRead(ctx, node.ID, "", split); err != nil {
			return err
		}
		session.close()
		if failure != nil {
			return failure
		}
	}
	for _, edge := range edges {
		if err := recorder.SettleMutationRead(ctx, "", edge.ID, split); err != nil {
			return err
		}
		session.close()
		if failure != nil {
			return failure
		}
	}
	return nil
}
