package cypher

import (
	"context"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/auth"
	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// mutationDerivedRun records derived scalar producers and actual writing uses
// in one canonical pipeline invocation. It does not replace native source
// guards or certify ordinary MATCH membership. Cross-effect binding transfer
// and pending native demand resolution extend this owner, not the row ABI.
type mutationDerivedRun struct {
	sites         *mutationSiteOwner
	executor      *StorageExecutor
	program       *boundStatementProgram
	clauses       []pipelineClause
	wrapper       *transactionStorageWrapper
	memory        memoryRetention
	uses          *mutationReadUseOwner
	prefix        *mutationDerivedPrefix
	facts         []*mutationDerivedFact
	bindings      []*mutationDerivedBinding
	counts        []*mutationDerivedCountRead
	scalars       []*mutationDerivedScalar
	predicates    []*mutationDerivedPredicate
	recorded      *pipelineRecordedSources
	next          *mutationDerivedRun
	pending       *storage.MutationPendingSession
	pendingMemory mutationDomainMemory
	domainMemory  mutationDomainMemory
	domains       []*mutationDerivedDomain
	finishContext context.Context // set by a successful invocation, consumed at outer native End
}

type mutationDerivedPrefix struct {
	phase      *storage.MutationReadPhase
	properties []string
	clauses    []pipelineClause
	input      []pipelineRow
	scope      map[string]struct{}
	end        int
}

type mutationDerivedFact struct {
	prefix  *mutationDerivedPrefix
	binding statementBindingID
	alias   string
	value   any
	used    bool
}

func (e *StorageExecutor) beginMutationDerivedRun(ctx context.Context, clauses []pipelineClause) (*mutationDerivedRun, error) {
	if !pipelineMutationSourcesEnabled(ctx) {
		return nil, nil
	}
	program, _ := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram)
	if program == nil {
		return nil, nil
	}
	needed := false
	for index, clause := range clauses {
		if clause.kind == pipelineClauseSet && mutationDerivedCountProjection(clause) {
			needed = true
		}
		if clause.kind != pipelineClauseWith {
			continue
		}
		if plan := program.projections[clause.syntax.ID()]; plan != nil && (plan.hasAggregate || mutationDerivedCountProjection(clause) || mutationDerivedPropertyClause(clause)) {
			for _, later := range clauses[index+1:] {
				switch later.kind {
				case pipelineClauseSet, pipelineClauseCreate, pipelineClauseMerge:
					needed = true
				}
			}
		}
	}
	if !needed {
		return nil, nil
	}
	wrapper, ok := nativeTransactionView(e.getStorage(ctx))
	if !ok || wrapper.tx == nil {
		return nil, nil
	}
	memory := memoryRetention{scope: memoryScopeFromContext(ctx)}
	if err := memory.grow(int64(unsafe.Sizeof(mutationDerivedRun{})) + int64(unsafe.Sizeof(mutationReadUseOwner{})) + 3*valueSlotBytes); err != nil {
		memory.close()
		return nil, err
	}
	domainCount := 0
	for _, clause := range clauses {
		if clause.kind == pipelineClauseMatch || clause.kind == pipelineClauseOptionalMatch {
			domainCount++
		}
	}
	if err := memory.grow(int64(domainCount) * int64(unsafe.Sizeof((*mutationDerivedDomain)(nil)))); err != nil {
		memory.close()
		return nil, err
	}
	run := &mutationDerivedRun{executor: e, program: program, clauses: clauses, wrapper: wrapper, memory: memory, domains: make([]*mutationDerivedDomain, 0, domainCount)}
	run.domainMemory.memory.scope = memory.scope
	run.uses = &mutationReadUseOwner{program: program, receive: run.consume}
	run.uses.programMemory.memory.scope = memory.scope
	run.recorded, _ = ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	run.next, run.recorded.derived = run.recorded.derived, run
	return run, nil
}

// clauseContext installs only the observed frame. The parent context is the
// invocation's stable program context, not the preceding clause's frame.
func (run *mutationDerivedRun) clauseContext(ctx context.Context, clause pipelineClause, following ...pipelineClause) (context.Context, error) {
	// context.WithValue owns three interfaces (parent/key/value), and its
	// interface value owns the immutable frame. Source text is borrowed from
	// the admitted clause/program retained for this invocation.
	bytes := 3*valueSlotBytes + int64(unsafe.Sizeof(mutationReadUseFrame{}))
	if err := run.memory.grow(bytes); err != nil {
		return ctx, err
	}
	return run.uses.invocation(ctx, clause, following...)
}

// clauseFrames gives every clause that an invocation runs its own frame, nil when
// nothing asks for one. The body of a FOREACH or a CALL is a part of the statement's
// program: one without derived reads of its own has no run, and its clauses still
// evaluate under the run of the clause around it, each at its own place and with its
// own reads.
type clauseFrames func(ctx context.Context, clause pipelineClause, following ...pipelineClause) (context.Context, error)

// clauseFramesFor returns the frames of run, or those of the run around ctx. A frame
// of a body's clause ends with the clause, so the outer run retains and pays nothing.
func clauseFramesFor(ctx context.Context, run *mutationDerivedRun) clauseFrames {
	if run != nil {
		return run.clauseContext
	}
	if around, observed := mutationReadUseFrameOf(ctx); observed {
		return around.owner.invocation
	}
	return nil
}

func (run *mutationDerivedRun) consume(ctx context.Context, use mutationReadUse, value any) error {
	// Admission/WHERE use alone is not a write consumption. An actual value
	// read by a writing clause is; native direct guards remain independent.
	writing := false
	var projection *returnProjectionPlan
	var sourceName string
	clauseStart, clauseEnd := -1, -1
	for _, site := range run.program.uses {
		if site.binding == use.binding && site.start == use.start && site.end == use.end {
			clauseStart, clauseEnd, sourceName = site.clauseStart, site.clauseEnd, site.name
			break
		}
	}
	// The frame names the clause that runs, which can be one of a body.
	frame, _ := mutationReadUseFrameOf(ctx)
	if clause, runs := frame.clauseAt(clauseStart, clauseEnd); runs {
		switch clause.kind {
		case pipelineClauseSet, pipelineClauseCreate, pipelineClauseMerge:
			writing = true
		case pipelineClauseWith:
			projection = run.program.projections[clause.syntax.ID()]
		}
	}
	// A compiled direct projection transfers the binding, not its value's
	// identity. Only this actually evaluated source use can create the alias.
	// Arbitrary arithmetic and row/entity-shaped inputs are not promoted.
	if projection != nil {
		for _, item := range projection.projections {
			if !item.direct || item.variable != sourceName || item.expressionStart < 0 {
				continue
			}
			start := clauseStart + item.expressionStart
			if use.start < start || use.end > start+len(item.expr) {
				continue
			}
			var output statementBindingID
			for _, binding := range run.program.bindings {
				if binding.name == item.alias && binding.start == item.definitionStart && binding.end == item.definitionEnd {
					output = binding.id
					break
				}
			}
			if output == 0 || output == use.binding {
				continue
			}
			if err := run.transferBindingOrigin(ctx, use.binding, output, value); err != nil {
				return err
			}
			if err := run.transferScalarOrigin(use.binding, output); err != nil {
				return err
			}
			before := len(run.facts)
			for _, fact := range run.facts[:before] {
				if fact.binding != use.binding {
					continue
				}
				known := false
				for _, existing := range run.facts {
					if existing.prefix == fact.prefix && existing.binding == output && existing.alias == fact.alias {
						known = true
						break
					}
				}
				if known {
					continue
				}
				if err := run.memory.grow(int64(unsafe.Sizeof(mutationDerivedFact{})) + valueSlotBytes); err != nil {
					return err
				}
				run.facts = append(run.facts, &mutationDerivedFact{prefix: fact.prefix, binding: output, alias: fact.alias, value: fact.value})
			}
		}
	}
	if writing {
		node, edge := entityOf(value)
		for _, origin := range run.bindings {
			if origin.binding == use.binding && run.bindingImageMatches(ctx, origin, node, edge) {
				if err := run.activatePending(ctx, origin.pending, use.start, use.end); err != nil {
					return err
				}
			}
		}
		for _, scalar := range run.scalars {
			if scalar.binding == use.binding {
				if err := run.activateScalarPending(ctx, scalar); err != nil {
					return err
				}
			}
		}
		for _, fact := range run.facts {
			if fact.binding == use.binding {
				fact.used = true
			}
		}
	}
	return ctx.Err()
}

// mutationDerivedCountProjection admits an actual retained COUNT/EXISTS
// expression. It does not infer a source from expression text or a result value.
func mutationDerivedCountProjection(clause pipelineClause) bool {
	found := false
	clause.syntax.Walk(func(node cypherantlr.SyntaxNode) func() {
		if node.Rule() == cypherantlr.CypherParserRULE_countSubquery || node.Rule() == cypherantlr.CypherParserRULE_subqueryExist {
			found = true
		}
		return nil
	})
	return found
}

// start captures the original OWN phase before the canonical MATCH source can
// run. A complete read prefix ends at a scalar global aggregation. Unknown
// effects retain their independent existing native guards; none are replayed.
func (run *mutationDerivedRun) start(ctx context.Context, index int, rows []pipelineRow, scope map[string]struct{}, source pipelineRowSource) error {
	if run.prefix != nil || source != nil {
		return nil
	}
	scalar := run.clauses[index].kind == pipelineClauseWith && len(rows) == 1 && mutationDerivedCountProjection(run.clauses[index])
	if run.clauses[index].kind != pipelineClauseMatch && !scalar {
		return nil
	}
	end := index
	for ; end < len(run.clauses); end++ {
		clause := run.clauses[end]
		switch clause.kind {
		case pipelineClauseMatch, pipelineClauseOptionalMatch, pipelineClauseWith, pipelineClauseFilter:
		default:
			return nil
		}
		stable := mutationDerivedReadSafe(ctx, clause.syntax)
		if !stable {
			return nil
		}
		if scalar {
			break
		}
		if plan := run.program.projections[clause.syntax.ID()]; plan != nil && plan.hasAggregate {
			if plan.star || !pipelineProjectionHasOnlyAggregates(plan.projections) {
				return nil
			}
			break
		}
	}
	if end == len(run.clauses) {
		return nil
	}
	// Only actual external inputs are retained. Newly declared MATCH bindings
	// come from the comparison's canonical source, never copied pinned images.
	first, _ := run.clauses[index].syntax.Span()
	_, last := run.clauses[end].syntax.Span()
	needed := func(name string) bool {
		for _, use := range run.program.uses {
			if use.name == name && use.start >= first && use.end <= last {
				return true
			}
		}
		return false
	}
	for _, row := range rows {
		for name, value := range row {
			if !needed(name) {
				continue
			}
			if !mutationReadLiteral(value) && run.inputOrigin(ctx, name, value, first, last) == nil {
				return nil
			}
		}
	}
	bytes := int64(unsafe.Sizeof(mutationDerivedPrefix{})) + int64(end-index+1)*int64(unsafe.Sizeof(pipelineClause{})) + int64(len(rows))*valueSlotBytes + mapHeaderBytes + int64(len(scope))*(stringHeaderBytes+mapEntryBytes)
	for _, row := range rows {
		bytes += mapHeaderBytes
		for name, value := range row {
			if needed(name) {
				bytes += mapEntryBytes + stringHeaderBytes + valueSlotBytes + int64(len(name))
				if run.inputOrigin(ctx, name, value, first, last) == nil {
					bytes += estimateValueBytes(value)
				}
			}
		}
	}
	if err := run.memory.grow(bytes); err != nil {
		return err
	}
	prefix := &mutationDerivedPrefix{clauses: append([]pipelineClause(nil), run.clauses[index:end+1]...), scope: make(map[string]struct{}, len(scope)), input: make([]pipelineRow, len(rows)), end: end}
	for name := range scope {
		prefix.scope[name] = struct{}{}
	}
	for index, row := range rows {
		input := make(pipelineRow)
		for name, value := range row {
			if needed(name) {
				if origin := run.inputOrigin(ctx, name, value, first, last); origin != nil {
					input[name] = origin
				} else {
					input[name] = value
				}
			}
		}
		prefix.input[index] = input
	}
	phase, properties, err := run.capturePhase(ctx, run.clauses[index], first, last)
	if err != nil {
		return err
	}
	prefix.phase, prefix.properties = phase, properties
	run.prefix = prefix
	return nil
}

func (run *mutationDerivedRun) capturePhase(ctx context.Context, clause pipelineClause, first, last int) (*storage.MutationReadPhase, []string, error) {
	// The canonical demand plan owns property semantics. Select only reads
	// inside this prefix; whole-value and access-policy reads need full bodies.
	readPlan := mutationReadPlanFor(clause.syntax)
	full := run.executor.fineGrainedGraph != nil || auth.FineGrainedRequestFromContext(ctx) != nil || readPlan == nil
	count := 0
	if readPlan != nil {
		for _, read := range readPlan.reads {
			if read.at < first || read.at >= last {
				continue
			}
			if read.kind == mutationReadWhole {
				full = true
			}
			if read.kind == mutationReadProperty {
				count++
			}
		}
	}
	properties := []string{}
	propertyBytes := int64(count) * stringHeaderBytes
	if !full {
		if err := run.memory.grow(propertyBytes); err != nil {
			return nil, nil, err
		}
		properties = make([]string, 0, count)
		for _, read := range readPlan.reads {
			if read.at >= first && read.at < last && read.kind == mutationReadProperty {
				properties = append(properties, read.name)
			}
		}
	} else {
		properties = nil
	}
	phase, err := run.wrapper.tx.CaptureMutationReadPhase(ctx, properties, properties, run.memory.grow, run.memory.give)
	return phase, properties, err
}

func (run *mutationDerivedRun) produced(ctx context.Context, index int, rows []pipelineRow) error {
	prefix := run.prefix
	if prefix == nil || prefix.end != index {
		return nil
	}
	run.prefix = nil
	if len(rows) != 1 {
		prefix.phase.Close()
		return nil
	}
	before := len(run.facts)
	defer func() {
		if len(run.facts) == before {
			prefix.phase.Close()
		}
	}()
	plan := run.program.projections[run.clauses[index].syntax.ID()]
	for _, projection := range plan.projections {
		value := rows[0][projection.alias]
		if !mutationDerivedScalarValue(value) {
			continue
		}
		var binding statementBindingID
		for _, declared := range run.program.bindings {
			if declared.name == projection.alias && declared.start == projection.definitionStart && declared.end == projection.definitionEnd {
				binding = declared.id
				break
			}
		}
		if binding == 0 {
			continue
		}
		if err := run.memory.grow(int64(unsafe.Sizeof(mutationDerivedFact{})) + valueSlotBytes); err != nil {
			prefix.phase.Close()
			return err
		}
		run.facts = append(run.facts, &mutationDerivedFact{prefix: prefix, binding: binding, alias: projection.alias, value: value})
	}
	return ctx.Err()
}

func (run *mutationDerivedRun) finish(ctx context.Context, succeeded bool) error {
	if !succeeded {
		return nil
	}
	if err := run.completeDomains(ctx); err != nil {
		return err
	}
	active := len(run.counts) != 0 || len(run.predicates) != 0 || len(run.domains) != 0
	for _, fact := range run.facts {
		active = active || fact.used
	}
	if !active {
		return nil
	}
	advanced, err := run.wrapper.MutationReadOwner().MutationReadCutAdvanced(ctx)
	if err != nil {
		return err
	}
	if !advanced {
		if err := run.activateRemainingPending(ctx); err != nil {
			return err
		}
		for _, domain := range run.domains {
			if domain.prefix == nil {
				continue
			}
			kept, err := domain.source.KeepLegacyNoAdvance(ctx)
			if err != nil {
				return err
			}
			if !kept {
				advanced = true
				break
			}
		}
		if !advanced {
			return nil
		}
	}
	return run.wrapper.tx.WithMutationReadComparison(ctx, run.memory.grow, run.memory.give, func(comparison *storage.MutationReadComparison) error {
		for _, domain := range run.domains {
			if domain.prefix != nil && !domain.used() {
				if err := domain.restore(); err != nil {
					return err
				}
			}
		}
		for index, fact := range run.facts {
			if !fact.used {
				continue
			}
			already := false
			for _, prior := range run.facts[:index] {
				if prior.used && prior.prefix == fact.prefix {
					already = true
					break
				}
			}
			if already {
				continue
			}
			prefix := fact.prefix
			err := run.executor.withMutationReadComparisonPhase(ctx, comparison, prefix.phase, func(inner context.Context, read *StorageExecutor) error {
				// Canonical operators may annotate their input maps. Give each
				// evaluation its own map backing; immutable literal payloads
				// remain owned by this read prefix's statement lease.
				temporary := mapHeaderBytes + int64(len(prefix.scope))*(stringHeaderBytes+mapEntryBytes) + int64(len(prefix.input))*int64(unsafe.Sizeof(pipelineRow(nil)))
				for _, row := range prefix.input {
					temporary += mapHeaderBytes + int64(len(row))*(stringHeaderBytes+valueSlotBytes+mapEntryBytes)
				}
				if err := run.memory.grow(temporary); err != nil {
					return err
				}
				defer run.memory.give(temporary)
				scope := make(map[string]struct{}, len(prefix.scope))
				for name := range prefix.scope {
					scope[name] = struct{}{}
				}
				var bodies int64
				inputs := make([]pipelineRow, len(prefix.input))
				defer func() {
					for _, input := range inputs {
						clear(input)
					}
					clear(inputs)
					run.memory.give(bodies)
				}()
				for index, row := range prefix.input {
					copied := make(pipelineRow, len(row))
					for name, value := range row {
						value, body, err := run.inputValue(inner, read, value, prefix.properties)
						bodies += body
						if err != nil {
							return err
						}
						copied[name] = value
					}
					inputs[index] = copied
				}
				output := &pipelineRowOutput{}
				_, handled, err := read.runPipelineClauseRows(inner, inputs, scope, prefix.clauses, prefix.clauses, output, nil)
				if err != nil {
					return err
				}
				if !handled || len(output.rows) != 1 {
					return storage.ErrConflict
				}
				for _, selected := range run.facts {
					if !selected.used || selected.prefix != prefix {
						continue
					}
					actual := output.rows[0][selected.alias]
					if actual == nil && selected.value == nil {
						continue
					}
					if equal, numeric := cypherNumericEquality(actual, selected.value); numeric {
						if !equal {
							return storage.ErrConflict
						}
					} else if !cypherValueEquals(actual, selected.value) {
						return storage.ErrConflict
					}
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		for _, origin := range run.bindings {
			if origin.domain == nil || origin.domain.prefix == nil || !origin.domain.used() {
				continue
			}
			prefix := origin.domain.prefix
			first, _ := prefix.clauses[0].syntax.Span()
			_, last := prefix.clauses[len(prefix.clauses)-1].syntax.Span()
			for _, use := range origin.pending {
				if use.at < first || use.at >= last || use.direct || use.derived {
					continue
				}
				if err := comparison.ResolvePendingRead(ctx, use.handle, true); err != nil {
					return err
				}
				use.derived = true
			}
		}
		for _, predicate := range run.predicates {
			if err := predicate.compare(ctx, run, comparison); err != nil {
				return err
			}
			if err := run.resolvePendingInputs(ctx, comparison, predicate.input, predicate.first, predicate.last); err != nil {
				return err
			}
		}
		for _, count := range run.counts {
			if err := count.compare(ctx, run, comparison); err != nil {
				return err
			}
		}
		if err := run.activateRemainingPending(ctx); err != nil {
			return err
		}
		for _, domain := range run.domains {
			if domain.prefix == nil {
				continue
			}
			if err := comparison.ResolvePendingDomain(ctx, domain.source, true); err != nil {
				return err
			}
		}
		return nil
	})
}

func (run *mutationDerivedRun) close() {
	if run.recorded != nil {
		link := &run.recorded.derived
		for *link != nil {
			if *link == run {
				*link = run.next
				break
			}
			link = &(*link).next
		}
		run.recorded, run.next = nil, nil
	}
	if run.uses == nil {
		return
	}
	if run.prefix != nil {
		run.prefix.phase.Close()
		run.prefix = nil
	}
	for _, fact := range run.facts {
		fact.prefix.phase.Close()
		fact.prefix = nil
		fact.value = nil
	}
	run.facts = nil
	for _, count := range run.counts {
		count.close()
	}
	run.counts = nil
	for _, scalar := range run.scalars {
		scalar.phase.Close()
		scalar.input, scalar.properties = nil, nil
		scalar.expression = ""
	}
	for _, predicate := range run.predicates {
		predicate.phase.Close()
		predicate.input, predicate.properties = nil, nil
		predicate.expression = ""
	}
	run.scalars, run.predicates = nil, nil
	run.bindings = nil
	run.closeDomains()
	if run.sites != nil {
		run.sites.close()
		run.sites = nil
	}
	run.uses.close()
	run.uses = nil
	run.program, run.clauses, run.wrapper, run.executor = nil, nil, nil, nil
	run.finishContext = nil
	run.memory.close()
}
