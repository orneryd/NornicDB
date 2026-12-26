package cypher

// Pipeline executor for composite queries of the form
//
//	MATCH ... [WHERE ...]
//	CREATE ... (any number)
//	WITH ... (projection / pass-through)
//	UNWIND <list-expression> AS <var>
//	MATCH ...
//	CREATE ...
//	[RETURN ...]
//
// The existing executeMatchWithClause / executeMatchWithUnwind handlers assume
// the segment between MATCH and WITH is a single node pattern. That makes
// them corrupt any query where CREATE clauses live between MATCH and WITH
// (the classic "invalid property value" error where a generated property key
// swallows the rest of the query, e.g. key="{}UNWIND[{productID").
//
// This file walks the clauses in order and threads a binding context through
// each step so arbitrary compositions work. It reuses the existing primitives
// (executeMatchForContext, executeCreateWithRefs, executeInternal) rather
// than reparsing patterns from scratch.

import (
	"context"
	"github.com/orneryd/nornicdb/internal/contextslot"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

// pipelineClauseKind enumerates the clause types the pipeline executor
// understands. Anything else causes us to bail and return false so callers
// delegate to specialized executors. OPTIONAL MATCH is supported for bounded,
// single-hop clauses after a WITH horizon.
type pipelineClauseKind int

const (
	pipelineClauseMatch pipelineClauseKind = iota
	pipelineClauseOptionalMatch
	pipelineClauseCreate
	pipelineClauseMerge
	pipelineClauseDelete
	pipelineClauseSet
	pipelineClauseRemove
	pipelineClauseWith
	pipelineClauseUnwind
	pipelineClauseReturn
	pipelineClauseForeach
	pipelineClauseCallSubquery
	// pipelineClauseCall is a procedure call, CALL proc(args) YIELD … [WHERE …].
	pipelineClauseCall
	pipelineClauseLet
	pipelineClauseFilter
	// pipelineClauseLoadCSV is the grammar's LOAD CSV reading clause. The
	// pipeline has no reader for a remote resource, so the clause is never
	// executed here: the splitter declines a statement that contains one and
	// the clause's own owner runs it. Scope and effects still see its binding.
	pipelineClauseLoadCSV
	// pipelineClauseCommand is a catalog command that declares its own result
	// schema (SHOW …). Its executor runs it; the clause exists so the command
	// takes part in statement composition as the scope operator it is, and the
	// pipeline never executes one.
	pipelineClauseCommand
)

// pipelineClause is one segment of the pipeline. `text` includes the leading
// keyword (MATCH/CREATE/WITH/UNWIND/RETURN) and the clause body — exactly
// what you would pass to the clause implementation.
type pipelineClause struct {
	kind               pipelineClauseKind
	syntax             cypherantlr.SyntaxNode
	embeddingCandidate string
	text               string
	// optional marks OPTIONAL CALL (kinds pipelineClauseCall and
	// pipelineClauseCallSubquery; text is the CALL itself): an input row the
	// call produces no row for is kept, with null for the call's columns
	// (#907).
	optional bool
}

// composedPipelineClause returns a clause the executor composes itself rather
// than reading one from a statement: a CALL tail's WITH prefix, the WITH *
// window of a YIELD, or the binding a WITH EMBEDDING candidate projects. Its
// text is the clause; the grammar parses that text once so every canonical
// reader sees the items, aliases and modifiers the composed clause has, the
// same way it reads them from a retained clause.
func composedPipelineClause(ctx context.Context, kind pipelineClauseKind, text string) pipelineClause {
	clause := pipelineClause{kind: kind, text: text}
	if node, ok := canonicalQueryClause(ctx, text); ok {
		clause.syntax = node
	}
	return clause
}

// pipelineMatchPhysicalHint describes downstream row requirements that a
// MATCH operator may safely push into candidate collection or traversal. The
// logical pipeline remains N-ary; this is an operator property derived by
// walking every remaining clause, not a separate query-shape handler.
type pipelineMatchPhysicalHint struct {
	// Retain only the clauses after this MATCH. A later, proven mutation of
	// its binding may admit a peer-created target; opaque effects cannot.
	writeTail []pipelineClause
	// An outer-row equality can narrow relationship candidates while the
	// original residual predicate remains with the joined row.
	relationshipSeedWhere string
	orderExpr             string
	limit                 int
	earlyLimit            int
	// distinctPrimary means the terminal RETURN projects only the first
	// indexed order property. One accepted node per value group is sufficient.
	distinctPrimary bool
	// lookupPage is the page a chain of per-row node lookups fills: set on
	// the driving MATCH, whose source then produces its nodes in the page's
	// order and only as far as the window consumes them.
	lookupPage *pipelineLookupPage
	// A node-pattern template may prove the same property demand once for
	// every input row. Values in its inline property map vary by row, but the
	// names and read tail do not.
	projectionKnown bool
	projectionSafe  bool
	keysOnly        bool
	projection      []string
	// readTail holds the clauses after the MATCH when every one of them only
	// reads; nil otherwise. A label scan uses it to read only the properties
	// those clauses use (pipelineLabelScanProjection).
	readTail []pipelineClause
	// streamScan lets the MATCH hand its candidates on as the scan reads
	// them: the statement only reads and streams its result to the client,
	// and the MATCH runs once (#939).
	streamScan bool
	// oneRow is a MATCH of one input row: no later row asks for the same
	// candidates again.
	oneRow bool
	// first is such a MATCH that begins its statement or body.
	first bool
	// orderedFirstTail identifies a read tail whose first ORDER BY is
	// consumed by the bounded grouped first-value operator.
	orderedFirstTail bool
	// statistics is the ephemeral plan-statistics memo one MATCH invocation
	// reuses across its input rows: pipelineTraversalSource creates one per
	// iterator execution and the materialized pipelineApplySeededTraversalMatch
	// creates one per call, so it never outlives the invocation that reads it.
	// nil reads the counters for every estimate and reuses nothing.
	statistics *traversalSeedStatistics
}

// pipelineReadOnlyTail returns the clauses of remaining when every clause only
// reads and the last one is a RETURN, and nil otherwise. Clauses that don't
// end in RETURN may be one part of a larger statement whose later clauses can
// use any property. RETURN * and WITH * carry every variable on whole: a CALL
// subquery runs its outer MATCH as MATCH ... RETURN *.
func pipelineReadOnlyTail(remaining []pipelineClause) []pipelineClause {
	if len(remaining) == 0 || remaining[len(remaining)-1].kind != pipelineClauseReturn {
		return nil
	}
	tail := make([]pipelineClause, 0, len(remaining))
	for _, clause := range remaining {
		switch clause.kind {
		case pipelineClauseWith, pipelineClauseReturn:
			keyword := "RETURN"
			if clause.kind == pipelineClauseWith {
				keyword = "WITH"
			}
			body, _ := cutDistinct(pipelineClauseBody(clause.text, keyword))
			if strings.HasPrefix(strings.TrimSpace(body), "*") {
				return nil
			}
			tail = append(tail, clause)
		case pipelineClauseMatch, pipelineClauseOptionalMatch, pipelineClauseUnwind:
			tail = append(tail, clause)
		default:
			return nil
		}
	}
	return tail
}

// pipelineLabelScanProjection returns the properties a label scan for
// nodePattern must read: those its inline map, its WHERE and the read-only
// clauses after it read through the pattern's variable. It reports false, and
// the scan reads whole nodes, when a later clause can write, when a clause
// reads the variable as a value (returned, passed on, compared, used in a later
// pattern), or when a temporal viewport needs the node's own validity
// properties.
//
// The read-only clauses are read from their retained syntax, so the scan
// decodes only the property bodies their projection items and ORDER BY, SKIP
// and LIMIT expressions read. A WITH that projects the variable on its own
// carries it to the clauses after it under the item's own name, so a later
// rename is followed by name; a WITH that binds it to anything else ends the
// demand, and the item that read it is read as a consumer of the whole value.
//
// The third result permits a stream to deliver just property names. A mixed
// read needs every value, as do readers without key enumeration support.
func pipelineLabelScanProjection(ctx context.Context, nodePattern nodePatternInfo, whereClause string, readTail []pipelineClause) ([]string, bool, bool) {
	if len(nodePattern.labels) == 0 || readTail == nil {
		return nil, false, false
	}
	if _, viewport := TemporalViewportFromContext(ctx); viewport {
		return nil, false, false
	}
	return pipelineScanDemand(ctx, nodePattern.variable, whereClause, nodePattern.properties, readTail)
}

func pipelineLabelScanProjectionForHint(ctx context.Context, nodePattern nodePatternInfo, whereClause string, hint pipelineMatchPhysicalHint) ([]string, bool, bool) {
	if hint.projectionKnown && whereClause == "" {
		return hint.projection, hint.projectionSafe, hint.keysOnly
	}
	return pipelineLabelScanProjection(ctx, nodePattern, whereClause, hint.readTail)
}

// pipelineNodePropertyDemand returns the stored property bodies a MATCH must
// decode for one of its variables: those its inline property map and its WHERE
// read, plus those the read-only clauses after it read through the variable. It
// reports false when a consumer can read more than the properties it names, and
// the read must keep every body.
//
// It is the one owner of a MATCH variable's property demand. A label scan's
// projection, a traversal endpoint's projection and the traversal's
// labels-only decision all describe the same clauses and the same variable, so
// they ask this function instead of each deriving the demand from clause text.
//
// The consumer scan runs under ctx. A statement canceled while that scan is
// reading has no complete analysis, so the demand declines the narrowing and
// keeps every body; the query that owns ctx reports the cancellation.
func pipelineNodePropertyDemand(ctx context.Context, variable, whereClause string, inline map[string]interface{}, readTail []pipelineClause) ([]string, bool) {
	props, safe, _ := pipelineScanDemand(ctx, variable, whereClause, inline, readTail)
	return props, safe
}

func pipelineScanDemand(ctx context.Context, variable, whereClause string, inline map[string]interface{}, readTail []pipelineClause) ([]string, bool, bool) {
	properties, header, safe := pipelineNodeDemand(ctx, variable, whereClause, inline, readTail)
	return properties, safe, header.keys
}

// pipelineNodeDemand is what the predicate and the read-only clauses after it
// read of variable: these properties, and of its header what the second result
// says. It is complete only when the third result is true, or, with no
// property named, when only the names of the properties are read (keys).
//
// The predicate and the clauses are the same for every row, so the statement's
// clause plans keep what they read; only the inline map's names are added to it.
func pipelineNodeDemand(ctx context.Context, variable, whereClause string, inline map[string]interface{}, readTail []pipelineClause) ([]string, nodeHeaderDemand, bool) {
	demand := nodeDemandFor(ctx, variable, whereClause, readTail)
	if !demand.complete {
		demand.header.keys = demand.header.keys && len(inline) == 0
		return nil, demand.header, false
	}
	properties := make([]string, 0, len(demand.properties)+len(inline))
	properties = append(properties, demand.properties...)
	for property := range inline {
		properties = append(properties, property)
	}
	if len(inline) > 0 {
		sort.Strings(properties)
		properties = slices.Compact(properties)
	}
	return properties, demand.header, true
}

func readPipelineNodeDemand(ctx context.Context, variable, whereClause string, readTail []pipelineClause) ([]string, nodeHeaderDemand, bool) {
	consumers := make([]string, 0, len(readTail)+1)
	consumers = append(consumers, whereClause)
	for _, clause := range readTail {
		consumers = append(consumers, clause.text)
	}
	if pipelineConsumersReadWholeVisibleScope(ctx, consumers) {
		// A full-scope callback reads the row, not only its arguments: every
		// visible binding keeps its whole image for it, whichever of them this
		// variable is.
		return nil, nodeHeaderDemand{}, false
	}
	var predicate, header nodeHeaderDemand
	properties := nodePropertyDemand(variable, whereClause, nil, &predicate)
	if properties == nil || predicate.keys {
		return nil, nodeHeaderDemand{}, false
	}
	tail, complete := pipelineTailDemand(variable, readTail, &header)
	if !complete {
		return nil, nodeHeaderDemand{}, false
	}
	if header.keys {
		return nil, nodeHeaderDemand{keys: whereClause == "" && len(properties) == 0 && len(tail) == 0}, false
	}
	header.add(predicate)
	properties = append(properties, tail...)
	sort.Strings(properties)
	return slices.Compact(properties), header, true
}

// pipelineTailDemand returns the properties the read-only clauses after a MATCH
// read through variable, and whether that demand is complete.
//
// The clauses are read from their retained syntax, so only the property bodies
// their projection items and ORDER BY, SKIP and LIMIT expressions read are
// demanded. A WITH that projects the variable on its own carries it to the
// clauses after it under the item's own name, so a later rename is followed by
// name; a WITH that binds it to anything else ends the demand, and the item that
// read it is read as a consumer of the whole value.
func pipelineTailDemand(variable string, readTail []pipelineClause, header *nodeHeaderDemand) ([]string, bool) {
	properties := make([]string, 0, len(readTail))
	// names[i] is the name the variable has entering clause i; carried[i] is
	// the item of a WITH that hands it on, or -1 when that clause drops it.
	names := make([]string, len(readTail))
	carried := make([]int, len(readTail))
	name := normalizeProjectionColumnName(variable)
	for index, clause := range readTail {
		names[index], carried[index] = name, -1
		if clause.kind != pipelineClauseWith || name == "" {
			continue
		}
		items := projectionItemsFromSyntax(clause.syntax)
		if len(items) == 0 {
			name = ""
			continue
		}
		for itemIndex, item := range items {
			expression := strings.TrimSpace(item.expression)
			for {
				inner, enclosed := stripEnclosingExpressionParentheses(expression)
				if !enclosed {
					break
				}
				expression = strings.TrimSpace(inner)
			}
			if simpleSemanticIdentifier(expression) != name {
				continue
			}
			if carried[index] >= 0 {
				// A second item projects the same variable on its own; it is
				// read as a whole value below.
				continue
			}
			carried[index] = itemIndex
			if item.as >= 0 {
				name = normalizeProjectionColumnName(item.alias)
			}
		}
		if carried[index] < 0 {
			name = ""
		}
	}
	// A clause's own modifiers, ORDER BY, SKIP, LIMIT and a WITH's attached
	// WHERE, read the row the clause produced: a WITH's rename renames the
	// variable they see. The name the clause read before that rename is read
	// too, so a consumer this model cannot place stays a consumer.
	consume := func(index int, expression string) bool {
		output := [2]string{names[index], names[index]}
		if index+1 < len(names) {
			output[1] = names[index+1]
		}
		for position, name := range output {
			if name == "" || (position == 1 && name == output[0]) {
				continue
			}
			used := nodePropertyDemand(name, expression, nil, header)
			if used == nil {
				return false
			}
			properties = append(properties, used...)
		}
		return true
	}
	for index := len(readTail) - 1; index >= 0; index-- {
		clause := readTail[index]
		switch clause.kind {
		case pipelineClauseReturn, pipelineClauseWith:
			items := projectionItemsFromSyntax(clause.syntax)
			if len(items) == 0 {
				return nil, false
			}
			for itemIndex, item := range items {
				if itemIndex == carried[index] {
					// The variable passes on with nothing read; the clauses
					// after this one hold the demand, read under this item's
					// name.
					continue
				}
				used := nodePropertyDemand(names[index], item.expression, nil, header)
				if used == nil {
					return nil, false
				}
				properties = append(properties, used...)
			}
			body := clause.syntax.ChildRule(cypherantlr.CypherParserRULE_projectionBody)
			for part := 0; part < body.ChildCount(); part++ {
				modifier := body.Child(part)
				switch modifier.Rule() {
				case cypherantlr.CypherParserRULE_orderSt:
					for term := 0; term < modifier.ChildCount(); term++ {
						item := modifier.Child(term)
						if item.Rule() != cypherantlr.CypherParserRULE_orderItem {
							continue
						}
						if !consume(index, item.ChildRule(cypherantlr.CypherParserRULE_expression).Code()) {
							return nil, false
						}
					}
				case cypherantlr.CypherParserRULE_skipSt, cypherantlr.CypherParserRULE_limitSt:
					if !consume(index, modifier.ChildRule(cypherantlr.CypherParserRULE_expression).Code()) {
						return nil, false
					}
				}
			}
			// A WITH's attached WHERE filters the rows this clause produced, so
			// it reads the same row its modifiers do.
			for part := 0; part < clause.syntax.ChildCount(); part++ {
				where := clause.syntax.Child(part)
				if where.Rule() != cypherantlr.CypherParserRULE_where {
					continue
				}
				if !consume(index, where.ChildRule(cypherantlr.CypherParserRULE_expression).Code()) {
					return nil, false
				}
			}
		default:
			var clauseHeader nodeHeaderDemand
			used := nodePropertyDemand(names[index], clause.text, nil, &clauseHeader)
			if used == nil || clauseHeader.keys {
				return nil, false
			}
			header.add(clauseHeader)
			properties = append(properties, used...)
		}
	}

	sort.Strings(properties)
	return slices.Compact(properties), true
}

// pipelineRow carries bindings across clauses. Values may be *storage.Node,
// *storage.Edge, or scalars (for WITH projections and UNWIND variables).
type pipelineRow map[string]interface{}

// canExecuteAsPipeline returns true when the query is decomposable into the
// clause kinds this executor understands. Any unsupported clause (CALL
// subquery, etc.) causes a false return so the
// caller can select a specialized physical plan.
func canExecuteAsPipeline(ctx context.Context, cypher string) ([]pipelineClause, bool) {
	clauses, ok := pipelineClausesFor(ctx, cypher)
	if !ok {
		return nil, false
	}
	if len(clauses) > 0 && clauses[0].kind == pipelineClauseCreate {
		body := pipelineClauseBody(clauses[0].text, "CREATE")
		if !strings.HasPrefix(body, "(") && !namedPathAssignmentPrefix(body) {
			return nil, false
		}
	}
	// Single graph reads, writes and CALL subqueries own their seed row. A
	// lone WITH or UNWIND is a whole statement only before FINISH (#907),
	// and runs on the seed row too.
	if len(clauses) < 2 {
		if len(clauses) == 0 {
			return nil, false
		}
		switch clauses[0].kind {
		case pipelineClauseMatch, pipelineClauseCreate, pipelineClauseMerge, pipelineClauseForeach, pipelineClauseCallSubquery,
			pipelineClauseSet, pipelineClauseRemove, pipelineClauseDelete, pipelineClauseWith, pipelineClauseUnwind, pipelineClauseLet, pipelineClauseFilter:
		default:
			return nil, false
		}
	}
	return clauses, true
}

// pipelineClausesFor splits a statement, or the clauses after a CALL …
// YIELD, into pipeline clauses when every clause is one the pipeline runs.
func pipelineClausesFor(ctx context.Context, cypher string) ([]pipelineClause, bool) {
	return splitPipelineClausesAllowingProcedureCalls(ctx, cypher)
}

// unwindBodySource keeps the admitted source views needed by iteration and
// top-level execution. aliasTail stays whole so semantic validation rejects
// trailing tokens; variableWritten and remainder share its canonical name extent.
type unwindBodySource struct {
	expression      string
	expressionStart int
	aliasTail       string
	variableWritten string
	remainder       string
}

// splitUnwindBody reads a full original UNWIND clause with the existing native
// scanner. AS in an operand or identifier remains part of the expression.
func splitUnwindBody(ctx context.Context, source string) (unwindBodySource, bool) {
	head := queryGapEnd(source, 0)
	if !startsWithKeywordFold(source[head:], "UNWIND") {
		return unwindBodySource{}, false
	}
	exprStart := queryGapEnd(source, keywordEndAt(source, head, "UNWIND"))
	opts := defaultKeywordScanOpts()
	opts.SkipBraces = true
	for from := exprStart; ; {
		at := keywordIndexFrom(ctx, source, "AS", from, opts)
		if at < 0 {
			return unwindBodySource{}, false
		}
		if wordIsName(ctx, source, at) || insideCaseBlock(source, at) {
			from = at + len("AS")
			continue
		}
		expression := strings.TrimSpace(source[exprStart:at])
		aliasStart := queryGapEnd(source, at+len("AS"))
		token, _, found := cyphertext.ScanIdentifierExtent(source, aliasStart)
		if expression == "" || !found {
			return unwindBodySource{}, false
		}
		return unwindBodySource{
			expression:      expression,
			expressionStart: exprStart + leadingExpressionSpace(source[exprStart:at]),
			aliasTail:       strings.TrimSpace(source[aliasStart:]),
			variableWritten: source[aliasStart:token.End],
			remainder:       strings.TrimSpace(source[token.End:]),
		}, true
	}
}

// pipelineClauseBody is a clause's text after its keyword, which the
// clause splitter matched in any letter case (Return, rEtUrN).
func pipelineClauseBody(text, keyword string) string {
	text = strings.TrimSpace(text)
	if end := keywordEndAt(text, 0, keyword); end > 0 {
		text = text[queryGapEnd(text, end):]
	}
	return strings.TrimSpace(text)
}

// pipelineClauseSplits caches parsePipelineClauses by statement text: one
// parse serves both splits (with and without procedure calls as clauses). It
// is cleared when it reaches pipelineClauseSplitLimit entries, which bounds
// it for workloads with unbounded distinct texts.
var pipelineClauseSplits = struct {
	sync.RWMutex
	splits map[string]pipelineClauseSplit
}{splits: make(map[string]pipelineClauseSplit)}

// pipelineClauseSplit is a text's split with procedure calls as clauses;
// topLevelCall records whether the text has a CALL of its own, which makes
// the split without procedure calls unsupported.
type pipelineClauseSplit struct {
	clauses      []pipelineClause
	ok           bool
	topLevelCall bool
	firstReturn  string
}

const pipelineClauseSplitLimit = 4096

// splitPipelineClauses cuts a statement into its pipeline clauses (see
// parsePipelineClauses); a CALL makes it unsupported.
func splitPipelineClauses(ctx context.Context, cypher string) ([]pipelineClause, bool) {
	split := cachedPipelineClauses(ctx, cypher, false)
	return split.clauses, split.ok
}

// splitPipelineClausesAllowingProcedureCalls is splitPipelineClauses that also
// accepts top-level procedure calls (CALL proc(args) YIELD …) as clauses of
// kind pipelineClauseCall, for the pipeline executor and call-aware semantic
// validation. splitPipelineClauses rejects statements with procedure calls.
func splitPipelineClausesAllowingProcedureCalls(ctx context.Context, cypher string) ([]pipelineClause, bool) {
	split := cachedPipelineClauses(ctx, cypher, true)
	return split.clauses, split.ok
}

// cachedPipelineClauses computes the split of a text once, for both
// callers: without procedure calls as clauses, a text with a CALL of its own
// is unsupported, and any other text splits the same way. Callers get their
// own copy of the clause list. Cancellation is recorded in the statement's
// existing failure slot so dispatch can distinguish it from unsupported text.
func cachedPipelineClauses(ctx context.Context, cypher string, procedureCalls bool) pipelineClauseSplit {
	if err := ctx.Err(); err != nil {
		recordExpressionFailure(ctx, err)
		return pipelineClauseSplit{}
	}
	key := semanticCacheKey(cypher, cypherVersionFromContext(ctx) == "25")
	pipelineClauseSplits.RLock()
	split, cached := pipelineClauseSplits.splits[key]
	pipelineClauseSplits.RUnlock()
	if !cached {
		split = parsePipelineClauses(ctx, cypher)
		if err := ctx.Err(); err != nil {
			recordExpressionFailure(ctx, err)
			return pipelineClauseSplit{}
		}
		pipelineClauseSplits.Lock()
		if err := ctx.Err(); err != nil {
			pipelineClauseSplits.Unlock()
			recordExpressionFailure(ctx, err)
			return pipelineClauseSplit{}
		}
		if len(pipelineClauseSplits.splits) >= pipelineClauseSplitLimit {
			pipelineClauseSplits.splits = make(map[string]pipelineClauseSplit)
		}
		pipelineClauseSplits.splits[key] = split
		pipelineClauseSplits.Unlock()
	}
	if split.topLevelCall && !procedureCalls {
		return pipelineClauseSplit{}
	}
	if split.clauses != nil {
		split.clauses = append([]pipelineClause(nil), split.clauses...)
	}
	return split
}

// parsePipelineClauses projects the retained query-body product of a source
// once. A final RETURN remains available for semantic column export when USE or
// FINISH makes the body unsupported by execution's pipeline; unsupported
// clauses stay nil.
func parsePipelineClauses(ctx context.Context, source string) pipelineClauseSplit {
	body := readQueryBody(ctx, source, 0, len(source))
	if body.status != queryBodyRead || len(body.branches) != 1 {
		return pipelineClauseSplit{}
	}
	return parsePipelineClauseBranch(body.branches[0])
}

// parsePipelineClauseBranch is the one split projection: a retained branch's
// clauses, or the subset the pipeline can run. A final RETURN is still exported
// when USE, FINISH or an unsupported clause makes the branch unrunnable.
func parsePipelineClauseBranch(branch queryBodyBranch) pipelineClauseSplit {
	split := pipelineClauseSplit{}
	if len(branch.clauses) > 0 {
		last := branch.clauses[len(branch.clauses)-1]
		if last.kind == pipelineClauseReturn {
			split.firstReturn = strings.TrimSpace(last.text)
		}
	}
	if branch.declined || branch.useStart >= 0 || branch.finished || len(branch.clauses) == 0 {
		return split
	}
	for _, clause := range branch.clauses {
		if clause.kind == pipelineClauseLoadCSV {
			// LOAD CSV reads the resource it names, not a graph: the pipeline has
			// no reader for it, and the clause's own owner (the embedded
			// residual or the participant USE names) runs the statement.
			return split
		}
	}
	// Inline embedding candidates keep the bound syntax of their WITH; the
	// pipeline frame resolves them like the scope compiler does.
	for index, clause := range branch.clauses {
		if clause.kind == pipelineClauseCall || clause.kind == pipelineClauseCallSubquery {
			split.topLevelCall = true
		}
		item := clause.pipelineClause
		item.syntax = clause.syntax
		item.embeddingCandidate = embeddingCandidate(branch.clauses, index)
		split.clauses = append(split.clauses, item)
	}
	split.ok = true
	return split
}

// pipelineApplyOptionally runs an OPTIONAL CALL (pipelineClause.optional)
// over rows one row at a time through apply, which returns the call's rows
// for one input row and the call's column names. An input row the call
// produces no row for is kept, with null for each of the call's columns, as
// Neo4j's OPTIONAL CALL does (#907). *ok reports false when apply can't run
// the call.
func pipelineApplyOptionally(rows []pipelineRow, apply func(row []pipelineRow) ([]pipelineRow, []string, bool, error), ok *bool) ([]pipelineRow, error) {
	out := make([]pipelineRow, 0, len(rows))
	for index := range rows {
		produced, columns, handled, err := apply(rows[index : index+1])
		if err != nil {
			return nil, err
		}
		if !handled {
			*ok = false
			return nil, nil
		}
		if len(produced) > 0 {
			out = append(out, produced...)
			continue
		}
		kept := make(pipelineRow, len(rows[index])+len(columns))
		for name, value := range rows[index] {
			kept[name] = value
		}
		for _, name := range columns {
			if _, bound := kept[name]; !bound {
				kept[name] = nil
			}
		}
		out = append(out, kept)
	}
	return out, nil
}

// findAllTopLevelPipelineKeywordPositions returns clause boundaries outside
// strings and every bracketed construct. In particular, MATCH inside
// EXISTS { MATCH ... } belongs to the predicate and must never become a new
// outer pipeline clause.
func findAllTopLevelPipelineKeywordPositions(ctx context.Context, query, keyword string) []int {
	// Allocated on the first match: most scans find nothing.
	var positions []int
	parenDepth, bracketDepth, braceDepth := 0, 0, 0
	withSearch := isWithKeyword(keyword)
	if keyword == "" {
		return positions
	}
	// Compare the first byte before the case-insensitive keyword match, so
	// most positions cost one byte comparison instead of an EqualFold call.
	first := asciiUpper(keyword[0])
	for i := 0; i < len(query); i++ {
		character := query[i]
		switch cypherLexicalByte(character) {
		case cypherQuoteClass:
			i = skipCypherQuotedText(query, i, character) - 1
			continue
		case '/':
			if end := queryCommentEnd(query, i); end >= 0 {
				i = end - 1
				continue
			}
		}
		if parenDepth == 0 && bracketDepth == 0 && braceDepth == 0 && asciiUpper(character) == first &&
			i+len(keyword) <= len(query) && strings.EqualFold(query[i:i+len(keyword)], keyword) &&
			(i == 0 || !cyphertext.NamePartAt(query, i-1)) &&
			(i+len(keyword) == len(query) || !cyphertext.NamePartAt(query, i+len(keyword))) {
			if (!withSearch || !isOperatorWith(query, i)) && !clauseKeywordUsedAsName(ctx, query, i, i+len(keyword), keyword) {
				if positions == nil {
					positions = make([]int, 0, 4)
				}
				positions = append(positions, i)
			}
			i += len(keyword) - 1
			continue
		}
		switch character {
		case '(':
			parenDepth++
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
		case '{':
			braceDepth++
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
		}
	}
	return positions
}

func (e *StorageExecutor) executePipeline(ctx context.Context, cypher string) pipelineDispatchOutcome {
	return e.executePipelineRun(ctx, cypher, nil)
}

// pipelineEntry is what executePipeline reads of a statement before its clauses
// run, for the names it is given.
type pipelineEntry struct {
	ctx                      context.Context // with the program the clauses belong to
	cypher                   string
	clauses, originalClauses []pipelineClause
	callSubquery             bool
	readsInput               bool     // whether a clause reads a name it was given
	scope                    []string // the names given, without parameters
	rowSize                  int      // of the first row
}

// executePipelineRun is executePipeline for a body that a row runs in run, nil
// for a statement. A run that has served a row before has its entry already.
func (e *StorageExecutor) executePipelineRun(ctx context.Context, cypher string, run *pipelineRun) (outcome pipelineDispatchOutcome) {
	statement := cypher
	// PROFILE's owner installs one runtime row collector for the statement.
	// It is read before any clause runs, and the defer reports the finished
	// statement after the expression-failure slot has had its say.
	entryCtx, collector := ctx, profileRuntimeFromContext(ctx)
	clauseRowsRan := false
	defer func() { profileRuntimeFinishStatement(entryCtx, collector, clauseRowsRan, outcome) }()
	given := ctx
	ctx = withExpressionFailureSlot(ctx)
	ownFailure := ctx != given
	defer func() {
		if recorded := getExpressionFailure(ctx); recorded != nil && outcome.err == nil {
			outcome = newPipelineDispatchOutcome(nil, true, recorded)
		}
	}()
	var entry pipelineEntry
	var scope map[string]struct{}
	if run != nil && run.entry != nil {
		if err := ctx.Err(); err != nil {
			recordExpressionFailure(ctx, err)
			return newPipelineDispatchOutcome(nil, false, nil)
		}
		entry, scope = *run.entry, run.scope
		clear(scope)
		for _, name := range entry.scope {
			scope[name] = struct{}{}
		}
		ctx = entry.ctx
	} else {
		entry.cypher = e.substituteParams(cypher, getParamsFromContext(ctx))
		split := pipelineStatementFor(ctx, entry.cypher)
		if !split.ok {
			return newPipelineDispatchOutcome(nil, false, nil)
		}
		entry.clauses, entry.callSubquery = split.clauses, split.callSubquery
		entry.originalClauses = entry.clauses
		if pipelineHasClauseKind(entry.clauses, pipelineClauseSet) {
			entry.cypher = normalizePipelineWhitespace(entry.cypher)
			var ok bool
			if entry.clauses, ok = canExecuteAsPipeline(ctx, entry.cypher); !ok {
				return newPipelineDispatchOutcome(nil, false, nil)
			}
		}
		if e.pipelineClausesRequestMutationSources(ctx, entry.clauses) {
			ctx = withPipelineMutationSources(ctx, e.getStorage(ctx))
		}
		ctx = withMutationStatement(ctx, entry.clauses)
		if finish := beginPipelineMutationSourceScope(ctx, e.getStorage(ctx)); finish != nil {
			defer func() {
				if err := finish(); err != nil && outcome.err == nil {
					outcome = newPipelineDispatchOutcome(nil, true, err)
				}
			}()
		}
		// Admit before physical shortcuts so dependencies include wildcard reads
		// and preserve the same binding identities as the row continuation.
		scope = e.pipelineGivenNames(ctx, entry.clauses)
		var bindingErr error
		ctx, bindingErr = e.bindPipelineProgram(ctx, entry.clauses, scope)
		if bindingErr != nil {
			return newPipelineDispatchOutcome(nil, true, bindingErr)
		}
		entry.readsInput, bindingErr = e.pipelineReadsImportedBinding(ctx, entry.clauses)
		if bindingErr != nil {
			return newPipelineDispatchOutcome(nil, true, bindingErr)
		}
		entry.ctx = ctx
	}
	cypher = entry.cypher
	clauses, originalClauses, hasCallSubquery, readsInput := entry.clauses, entry.originalClauses, entry.callSubquery, entry.readsInput
	// The statement's leading UNWIND is evaluated once: an optimized operator
	// that runs its rows takes the prepared items itself, and the general row
	// operators are handed the same items below when it declines. nil means
	// nothing was prepared, and prepareTopLevelUnwind normalizes null and an
	// empty list to a non-nil empty slice, so a prepared empty list keeps its
	// meaning as a preparation.
	var preparedUnwind []interface{}
	if !hasCallSubquery && !readsInput && startsWithKeywordFold(strings.TrimSpace(cypher), "UNWIND") {
		if !pipelineUnwindUsesRange(ctx, cypher) {
			plan, err := e.prepareTopLevelUnwind(ctx, cypher)
			if err != nil {
				return newPipelineDispatchOutcome(nil, true, err)
			}
			if result, handled, err := e.executeUnwindBatchOperator(ctx, plan, clauses[0].text); handled || err != nil {
				clauseRowsRan = handled && err == nil
				return newPipelineDispatchOutcome(result, handled, err)
			}
			// No optimized operator ran the rows, so the general pipeline runs
			// them from the items this statement already evaluated.
			preparedUnwind = plan.items
		}
	}
	// Parameters remain typed bindings through every clause.
	params := getParamsFromContext(ctx)
	// The statement shortcuts read the store as if every variable were
	// unbound, so a correlated body (EXISTS / COUNT / COLLECT over an
	// imported variable) takes the row pipeline, which is seeded with the
	// imports below.
	if !hasCallSubquery && !readsInput {
		if outcome := e.tryExecutePipelineSimpleNodeReadPlan(ctx, clauses, params); outcome.terminal() {
			return outcome
		}
		if outcome := e.tryExecutePipelineSimpleRelationshipCountPlan(ctx, clauses, params); outcome.terminal() {
			return outcome
		}
	}
	if result, handled, err := e.tryExecutePipelineCreatePlan(ctx, clauses, originalClauses); handled || err != nil {
		clauseRowsRan = handled && err == nil
		return newPipelineDispatchOutcome(result, handled, err)
	}
	// Start with one binding row. Parameters retain their typed values under
	// their `$name` expression keys so list/map inputs are not stringified while
	// crossing WITH and UNWIND horizons.
	var rows []pipelineRow
	if run != nil && run.entry != nil {
		rows = run.firstRows()
	} else {
		initialRow := pipelineRow{}
		for name, value := range e.fabricRecordBindings {
			initialRow[name] = value
		}
		if len(clauses) == 0 || clauses[0].kind != pipelineClauseCallSubquery {
			for name, value := range valueBindingsFromContext(ctx) {
				initialRow[name] = value
			}
		}
		bindParameterRow(ctx, initialRow)
		rows = []pipelineRow{initialRow}
		if scope == nil {
			scope = make(map[string]struct{})
		}
		if run != nil && !ownFailure {
			run.keepEntry(entry, scope, initialRow)
		}
	}

	stream, _ := ctx.Value(armedResultStreamKey{}).(*ResultStream)
	stream.bind(statement, clauses)
	clauseRowsRan = true
	result, handled, err := e.runPipelineClauses(ctx, rows, scope, clauses, originalClauses, nil, preparedUnwind, run)
	return newPipelineDispatchOutcome(result, handled, err)
}

// pipelineGivenNames are the variables that a statement's clauses find bound, nil
// when there are none.
func (e *StorageExecutor) pipelineGivenNames(ctx context.Context, clauses []pipelineClause) map[string]struct{} {
	var scope map[string]struct{}
	add := func(names map[string]interface{}) {
		for name := range names {
			if !strings.HasPrefix(name, "$") {
				if scope == nil {
					scope = make(map[string]struct{})
				}
				scope[name] = struct{}{}
			}
		}
	}
	add(e.fabricRecordBindings)
	if len(clauses) == 0 || clauses[0].kind != pipelineClauseCallSubquery {
		add(valueBindingsFromContext(ctx))
	}
	return scope
}

type pipelineRowOutput struct {
	rows  []pipelineRow
	scope map[string]struct{}
	// own are the names that a MATCH among the clauses gave.
	own   map[string]string
	wrote bool
}

// runPipelineClauseRows runs clauses over rows. preparedUnwind is the items
// the statement's leading UNWIND already evaluated; only the invocation that
// runs the statement itself is given them, and every other invocation passes
// nil and evaluates its own clauses' expressions. A caller whose first clause
// reduces its rows may give them as input instead of rows.
func (e *StorageExecutor) runPipelineClauseRows(ctx context.Context, rows []pipelineRow, scope map[string]struct{}, clauses, originalClauses []pipelineClause, output *pipelineRowOutput, preparedUnwind []interface{}, input ...pipelineRowSource) (*ExecuteResult, bool, error) {
	return e.runPipelineClauses(ctx, rows, scope, clauses, originalClauses, output, preparedUnwind, nil, input...)
}

// runPipelineClauses is runPipelineClauseRows for a body that a row runs in run.
func (e *StorageExecutor) runPipelineClauses(ctx context.Context, rows []pipelineRow, scope map[string]struct{}, clauses, originalClauses []pipelineClause, output *pipelineRowOutput, preparedUnwind []interface{}, run *pipelineRun, input ...pipelineRowSource) (scopeResult *ExecuteResult, scopeHandled bool, runErr error) {
	kept := run != nil && run.program != nil
	if kept {
		ctx = run.program
	} else if e.pipelineClausesRequestMutationSources(ctx, clauses) {
		ctx = withPipelineMutationSources(ctx, e.getStorage(ctx))
	}
	if !kept {
		if finish := beginPipelineMutationSourceScope(ctx, e.getStorage(ctx)); finish != nil {
			defer func() {
				if err := finish(); err != nil && runErr == nil {
					scopeResult, scopeHandled, runErr = nil, true, err
				}
			}()
		}
		ctx = withMutationStatement(ctx, clauses)
		programClauses := originalClauses
		// Projections and effects are looked up by the executing clause's syntax.
		// When whitespace normalization re-read the statement, bind that source.
		if len(programClauses) == 0 || len(clauses) > 0 && clauses[0].syntax.Valid() && programClauses[0].syntax.Valid() &&
			clauses[0].syntax.Identity() != programClauses[0].syntax.Identity() &&
			clauses[0].syntax.Source() != programClauses[0].syntax.Source() {
			programClauses = clauses
		}
		var programErr error
		ctx, programErr = e.bindPipelineProgram(ctx, programClauses, scope)
		if programErr != nil {
			return nil, true, programErr
		}
	}
	stream, _ := ctx.Value(armedResultStreamKey{}).(*ResultStream)
	// One collector observes the statement, and the record of the clause that
	// started this program is the parent of every clause it runs. An ordinary
	// statement has neither: both stay nil and zero.
	collector := profileRuntimeFromContext(ctx)
	programParent := profileRuntimeProgramParent(ctx)
	result := &ExecuteResult{
		Columns: []string{},
		Rows:    [][]interface{}{},
		Stats:   &QueryStats{},
	}
	wrote := false
	if output != nil {
		wrote = output.wrote
	}
	if kept {
		// A body that is kept deletes nothing.
	} else if pipelineClausesMayDelete(clauses) {
		ctx = contextslot.Ensure[deletedEntities](ctx)
	} else {
		// Every entity property read checks deletion state. Retain its current
		// value here, including absence, instead of searching the request's
		// whole context chain for every property of every row.
		ctx = contextslot.Bind[deletedEntities](ctx)
	}
	// A statement's MERGEs learn which of their nodes it writes once, from
	// all its clauses (a row-ordered stretch below sees only part of them);
	// a subquery or FOREACH body adds what its own clauses write.
	if !kept && output == nil && (pipelineHasClauseKind(clauses, pipelineClauseMerge) ||
		pipelineHasClauseKind(clauses, pipelineClauseCallSubquery) || pipelineHasClauseKind(clauses, pipelineClauseForeach)) {
		ctx = withMergeNodeWrites(ctx, clauses)
	}
	// own are the names that a MATCH of these clauses gave (mutationFilter).
	var own map[string]string
	independentCreate, _ := ctx.Value(pipelineIndependentCreateBatchKey{}).(bool)
	if len(rows) > 1 && !independentCreate {
		prefix, writes := 0, false
		for _, clause := range clauses {
			if clause.kind == pipelineClauseReturn {
				break
			}
			if clause.kind == pipelineClauseWith {
				if _, local := parsePipelineRowWith(ctx, clause); !local {
					break
				}
			}
			switch clause.kind {
			case pipelineClauseCreate, pipelineClauseMerge, pipelineClauseSet, pipelineClauseRemove, pipelineClauseDelete, pipelineClauseForeach:
				writes = true
			case pipelineClauseCall:
				if name, err := extractProcedureName(ctx, clause.text); err == nil {
					if procedure, found := globalProcedureRegistry.Get(name); found && procedure.Spec.writes() {
						writes = true
					}
				}
			}
			prefix++
		}
		// Row by row only while no clause of the stretch reads what another
		// one writes (pipelineWriteStretchConflicts); otherwise clause by
		// clause, as Neo4j does.
		if writes && !pipelineWriteStretchConflicts(ctx, clauses[:prefix], clauses[prefix:]) {
			var retained []pipelineRow
			for _, row := range rows {
				rowScope := make(map[string]struct{}, len(scope))
				for name := range scope {
					rowScope[name] = struct{}{}
				}
				state := &pipelineRowOutput{wrote: wrote}
				partial, handled, err := e.runPipelineClauseRows(ctx, []pipelineRow{row}, rowScope, clauses[:prefix], originalClauses[:prefix], state, nil)
				if !handled || err != nil {
					return partial, handled, err
				}
				addQueryStats(result.Stats, partial.Stats)
				retained = append(retained, state.rows...)
				wrote = state.wrote
				scope, own = state.scope, state.own
			}
			rows = retained
			clauses = clauses[prefix:]
			originalClauses = originalClauses[prefix:]
		}
	}
	var source pipelineRowSource
	if len(input) > 0 {
		source = input[0]
	}
	var lookupPage *pipelineLookupPage
	var terminalCallColumns []string
	// The rows a MATCH, OPTIONAL MATCH or WITH builds count against the
	// statement's memory limit (#1343).
	memory := memoryScopeFromContext(ctx)
	var callChain boundCallChain
	callChainEnd := 0
	programCtx := ctx
	if run != nil && run.ready && !kept {
		run.program, run.clauses = ctx, make([]clauseRun, len(clauses))
	}
	// filter follows the rows through a clause that turns some away.
	var filter *mutationFilter
	for idx := 0; idx < len(clauses); idx++ {
		clause := clauses[idx]
		if filter != nil {
			source, filter = filter.follow(source, rows, filter.out, filter.end), nil
		}
		// The clause runs under the record that names it, so what it hands on and
		// what its own readers read are reported to it.
		ctx = withClauseReadScope(profileRuntimeClauseContext(programCtx, collector, programParent, clause), clause)
		var setup *clauseRun
		if run != nil && run.clauses != nil {
			setup = &run.clauses[idx]
		}
		if (clause.kind == pipelineClauseWith || clause.kind == pipelineClauseReturn) && !callChain.pagination[idx] && (setup == nil || !setup.unbounded) {
			bounded, err := e.validateRuntimePaginationClause(ctx, clause.text)
			if err != nil {
				return result, true, err
			}
			if setup != nil {
				setup.unbounded = !bounded
			}
		}
		var callBatch *boundTransactionBatch
		if clause.kind == pipelineClauseCallSubquery {
			inTransactions := cypherantlr.DescribeCall(clause.syntax).Batch != nil
			if inTransactions {
				if idx >= callChainEnd {
					maximumRows := len(rows)
					if source != nil {
						maximumRows = -1
					}
					plan, err := e.planPipelineCallChain(ctx, clauses, idx, maximumRows)
					if err != nil {
						return result, true, err
					}
					callChain, err = e.bindTransactionalCallChain(ctx, plan)
					if err != nil {
						return result, true, err
					}
					callChainEnd = plan.end
				}
				callBatch = callChain.batches[idx]
			}
		}
		// A lookup page's RETURN streams its source when the rows arrive in the
		// page's order; every other RETURN keeps the materializing route below.
		pageReturn := clause.kind == pipelineClauseReturn && source != nil && lookupPage != nil &&
			lookupPage.window == idx && lookupPage.streaming()
		if source != nil && clause.kind != pipelineClauseMatch && clause.kind != pipelineClauseWith &&
			clause.kind != pipelineClauseLet && clause.kind != pipelineClauseFilter &&
			!(clause.kind == pipelineClauseCreate && independentCreate) &&
			!(clause.kind == pipelineClauseReturn && (pageReturn || pipelineClauseAggregates(ctx, clause) || stream.forClause(ctx, &clauses[idx]) != nil)) {
			var completed bool
			rows, completed = materializePipelineSource(ctx, source)
			source = nil
			if !completed {
				return pipelineDecline(ctx, wrote, clause.text)
			}
		}
		if own != nil {
			if !wrote {
				if filter = e.mutationFilterFor(ctx, clause, own); filter != nil {
					source = filter.follow(source, rows, filter.in, func() {})
				}
			}
			if clause.kind == pipelineClauseWith {
				handedOn := make(map[string]string, len(own))
				for _, alias := range carriedNames(ctx, clause, own) {
					if alias != "" {
						handedOn[alias] = alias
					}
				}
				own = handedOn
			}
		}
		switch clause.kind {
		case pipelineClauseLet, pipelineClauseFilter:
			input := source
			if input == nil {
				input = pipelineRowsSource(rows)
			}
			transformed, err := e.pipelineSharedClauseSource(ctx, input, clause)
			if err != nil {
				return nil, true, err
			}
			if clause.kind == pipelineClauseLet {
				projections, err := parsePipelineLet(clause.text)
				if err != nil {
					return nil, true, err
				}
				for _, projection := range projections {
					scope[projection.alias] = struct{}{}
				}
			}
			source, rows = profileRuntimeClauseOutputSource(ctx, collector, transformed), nil
			continue
		case pipelineClauseMatch:
			if setup != nil && setup.match.serves(source, rows) {
				source, rows = setup.match.feed(source, rows, scope), nil
				continue
			}
			hint := e.pipelineMatchHint(ctx, clauses[idx+1:])
			if lookupPage == nil && idx == 0 && source == nil && len(rows) == 1 && len(scope) == 0 &&
				len(pipelineImports(ctx)) == 0 && pipelinePageOnlyParameters(rows[0]) {
				// The statement's driving MATCH may fill a page over its
				// per-row node lookups: its source reads ahead only as far as
				// the window consumes.
				if page, supported := e.pipelineLookupPageFor(ctx, clauses); supported {
					lookupPage = page
					hint.lookupPage = page
				}
			}
			if w, ok := nativeTransactionView(e.getStorage(ctx)); ok && w.owner != nil {
				hint.writeTail = clauses[idx+1:]
			}
			if collector == nil && len(pipelineImports(ctx)) == 0 && idx+2 < len(clauses) {
				hint.orderedFirstTail = clauseTailFor(ctx, clauses[idx+1:]).orderedFirst(ctx) != nil
			}
			hint.oneRow = source == nil && len(rows) == 1
			hint.first = hint.oneRow && idx == 0
			hint.streamScan = source == nil && len(rows) == 1 && len(scope) == 0 && stream.streamsScan(clauses)
			input := source
			var again *matchRun
			if setup != nil && hint.lookupPage == nil && !hint.streamScan && matchWindowIsFixed(ctx, e, clauses[idx+1:]) {
				again = &matchRun{oneRow: hint.oneRow}
				again.input = matchInput{source: source, rows: rows}
				input = again.input.visit
			} else if input == nil {
				input = pipelineRowsSource(rows)
			}
			matchText := e.pipelineNamedMatch(ctx, clause.text, "MATCH")
			shape := matchClauseShapeFor(ctx, matchText)
			var matched pipelineRowSource
			var supported bool
			var err error
			if !shape.repeatable {
				matched, supported, err = e.pipelineNodeMatchSourceWithHint(ctx, input, shape, hint)
			}
			if err != nil {
				return nil, true, err
			}
			if supported {
				matched = e.pipelineMatchAdmissionSource(ctx, matched, clause.text)
				source, rows = profileRuntimeClauseOutputSource(ctx, collector, matched), nil
				own = ownNames(ctx, e, own, scope, clause.text, "MATCH")
				addPipelinePatternBindings(ctx, e, scope, clause.text, "MATCH")
				if again != nil {
					setup.match = again.keep(ctx, e, source, clause.text)
				}
				continue
			}
			if source != nil {
				var completed bool
				rows, completed = materializePipelineSource(ctx, source)
				source = nil
				if !completed {
					return pipelineDecline(ctx, wrote, clause.text)
				}
			}
			newRows, ok, err := e.pipelineApplyMatchShape(ctx, rows, shape, hint)
			if err != nil {
				return nil, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			if err := memory.growRows(newRows); err != nil {
				return nil, true, err
			}
			e.pipelineAdmitMatchedRows(ctx, newRows, clause, "MATCH")
			rows = newRows
			own = ownNames(ctx, e, own, scope, clause.text, "MATCH")
			addPipelinePatternBindings(ctx, e, scope, clause.text, "MATCH")
		case pipelineClauseOptionalMatch:
			matchCtx := ctx
			if optionalRelationshipGuardForCreate(ctx, clause, clauses[idx+1:]) {
				matchCtx = mutationRelationshipDecisionContext(ctx)
			}
			newRows, err := e.pipelineApplyOptionalMatch(matchCtx, rows, e.pipelineNamedMatch(ctx, clause.text, "OPTIONAL MATCH"))
			if err != nil {
				return nil, true, err
			}
			if err := memory.growRows(newRows); err != nil {
				return nil, true, err
			}
			e.pipelineAdmitMatchedRows(ctx, newRows, clause, "OPTIONAL MATCH")
			rows = newRows
			addPipelinePatternBindings(ctx, e, scope, clause.text, "OPTIONAL MATCH")
		case pipelineClauseCreate:
			end := idx + 1
			for end < len(clauses) && clauses[end].kind == pipelineClauseCreate {
				// Publish every earlier CREATE row before a later CREATE
				// reads those writes. Only independent clauses share a plan.
				if pipelineWriteStretchConflicts(ctx, clauses[idx:end+1], nil) {
					break
				}
				end++
			}
			ctx := withMutationClause(ctx, clauses[idx:end]...)
			var newRows []pipelineRow
			var created *ExecuteResult
			var ok bool
			var err error
			if source != nil && independentCreate {
				newRows, created, ok, err = e.pipelineCreateSource(ctx, source, clauses[idx:end])
				source = nil
			} else {
				newRows, created, ok, err = e.pipelineApplyCreateClauses(ctx, rows, clauses[idx:end])
			}
			if err != nil {
				return nil, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			rows = newRows
			e.holdRowEntities(ctx, rows)
			for _, createClause := range clauses[idx:end] {
				addPipelinePatternBindings(ctx, e, scope, createClause.text, "CREATE")
			}
			addQueryStats(result.Stats, created.Stats)
			if created.Metadata != nil {
				result.Metadata = created.Metadata
			}
			idx = end - 1
			wrote = true
		case pipelineClauseMerge:
			ctx := withMutationClause(ctx, clause)
			newRows, stats, err := e.pipelineApplyMerge(ctx, rows, clause.text, clauses[:idx])
			if err != nil {
				return nil, true, err
			}
			rows = newRows
			addPipelinePatternBindings(ctx, e, scope, clause.text, "MERGE")
			if stats != nil {
				addQueryStats(result.Stats, stats)
			}
			wrote = true
			e.holdRowEntities(ctx, rows)
		case pipelineClauseDelete:
			ctx := withMutationClause(ctx, clause)
			stats, ok, err := e.pipelineApplyDelete(ctx, rows, scope, clause.text, clauses[:idx])
			if err != nil {
				return nil, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			addQueryStats(result.Stats, stats)
			wrote = true
		case pipelineClauseSet:
			admitted := clauses[:idx]
			assignment := clause.text
			for idx+1 < len(clauses) && clauses[idx+1].kind == pipelineClauseSet {
				idx++
				assignment += " " + clauses[idx].text
			}
			ctx := withMutationClause(ctx, clauses[len(admitted):idx+1]...)
			stats, retained, ok, err := e.pipelineApplyAdmittedSet(ctx, rows, assignment, admitted)
			if err != nil {
				return nil, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			// A row the committed image no longer admits is gone from what the
			// clauses after this one see.
			rows = retained
			addQueryStats(result.Stats, stats)
			wrote = true
		case pipelineClauseRemove:
			ctx := withMutationClause(ctx, clause)
			retained, err := e.pipelineApplyAdmittedRemove(ctx, rows, clause.text, result, clauses[:idx])
			if err != nil {
				return nil, true, err
			}
			rows = retained
			wrote = true
		case pipelineClauseWith:
			// The execution frame is the authoritative variable owner. It
			// already includes wildcard exports, scoped imports and UNION
			// branches; no syntax reader reconstructs those scopes.
			if name := clause.embeddingCandidate; name != "" {
				if binding, bound := pipelineFrameBinding(ctx, scope, name); !bound {
					if wrapper, ok := ctx.Value(ctxKeyTxStorage).(*transactionStorageWrapper); ok {
						mutated := wrapper.snapshotMutatedNodeIDs()
						if err := e.applyInlineEmbeddingMutations(ctx, mutated); err != nil {
							return nil, true, err
						}
						wrapper.clearMutatedNodeIDs(mutated)
					} else {
						return nil, true, localizedError(localization.CypherCoreEmbeddingTransactionStorageRequired(), nil)
					}
					continue
				} else {
					// The candidate projects the binding the frame resolved, not
					// the EMBEDDING name its own occurrence spells.
					clause = composedPipelineClause(ctx, pipelineClauseWith, "WITH "+binding)
				}
			}
			// Carry imports after an aggregating projection so they do not add
			// grouping or DISTINCT keys. Other WITH clauses project imports in
			// pipelineClausesCarrying.
			carried := pipelineImports(ctx)
			carryAfter := len(carried) > 0 && pipelineClauseAggregates(ctx, clause)
			if source != nil && len(carried) == 0 && idx+1 < len(clauses) && collector == nil {
				if plan := clauseTailFor(ctx, clauses[idx:]).orderedFirst(ctx); plan != nil {
					source = e.pipelineOrderedFirstSource(ctx, source, *plan)
					next, err := pipelineProjectionScope(ctx, scope, clause.text, nil)
					if err != nil {
						return nil, true, err
					}
					scope = next
					continue
				}
			}
			if source != nil && !carryAfter {
				if windowed, supported := e.pipelineWithWindowSource(ctx, source, rows, clause); supported {
					source = profileRuntimeClauseOutputSource(ctx, collector, windowed)
					next, err := pipelineProjectionScope(ctx, scope, clause.text, pipelineImports(ctx))
					if err != nil {
						return nil, true, err
					}
					scope = next
					continue
				}
				if lookupPage != nil && lookupPage.window == idx && lookupPage.orderProperty != "" && lookupPage.stream != nil {
					if windowed, supported := e.pipelineLookupPageWithSource(ctx, source, clause, lookupPage); supported {
						source = profileRuntimeClauseOutputSource(ctx, collector, windowed)
						next, err := pipelineProjectionScope(ctx, scope, clause.text, pipelineImports(ctx))
						if err != nil {
							return nil, true, err
						}
						scope = next
						continue
					}
				}
				if plan, local := parsePipelineRowWith(ctx, clause); local {
					source = profileRuntimeClauseOutputSource(ctx, collector, e.pipelineWithRowSource(ctx, source, plan))
					next, err := pipelineProjectionScope(ctx, scope, clause.text, pipelineImports(ctx))
					if err != nil {
						return nil, true, err
					}
					scope = next
					continue
				}
			}
			if source != nil {
				if !pipelineClauseAggregates(ctx, clause) {
					var completed bool
					rows, completed = materializePipelineSource(ctx, source)
					source = nil
					if !completed {
						return pipelineDecline(ctx, wrote, clause.text)
					}
				}
			}
			if err := e.validatePipelineWithRows(ctx, rows, clause); err != nil {
				return nil, true, err
			}
			// The rows just validated are the clause's input when no
			// stream feeds it.
			rowsValidated := source == nil
			if source == nil {
				source = pipelineRowsSource(rows)
			}
			newRows, ok := e.pipelineApplyWith(ctx, rows, clause, source, rowsValidated)
			source = nil
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			if err := memory.growRows(newRows); err != nil {
				return nil, true, err
			}
			rows = newRows
			next, err := pipelineProjectionScope(ctx, scope, clause.text, pipelineImports(ctx))
			if err != nil {
				return nil, true, err
			}
			scope = next
			if carryAfter {
				carryPipelineImports(rows, scope, carried)
			}
		case pipelineClauseUnwind:
			iteration, found := iterationClauseFor(clause)
			if !found {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			// The statement's leading UNWIND runs on the one row the statement
			// starts with, so the items the statement prepared are that clause's
			// values. Every other UNWIND — a later clause, a repeated one, or one
			// of several input rows — evaluates its own expression here. The
			// preparation is claimed once and released either way.
			var prepared []interface{}
			if idx == 0 && len(rows) == 1 {
				prepared = preparedUnwind
			}
			preparedUnwind = nil
			unwound, consumed, ok := e.pipelineUnwindSource(ctx, rows, clauses[idx:], prepared)
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			scope[iteration.variable] = struct{}{}
			for offset := 1; offset <= consumed; offset++ {
				next, err := pipelineProjectionScope(ctx, scope, clauses[idx+offset].text, pipelineImports(ctx))
				if err != nil {
					return nil, true, err
				}
				scope = next
			}
			idx += consumed
			if idx+1 < len(clauses) && (pipelineClauseAggregates(ctx, clauses[idx+1]) || stream.forClause(ctx, &clauses[idx+1]) != nil) {
				source = profileRuntimeClauseOutputSource(ctx, collector, unwound)
				rows = nil
				continue
			}
			rows, ok = materializePipelineSource(ctx, unwound)
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			if len(rows) > 1 && idx+1 < len(clauses) {
				// The rows the UNWIND made are its own output, handed to the
				// clauses that run once for all of them.
				profileRuntimeClauseOutputRows(ctx, collector, len(rows))
				state := &pipelineRowOutput{wrote: wrote}
				if output != nil {
					state = output
					state.wrote = wrote
				}
				remaining, handled, err := e.runPipelineClauseRows(programCtx, rows, scope, clauses[idx+1:], originalClauses[idx+1:], state, nil)
				if remaining != nil {
					addQueryStats(remaining.Stats, result.Stats)
				}
				return remaining, handled, err
			}
		case pipelineClauseCall:
			callCtx := e.withProcedureNodeDemand(withMutationClause(ctx, clause), clause.text, clauses[idx+1:])
			if idx == 0 && !clause.optional && len(rows) == 1 && len(scope) == 0 {
				if limit, bounded := e.fulltextProcedureTailLimit(ctx, clause.text, clauses[idx+1:]); bounded {
					callCtx = context.WithValue(callCtx, fulltextResultLimitKey{}, limit)
				}
			}
			var newRows []pipelineRow
			var yielded []string
			ok := true
			var err error
			if clause.optional {
				newRows, err = pipelineApplyOptionally(rows, func(row []pipelineRow) ([]pipelineRow, []string, bool, error) {
					rowsOut, names, handled, err := e.pipelineApplyProcedureCall(callCtx, row, clause.text, result.Stats)
					yielded = names
					return rowsOut, names, handled, err
				}, &ok)
			} else {
				newRows, yielded, ok, err = e.pipelineApplyProcedureCall(callCtx, rows, clause.text, result.Stats)
			}
			if err != nil {
				return nil, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			rows = newRows
			if len(yielded) != 0 {
				e.holdRowEntities(ctx, newRows, yielded...)
			}
			for _, name := range yielded {
				scope[name] = struct{}{}
			}
			if name, err := extractProcedureName(ctx, clause.text); err == nil {
				if procedure, found := globalProcedureRegistry.Get(name); found && procedure.Spec.writes() {
					wrote = true
				}
			}
		case pipelineClauseCallSubquery:
			callMetadata := &pipelineCallMetadata{scope: scope, batch: callBatch}
			var newRows []pipelineRow
			var stats *QueryStats
			ok := true
			var err error
			if clause.optional && len(rows) > 0 {
				stats = &QueryStats{}
				newRows, err = pipelineApplyOptionally(rows, func(row []pipelineRow) ([]pipelineRow, []string, bool, error) {
					rowsOut, rowStats, handled, err := e.pipelineApplyCallSubqueryWithMetadata(ctx, row, clause, callMetadata)
					addQueryStats(stats, rowStats)
					return rowsOut, callMetadata.columns, handled, err
				}, &ok)
			} else {
				newRows, stats, ok, err = e.pipelineApplyCallSubqueryWithMetadata(ctx, rows, clause, callMetadata)
			}
			addQueryStats(result.Stats, stats)
			if err != nil {
				return result, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			rows = newRows
			terminalCallColumns = append(terminalCallColumns[:0], callMetadata.columns...)
			for _, name := range callMetadata.columns {
				scope[name] = struct{}{}
			}
			// The CALL clause's effect is the statement-effect owner's answer for
			// the clause that runs: a registered WRITE procedure in the body is a
			// write even though the text carries no updating clause.
			callInfo, infoErr := e.analyzer.Analyze(ctx, clause.text)
			if infoErr != nil {
				return result, true, infoErr
			}
			if callInfo.Writes() || callMetadata.batch != nil {
				wrote = true
			}
		case pipelineClauseForeach:
			stats, err := e.pipelineApplyForeach(ctx, rows, clause)
			if err != nil {
				return nil, true, err
			}
			addQueryStats(result.Stats, stats)
			wrote = true
		case pipelineClauseReturn:
			if stream.forClause(ctx, &clauses[idx]) != nil {
				columns, streamedRows, handled, err := e.pipelineStreamReturn(ctx, stream.forClause(ctx, &clauses[idx]), rows, source, clauses, originalClauses, idx, scope, wrote)
				if !handled || err != nil {
					return nil, handled, err
				}
				result.Columns, result.Rows = columns, streamedRows
				// pipelineStreamReturn records each row it successfully emits,
				// including buffered rows; counting the buffer again doubles it.
				return result, true, nil
			}
			if setup == nil || !setup.validated {
				if err := e.validatePipelineProjectionValues(ctx, rows, clause, "RETURN"); err != nil {
					return nil, true, err
				}
				if setup != nil {
					setup.validated, setup.validation = true, compileProjectionValidationPlans(ctx, projectionExpressions(ctx, clause, "RETURN"))
				}
			} else if err := e.validateProjectionValidationPlans(ctx, rows, setup.validation); err != nil {
				return nil, true, err
			}
			// The rows just validated are the clause's input when no
			// stream feeds it.
			rowsValidated := source == nil
			if source == nil {
				source = pipelineRowsSource(rows)
			}
			// Fused input operators can change clause indexes; each retained
			// syntax node still names its own canonical projection.
			original := clause
			plan := returnProjectionPlanFor(ctx, original.text, original)
			if plan == nil {
				return nil, true, unresolvedStatementError()
			}
			if pageReturn && plan.valid && !plan.star && !plan.hasAggregate && !plan.distinct {
				final, ok := e.pipelineApplyReturnPageSource(ctx, plan, source, lookupPage)
				source = nil
				if !ok {
					if failure := getExpressionFailure(ctx); failure != nil && final != nil {
						return final, true, failure
					}
					return pipelineDecline(ctx, wrote, clause.text)
				}
				result.Columns, result.Rows = final.Columns, final.Rows
				profileRuntimeClauseOutputRows(ctx, collector, len(final.Rows))
				return result, true, nil
			}
			final, ok := e.pipelineApplyReturnPlan(ctx, rows, plan, source, rowsValidated)
			source = nil
			if !ok {
				if failure := getExpressionFailure(ctx); failure != nil && final != nil {

					return final, true, failure
				}
				return pipelineDecline(ctx, wrote, clause.text)
			}

			result.Columns = final.Columns
			result.Rows = final.Rows
			profileRuntimeClauseOutputRows(ctx, collector, len(final.Rows))
			// RETURN is always last.
			return result, true, nil
		}
		if collector != nil && profileRuntimeClauseRunsRows(clause.kind) {
			profileRuntimeClauseOutputRows(ctx, collector, len(rows))
		}
		_ = idx
	}
	if source != nil {
		var completed bool
		rows, completed = materializePipelineSource(ctx, source)
		if !completed {
			return pipelineDecline(ctx, wrote, "end of pipeline")
		}
	}
	// A statement ending with a write has no columns and no rows, as in
	// Neo4j (#676).
	if output != nil {
		output.rows = rows
		output.scope = scope
		output.own = own
		output.wrote = wrote
	}
	if output == nil && len(clauses) > 0 && clauses[len(clauses)-1].kind == pipelineClauseCallSubquery {
		// A terminal CALL contributes its columns only when its body returns.
		body, retained := callBodyFromSyntax(clauses[len(clauses)-1])
		if retained && queryBodyReturns(body) {
			result = callPipelineResultFromRows(rows, nil, result.Stats, terminalCallColumns)
		}
	}
	return result, true, nil
}

// pipelineItemUnevaluable records that a RETURN, WITH or UNWIND item can't
// be evaluated (neither the row evaluator nor the shared evaluator handles
// it), unless an expression error is already recorded. The statement fails:
// another route would not evaluate the item either, and the older UNWIND and
// WITH routes run only part of a statement the pipeline started. Subquery
// expressions (EXISTS / COUNT / COLLECT { … }) are row values like any other
// (evaluateRowExpressionWithContext), so they have no route of their own.
func pipelineItemUnevaluable(ctx context.Context, expr string) {
	if getExpressionFailure(ctx) != nil {
		return
	}
	recordExpressionFailure(ctx, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax",
		localization.CypherCoreExpressionUnevaluable(strings.TrimSpace(expr))))
}

// pipelineDecline is the pipeline's "shape unsupported" answer. Before any
// clause has written it hands the statement to the other routes; once a
// clause has written (CREATE, MERGE, DELETE, SET, REMOVE, FOREACH) the
// statement cannot be run again by another route - that would repeat the
// writes - so it is an error instead.
func pipelineDecline(ctx context.Context, wrote bool, clause string) (*ExecuteResult, bool, error) {
	// A clause that stopped on an expression error doesn't decline: the error
	// is the statement's, and no other route runs the statement instead.
	if failure := getExpressionFailure(ctx); failure != nil {
		return nil, true, failure
	}
	if wrote {
		return nil, true, localizedError(localization.CypherInvariantsPipelineDeclinedAfterWrite(clause), nil)
	}
	return nil, false, nil
}

// pipelineReadsImportedBinding consumes the admitted program's binding uses,
// including expanded wildcard reads. A local declaration does not become an
// input dependency merely because its spelling matches an enclosing variable.
func (e *StorageExecutor) pipelineReadsImportedBinding(ctx context.Context, clauses []pipelineClause) (bool, error) {
	contextBindings := valueBindingsFromContext(ctx)
	if len(e.fabricRecordBindings) == 0 && len(contextBindings) == 0 || len(clauses) == 0 {
		return false, nil
	}
	program, ok := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram)
	if !ok || !boundStatementAddresses(program, clauses[0].syntax) {
		return false, unresolvedStatementError()
	}
	first, _ := clauses[0].syntax.Span()
	_, last := clauses[len(clauses)-1].syntax.Span()
	for _, use := range program.uses {
		if use.clauseStart < first || use.clauseEnd > last || strings.HasPrefix(use.name, "$") {
			continue
		}
		_, imported := e.fabricRecordBindings[use.name]
		if !imported && clauses[0].kind != pipelineClauseCallSubquery {
			_, imported = contextBindings[use.name]
		}
		if !imported {
			continue
		}
		if use.binding == 0 || int(use.binding) > len(program.bindings) {
			return false, unresolvedStatementError()
		}
		definition := program.bindings[int(use.binding)-1]
		if definition.start < first || definition.end > last {
			return true, nil
		}
	}
	return false, nil
}

func pipelineHasClauseKind(clauses []pipelineClause, kind pipelineClauseKind) bool {
	for _, clause := range clauses {
		if clause.kind == kind {
			return true
		}
	}
	return false
}

func normalizePipelineWhitespace(query string) string {
	if strings.IndexFunc(query, cyphertext.NonCanonicalWhitespace) < 0 {
		return strings.TrimSpace(query)
	}
	var normalized strings.Builder
	normalized.Grow(len(query))
	spacePending := false
	for index := 0; index < len(query); index++ {
		character := query[index]
		if isCypherQuoteByte(character) {
			if spacePending && normalized.Len() > 0 {
				normalized.WriteByte(' ')
			}
			spacePending = false
			end := skipCypherQuotedText(query, index, character)
			normalized.WriteString(query[index:end])
			index = end - 1
			continue
		}
		if cyphertext.IsWhitespaceAt(query, index) {
			spacePending = normalized.Len() > 0
			continue
		}
		if spacePending {
			normalized.WriteByte(' ')
			spacePending = false
		}
		normalized.WriteByte(character)
	}
	return strings.TrimSpace(normalized.String())
}

// ---- clause appliers ----

func (e *StorageExecutor) pipelineApplyOptionalMatch(ctx context.Context, rows []pipelineRow, clause string) ([]pipelineRow, error) {
	shape := optionalMatchShapeFor(ctx, clause)
	if shape.repeatable {
		ctx = withRepeatableElements(ctx)
	}
	if shape.shortest {
		if shortest, ok, err := e.parseShortestPathMatch(ctx, shape.body); ok || err != nil {
			if err != nil {
				return nil, err
			}
			return e.pipelineApplyShortestPathMatch(ctx, rows, shortest, true)
		}
	}
	if err := validateBoundNodeVariables(rows, shape.variables); err != nil {
		return nil, err
	}
	optionalClause := optionalMatchClausesFor(ctx, shape.body)
	if len(optionalClause) != 1 {
		return nil, localizedError(localization.CypherCoreOptionalMatchRequired(), nil)
	}
	// Convert every row, then left-outer-join the clause in one call: each
	// output row starts from a full copy of its input row, in input order.
	traversalRows := make([]traversalOptRow, 0, len(rows))
	for _, row := range rows {
		traversalRow := traversalOptRow{
			nodes: make(map[string]*storage.Node),
			rels:  make(map[string]*storage.Edge),
		}
		for name, value := range row {
			switch entity := value.(type) {
			case *storage.Node:
				traversalRow.nodes[name] = entity
			case *storage.Edge:
				traversalRow.rels[name] = entity
			default:
				if value == nil {
					if _, isNodeBinding := shape.nodes[name]; isNodeBinding {
						traversalRow.nodes[name] = nil
						continue
					}
					if _, isRelationshipBinding := shape.relationships[name]; isRelationshipBinding {
						traversalRow.rels[name] = nil
						continue
					}
				}
				if traversalRow.values == nil {
					traversalRow.values = make(map[string]interface{})
				}
				traversalRow.values[name] = value
			}
		}
		traversalRows = append(traversalRows, traversalRow)
	}

	expanded, err := e.applyTraversalOptionalClause(ctx, traversalRows, optionalClause[0])
	if err != nil {
		return nil, err
	}
	out := make([]pipelineRow, 0, len(expanded))
	for _, expandedRow := range expanded {
		joined := make(pipelineRow, len(expandedRow.nodes)+len(expandedRow.rels)+len(expandedRow.values))
		for name, node := range expandedRow.nodes {
			if node == nil {
				joined[name] = nil
			} else {
				joined[name] = node
			}
		}
		for name, relationship := range expandedRow.rels {
			if relationship == nil {
				joined[name] = nil
			} else {
				joined[name] = relationship
			}
		}
		for name, value := range expandedRow.values {
			joined[name] = value
		}
		out = append(out, joined)
	}
	return out, nil
}

// pipelineApplyMatch runs MATCH for each current binding row and expands rows
// by the matched combinations. Returns (newRows, true, nil) on success. If a
// MATCH in the middle of a pipeline binds zero rows, it does NOT fail — it
// just zeros out the pipeline (matches Neo4j semantics for chained MATCH).
func (e *StorageExecutor) pipelineApplyMatch(ctx context.Context, rows []pipelineRow, clause string) ([]pipelineRow, bool, error) {
	return e.pipelineApplyMatchWithHint(ctx, rows, clause, pipelineMatchPhysicalHint{limit: -1, earlyLimit: -1})
}

func (e *StorageExecutor) pipelineApplyMatchWithHint(ctx context.Context, rows []pipelineRow, clause string, hint pipelineMatchPhysicalHint) ([]pipelineRow, bool, error) {
	return e.pipelineApplyMatchShape(ctx, rows, matchClauseShapeFor(ctx, clause), hint)
}

func (e *StorageExecutor) pipelineApplyMatchShape(ctx context.Context, rows []pipelineRow, shape *matchClauseShape, hint pipelineMatchPhysicalHint) ([]pipelineRow, bool, error) {
	if shape.repeatable {
		ctx = withRepeatableElements(ctx)
	}
	if err := validateBoundNodeVariables(rows, shape.variables); err != nil {
		return nil, true, err
	}
	if shape.shortest {
		if shortest, ok, err := e.parseShortestPathMatch(ctx, shape.body); ok || err != nil {
			if err != nil {
				return nil, true, err
			}
			expanded, err := e.pipelineApplyShortestPathMatch(ctx, rows, shortest, false)
			return expanded, true, err
		}
	}
	if shape.quantified {
		if quantified, ok, err := parseQuantifiedPathMatch(ctx, shape.body); ok || err != nil {
			if err != nil {
				return nil, true, err
			}
			expanded, err := e.pipelineApplyQuantifiedPathMatch(ctx, rows, quantified)
			return expanded, true, err
		}
	}
	if shape.prefixedPath {
		for index, part := range shape.parts {
			if index == len(shape.parts)-1 && shape.where != "" {
				part += " WHERE " + shape.where
			}
			expanded, handled, err := e.pipelineApplyMatch(ctx, rows, "MATCH "+part)
			if !handled || err != nil {
				return expanded, handled, err
			}
			rows = expanded
		}
		return rows, true, nil
	}
	if product, supported, err := e.pipelineNodeProductSource(ctx, rows, shape); supported || err != nil {
		if err != nil {
			return nil, true, err
		}
		expanded, resolved := materializePipelineSource(ctx, product)
		if !resolved {
			return nil, true, getExpressionFailure(ctx)
		}
		return expanded, true, nil
	}
	if len(shape.parts) > 1 || shape.anonymousNode {
		return e.pipelineApplyMatchProduct(ctx, rows, shape.parts, shape.where)
	}
	if expanded, ok, err := e.pipelineApplyBoundRelationshipListMatch(ctx, rows, shape); ok || err != nil {
		return expanded, ok, err
	}
	if expanded, ok, err := e.pipelineApplyInitialTraversalMatch(ctx, rows, shape, hint); ok || err != nil {
		return expanded, ok, err
	}
	if expanded, ok, err := e.pipelineApplyInitialNodeMatch(ctx, rows, shape, hint); ok || err != nil {
		return expanded, ok, err
	}
	if expanded, ok := e.pipelineApplyChainedMatch(ctx, rows, shape); ok {
		return expanded, true, nil
	}

	return nil, false, nil
}

func pipelineBindingValuesEqual(left, right interface{}) bool {
	switch typed := left.(type) {
	case *storage.Node:
		other, ok := right.(*storage.Node)
		return ok && typed != nil && other != nil && typed.Identity() == other.Identity()
	case *storage.Edge:
		other, ok := right.(*storage.Edge)
		return ok && typed != nil && other != nil && typed.Identity() == other.Identity()
	default:
		return reflect.DeepEqual(left, right)
	}
}

func (e *StorageExecutor) pipelineApplyInitialNodeMatch(ctx context.Context, rows []pipelineRow, shape *matchClauseShape, hint pipelineMatchPhysicalHint) ([]pipelineRow, bool, error) {
	if len(rows) == 0 {
		return rows, true, nil
	}
	if !shape.singleNode || shape.node.variable == "" {
		return nil, false, nil
	}
	pattern, whereClause, pathVariable := shape.nodePattern, shape.condition, shape.pathVariable
	type initialCandidates struct {
		nodes        []*storage.Node
		whereApplied bool
	}
	candidateCache := make(map[string]initialCandidates)
	template := e.pipelineNodeMatchTemplateFor(ctx, shape.clause)
	whereReads := textReferencesFor(ctx, whereClause)
	// The path can expose the node through nodes(path), beyond demand on the
	// node variable. Keep its complete image when the path is read as a value;
	// unrelated named paths retain projected scans. A WHERE that reads the path
	// is tested where the path is bound; the candidates are collected without it.
	rowHint, candidateWhere, whereReadsPath := hint, whereClause, false
	if pathVariable != "" {
		_, pathDemandComplete := pipelineTailDemand(pathVariable, hint.readTail, nil)
		if whereReadsPath = whereReads.has(pathVariable); whereReadsPath {
			candidateWhere = ""
		}
		if !pathDemandComplete || whereReadsPath {
			rowHint.readTail = nil
		}
	}
	// The predicate is prepared once for the clause's rows and candidates.
	predicateParams := getParamsFromContext(ctx)
	var predicatePlan *rowPredicatePlan
	var membership compiledRowMemberships
	if whereClause != "" {
		if planned := planRowPredicate(whereClause); planned != nil && planned.complete {
			predicatePlan = planned
			membership.prepareStable(ctx, &planned.root, compiledRowScope{parameters: predicateParams})
		}
	}
	out := make([]pipelineRow, 0, len(rows))
	for _, row := range rows {
		materializedWhere := whereClause
		// The pattern parsed once and its properties evaluated for the row;
		// the text route for a row the template can't evaluate.
		nodePattern, templated, parseErr := template.node(ctx, e, row)
		if parseErr != nil {
			return nil, true, parseErr
		}
		if !templated {
			rowCtx := withValueBindings(ctx, row)
			materializedPattern := pattern
			nodePattern, parseErr = e.parseNodePattern(rowCtx, materializedPattern)
			if parseErr != nil {
				return nil, true, parseErr
			}
		}
		if bound, exists := row[nodePattern.variable]; exists {
			node, isNode := bound.(*storage.Node)
			if !isNode || node == nil || !e.pipelineNodeMatchesPattern(ctx, node, nodePattern) {
				continue
			}
			// The WHERE sees the path too (WHERE length(p) = 0).
			bound := e.pipelineBindZeroLengthPath(ctx, row, pathVariable, node)
			if materializedWhere == "" || e.evaluateMatchWhereCondition(ctx, materializedWhere, map[string]interface{}(bound)) {
				out = append(out, bound)
			}
			continue
		}
		// Only a later row can ask for the same candidates again, and only while
		// nothing but the pattern's properties tells the rows apart.
		candidateHint, reusable := rowHint, templated && len(rows) > 1 && !whereReadsPath
		for name := range row {
			if name != nodePattern.variable && whereReads.has(name) {
				reusable = false
				candidateHint.earlyLimit = -1
				break
			}
		}
		cacheKey := ""
		if reusable {
			if propsKey, keyed := pipelinePropertiesKey(nodePattern.properties); keyed {
				cacheKey = "\x03" + propsKey
			}
		}
		candidates, cached := candidateCache[cacheKey]
		if cacheKey == "" || !cached {
			var err error
			candidates.nodes, candidates.whereApplied, err = e.collectPipelineInitialNodeCandidates(withValueBindings(ctx, row), nodePattern, candidateWhere, candidateHint)
			if err != nil {
				return nil, true, err
			}
			if cacheKey != "" {
				candidateCache[cacheKey] = candidates
			}
		}
		if candidates.whereApplied {
			materializedWhere = ""
		}
		// The predicate is tested on one row reused for every candidate; a
		// row is built only for a candidate that passes.
		var probe pipelineRow
		for _, node := range candidates.nodes {
			// An index seek or scan only discovers candidates: the pattern
			// decides which of them a row may carry, so nodes hidden by query
			// memory never become MATCH rows.
			if !e.pipelineNodeMatchesPattern(ctx, node, nodePattern) {
				continue
			}
			var path interface{}
			if pathVariable != "" {
				path = e.pathToMapContext(ctx, PathResult{Nodes: []*storage.Node{node}})
			}
			if materializedWhere != "" {
				if probe == nil {
					probe = make(pipelineRow, len(row)+2)
					for name, value := range row {
						probe[name] = value
					}
				}
				probe[nodePattern.variable] = node
				if pathVariable != "" {
					probe[pathVariable] = path
				}
				if predicatePlan != nil {
					if !e.evaluateRowPredicatePartScope(ctx, &predicatePlan.root, compiledRowScope{values: map[string]interface{}(probe), parameters: predicateParams}, &membership) {
						continue
					}
				} else if !e.evaluateMatchWhereCondition(ctx, materializedWhere, map[string]interface{}(probe)) {
					continue
				}
			}
			joined := make(pipelineRow, len(row)+2)
			for name, value := range row {
				joined[name] = value
			}
			joined[nodePattern.variable] = node
			if pathVariable != "" {
				joined[pathVariable] = path
			}
			out = append(out, joined)
		}
	}
	return out, true, nil
}

func (e *StorageExecutor) pipelineBindZeroLengthPath(ctx context.Context, row pipelineRow, variable string, node *storage.Node) pipelineRow {
	if variable == "" {
		return row
	}
	joined := make(pipelineRow, len(row)+1)
	for name, value := range row {
		joined[name] = value
	}
	joined[variable] = e.pathToMapContext(ctx, PathResult{Nodes: []*storage.Node{node}})
	return joined
}

// replaceQualifiedReferenceOutsideQuotes replaces a complete dotted row
// reference without rewriting string literals, longer identifiers, or a
// property access rooted at the reference. replaceIdentifierOutsideQuotes is
// intentionally token-oriented and therefore cannot match a dotted name.
func replaceQualifiedReferenceOutsideQuotes(input, reference, replacement string) string {
	return replaceQualifiedReferenceOutsideQuotesUnless(input, reference, replacement, nil, "")
}

// replaceQualifiedReferenceOutsideQuotesUnless is
// replaceQualifiedReferenceOutsideQuotes that leaves the occurrences that
// read a local variable named variable, the reference's root (locals.keeps).
func replaceQualifiedReferenceOutsideQuotesUnless(input, reference, replacement string, locals *localOccurrences, variable string) string {
	if reference == "" || !strings.Contains(input, reference) {
		return input
	}
	if locals != nil && !locals.binds(variable) {
		locals = nil
	}
	var output strings.Builder
	output.Grow(len(input) + len(replacement))
	for index := 0; index < len(input); {
		if end, quoted := skipCypherLexicalToken(input, index); quoted {
			output.WriteString(input[index:end])
			index = end
			continue
		}
		character := input[index]
		end := index + len(reference)
		if end <= len(input) && input[index:end] == reference &&
			(index == 0 || (!cyphertext.NamePartAt(input, index-1) && input[index-1] != '.')) &&
			(end == len(input) || (!cyphertext.NamePartAt(input, end) && input[end] != '.')) &&
			(locals == nil || !locals.keeps(input, variable, index)) {
			output.WriteString(replacement)
			index = end
			continue
		}
		output.WriteByte(character)
		index++
	}
	return output.String()
}

// whereIsSimpleIndexedIn reports whether a WHERE is exactly
// <variable>.<property> IN <parameter or literal list>, the form the IN-list
// plan answers completely.
func (e *StorageExecutor) whereIsSimpleIndexedIn(ctx context.Context, variable, whereClause string, params map[string]interface{}) bool {
	_, ok := e.inSeekValues(ctx, nodeSeekPlanFor(ctx, whereClause, variable).wholeIn(ctx), params)
	return ok
}

// collectPipelineInitialNodeCandidates chooses an indexed seed whenever one
// of the shared property-index operators can safely narrow the MATCH, and
// streams the label otherwise. The complete predicate is still evaluated
// after the join, so these operators only affect the physical seed source and
// never the logical result.
type pipelinePrefetchedNodeCandidatesKey struct{}

func (e *StorageExecutor) collectPipelineInitialNodeCandidates(ctx context.Context, nodePattern nodePatternInfo, whereClause string, hint pipelineMatchPhysicalHint) (nodes []*storage.Node, whereApplied bool, err error) {
	if nodes := e.prefetchedPipelineCandidates(ctx, nodePattern); nodes != nil {
		return nodes, false, nil
	}
	// A property equal to null matches no node ({id: null}, nothing equals
	// null): no index seek or label scan can find one.
	for _, value := range nodePattern.properties {
		if value == nil {
			return nil, false, nil
		}
	}
	if matchNodeHasDirectWrite(ctx, nodePattern.variable, hint.writeTail) {
		props := nodePattern.properties
		// One stable equality conjunct is enough to narrow the current-store
		// candidates. The complete WHERE remains on the row after admission.
		for _, term := range splitTopLevelAndConjuncts(ctx, whereClause) {
			if property, value, keyed := e.parseSimpleIndexedEquality(ctx, nodePattern.variable, term); keyed {
				props = make(map[string]any, len(nodePattern.properties)+1)
				for name, value := range nodePattern.properties {
					props[name] = value
				}
				props[property] = value
				break
			}
		}
		if len(props) > 0 {
			if err := e.prepareNewPropertyTargets(ctx, e.getStorage(ctx), nodePattern.labels, props); err != nil {
				return nil, false, err
			}
		}
	}
	nodes, whereApplied, used, err := e.collectPipelineIndexedNodeCandidates(ctx, nodePattern, whereClause, hint)
	if err != nil || used {
		return nodes, whereApplied, err
	}
	properties, streamingWhere, projection, keysOnly := e.pipelineLabelScanArguments(ctx, nodePattern, whereClause, hint)
	nodes, err = e.collectNodesWithStreamingProjection(ctx, nodePattern.labels, properties, nodePattern.variable, streamingWhere, hint.earlyLimit, projection, keysOnly)
	if len(nodePattern.properties) > 0 {
		e.markMergeScanFallbackUsed()
	}
	return nodes, false, err
}

// visitPipelineInitialNodeCandidates is collectPipelineInitialNodeCandidates
// for a MATCH whose rows are consumed as they are made (#939): the
// candidates go to visit as the scan reads them, so the scan advances only
// as far as the rows consumed. An indexed seed is read first, as there.
// visit returning storage.ErrIterationStopped ends the scan without error.
func (e *StorageExecutor) visitPipelineInitialNodeCandidates(ctx context.Context, nodePattern nodePatternInfo, hint pipelineMatchPhysicalHint, visit func(*storage.Node) error) error {
	// A streamed MATCH is the statement's first clause, over one row, so
	// no batch prefetch applies to it (prefetchedPipelineCandidates).
	nodes, _, used, err := e.collectPipelineIndexedNodeCandidates(ctx, nodePattern, "", hint)
	if err != nil {
		return err
	}
	if used {
		return visitNodeList(nodes, visit)
	}
	properties, streamingWhere, projection, keysOnly := e.pipelineLabelScanArguments(ctx, nodePattern, "", hint)
	err = e.visitNodesWithStreamingProjection(ctx, nodePattern.labels, properties, nodePattern.variable, streamingWhere, hint.earlyLimit, projection, nil, visit, keysOnly)
	if len(nodePattern.properties) > 0 {
		e.markMergeScanFallbackUsed()
	}
	return err
}

// prefetchedPipelineCandidates are the nodes a batch prefetch already found
// for a one-label, one-property pattern, in a list of the caller's own, or
// nil when it found none.
func (e *StorageExecutor) prefetchedPipelineCandidates(ctx context.Context, nodePattern nodePatternInfo) []*storage.Node {
	prefetched, ok := ctx.Value(pipelinePrefetchedNodeCandidatesKey{}).(nodeBatchCandidates)
	if !ok || len(nodePattern.labels) != 1 || len(nodePattern.properties) != 1 {
		return nil
	}
	for property, value := range nodePattern.properties {
		key := nodeBatchMatchKey{label: nodePattern.labels[0], prop: property}
		var nodes []*storage.Node
		for _, node := range prefetched[key][propEqKeyBatch(value)] {
			if node != nil && e.pipelineNodeMatchesPattern(ctx, node, nodePattern) {
				nodes = append(nodes, node)
			}
		}
		return nodes
	}
	return nil
}

// pipelineLabelScanArguments are the filters and projection of the label
// (or label-less) scan that seeds a MATCH no index narrows.
func (e *StorageExecutor) pipelineLabelScanArguments(ctx context.Context, nodePattern nodePatternInfo, whereClause string, hint pipelineMatchPhysicalHint) (properties map[string]interface{}, streamingWhere string, projection []string, keysOnly bool) {
	if hint.earlyLimit > 0 {
		streamingWhere = whereClause
	}
	properties = nodePattern.properties
	if len(nodePattern.labels) == 0 && streamingWhere == "" {
		// The rows are filtered by the WHERE afterwards; its top-level
		// equalities still let a label-less scan skip the nodes that can't
		// match before decoding them (#857).
		properties = e.scanRequiredProperties(ctx, properties, nodePattern.variable, whereClause)
	}
	projection, projected, keysOnly := pipelineLabelScanProjectionForHint(ctx, nodePattern, whereClause, hint)
	if !projected {
		projection = nil
	} else if len(nodePattern.labels) > 0 && len(properties) == 0 && whereClause != "" && streamingWhere == "" && hint.limit <= 0 {
		properties = e.requiredLabelEquality(ctx, nodePattern.variable, whereClause)
	}
	return properties, streamingWhere, projection, keysOnly
}

// pipelineApplyChainedMatch expands a MATCH against graph bindings already in
// each row. It is the pipeline adapter around the shared traversal operator:
// node and relationship identity conflicts are rejected during the join, and
// WHERE is evaluated once against the complete joined row.
func (e *StorageExecutor) pipelineApplyChainedMatch(ctx context.Context, rows []pipelineRow, shape *matchClauseShape) ([]pipelineRow, bool) {
	if len(rows) == 0 {
		return nil, false
	}
	patternBindings := make(map[string]struct{})
	for _, variable := range extractNodeVariables(matchPatternStructure(ctx, shape.body)) {
		patternBindings[variable] = struct{}{}
	}
	for _, variable := range extractRelationshipVariables(matchPatternStructure(ctx, shape.body)) {
		patternBindings[variable] = struct{}{}
	}
	hasGraphBinding := false
	for _, row := range rows {
		for name, value := range row {
			if _, referenced := patternBindings[name]; !referenced {
				continue
			}
			switch value.(type) {
			case *storage.Node, *storage.Edge:
				hasGraphBinding = true
			}
		}
	}
	if !hasGraphBinding {
		return nil, false
	}

	// executeChainedMatch runs one pattern part. A MATCH of several parts
	// ((a)-->(x), (b)-->(x)) needs its relationships distinct across the
	// parts, which the MATCH executor below enforces.
	if len(shape.parts) != 1 || !shape.relationship {
		return nil, false
	}
	pattern, whereClause := shape.pattern, shape.condition
	out := make([]pipelineRow, 0, len(rows))
	for _, row := range rows {
		nodes := make(binding)
		relationships := make(relationshipBinding)
		for name, value := range row {
			switch entity := value.(type) {
			case *storage.Node:
				if entity != nil {
					nodes[name] = entity
				}
			case *storage.Edge:
				if entity != nil {
					relationships[name] = entity
				}
			}
		}
		joinedNodes, joinedRelationships := e.executeChainedMatch(withValueBindings(ctx, row), pattern, []binding{nodes}, []relationshipBinding{relationships})
		for index, nodeBindings := range joinedNodes {
			joined := make(pipelineRow, util.SafePreallocSum(len(row), len(nodeBindings)))
			for name, value := range row {
				joined[name] = value
			}
			for name, node := range nodeBindings {
				joined[name] = node
			}
			if index < len(joinedRelationships) {
				for name, relationship := range joinedRelationships[index] {
					joined[name] = relationship
				}
			}
			if whereClause == "" || e.evaluateWithWhereCondition(ctx, whereClause, map[string]interface{}(joined)) {
				out = append(out, joined)
			}
		}
	}
	return out, true
}

func (e *StorageExecutor) pipelineApplyBoundRelationshipListMatch(ctx context.Context, rows []pipelineRow, shape *matchClauseShape) ([]pipelineRow, bool, error) {
	if shape.relationshipList == "" {
		return nil, false, nil
	}
	pattern, whereClause := shape.pattern, shape.condition
	for _, row := range rows {
		if _, exists := row[shape.relationshipList]; !exists {
			return nil, false, nil
		}
	}
	if hasQuantifiedGroup(pattern) || e.isChainedPattern(normalizeAnonymousTraversalRelationships(pattern)) {
		return nil, false, nil
	}

	store := e.getStorage(ctx)
	out := make([]pipelineRow, 0, len(rows))
	for _, row := range rows {

		relationships, ok := pipelineRelationshipList(row[shape.relationshipList])
		if !ok || len(relationships) == 0 || !repeatableElements(ctx) && relationshipListReusesEdge(relationships) {
			continue
		}
		rowCtx, prepared, err := e.bindPatternProperties(ctx, pattern, row)
		if err != nil {
			return nil, true, err
		}
		match := e.parseTraversalPattern(rowCtx, prepared)
		if match == nil {
			return nil, true, getExpressionFailure(ctx)
		}

		for _, endpoints := range traceRelationshipList(relationships, match.Relationship.Direction) {
			startID, startValid := endpoints[0].NodeLookupID(store)
			endID, endValid := endpoints[1].NodeLookupID(store)
			if !startValid || !endValid {
				continue
			}
			start, startErr := e.getQueryNode(ctx, store, startID)
			end, endErr := e.getQueryNode(ctx, store, endID)
			if startErr != nil || endErr != nil || start == nil || end == nil ||
				!e.pipelineNodeMatchesPattern(ctx, start, match.StartNode) || !e.pipelineNodeMatchesPattern(ctx, end, match.EndNode) {
				continue
			}
			if bound, exists := row[match.StartNode.variable]; exists {
				boundNode, isNode := bound.(*storage.Node)
				if !isNode || boundNode == nil || boundNode.Identity() != start.Identity() {
					continue
				}
			}
			if bound, exists := row[match.EndNode.variable]; exists {
				boundNode, isNode := bound.(*storage.Node)
				if !isNode || boundNode == nil || boundNode.Identity() != end.Identity() {
					continue
				}
			}
			expanded := make(pipelineRow, util.SafePreallocSum(len(row), 2))
			for name, value := range row {
				expanded[name] = value
			}
			if match.StartNode.variable != "" {
				expanded[match.StartNode.variable] = start
			}
			if match.EndNode.variable != "" {
				expanded[match.EndNode.variable] = end
			}
			if whereClause != "" && !e.evaluateMatchWhereCondition(ctx, whereClause, map[string]interface{}(expanded)) {
				continue
			}
			out = append(out, expanded)
		}
	}
	if failure := getExpressionFailure(ctx); failure != nil {
		return nil, true, failure
	}
	return out, true, nil
}

func pipelineRelationshipList(value interface{}) ([]*storage.Edge, bool) {
	switch relationships := value.(type) {
	case []*storage.Edge:
		return relationships, true
	case []interface{}:
		result := make([]*storage.Edge, len(relationships))
		for index, value := range relationships {
			relationship, ok := value.(*storage.Edge)
			if !ok || relationship == nil {
				return nil, false
			}
			result[index] = relationship
		}
		return result, true
	default:
		return nil, false
	}
}

func relationshipListReusesEdge(relationships []*storage.Edge) bool {
	seen := make(map[storage.EntityIdentity]struct{}, len(relationships))
	for _, relationship := range relationships {
		if relationship == nil {
			return true
		}
		if _, exists := seen[relationship.Identity()]; exists {
			return true
		}
		seen[relationship.Identity()] = struct{}{}
	}
	return false
}

func traceRelationshipList(relationships []*storage.Edge, direction string) [][2]storage.EntityIdentity {
	if len(relationships) == 0 {
		return nil
	}
	starts := [][2]storage.EntityIdentity{{relationships[0].StartIdentity(), relationships[0].EndIdentity()}}
	if direction == "incoming" {
		starts[0] = [2]storage.EntityIdentity{relationships[0].EndIdentity(), relationships[0].StartIdentity()}
	} else if direction == "both" && relationships[0].StartIdentity() != relationships[0].EndIdentity() {
		starts = append(starts, [2]storage.EntityIdentity{relationships[0].EndIdentity(), relationships[0].StartIdentity()})
	}
	for _, relationship := range relationships[1:] {
		next := starts[:0]
		for _, endpoints := range starts {
			switch direction {
			case "outgoing":
				if endpoints[1] == relationship.StartIdentity() {
					next = append(next, [2]storage.EntityIdentity{endpoints[0], relationship.EndIdentity()})
				}
			case "incoming":
				if endpoints[1] == relationship.EndIdentity() {
					next = append(next, [2]storage.EntityIdentity{endpoints[0], relationship.StartIdentity()})
				}
			default:
				if endpoints[1] == relationship.StartIdentity() {
					next = append(next, [2]storage.EntityIdentity{endpoints[0], relationship.EndIdentity()})
				}
				if endpoints[1] == relationship.EndIdentity() && relationship.StartIdentity() != relationship.EndIdentity() {
					next = append(next, [2]storage.EntityIdentity{endpoints[0], relationship.StartIdentity()})
				}
			}
		}
		starts = next
	}
	return starts
}

// pipelineNodeMatchesPattern is the one acceptance test of a MATCH node
// pattern: a row may carry node only when it has the pattern's labels and
// properties and query memory shows it. Internal system nodes (labels
// starting with "_") hold the database's own records and are hidden by
// shouldHideSystemNodes unless the active database is the system namespace,
// whichever route found the node (label scan, index seek, prefetch or a row
// bound earlier).
func (e *StorageExecutor) pipelineNodeMatchesPattern(ctx context.Context, node *storage.Node, pattern nodePatternInfo) bool {
	if isSystemNode(node) && shouldHideSystemNodes(e.getStorage(ctx)) {
		return false
	}
	return e.rejectCandidate(ctx, node, mergeNodeHasLabels(node, pattern.labels) && e.nodeMatchesProps(node, pattern.properties))
}

// precededByOptionalKeyword reports whether the clause keyword at position in
// cypher follows the keyword OPTIONAL (OPTIONAL MATCH, OPTIONAL CALL), not a
// variable named optional. It doesn't allocate.
func precededByOptionalKeyword(ctx context.Context, cypher string, position int) bool {
	start := keywordsBefore(cypher, position, "OPTIONAL")
	return start >= 0 && !clauseKeywordUsedAsName(ctx, cypher, start, start+len("OPTIONAL"), "OPTIONAL")
}

// keywordsBefore returns the index of words' first word when the words, in
// order, end s before position as whole words (case-insensitive; whitespace
// before position and between them is skipped), or -1: MERGE's ON before
// CREATE, MATCH or SET, OPTIONAL before MATCH, DETACH before DELETE. A name
// ending in a word (reason, season, friends, autocommit) doesn't end with
// it. It doesn't allocate.
func keywordsBefore(s string, position int, words ...string) int {
	end := position
	for w := len(words) - 1; w >= 0; w-- {
		end = len(strings.TrimRightFunc(s[:end], cyphertext.IsWhitespace))
		start := end - len(words[w])
		if start < 0 || !equalFoldASCII(s[start:end], words[w]) || start > 0 && cyphertext.NamePartAt(s, start-1) {
			return -1
		}
		end = start
	}
	return end
}

// pipelineFrameBinding uses the execution frame and its existing identifier
// translation. It does not reconstruct CALL, UNION or wildcard scopes.
func pipelineFrameBinding(ctx context.Context, scope map[string]struct{}, name string) (string, bool) {
	if _, bound := scope[name]; bound {
		return name, true
	}
	if names, _ := ctx.Value(quotedVariablesKey{}).(*quotedVariableNames); names != nil {
		for internal, original := range names.internal {
			if original.name == name {
				if _, bound := scope[internal]; bound {
					return internal, true
				}
			}
		}
	}
	return name, false
}
