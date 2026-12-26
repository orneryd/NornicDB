package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/search"
)

// procedureNodeDemand is what the statement around a search procedure's call
// reads of the rows it yields. The zero value is every column with whole nodes.
type procedureNodeDemand struct {
	// read is how much of the yielded node is used, and properties the
	// properties it names (search.HitNodeProperties).
	read       search.HitNodeRead
	properties []string
	// anonymous is whether not even the node's identity is read, only that it is
	// a node: the rows can share one.
	anonymous bool
	// columns are the result columns the YIELD names; nil is every one.
	columns map[string]struct{}
	// page is how many of its first rows a search procedure needs to yield, 0 for all
	// (searchProcedureTailLimit).
	page int
}

type procedureNodeDemandKey struct{}

// pagedHits is how many of count hits page leaves to be read: all of them without a
// page, or when their scores are not in the order the page relies on.
func (demand procedureNodeDemand) pagedHits(count int, score func(int) float64) int {
	if demand.page <= 0 {
		return count
	}
	return search.ScoredPage(demand.page, count, score)
}

// nodeDemandProcedures are the procedures that yield a "node" they found in an
// index and read it as the statement's demand asks (takeProcedureNodeDemand).
var nodeDemandProcedures = map[string]bool{
	"db.retrieve":                  true,
	"db.rretrieve":                 true,
	"db.index.fulltext.queryNodes": true,
	"db.index.vector.queryNodes":   true,
}

// withProcedureDemand gives the handler of call, a procedure call with its YIELD, what
// the clauses after it (remaining) read of its rows. The demand of the node is the one
// MATCH uses for its variables (pipelineNodeDemand), so a node is read in part only when
// everything that follows is proven to read nothing else of it: a write, a later
// pattern, a subquery or a returned node keeps it whole. A search that is the only source
// of the rows (sole) also learns how many of them a page behind it leaves.
//
// A demand already on ctx belongs to an enclosing call and is always replaced; the
// handler takes its own off the context before it runs anything (takeProcedureNodeDemand).
func (e *StorageExecutor) withProcedureDemand(ctx context.Context, call string, remaining []pipelineClause, sole bool) context.Context {
	var demand procedureNodeDemand
	name, err := extractProcedureName(ctx, call)
	if err == nil && nodeDemandProcedures[name] {
		demand = procedureNodeDemandOf(ctx, parseYieldClause(ctx, call), remaining)
	}
	if err == nil && sole && pagedSearchProcedures[name] {
		demand.page = e.searchProcedureTailLimit(ctx, call, remaining)
	}
	if _, enclosing := ctx.Value(procedureNodeDemandKey{}).(procedureNodeDemand); !enclosing && !nodeDemandProcedures[name] && demand.page == 0 {
		return ctx
	}
	return context.WithValue(ctx, procedureNodeDemandKey{}, demand)
}

func procedureNodeDemandOf(ctx context.Context, yield *yieldClause, remaining []pipelineClause) procedureNodeDemand {
	var demand procedureNodeDemand
	if yield == nil {
		return demand
	}
	variables := []string{"node"}
	if !yield.yieldAll {
		variables = nil
		demand.columns = make(map[string]struct{}, len(yield.items))
		for _, item := range yield.items {
			demand.columns[item.name] = struct{}{}
			if item.name == "node" {
				variables = append(variables, item.column())
			}
		}
	}
	if pipelineMutationSourcesEnabled(ctx) {
		// A statement that writes compares the images it read when it commits, also
		// that of a node which it only found.
		return demand
	}
	if len(variables) == 0 {
		demand.read = search.HitNodeIdentity
		return demand
	}
	if len(variables) > 1 {
		return demand
	}
	if _, viewport := TemporalViewportFromContext(ctx); viewport {
		return demand
	}
	readTail := pipelineReadOnlyTail(remaining)
	if readTail == nil {
		return demand
	}
	properties, header, complete := pipelineNodeDemand(ctx, variables[0], yield.where, nil, readTail)
	if !complete || (yield.orderBy != "" && pipelineConsumersReadWholeVisibleScope(ctx, []string{yield.orderBy})) {
		return demand
	}
	for _, term := range parseOrderByClause(ctx, yield.orderBy) {
		ordered := nodePropertyDemand(variables[0], term.column, nil, &header)
		if ordered == nil || header.keys {
			return demand
		}
		properties = scanProjectionWithRequired(properties, ordered)
	}
	demand.properties = properties
	demand.read = search.HitNodeProperties
	if len(demand.properties) == 0 && !header.labels {
		demand.read = search.HitNodeIdentity
		// Without a grouping key the next clause drops the node, so nothing
		// tells the nodes apart but what header names.
		demand.anonymous = !header.identity && pipelineClauseOnlyAggregates(ctx, remaining[0])
	}
	return demand
}

// takeProcedureNodeDemand returns the demand of the call being handled, and the
// context without it: statements the handler runs itself, such as a where
// predicate, are not that call.
func takeProcedureNodeDemand(ctx context.Context) (context.Context, procedureNodeDemand) {
	demand, ok := ctx.Value(procedureNodeDemandKey{}).(procedureNodeDemand)
	if !ok {
		return ctx, procedureNodeDemand{}
	}
	return context.WithValue(ctx, procedureNodeDemandKey{}, procedureNodeDemand{}), demand
}

// yields reports whether the statement can see the result column name.
func (demand procedureNodeDemand) yields(name string) bool {
	if demand.columns == nil {
		return true
	}
	_, yielded := demand.columns[name]
	return yielded
}

// projection is the properties a point read of the node needs, nil for all.
func (demand procedureNodeDemand) projection() []string {
	if demand.read == search.HitNodeWhole {
		return nil
	}
	return append([]string{}, demand.properties...)
}
