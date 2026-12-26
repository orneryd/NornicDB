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
}

type procedureNodeDemandKey struct{}

// nodeDemandProcedures are the procedures that yield a "node" they found in an
// index and read it as the statement's demand asks (takeProcedureNodeDemand).
var nodeDemandProcedures = map[string]bool{
	"db.retrieve":                  true,
	"db.rretrieve":                 true,
	"db.index.fulltext.queryNodes": true,
	"db.index.vector.queryNodes":   true,
}

// withProcedureNodeDemand gives the handler of call, a procedure call with its
// YIELD, what the clauses after it (remaining) read of its rows. The demand of
// the node is the one MATCH uses for its variables (pipelineNodeDemand), so a
// node is read in part only when everything that follows is proven to read
// nothing else of it: a write, a later pattern, a subquery or a returned node
// keeps it whole.
//
// A demand already on ctx belongs to an enclosing call and is always replaced.
func (e *StorageExecutor) withProcedureNodeDemand(ctx context.Context, call string, remaining []pipelineClause) context.Context {
	name, err := extractProcedureName(ctx, call)
	if err != nil || !nodeDemandProcedures[name] {
		if _, enclosing := ctx.Value(procedureNodeDemandKey{}).(procedureNodeDemand); !enclosing {
			return ctx
		}
		return context.WithValue(ctx, procedureNodeDemandKey{}, procedureNodeDemand{})
	}
	return context.WithValue(ctx, procedureNodeDemandKey{}, procedureNodeDemandOf(ctx, parseYieldClause(ctx, call), remaining))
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
	var order nodeHeaderDemand
	ordered := nodePropertyDemand(ctx, variables[0], yield.orderBy, nil, &order)
	if ordered == nil || order.keys {
		return demand
	}
	demand.properties = scanProjectionWithRequired(properties, ordered)
	demand.read = search.HitNodeProperties
	header.add(order)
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
