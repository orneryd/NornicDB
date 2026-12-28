package cypher

import (
	"context"
	"reflect"
	"sync"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// pipelineMutationSourcesKey marks a statement that writes: what it reads becomes a
// dependency of the commit (mutation_read_scope.go). Read-only statements carry no
// flag and note nothing.
type pipelineMutationSourcesKey struct{}

// pipelineRecordedSources is such a statement in one native transaction. images are
// what its values hold, and what those of the texts it runs do.
type pipelineRecordedSources struct {
	owner  storage.MutationReadOwner
	images *statementImages
	// nested are the scopes of those texts.
	nested *sync.Map
	// derived is populated only by opted-in derived read invocations. Its leases
	// remain live until the actual outer native End has published dependencies.
	derived *mutationDerivedRun
}

func withPipelineMutationSources(ctx context.Context, stores ...storage.Engine) context.Context {
	var owner storage.MutationReadOwner
	if len(stores) != 0 {
		if recorder, ok := stores[0].(storage.MutationSourceRecorder); ok {
			owner = recorder.MutationReadOwner()
		}
	}
	images, nested := statementImagesOf(ctx), nestedScopesOf(ctx)
	if state, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources); state != nil && (len(stores) == 0 || state.owner == owner) {
		return ctx
	} else if images == nil {
		images, nested = &statementImages{}, &sync.Map{}
	}
	return context.WithValue(cypherfn.WithOwnedProperties(ctx), pipelineMutationSourcesKey{}, &pipelineRecordedSources{owner: owner, images: images, nested: nested})
}

func pipelineMutationSourcesEnabled(ctx context.Context) bool {
	state, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	return state != nil
}

// pipelineClausesRequestMutationSources reports whether any clause of the list,
// a CALL's body or a procedure writes. What a mutation writes derives from the
// entity images its value expressions read and from the predicates that admitted its
// row.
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

// beginPipelineMutationSourceScope starts the reads of a statement that writes in the
// native transaction of store, and returns what ends them, or nil. Within another one
// it changes nothing: nested row programs share the outermost.
func beginPipelineMutationSourceScope(ctx context.Context, store storage.Engine) func() error {
	recorder, native := store.(storage.MutationSourceRecorder)
	recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	if !native || recorded == nil || recorded.owner != recorder.MutationReadOwner() {
		return nil
	}
	end := beginMutationReads(ctx, recorder)
	return func() error { return end(ctx) }
}

// recordMergePathFound settles (settleFound) every element of a path that a MERGE did
// not have in row and found in each of matched. The names that pipelineNamedMatch gave
// the anonymous elements are taken off matched again.
func (e *StorageExecutor) recordMergePathFound(ctx context.Context, row pipelineRow, matched []pipelineRow, pattern string) error {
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
			delete(match, element)
		}
	}
	return nil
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
