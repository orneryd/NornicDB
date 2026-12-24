package cypher

import (
	"context"
)

type pipelineImportsKey struct{}

// withPipelineImports starts one CALL body's import scope. An empty scope
// masks the enclosing CALL's imports, including for legacy importing WITH.
func withPipelineImports(ctx context.Context, imports pipelineRow) context.Context {
	if len(imports) == 0 && ctx.Value(pipelineImportsKey{}) == nil {
		return ctx
	}
	return context.WithValue(ctx, pipelineImportsKey{}, imports)
}

func pipelineImports(ctx context.Context) pipelineRow {
	imports, _ := ctx.Value(pipelineImportsKey{}).(pipelineRow)
	return imports
}

// carryPipelineRowImports keeps explicit CALL imports available alongside a
// WITH projection. Callers select DISTINCT/grouping keys from the projection
// aliases alone. A projected or rebound name keeps its current value, as in
// the existing imported-name rebinding extension.
func carryPipelineRowImports(projected, input, imports pipelineRow) {
	carrySubqueryImports(projected, input, imports)
}

// carrySubqueryImports applies the same retention rule to runtime values and
// static operands: the projection wins, then the current input, then the
// original import. This preserves imported-name rebinding across WITH.
func carrySubqueryImports[T any](projected, input, imports map[string]T) {
	for name, imported := range imports {
		if _, exists := projected[name]; exists {
			continue
		}
		if current, exists := input[name]; exists {
			projected[name] = current
		} else {
			projected[name] = imported
		}
	}
}

// carryPipelineImports restores CALL imports after an aggregate projection has
// completed, so they remain available to following clauses without becoming
// grouping or DISTINCT keys for the projection that just ran.
func carryPipelineImports(rows []pipelineRow, scope map[string]struct{}, imports pipelineRow) {
	for _, row := range rows {
		carryPipelineRowImports(row, row, imports)
	}
	if scope != nil {
		for name := range imports {
			scope[name] = struct{}{}
		}
	}
}

type pipelineImportSourcesKey struct{}

// withPipelineImportSources is ctx for the body of a CALL or of a subquery with
// the record of the row it runs for: what the imports were read from, and what
// admitted the row. nil hides that of an enclosing one.
func withPipelineImportSources(ctx context.Context, sources *pipelineRowSources) context.Context {
	if !pipelineMutationSourcesEnabled(ctx) || sources == nil && pipelineImportSources(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, pipelineImportSourcesKey{}, sources)
}

func pipelineImportSources(ctx context.Context) *pipelineRowSources {
	sources, _ := ctx.Value(pipelineImportSourcesKey{}).(*pipelineRowSources)
	return sources
}

// carryImportSources adds to bindings, a projection's, the sources of the imports
// that stay in scope beside it.
func carryImportSources(ctx context.Context, bindings map[string][]pipelineEntitySource, projected, imports pipelineRow, current *pipelineRowSources) map[string][]pipelineEntitySource {
	imported := pipelineImportSources(ctx)
	for name := range imports {
		if _, given := bindings[name]; given {
			continue
		}
		if _, visible := projected[name]; !visible {
			continue
		}
		var sources []pipelineEntitySource
		if current != nil {
			sources = current.bindings[name]
		}
		if len(sources) == 0 && imported != nil {
			sources = imported.bindings[name]
		}
		if len(sources) == 0 {
			continue
		}
		if bindings == nil {
			bindings = make(map[string][]pipelineEntitySource)
		}
		bindings[name] = sources
	}
	return bindings
}
