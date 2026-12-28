package cypher

import (
	"context"
	"errors"
	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"slices"
	"strings"
)

var errNonDeterministicExecution = errors.New("execution is not deterministic")

var functionCacheDeclarations = func() map[string]functionCacheVolatility {
	result := make(map[string]functionCacheVolatility, len(cypherFunctionCatalog))
	for _, spec := range cypherFunctionCatalog {
		name := lowerASCII(spec.name)
		if previous, exists := result[name]; !exists || spec.cacheVolatility > previous {
			result[name] = spec.cacheVolatility
		}
	}
	return result
}()

// functionsDrawnPerCall are the catalog's functions with another value at each call.
var functionsDrawnPerCall = func() map[string]bool {
	result := make(map[string]bool)
	for _, spec := range cypherFunctionCatalog {
		if spec.drawnPerCall {
			result[lowerASCII(spec.name)] = true
		}
	}
	return result
}()

// callsInStatement reads the function calls of expression. drawn is true when one of
// them gives another value each time it is evaluated within a statement, so its value
// for one row says nothing about the next. unknown is true when one of them is not in
// the catalog (a plugin's), which may be drawn too.
func callsInStatement(ctx context.Context, expression string) (drawn, unknown bool) {
	if !strings.Contains(expression, "(") {
		return false, false
	}
	err := forEachFunctionInvocation(ctx, expression, func(name, normalized string, open int) error {
		volatility, known := functionCacheDeclarations[normalized]
		if known && PluginFunctionLookup != nil {
			_, replaced := PluginFunctionLookup(name)
			known = !replaced
		}
		if !known {
			unknown = true
		} else if functionsDrawnPerCall[normalized] {
			if volatility == functionVolatileWithoutArguments {
				close := findMatchingCallParen(expression, open)
				drawn = drawn || close < 0 || strings.TrimSpace(expression[open+1:close]) == ""
			} else {
				drawn = true
			}
		}
		return nil
	})
	return drawn, unknown || err != nil
}

// conditionMayChange reports whether condition may have another value when the same row
// is asked again. It is then asked once: no read that may start over, that keeps its
// verdict for another row or that asks a part of a row beforehand can have it.
func conditionMayChange(ctx context.Context, condition string) bool {
	drawn, unknown := callsInStatement(ctx, condition)
	return drawn || unknown
}

// executionDeterminismPolicy is the one compiled semantic admission decision.
// QueryInfo owns the outer policy; parameter-supplied text uses the same compiler
// and a bounded text cache. No query syntax is parsed on a policy hit.
type executionDeterminismPolicy struct {
	text       string
	generation uint64
	cacheable  bool
	functions  []string // plugin loading can override a built-in after compilation
	temporal   []executionInputValue
	calls      []executionCallPolicy
	content    []executionInputValue // arguments that can be a list of content parts
}

type executionCallPolicy struct {
	name         string
	request      *executionInputValue
	continuation bool
	inputs       []executionTextPolicy
}

type executionTextPolicy struct {
	value      executionInputValue
	field      string
	parameters *executionInputValue
	child      *executionDeterminismPolicy
}

var executionPolicyCache = newBoundedCache[string, *executionDeterminismPolicy](4096, boundedCacheStringShardIndex)

func cachedExecutionPolicy(ctx context.Context, text string) *executionDeterminismPolicy {
	ensureBuiltInProceduresRegistered()
	generation := globalProcedureRegistry.generation.Load()
	if policy, found := executionPolicyCache.get(text); found && policy.generation == generation {
		return policy
	}
	policy := compileExecutionPolicy(ctx, text, 0)
	executionPolicyCache.keep(ctx, text, policy)
	return policy
}

// compileExecutionPolicy performs the static work once: permissions, function
// classification, registry dependencies, argument positions and literal values.
// The binding phase below only reads the identified runtime inputs.
func compileExecutionPolicy(ctx context.Context, text string, depth int) *executionDeterminismPolicy {
	ensureBuiltInProceduresRegistered()
	policy := &executionDeterminismPolicy{text: text, generation: globalProcedureRegistry.generation.Load()}
	if ctx.Err() != nil {
		return policy
	}
	if depth >= 16 {
		return policy
	}
	text = classificationText(ctx, text)
	trimmed := strings.TrimSpace(text)
	opts := defaultKeywordScanOpts()
	opts.SkipParens, opts.SkipBrackets, opts.SkipBraces = false, false, false
	if startsWithKeywordFold(trimmed, "SHOW") || startsWithKeywordFold(trimmed, "TERMINATE") || startsWithKeywordFold(trimmed, "PROFILE") || keywordIndexFrom(ctx, text, "LOAD", 0, opts) >= 0 {
		return policy
	}
	// The effect owner decides whether this statement writes, so a runtime effect
	// still compiles here: its nested text and parameter overrides are resolved
	// by allows, which refuses a nested write or unknown text. Schema and
	// administrator eligibility stay with the permission owner.
	if contract, err := readStatementExecutionContract(ctx, text); err != nil || contract.effect() == statementEffectWrite {
		return policy
	}
	if requirements := QueryPermissionRequirements(ctx, text, AcceptedSource); requirements.Schema || requirements.Admin {
		return policy
	}
	if err := forEachFunctionInvocation(ctx, text, func(name, normalized string, open int) error {
		volatility, args, known := stableFunctionInvocation(text, normalized, open)
		if !known {
			return errNonDeterministicExecution
		}
		policy.functions = append(policy.functions, name)
		if volatility == functionTemporalConstructor {
			for _, argument := range args {
				value, known := compileExecutionInput(argument, depth+1)
				if !known {
					return errNonDeterministicExecution
				}
				if value.bound {
					policy.temporal = append(policy.temporal, value)
				} else if _, text := value.literal.(string); !text {
					return errNonDeterministicExecution
				}
			}
		}
		return nil
	}); err != nil {
		return policy
	}
	for from := 0; from < len(text); {
		at := keywordIndexFrom(ctx, text, "CALL", from, opts)
		if at < 0 {
			break
		}
		from = at + len("CALL")
		name, named := procedureNameAt(text, queryGapEnd(text, from))
		if !named {
			continue
		} // CALL { ... }: this pass also scans its body.
		procedure, known := globalProcedureRegistry.Get(name)
		if !known || procedure.User || procedure.Spec.Mode != ProcedureModeRead || !procedure.Spec.ResultCache.Deterministic {
			return policy
		}
		declaration := procedure.Spec.ResultCache
		if len(declaration.CypherInputs) == 0 {
			if procedure.Spec.ExecutesStatements {
				// A handler that runs statements without declaring the text it
				// interprets is opaque: nothing resolves what it executes.
				return policy
			}
			if value, known := contentArgument(text, from, declaration.ContentArgument, depth+1); known {
				policy.content = append(policy.content, value)
			}
			continue
		}
		var arguments []string
		syntax, err := cypherantlr.ParseSyntax(ctx, text, cypherantlr.FragmentEntry, cypherVersionFromContext(ctx) == "25", cypherantlr.AcceptedSource)
		if err != nil {
			return policy
		}
		syntax.Walk(func(node cypherantlr.SyntaxNode) func() {
			start, _ := node.Span()
			if start == at && (node.Rule() == cypherantlr.CypherParserRULE_queryCallSt || node.Rule() == cypherantlr.CypherParserRULE_standaloneCall) {
				arguments = procedureArgumentTextsFromSyntax(node)
			}
			return nil
		})
		call := executionCallPolicy{name: name, continuation: declaration.Continuation}
		var request map[string]any
		if declaration.RetrievalRequest {
			if len(arguments) != 1 {
				return policy
			}
			value, known := compileExecutionInput(arguments[0], depth+1)
			if !known {
				return policy
			}
			if value.bound {
				call.request = &value
			} else {
				var err error
				request, err = ragProcedureRequest(name, []any{value.literal})
				if err != nil || call.continuation && readRetrievalContinuation(request).requested() {
					return policy
				}
			}
		}
		for _, input := range declaration.CypherInputs {
			if input.MaxArguments > 0 && len(arguments) > input.MaxArguments {
				continue
			}
			dependency := executionTextPolicy{}
			var known bool
			switch {
			case input.StoredText != "":
				dependency.value = executionInputValue{literal: input.StoredText}
			case input.Field != "":
				if call.request != nil {
					if field, fixedShape := call.request.mapField(input.Field); fixedShape {
						if !field.bound && field.literal == nil {
							continue
						}
						dependency.value = field
					} else {
						dependency.field = input.Field
					}
				} else {
					value := request[input.Field]
					if value == nil {
						continue
					}
					dependency.value = executionInputValue{literal: value}
				}
			default:
				if input.Argument >= len(arguments) {
					return policy
				}
				dependency.value, known = compileExecutionInput(arguments[input.Argument], depth+1)
				if !known {
					return policy
				}
			}
			if input.ParametersArgument > 0 {
				value := executionInputValue{literal: map[string]any{}}
				if position := input.ParametersArgument - 1; position < len(arguments) {
					value, known = compileExecutionInput(arguments[position], depth+1)
					if !known {
						return policy
					}
				}
				if !value.bound {
					if _, isMap := value.literal.(map[string]any); !isMap {
						return policy
					}
				}
				dependency.parameters = &value
			}
			if dependency.field == "" && !dependency.value.bound {
				inner, isText := dependency.value.literal.(string)
				if !isText {
					return policy
				}
				dependency.child = compileExecutionPolicy(ctx, inner, depth+1)
				if !dependency.child.cacheable {
					return policy
				}
				// Fold a fixed inner verdict, retaining the live plugin guards.
				if (dependency.parameters == nil || !dependency.parameters.bound) && len(dependency.child.calls) == 0 && len(dependency.child.temporal) == 0 {
					policy.functions = append(policy.functions, dependency.child.functions...)
					continue
				}
			}
			call.inputs = append(call.inputs, dependency)
		}
		if call.request != nil || len(call.inputs) > 0 {
			policy.calls = append(policy.calls, call)
		}
	}
	if ctx.Err() != nil {
		return policy
	}
	policy.cacheable = true
	return policy
}

// embedsContent reports whether the bound arguments hand content parts to an embedding
// provider. No key is built for such a statement, since it would copy the images.
func (policy *executionDeterminismPolicy) embedsContent(ctx context.Context) bool {
	if len(policy.content) == 0 {
		return false
	}
	bindings := newExecutionBindings(ctx)
	return slices.ContainsFunc(policy.content, func(input executionInputValue) bool {
		value, known := input.resolve(bindings)
		return known && embeddingInputOf(value) == inputParts
	})
}

// contentArgument reads the one-based argument of the call whose name begins at name, if
// it can be a list of content parts by its text: a parameter, or a list of maps or
// parameters. A row's value is known only to the call (doNotKeepResult).
func contentArgument(text string, name, position, depth int) (executionInputValue, bool) {
	open := strings.IndexByte(text[name:], '(')
	if position == 0 || open < 0 {
		return executionInputValue{}, false
	}
	open += name
	end := findMatchingCallParen(text, open)
	if end < 0 {
		return executionInputValue{}, false
	}
	arguments := splitTopLevelComma(text[open+1 : end])
	if len(arguments) < position {
		return executionInputValue{}, false
	}
	argument := arguments[position-1]
	first := queryGapEnd(argument, 0)
	for first < len(argument) && argument[first] == '[' {
		first = queryGapEnd(argument, first+1)
	}
	if first >= len(argument) || argument[first] != '$' && argument[first] != '{' {
		return executionInputValue{}, false
	}
	return compileExecutionInput(argument, depth)
}

func (policy *executionDeterminismPolicy) allows(ctx context.Context, bindings executionBindings, depth int) bool {
	if ctx.Err() != nil {
		return false
	}
	if depth >= 16 {
		return false
	}
	if policy.generation != globalProcedureRegistry.generation.Load() {
		return cachedExecutionPolicy(ctx, policy.text).allows(ctx, bindings, depth)
	}
	if !policy.cacheable {
		return false
	}
	if PluginFunctionLookup != nil {
		for _, name := range policy.functions {
			if _, opaque := PluginFunctionLookup(name); opaque {
				return false
			}
		}
	}
	for _, input := range policy.temporal {
		value, known := input.resolve(bindings)
		if _, isText := value.(string); !known || !isText {
			return false
		}
	}
	for _, call := range policy.calls {
		var request map[string]any
		if call.request != nil {
			value, known := call.request.resolve(bindings)
			if !known {
				return false
			}
			var err error
			request, err = ragProcedureRequest(call.name, []any{value})
			if err != nil || call.continuation && readRetrievalContinuation(request).requested() {
				return false
			}
		}
		for _, input := range call.inputs {
			childBindings := bindings
			if input.parameters != nil {
				raw, known := input.parameters.resolve(bindings)
				params, isMap := raw.(map[string]any)
				if !known || !isMap {
					return false
				}
				// The same inheritance as executeInternal: the supplied map
				// overrides caller bindings. No merged map/context is needed.
				if childBindings.count >= len(childBindings.scopes) {
					return false
				}
				childBindings.scopes[childBindings.count] = params
				childBindings.count++
			}
			child := input.child
			if child == nil {
				var value any
				var known bool
				if input.field != "" {
					value, known = request[input.field], true
					if value == nil {
						continue
					}
				} else {
					value, known = input.value.resolve(bindings)
				}
				inner, isText := value.(string)
				if !known || !isText {
					return false
				}
				child = cachedExecutionPolicy(ctx, inner)
			}
			if !child.allows(ctx, childBindings, depth+1) {
				return false
			}
		}
	}
	return true
}

func deterministicExecution(ctx context.Context, text string, depth int) bool {
	return cachedExecutionPolicy(ctx, text).allows(ctx, newExecutionBindings(ctx), depth)
}

// stableFunctionInvocation owns the catalog and arity portion of determinism.
// Temporal input values are validated by the consumer against its bindings.
func stableFunctionInvocation(source, normalized string, open int) (functionCacheVolatility, []string, bool) {
	volatility, known := functionCacheDeclarations[normalized]
	if !known || volatility == functionVolatile {
		return volatility, nil, false
	}
	if volatility == functionStable {
		return volatility, nil, true
	}
	close := findMatchingCallParen(source, open)
	if close < 0 {
		return volatility, nil, false
	}
	body := strings.TrimSpace(source[open+1 : close])
	if body == "" {
		return volatility, nil, false
	}
	args := splitTopLevelComma(body)
	return volatility, args, volatility != functionTemporalTruncation || len(args) >= 2
}
