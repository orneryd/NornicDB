package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"sort"
	"strconv"
	"strings"
)

type preparedPatternRowKey struct{}

type patternRowMap struct {
	text       string
	keys       []string
	parameters []string
	sources    []pipelinePropertyExpression
}

type patternRowPlan struct {
	pattern         string
	maps            []patternRowMap
	mutationSources []string
	admissions      []pipelinePatternAdmission
	// named is the text with a name for every anonymous element that admits a
	// row of a relationship pattern, and hidden are those admissions.
	named  string
	hidden []pipelinePatternAdmission
	err    error
}

// Only syntax is cached: each reached row supplies fresh values and context.
var patternRowPlans = newBoundedCache[string, *patternRowPlan](512, boundedCacheStringShardIndex)

// bindPatternProperties owns dynamic property values for one occurrence and row.
// The shared element/map readers compile syntax once. The existing materializer
// evaluates each map once per row; native parameters carry the values through
// physical retries and MERGE lookup/create without another producer call.
func (e *StorageExecutor) bindPatternProperties(ctx context.Context, pattern string, row map[string]interface{}) (context.Context, string, error) {
	if prepared, _ := ctx.Value(preparedPatternRowKey{}).(string); prepared == pattern {
		return ctx, pattern, nil
	}
	if !strings.Contains(pattern, "{") || patternMapsAreConstant(pattern) {
		return ctx, pattern, nil
	}
	plan := e.patternRowPlanFor(ctx, pattern, getParamsFromContext(ctx))
	if plan.err != nil {
		return ctx, pattern, plan.err
	}
	if len(plan.maps) == 0 {
		return ctx, pattern, nil
	}
	return plan.bind(ctx, e, pattern, row)
}

// patternRowPlanFor owns cached syntax and caller parameter reservation. ctx is
// the caller's lifetime; the cache holds only syntax, never a read verdict.
// Collision-specific plans are compiled afresh and never enter the syntax cache.
func (e *StorageExecutor) patternRowPlanFor(ctx context.Context, pattern string, reserved map[string]interface{}) *patternRowPlan {
	plan, cached := patternRowPlans.get(pattern)
	if !cached {
		plan = e.compilePatternRow(ctx, pattern, nil, patternElementPrefix)
		patternRowPlans.put(pattern, plan)
	}
	elements := patternElementPrefix
	if len(plan.hidden) != 0 {
		elements = patternElementPrefixIn(ctx)
	}
	if elements != patternElementPrefix {
		key := elements + "\x00" + pattern
		if plan, cached = patternRowPlans.get(key); !cached {
			plan = e.compilePatternRow(ctx, pattern, nil, elements)
			patternRowPlans.put(key, plan)
		}
	}
	// A caller may use our usual private names as real query parameters.
	// Compile the same syntax with those names reserved before reading values.
	for _, properties := range plan.maps {
		collision := false
		for _, name := range properties.parameters {
			if _, exists := reserved[name]; exists {
				collision = true
				break
			}
		}
		if collision {
			plan = e.compilePatternRow(ctx, pattern, reserved, elements)
			break
		}
	}
	return plan
}

// bind evaluates each property map once against this row and retains the values
// as native parameters for physical retries and MERGE lookup/create.
func (p *patternRowPlan) bind(ctx context.Context, e *StorageExecutor, pattern string, row map[string]interface{}) (context.Context, string, error) {
	outer := getParamsFromContext(ctx)
	rowCtx := ctx
	var valuesScope map[string]interface{}
	if row != nil {
		valuesScope = valueBindingsLayer(ctx, len(row))
		for name, value := range row {
			valuesScope[name] = value
		}
		rowCtx = withValueBindings(ctx, valuesScope)
	}
	// Evaluation may use private factory rows. Its capture ends here, before
	// callers can refresh source pointers in MERGE actions. The returned
	// prepared context derives from rowCtx, never the completed local scope.
	evalCtx, observations := pipelineBeginMutationValueScope(rowCtx, pipelineRow(row), p.mutationSources, false)
	params := make(map[string]interface{}, len(outer)+len(p.maps))
	for name, value := range outer {
		params[name] = value
	}
	for _, properties := range p.maps {
		values, err := e.patternRowPropertyValues(evalCtx, properties.text)
		if err != nil {
			observations.finish()
			return ctx, pattern, err
		}
		for index, key := range properties.keys {
			params[properties.parameters[index]] = values[key]
		}
	}
	if err := pipelineDeliverMutationValueSources(evalCtx, pipelineRow(row), p.mutationSources, observations); err != nil {
		return ctx, pattern, err
	}
	if pipelineMutationSourcesEnabled(ctx) {
		for _, properties := range p.maps {
			for _, expression := range properties.sources {
				// Use the materialized value already retained in native params.
				// Scalar/body/control origins freeze at consumption, before a
				// later MERGE action can acquire or refresh their source.
				index := sort.SearchStrings(properties.keys, expression.key)
				value := params[properties.parameters[index]]
				sources := pipelineExpressionEntitySources(expression.expr, pipelineRow(row), pipelineRowSourcesOf(pipelineRow(row)), nil)
				pipelineAttachExpressionObservations(pipelineRow(row), expression.expr, pipelineRetainedValueSources(value, sources))
			}
		}
		if sources := pipelineRowSourcesOf(pipelineRow(row)); valuesScope != nil && sources != nil {
			valuesScope[pipelineRowSourcesKey] = sources
		}
	}
	rows := make(map[string]interface{}, len(outer)+len(p.maps)+1)
	for name, value := range parameterRowValues(ctx) {
		rows[name] = value
	}
	for _, properties := range p.maps {
		for _, name := range properties.parameters {
			rows["$"+name] = parameterRowValue(params[name])
		}
	}
	rowCtx = withPreparedParams(rowCtx, params, rows)
	return context.WithValue(rowCtx, preparedPatternRowKey{}, p.pattern), p.pattern, nil
}

// patternElementPrefix begins the internal name of an anonymous element, unless a
// name of the statement does (patternElementPrefixIn).
const patternElementPrefix = "__nornic_pattern_element_"

// compilePatternRow uses the canonical element walk and property-key reader.
// No property expression, bound row or runtime parameter value is evaluated;
// ctx is threaded to that walk and no read verdict enters the plan.
func (e *StorageExecutor) compilePatternRow(ctx context.Context, pattern string, reserved map[string]interface{}, elements string) *patternRowPlan {
	plan := &patternRowPlan{pattern: pattern}
	var edits, names []labelRewriteEdit
	nextBinding := 0
	walk := labelExpressionRewriter{ctx: ctx, query: pattern}
	hide := func(admission pipelinePatternAdmission, at int, before, after string) {
		admission.variable = elements + strconv.Itoa(len(plan.hidden))
		plan.hidden = append(plan.hidden, admission)
		names = append(names, labelRewriteEdit{start: at, end: at, text: before + admission.variable + after})
	}
	walk.visitArrow = func(at int) {
		admission := pipelinePatternAdmission{criterion: pipelinePatternAdmissionKey("--"), bare: true}
		plan.admissions = append(plan.admissions, admission)
		hide(admission, at, "[", "]")
	}
	walk.visitElement = func(open, close int, relationship bool) error {
		inner := pattern[open+1 : close]
		head, propertyText := splitNodePatternProperties("(" + inner + ")")
		variable, constrained, tokenText := "", false, ""
		if relationship {
			declaration := relationshipDeclarationHead(inner)
			variable = simpleSemanticIdentifier(declaration.variable)
			tokenText = declaration.typeText
			constrained = declaration.properties != ""
		} else {
			var labels bool
			variable, tokenText, labels = splitNodeHead(head)
			constrained = labels || propertyText != ""
		}
		if chain, valid := scanLabelChain(tokenText, relationship); valid && chain.dynamic {
			chain.expr.eachDynamicExpression(func(expression string) {
				if pipelineExpressionHasMutationSources(ctx, expression) {
					plan.mutationSources = append(plan.mutationSources, expression)
				}
			})
		}
		if constrained || relationship || patternNodeAlone(pattern, open, close) {
			// A constrained element is an admission whether or not it has a
			// variable, and so is every relationship and a node without any: the
			// row is there because they are. An anonymous element's variable is
			// empty: the route that bound its actual match records the matched
			// identity under this criterion.
			admission := pipelinePatternAdmission{
				variable: variable, criterion: pipelinePatternAdmissionKey(pattern[open : close+1]), bare: !constrained,
			}
			plan.admissions = append(plan.admissions, admission)
			if variable == "" {
				hide(admission, open+1, "", "")
			}
		}
		if propertyText == "" {
			return nil
		}
		propertyStart := close - len(propertyText)
		propertyEnd := cyphertext.FindMatchingDelimiter(pattern[:close], propertyStart, '{', '}', cyphertext.OpeningDelimiter)
		if propertyEnd < propertyStart {
			return nil // The existing syntax validator owns malformed maps.
		}
		propertyText = pattern[propertyStart : propertyEnd+1]
		keys, err := e.patternRowPropertyKeys(propertyText)
		if err != nil {
			return err
		}
		properties := patternRowMap{text: propertyText}
		for key := range keys {
			properties.keys = append(properties.keys, key)
		}
		sort.Strings(properties.keys)
		var text strings.Builder
		text.WriteByte('{')
		separator := ""
		for _, key := range properties.keys {
			name := ""
			for {
				name = "__nornic_pattern_property_" + strconv.Itoa(nextBinding)
				nextBinding++
				if _, exists := reserved[name]; !exists && !strings.Contains(pattern, name) {
					break
				}
			}
			properties.parameters = append(properties.parameters, name)
			text.WriteString(separator)
			text.WriteString(cyphertext.PrintIdentifier(key, isSimpleCypherName, cyphertext.RawSource))
			text.WriteString(":$")
			text.WriteString(name)
			separator = ","
		}
		text.WriteByte('}')
		// Cache source syntax with the pattern's existing compiled maps. A
		// second cache would independently retain query text (including large
		// literal payloads) and repeat the same compilation lifecycle.
		items, err := parsePropertyExpressions(propertyText)
		if err != nil {
			return err
		}
		for _, item := range items {
			if pipelineExpressionHasMutationSources(ctx, item.expr) {
				properties.sources = append(properties.sources, item)
				plan.mutationSources = append(plan.mutationSources, item.expr)
			}
		}
		plan.maps = append(plan.maps, properties)
		edits = append(edits, labelRewriteEdit{start: propertyStart, end: propertyEnd + 1, text: text.String()})
		return nil
	}
	var unusedPredicates []string
	plan.err = walk.patternElements(0, len(pattern), labelPatternCreate, &unusedPredicates)
	if plan.err == nil {
		plan.pattern, _ = applyLabelRewriteEdits(pattern, edits, false)
		plan.named, _ = applyLabelRewriteEdits(pattern, names, false)
	}
	return plan
}

// patternNodeAlone reports whether the node pattern[open:close+1] is a part of
// its pattern by itself, with no relationship at it.
func patternNodeAlone(pattern string, open, close int) bool {
	before, after := strings.TrimSpace(pattern[:open]), strings.TrimSpace(pattern[close+1:])
	return (before == "" || strings.HasSuffix(before, ",") || strings.HasSuffix(before, "=")) && (after == "" || strings.HasPrefix(after, ","))
}

func (e *StorageExecutor) patternRowPropertyKeys(text string) (map[string]interface{}, error) {
	return patternPropertyKeys(context.Background(), text, true)
}

func (e *StorageExecutor) patternRowPropertyValues(ctx context.Context, text string) (map[string]interface{}, error) {
	return e.parsePropertyMap(ctx, text, true)
}

// A relationship template's property phase starts only with real endpoints.
func pipelineBoundMergeEndpoints(template *pipelineMergeTemplate, row pipelineRow) bool {
	if template.shape == nil {
		return false
	}
	_, start := pipelineBoundNode(row, template.shape.startContent)
	_, end := pipelineBoundNode(row, template.shape.endContent)
	return start && end
}

func (e *StorageExecutor) preparePatternNodeProperties(ctx context.Context, pattern string) (context.Context, map[string]interface{}, error) {
	rowCtx, prepared, err := e.bindPatternProperties(ctx, pattern, nil)
	if err != nil {
		return ctx, nil, err
	}
	_, text := splitNodePatternProperties(prepared)
	values, err := e.patternRowPropertyValues(rowCtx, text)
	return rowCtx, values, err
}
