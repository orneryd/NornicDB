package cypher

import (
	"context"
	"slices"
	"sort"
	"strings"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
)

// pipelineReadOnlyTail returns the clauses of remaining when every clause only
// reads and the last one is a RETURN, and nil otherwise. Clauses that don't
// end in RETURN may be one part of a larger statement whose later clauses can
// use any property. RETURN * and WITH * carry every variable on whole: a CALL
// subquery runs its outer MATCH as MATCH ... RETURN *.
func pipelineReadOnlyTail(remaining []pipelineClause) []pipelineClause {
	if len(remaining) == 0 || remaining[len(remaining)-1].kind != pipelineClauseReturn {
		return nil
	}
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
		case pipelineClauseMatch, pipelineClauseOptionalMatch, pipelineClauseUnwind:
		default:
			return nil
		}
	}
	// The statement keeps this for each MATCH: a part of its clauses, not a copy.
	return remaining[:len(remaining):len(remaining)]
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
	properties := nodePropertyDemand(ctx, variable, whereClause, nil, &predicate)
	if properties == nil || predicate.keys {
		return nil, nodeHeaderDemand{}, false
	}
	tail, complete := pipelineTailDemand(ctx, variable, readTail, &header)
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
func pipelineTailDemand(ctx context.Context, variable string, readTail []pipelineClause, header *nodeHeaderDemand) ([]string, bool) {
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
			used := nodePropertyDemand(ctx, name, expression, nil, header)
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
				used := nodePropertyDemand(ctx, names[index], item.expression, nil, header)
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
			used := nodePropertyDemand(ctx, names[index], clause.text, nil, &clauseHeader)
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
