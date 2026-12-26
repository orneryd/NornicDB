package search

import "errors"

// ErrInvalidGuidance identifies a guided request incompatible with its
// query, database or candidates. Storage failures remain service errors.
var ErrInvalidGuidance = errors.New("invalid guided traversal")

// ValidateGuidedContinuation checks requests carrying a guided object before
// dispatch. Even a discard may not change a cursor's original path selection.
func ValidateGuidedContinuation(qid string, mode SearchContinuationMode) error {
	if qid != "" {
		return errors.New("guided may only be supplied on the initial request")
	}
	if mode != "" && mode != SearchContinuationRanked {
		return errors.New("guided requires ranked retrieval")
	}
	return nil
}

// GuidedToolArgument validates the optional guided object provided by a
// tool client. Reject scalar and list values before calling the shared parser.
func GuidedToolArgument(args map[string]any, limit int) (*GuidedTraversal, error) {
	raw := args["guided"]
	if raw == nil {
		return nil, nil
	}
	object, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("guided requires an object")
	}
	return ParseGuidedTraversal(object, limit)
}

// GuidedTraversalSchema describes the guided argument for tool callers. The
// parser remains authoritative for cross-field rules and operator settings.
func GuidedTraversalSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Select ranked hits connected by active relationships. Use startId and maxDepth for breadth-first search. For a pair supply type and asOf, optionally adding startId and firstType. The outer depth controls related context only.",
		"additionalProperties": false,
		"required":             []string{"type"},
		"properties": map[string]any{
			"type":      map[string]any{"type": "string", "description": "Relationship type to follow."},
			"asOf":      map[string]any{"type": "string", "description": "ISO date or timestamp at which each link must be active."},
			"startId":   map[string]any{"type": "string", "description": "Starting node identifier."},
			"firstType": map[string]any{"type": "string", "description": "Relationship from the starting node to the first hit of a pair."},
			"direction": map[string]any{"type": "string", "enum": []string{"outgoing", "incoming", "both"}},
			"maxDepth":  map[string]any{"type": "integer", "minimum": 1, "maximum": 16, "description": "Breadth-first hop bound. Requires startId and excludes firstType and joint."},
			"pool":      map[string]any{"type": "integer", "minimum": 1, "maximum": 100, "description": "Size of the ranked candidate pool."},
			"width":     map[string]any{"type": "integer", "minimum": 1, "maximum": 32, "description": "Maximum number of bridges to expand, excluding the starting node."},
			"joint":     map[string]any{"type": "boolean", "description": "Use both candidate ranks to score a pair."},
			"fields":    map[string]any{"type": "boolean", "description": "Include separate title and body embedding scores."},
		},
	}
}
