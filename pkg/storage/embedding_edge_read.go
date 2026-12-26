package storage

import "context"

// CopyEdgeForEmbedding detaches the part of a reported relationship that the
// provider can consume. The queued image belongs to its publication revision.
func CopyEdgeForEmbedding(edge *Edge, selection EmbeddingTextPolicy) *Edge {
	if edge == nil || (len(selection.Include) == 0 && len(selection.Exclude) == 0) {
		return copyEdge(edge)
	}
	return copySelectedEmbeddingEdge(edge, embeddingInclude(selection.Include), propertyProjectionSet(selection.Exclude))
}

func copySelectedEmbeddingEdge(edge *Edge, include, exclude map[string]struct{}) *Edge {
	out := *edge
	out.Properties = copySelectedEmbeddingProperties(edge.Properties, include, exclude)
	return &out
}

// ReadEdgeForEmbedding reads a relationship in its local namespace when an
// embedding job lacks the matching publication image. Access-controlled
// decorators keep their own read and visibility checks.
func ReadEdgeForEmbedding(ctx context.Context, engine Engine, id EdgeID, selection EmbeddingTextPolicy) (*Edge, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	filtered := len(selection.Include) != 0 || len(selection.Exclude) != 0
	switch e := ConcreteEngine(engine).(type) {
	case *WALEngine:
		return ReadEdgeForEmbedding(ctx, e.engine, id, selection)
	case *NamespacedEngine:
		edge, err := ReadEdgeForEmbedding(ctx, e.inner, e.PrefixEdgeID(id), selection)
		if err != nil {
			return nil, err
		}
		return e.toUserEdge(edge, edge), nil
	case *BadgerEngine:
		if !filtered {
			return e.GetEdge(ctx, id)
		}
		return e.readEmbeddingEdge(ctx, id, selection)
	case *MemoryEngine:
		if !filtered {
			return e.GetEdge(ctx, id)
		}
		return e.readEmbeddingEdge(ctx, id, selection)
	case interface {
		ReadEdgeForEmbedding(context.Context, EdgeID, EmbeddingTextPolicy) (*Edge, error)
	}:
		return e.ReadEdgeForEmbedding(ctx, id, selection)
	}
	edge, err := engine.GetEdge(ctx, id)
	if err != nil || edge == nil {
		return nil, err
	}
	return CopyEdgeForEmbedding(edge, selection), nil
}

func (b *BadgerEngine) readEmbeddingEdge(ctx context.Context, id EdgeID, selection EmbeddingTextPolicy) (*Edge, error) {
	if b.decayEnabled && b.visibilityFiltered() {
		edge, err := b.GetEdge(ctx, id)
		if err != nil || edge == nil {
			return nil, err
		}
		return CopyEdgeForEmbedding(edge, selection), nil
	}
	return b.getEdge(ctx, id, visibleRead, compactEdgeProjection{AnyEndpoints: true, Include: embeddingInclude(selection.Include), Exclude: propertyProjectionSet(selection.Exclude)})
}
