package storage

import (
	"context"
	"math"
	"reflect"
)

// ChunkVectorObservation is an immutable view of one node revision's chunk
// coordinates. The coordinates remain valid after cache eviction or replacement.
type ChunkVectorObservation struct {
	chunks [][]float32
}

// Len reports the number of chunks in stored order.
func (o ChunkVectorObservation) Len() int { return len(o.chunks) }

// Dimensions reports the coordinate count for a chunk with index in [0, Len()).
func (o ChunkVectorObservation) Dimensions(i int) int { return len(o.chunks[i]) }

// EqualRaw compares the stored float32 bit patterns, including signed zeros.
func (o ChunkVectorObservation) EqualRaw(i int, candidate []float32) bool {
	v := o.chunks[i]
	if len(v) != len(candidate) {
		return false
	}
	for j, value := range v {
		if math.Float32bits(value) != math.Float32bits(candidate[j]) {
			return false
		}
	}
	return true
}

// Copy returns independently mutable coordinates when an index must install them.
func (o ChunkVectorObservation) Copy() [][]float32 { return copyChunkVectors(o.chunks) }

// SearchNodeReader reads a detached visible node body, including named vectors,
// and a read-only observation of its chunks from the same storage read.
type SearchNodeReader interface {
	SearchNodeReadOwner() Engine
	ReadSearchNode(context.Context, NodeID) (*Node, ChunkVectorObservation, error)
}

// SearchNodeReaderFor requires the actual decorator to opt in. An embedded
// engine's promoted method cannot bypass an outer GetNode visibility filter.
func SearchNodeReaderFor(e Engine) (SearchNodeReader, bool) {
	r, ok := e.(SearchNodeReader)
	if !ok || reflect.ValueOf(e).Kind() != reflect.Pointer || r.SearchNodeReadOwner() != e {
		return nil, false
	}
	return r, true
}

// SearchNodeReadOwner identifies the engine performing the visible read.
func (b *BadgerEngine) SearchNodeReadOwner() Engine     { return b }
func (b *MemoryEngine) SearchNodeReadOwner() Engine     { return b }
func (w *WALEngine) SearchNodeReadOwner() Engine        { return w }
func (n *NamespacedEngine) SearchNodeReadOwner() Engine { return n }

// ReadSearchNodeThrough preserves wrapper reads. A custom engine without the
// capability supplies its ordinary visible node, detached before observation.
func ReadSearchNodeThrough(ctx context.Context, engine Engine, id NodeID) (*Node, ChunkVectorObservation, error) {
	if r, ok := SearchNodeReaderFor(engine); ok {
		return r.ReadSearchNode(ctx, id)
	}
	n, err := engine.GetNode(ctx, id)
	if err != nil || n == nil {
		return nil, ChunkVectorObservation{}, err
	}
	return detachSearchChunks(copyNode(n))
}

func detachSearchChunks(node *Node) (*Node, ChunkVectorObservation, error) {
	chunks := ChunkVectorObservation{chunks: node.ChunkEmbeddings}
	node.ChunkEmbeddings = nil
	return node, chunks, nil
}

// ReadSearchNode uses the same visible read as GetNode. On a cache or overlay
// hit only the detached node body is copied. Coordinates stay opaque.
func (b *BadgerEngine) ReadSearchNode(ctx context.Context, id NodeID) (*Node, ChunkVectorObservation, error) {
	node, err := b.readFullNodeWithCopy(ctx, id, visibleRead, nodeReadCacheFull, func(node *Node) *Node {
		return copyNodeWithChunks(node, node.ChunkEmbeddings)
	})
	if err != nil || node == nil {
		return nil, ChunkVectorObservation{}, err
	}
	return detachSearchChunks(node)
}

// ReadSearchNode forwards a WAL-wrapped observation through the visible engine.
func (w *WALEngine) ReadSearchNode(ctx context.Context, id NodeID) (*Node, ChunkVectorObservation, error) {
	return ReadSearchNodeThrough(ctx, w.engine, id)
}

// ReadSearchNode qualifies the lookup and restores the user-facing entity ID.
func (n *NamespacedEngine) ReadSearchNode(ctx context.Context, id NodeID) (*Node, ChunkVectorObservation, error) {
	node, chunks, err := ReadSearchNodeThrough(ctx, n.inner, n.PrefixNodeID(id))
	if err != nil || node == nil {
		return nil, ChunkVectorObservation{}, err
	}
	return n.toUserNode(node, nodeUserView{owned: true}), chunks, nil
}

// SearchNodeProjectionSafe reports whether visibility and temporal eligibility
// can be evaluated on a body without chunk coordinates throughout the read.
// Decorators with custom visibility must explicitly opt in on their own receiver.
func SearchNodeProjectionSafe(e Engine) bool {
	switch v := e.(type) {
	case *BadgerEngine, *MemoryEngine:
		return true
	case *NamespacedEngine:
		return SearchNodeProjectionSafe(v.inner)
	case *WALEngine:
		return SearchNodeProjectionSafe(v.engine)
	case interface{ SearchNodeProjectionOwner() (Engine, bool) }:
		if reflect.ValueOf(e).Kind() != reflect.Pointer {
			return false
		}
		owner, safe := v.SearchNodeProjectionOwner()
		return safe && owner == e
	default:
		return false
	}
}
