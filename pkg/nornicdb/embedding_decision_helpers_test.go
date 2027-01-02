package nornicdb

import (
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// setEmbeddingAdmission sets a decision that knows only "embed" and "leave out".
func (ew *EmbedWorker) setEmbeddingAdmission(admit func(storage.NodeID) bool) {
	ew.setEmbeddingDecision(func(id storage.NodeID, _ *storage.Node) embeddingDecision {
		if admit(id) {
			return embeddingSend
		}
		return embeddingLeftOut
	})
}

func (db *DB) managedEmbeddingAllowed(id storage.NodeID) bool {
	return db.decideNodeEmbedding(id, nil).pending()
}

// What follows is for tests of a part of the way to the provider: no node, no question.
func permitted() error { return nil }

func (ew *EmbedWorker) resolveEmbedder(id storage.NodeID) (embed.Embedder, error) {
	selection := ew.selectEmbeddingProvider()
	if selection.resolver != nil {
		if provider, err := selection.resolver(id); err != nil || provider != nil {
			return provider, err
		}
	}
	return selection.provider, nil
}

func (ew *EmbedWorker) processClaimedNode(node *storage.Node, provider embed.Background) bool {
	return ew.sendNodes(provider, []*storage.Node{node}, false)
}

func (ew *EmbedWorker) embedBatchWithRetry(pieces []string) ([][]float32, error) {
	return ew.sendPieces(ew.ctx, embed.InBackground(ew.currentEmbedder()), permitted, pieces)
}

func (ew *EmbedWorker) embedChunksInBatches(pieces []string, id storage.NodeID) ([][]float32, error) {
	vectors, err := ew.embedPieces(ew.ctx, embed.InBackground(ew.currentEmbedder()), permitted, pieces, id)
	if len(vectors) == 0 {
		return nil, err
	}
	return vectors, err
}

func (ew *EmbedWorker) embedDocumentBatchIsolated(provider embed.Embedder, texts []string) ([]*embed.DocumentChunkResult, []error) {
	documents, errs := make([]*embed.DocumentChunkResult, len(texts)), make([]error, len(texts))
	indexes := make([]int, len(texts))
	for i := range indexes {
		indexes[i] = i
	}
	ew.callIsolated(indexes, func(indexes []int) ([]*embed.DocumentChunkResult, []int, error) {
		results, err := ew.callProvider(ew.ctx, embed.InBackground(provider), permitted, nil, selected(texts, indexes), nil, true)
		return results, nil, err
	}, func(i int, document *embed.DocumentChunkResult, err error) { documents[i], errs[i] = document, err })
	return documents, errs
}
