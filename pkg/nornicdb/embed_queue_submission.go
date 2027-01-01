package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/embeddingutil"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// embeddingSubject is what a text is of: a claimed node, or a relationship. The questions
// that differ between the two are its methods. Their order is that of refusalLocked, which
// calls them while claimMu is held.
type embeddingSubject interface {
	inWork() bool                // nobody has ended the work on it
	unchanged() error            // nil if it is stored as it was read
	decision() embeddingDecision // what a stop, a setting and the pause say
}

type claimedNode struct {
	ew   *EmbedWorker
	node *storage.Node
}

func (n claimedNode) inWork() bool {
	attempt := n.ew.claimedNodes[string(n.node.ID)]
	return attempt != nil && attempt.token == n.node.EmbeddingAttempt() && n.ew.currentAttemptLocked(attempt)
}

func (n claimedNode) unchanged() error {
	engine, err := n.ew.storeOf(n.node.ID)
	if err != nil {
		return err
	}
	return storage.EmbeddingInputNow(n.ew.ctx, engine, n.node)
}

func (n claimedNode) decision() embeddingDecision { return n.ew.decide(n.node.ID, n.node) }

// embeddingRefusal is why a text may not leave now.
type embeddingRefusal struct {
	decision embeddingDecision // if the decision says so; else embeddingSend, and cause tells:
	// storage.ErrEmbeddingSourceChanged: it is not what was claimed or read any more.
	// ErrEmbeddingSubmissionRefused: its caller does not permit it. Any other: the store
	// can't tell.
	cause error
}

// submission is the question of one call to a provider, for what its texts are of. It is the
// only one that automatic embedding has. ask answers it before every request of the call, and
// for HTTP again at the first byte of the text (providerbatch.Do). A refusal is noted for each
// subject, since a call can fail for other reasons as well.
type submission struct {
	ew            *EmbedWorker
	ctx           context.Context // of the whole call
	subjects      []embeddingSubject
	nodes         []*storage.Node // the same, if they are nodes: those can have a caller
	allProperties bool

	mu      sync.Mutex // a provider may make its requests side by side
	refused map[int]embeddingRefusal
	allowed int // answers that let a request go
}

// ask reports whether the next request may leave, with everything as it is stored now. The
// callers are asked first and without a lock, as that can take long. Everything else is asked
// while claimMu is held, so nothing that is known before the wait for it counts: a pause, a
// stop, a switch and a changed label policy take it once before they answer
// (awaitQuestions). So when one of them has answered, no request leaves any more that it
// forbids. The nodes of one call are asked one after the other: one that is written after its
// own turn goes out with the others as it was, and its vector is not kept.
func (s *submission) ask() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	unauthorized := s.ew.unauthorizedSubmissions(s.ctx, s.nodes, s.allProperties)
	s.ew.claimMu.Lock()
	defer s.ew.claimMu.Unlock()
	if err := s.ctx.Err(); err != nil {
		return err
	}
	s.ew.applyNodeDeletionsLocked()
	for i, subject := range s.subjects {
		refusal, refused := s.ew.refusalLocked(subject)
		if !refused && unauthorized[i] != nil {
			refusal, refused = embeddingRefusal{cause: unauthorized[i]}, true
		}
		if refused {
			if s.refused == nil {
				s.refused = make(map[int]embeddingRefusal)
			}
			s.refused[i] = refusal
		}
	}
	if len(s.refused) > 0 {
		return embed.ErrNotSent
	}
	s.allowed++
	return nil
}

// refusalLocked asks one subject, always in this order.
func (ew *EmbedWorker) refusalLocked(subject embeddingSubject) (embeddingRefusal, bool) {
	switch {
	case !subject.inWork():
		return embeddingRefusal{cause: storage.ErrEmbeddingSourceChanged}, true
	case ew.turns.held():
		return embeddingRefusal{decision: embeddingPaused}, true // its store is being replaced
	}
	switch err := subject.unchanged(); {
	case err == nil:
		decision := subject.decision()
		return embeddingRefusal{decision: decision}, decision != embeddingSend
	case errors.Is(err, multidb.ErrDatabaseOffline):
		return embeddingRefusal{decision: embeddingStopped}, true
	case nodeGone(nil, err):
		return embeddingRefusal{decision: embeddingLeftOut}, true
	default: // storage.ErrEmbeddingSourceChanged, or the store can't tell
		return embeddingRefusal{cause: err}, true
	}
}

// awaitQuestions waits for the claims and questions that began before. Whoever has changed
// an answer calls it, and answers itself after that.
func (ew *EmbedWorker) awaitQuestions() {
	ew.claimMu.Lock()
	ew.claimMu.Unlock() //nolint:staticcheck // Only waits.
}

// takeBack ends the claim of a node whose text has not left. It reports whether the search
// for work goes on.
func (ew *EmbedWorker) takeBack(node *storage.Node, refusal embeddingRefusal) bool {
	switch {
	case refusal.decision == embeddingLeftOut:
		ew.dropNodeEmbeddingRetry(node.ID)
		ew.releaseNodeClaim(node.ID)
	case refusal.decision != embeddingSend:
		ew.handBack(node.ID, false)
	case errors.Is(refusal.cause, storage.ErrEmbeddingSourceChanged):
		ew.handBack(node.ID, true)
	case errors.Is(refusal.cause, ErrEmbeddingSubmissionRefused):
		ew.refuseSubmission(node, refusal.cause)
	default:
		ew.claimMu.Lock()
		ew.failNodeReadLocked(node.ID, storage.EmbeddingMark{}, refusal.cause) // its mark was taken before
		ew.claimMu.Unlock()
		ew.releaseNodeClaim(node.ID)
	}
	return refusal.decision != embeddingPaused
}

// handBack ends a claim whose text was not sent. The node waits as before: in the pending
// index, or for its next attempt if it has failed, with the authority of its caller. One
// that was written meanwhile is read anew, after the others (noteWrittenLocked).
func (ew *EmbedWorker) handBack(id storage.NodeID, written bool) {
	ew.claimMu.Lock()
	job := ew.callerJobs[string(id)]
	if attempt := ew.claimedNodes[string(id)]; attempt != nil && (written || ew.nodeRetries[id] == nil) {
		attempt.invalidated = true // the release puts it back into the index
	}
	if written {
		ew.noteWrittenLocked(id)
	}
	ew.claimMu.Unlock()
	ew.releaseNodeClaim(id, job)
}

// noteWrittenLocked notes that a node was written between its claim and its vector, so that
// it begins anew. It can be written all the time, and would then hold up all others: the
// next other node comes before it, and so does each failed node that is due.
func (ew *EmbedWorker) noteWrittenLocked(id storage.NodeID) {
	if ew.writtenMeanwhile == nil {
		ew.writtenMeanwhile = make(map[storage.NodeID]bool)
	}
	ew.writtenMeanwhile[id] = false
}

// sendNodes is the way of claimed nodes to their provider, and it ends their claims. If a
// request may not leave, only the nodes for which it may not go back. The others are called
// again in the same way, so each round has fewer.
func (ew *EmbedWorker) sendNodes(provider embed.Background, nodes []*storage.Node, batch bool) (progressed bool) {
	ctx := ew.ctx
	opts := embeddingutil.EmbedTextOptionsFromFields(ew.config.PropertiesInclude, ew.config.PropertiesExclude, ew.config.IncludeLabels)
	structured := provider.TakesProperties()
	sources := make([]embeddingutil.EmbedText, len(nodes))
	texts := make([]string, len(nodes))
	properties := make([]map[string]any, len(nodes))
	indexes := make([]int, len(nodes))
	subjects := make([]embeddingSubject, len(nodes))
	for i, node := range nodes {
		indexes[i], subjects[i] = i, claimedNode{ew, node}
		sources[i] = embeddingutil.BuildEmbedText(node.Properties, node.Labels, opts)
		texts[i] = sources[i].Text
		if structured {
			properties[i] = ew.providerProperties(node)
		}
	}
	inCall := 0 // the texts of the last call
	answered := func(i int, document *embed.DocumentChunkResult, err error) {
		if err != nil && embed.FaultOf(err) != embed.FaultOfText {
			if inCall > 1 { // it says nothing about any of them
				ew.handBack(nodes[i].ID, false)
				progressed = true
				return
			}
			progressed = ew.stepBehind(nodes[i], err) || progressed
			ew.releaseNodeClaim(nodes[i].ID)
			return
		}
		progressed = ew.persistEmbeddedNode(nodes[i], sources[i], documentNodeEmbeddingResult(document, err), provider) || progressed
		ew.releaseNodeClaim(nodes[i].ID)
	}
	call := func(indexes []int) ([]*embed.DocumentChunkResult, []int, error) {
		called := selected(nodes, indexes)
		if allowed := ew.beginCall(provider, called); allowed < len(indexes) {
			for _, index := range indexes[allowed:] {
				ew.handBack(nodes[index].ID, false)
			}
			progressed = true
			return nil, indexes[:allowed], nil
		}
		inCall = len(indexes)
		began := time.Now()
		question := &submission{ew: ew, ctx: ctx, nodes: called, subjects: selected(subjects, indexes), allProperties: structured}
		documents, err := ew.callProvider(ctx, provider, question.ask, question.nodes, selected(texts, indexes), selected(properties, indexes), batch)
		if len(question.refused) == 0 && !errors.Is(err, embed.ErrNotSent) {
			if question.allowed > 0 {
				ew.endCall(ctx, provider, called, began, err)
			}
			return documents, nil, err
		}
		// Not sent, and no node is the reason: the server stops, or the request had ended
		// before the answer (providerbatch.Do). Then all begin anew, after the others.
		lapsed := len(question.refused) == 0
		again := []int{}
		for i, index := range indexes {
			refusal, refused := question.refused[i]
			switch {
			case i < len(documents) && documents[i] != nil: // its requests had left before
				answered(index, documents[i], nil)
			case refused:
				progressed = ew.takeBack(nodes[index], refusal) || progressed
			case lapsed:
				progressed = ew.takeBack(nodes[index], embeddingRefusal{cause: storage.ErrEmbeddingSourceChanged}) || progressed
			default:
				again = append(again, index)
			}
		}
		if question.allowed > 0 && len(again) > 0 {
			ew.waitAfterProviderRequest(ctx)
		}
		return nil, again, nil
	}
	if batch {
		ew.callIsolated(indexes, call, answered)
	} else {
		for i := range indexes {
			fmt.Printf("🔄 Processing node %s for embedding...\n", nodes[i].ID)
			ew.callIsolated(indexes[i:i+1], call, answered)
		}
	}
	return progressed
}

func selected[T any](all []T, indexes []int) []T {
	result := make([]T, len(indexes))
	for i, index := range indexes {
		result[i] = all[index]
	}
	return result
}

// callIsolated gets an answer for each index. A call that fails for its content is split, so
// that one document does not fail the others. again holds those that call wants called once
// more; it has seen to the rest itself.
func (ew *EmbedWorker) callIsolated(indexes []int, call func(indexes []int) (documents []*embed.DocumentChunkResult, again []int, err error), answered func(index int, document *embed.DocumentChunkResult, err error)) {
	if len(indexes) == 0 {
		return
	}
	documents, again, err := call(indexes)
	if again != nil {
		ew.callIsolated(again, call, answered)
		return
	}
	if err == nil && len(documents) != len(indexes) {
		err = fmt.Errorf("embedding document count mismatch: got %d, expected %d", len(documents), len(indexes))
	} else if err != nil && len(indexes) > 1 && len(documents) == len(indexes) { // the requests before the one that failed
		unanswered := make([]int, 0, len(indexes))
		for i, index := range indexes {
			if documents[i] != nil {
				answered(index, documents[i], nil)
			} else {
				unanswered = append(unanswered, index)
			}
		}
		indexes = unanswered
	}
	if retryable, classified := embeddingErrorRetryability(err); err != nil && len(indexes) > 1 && !(classified && retryable) && embed.FaultOf(err) == embed.FaultOfText {
		mid := len(indexes) / 2
		ew.callIsolated(indexes[:mid], call, answered)
		ew.callIsolated(indexes[mid:], call, answered)
		return
	}
	for i, index := range indexes {
		if err != nil {
			answered(index, nil, err)
		} else {
			answered(index, documents[i], nil)
		}
	}
}

// callProvider makes one call for one document or, with batch, for several.
func (ew *EmbedWorker) callProvider(ctx context.Context, provider embed.Background, ask func() error, nodes []*storage.Node, texts []string, properties []map[string]any, batch bool) (documents []*embed.DocumentChunkResult, err error) {
	size, overlap := ew.config.ChunkSize, ew.config.ChunkOverlap
	switch {
	case !batch && !provider.TakesProperties():
		document, err := ew.embedDocument(ctx, provider, ask, texts[0], nodes[0].ID)
		return []*embed.DocumentChunkResult{document}, err
	case !batch:
		var document *embed.DocumentChunkResult
		document, err = provider.SendProperties(ctx, ask, texts[0], properties[0], size, overlap)
		documents = []*embed.DocumentChunkResult{document}
	case provider.TakesProperties():
		documents, err = provider.SendPropertyBatch(ctx, ask, texts, properties, size, overlap)
	default:
		documents, err = provider.SendDocuments(ctx, ask, texts, size, overlap)
	}
	ew.afterCall(ctx, err)
	return documents, err
}

// embedDocument has the text of a node or relationship embedded: by the provider as a whole,
// or cut here and sent in requests of at most EmbedBatchSize pieces. If one of these may not
// leave, the vectors of those before are lost, unless the provider keeps them, as a
// CachedEmbedder does. ctx is the one of the workers' generation: a caller from outside takes it
// once (generation), as a reset begins another.
func (ew *EmbedWorker) embedDocument(ctx context.Context, provider embed.Background, ask func() error, text string, id storage.NodeID) (*embed.DocumentChunkResult, error) {
	if provider.TakesDocuments() {
		document, err := provider.SendDocument(ctx, ask, text, ew.config.ChunkSize, ew.config.ChunkOverlap)
		ew.afterCall(ctx, err)
		return document, err
	}
	pieces, err := provider.Cut(text, ew.config.ChunkSize, ew.config.ChunkOverlap)
	if err != nil {
		return nil, err
	}
	vectors, err := ew.embedPieces(ctx, provider, ask, pieces, id)
	if err != nil {
		return nil, err
	}
	return &embed.DocumentChunkResult{Chunks: pieces, Embeddings: vectors}, nil
}

// afterCall keeps the distance to the next request, if one has left.
func (ew *EmbedWorker) afterCall(ctx context.Context, err error) {
	if !errors.Is(err, embed.ErrNotSent) {
		ew.waitAfterProviderRequest(ctx)
	}
}
