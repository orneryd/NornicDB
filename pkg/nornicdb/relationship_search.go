package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/orneryd/nornicdb/internal/providerbatch"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/embeddingutil"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// errRelationshipEmbedderUnavailable defers a relationship's embedding until
// an embedder is loaded.
var errRelationshipEmbedderUnavailable = errors.New("no embedder loaded for relationship search")

// relationshipEmbedFunc embeds relationships for relationship search
// (#1065). The text is built as a node's
// (NORNICDB_EMBEDDING_PROPERTIES_INCLUDE / EXCLUDE), with the relationship
// type in place of labels (NORNICDB_EMBEDDING_INCLUDE_LABELS), and split into
// chunks and embedded as a node's is, with the database's embedder.
func (db *DB) relationshipEmbedFunc(dbName string) search.RelationshipEmbedFunc {
	return func(ctx context.Context, edge *storage.Edge) (search.RelationshipEmbedding, error) {
		db.mu.RLock()
		queue := db.embedQueue
		config := db.embedWorkerConfig
		db.mu.RUnlock()
		if queue == nil || config == nil {
			return search.RelationshipEmbedding{}, errRelationshipEmbedderUnavailable
		}
		embedder, identity, err := db.relationshipEmbedder(dbName, true)
		if err != nil {
			return search.RelationshipEmbedding{}, err
		}
		text := relationshipEmbeddingText(edge, config)
		if text == "" {
			return search.RelationshipEmbedding{}, nil
		}
		generation := queue.generation().Context()
		question := &submission{ew: queue, ctx: generation, subjects: []embeddingSubject{relationshipInWork{ctx.Err, providerbatch.Question(ctx), db, dbName}}}
		document, err := queue.embedDocument(generation, embed.InBackground(embedder), question.ask, text, storage.NodeID(edge.ID))
		if err != nil || document == nil {
			return search.RelationshipEmbedding{}, err
		}
		return search.RelationshipEmbedding{Vectors: document.Embeddings, Spans: relationshipChunkSpans(edge, config, document.Chunks, len(document.Embeddings)), Model: identity}, nil
	}
}

// relationshipInWork is a relationship whose text the search has given to the queue.
type relationshipInWork struct {
	ended    func() error // whether the search of the database has ended
	same     func() error // the search reads the relationship and compares it
	db       *DB
	database string
}

func (r relationshipInWork) inWork() bool     { return r.ended() == nil }
func (r relationshipInWork) unchanged() error { return r.same() }
func (r relationshipInWork) decision() embeddingDecision {
	return r.db.decideEmbedding(r.database, nil)
}

// trimTypeLine removes the type line from a chunk's start: the whole line,
// or, for a chunk an overlap or a small chunk size started inside it, the
// line's tail (from any point to its newline).
func trimTypeLine(chunk, prefix string) string {
	for start := 0; start < len(prefix); start++ {
		if strings.HasPrefix(chunk, prefix[start:]) {
			return chunk[len(prefix)-start:]
		}
	}
	return chunk
}

// relationshipChunkSpans is where each chunk of a relationship's embedding
// text lies in its string properties, as a node's chunks are placed
// (embeddingutil.RecordChunkSpans): none unless the chunks match the vectors
// one to one. A leading "type: " line, when labels are included, isn't a
// property, so it is left out of the text the chunks are found in.
func relationshipChunkSpans(edge *storage.Edge, config *EmbedWorkerConfig, chunks []string, vectors int) []embeddingutil.ChunkSpan {
	if len(chunks) == 0 || len(chunks) != vectors {
		return nil
	}
	source := embeddingutil.BuildEmbedText(edge.Properties, nil, relationshipEmbedTextOptions(config))
	if config.IncludeLabels && edge.Type != "" {
		prefix := "type: " + edge.Type + "\n"
		aligned := make([]string, len(chunks))
		for index, chunk := range chunks {
			aligned[index] = trimTypeLine(chunk, prefix)
		}
		chunks = aligned
	}
	return source.ChunkSpans(chunks)
}

// relationshipEmbedPolicy is what a relationship's embedding text depends on besides
// the relationship: the properties that go into it and whether its type does. What
// makes vectors of that text is named by embed.Config.VectorIdentity.
func relationshipEmbedPolicy(config *EmbedWorkerConfig) string {
	options := relationshipEmbedTextOptions(config)
	names := func(list []string) []string { return slices.Compact(slices.Sorted(slices.Values(list))) } // the text takes them in its own order
	return fmt.Sprintf("include=%q;exclude=%q;type=%t", names(options.Include), names(options.Exclude), config != nil && config.IncludeLabels)
}

// relationshipVectorIdentity names what makes the vectors of dbName's relationships now.
func (db *DB) relationshipVectorIdentity(dbName string, load bool) (string, error) {
	_, identity, err := db.relationshipEmbedder(dbName, load)
	return identity, err
}

// relationshipEmbedder returns the embedder that works for dbName, for questions as for
// relationships, with the identity of its vectors. Another model than the configured
// one can stand in, and a loaded model says its name and width itself. See
// workingEmbedder for load.
func (db *DB) relationshipEmbedder(dbName string, load bool) (embed.Embedder, string, error) {
	embedder, config := db.workingEmbedder(dbName, load)
	if embedder == nil {
		return nil, "", errRelationshipEmbedderUnavailable
	}
	if name := embedder.Model(); name != "" {
		config.Model = name
	}
	if width := embedder.Dimensions(); width > 0 {
		config.Dimensions = width
	}
	db.mu.RLock()
	worker := db.embedWorkerConfig
	db.mu.RUnlock()
	if worker == nil {
		return embedder, config.VectorIdentity(0, 0), nil
	}
	return embedder, config.VectorIdentity(worker.ChunkSize, worker.ChunkOverlap), nil
}

// relationshipEmbedTextOptions are the property lists for a relationship's
// embedding text: the relationship lists where set
// (NORNICDB_EMBEDDING_RELATIONSHIP_PROPERTIES_INCLUDE / _EXCLUDE), each
// otherwise the node list.
func relationshipEmbedTextOptions(config *EmbedWorkerConfig) *embeddingutil.EmbedTextOptions {
	if config == nil {
		return embeddingutil.EmbedTextOptionsFromFields(nil, nil, false)
	}
	include, exclude := config.PropertiesInclude, config.PropertiesExclude
	if len(config.RelationshipPropertiesInclude) > 0 {
		include = config.RelationshipPropertiesInclude
	}
	if len(config.RelationshipPropertiesExclude) > 0 {
		exclude = config.RelationshipPropertiesExclude
	}
	return embeddingutil.EmbedTextOptionsFromFields(include, exclude, false)
}

// relationshipEmbeddingText is a relationship's embedding text: its type,
// when labels are included, then its properties as a node's are taken. No
// properties to embed gives no text.
func relationshipEmbeddingText(edge *storage.Edge, config *EmbedWorkerConfig) string {
	options := relationshipEmbedTextOptions(config)
	policy := embeddingutil.TextPolicy(options)
	fed := false
	for key := range edge.Properties {
		if policy.FeedsText(key) {
			fed = true
			break
		}
	}
	if !fed {
		return ""
	}
	text := strings.TrimSpace(embeddingutil.BuildText(edge.Properties, nil, options))
	if config.IncludeLabels && edge.Type != "" {
		return "type: " + edge.Type + "\n" + text
	}
	return text
}

// wakeRelationshipEmbedding wakes every database's relationship embedding whenever
// another model can work than before or a pause has ended, so that the relationships are
// embedded before the next search needs them. It decides nothing: which vectors count is
// asked when they are used (search.SetRelationshipModel).
func (db *DB) wakeRelationshipEmbedding() {
	db.searchServicesMu.RLock()
	defer db.searchServicesMu.RUnlock()
	for _, entry := range db.searchServices {
		if entry != nil && entry.svc != nil {
			entry.svc.WakeRelationshipEmbedding()
		}
	}
}

// indexRelationshipFromEvent queues a refresh of a relationship a storage
// event reports as written, in its database's search service if that exists.
// The refresh reads the stored relationship and updates both its property
// vectors and, when that is on, relationship search.
func (db *DB) indexRelationshipFromEvent(edge *storage.Edge) {
	if edge == nil {
		return
	}
	db.queueSearchRefreshEvent(searchRelationshipChange, string(edge.ID))
}

// relationshipSearchService is dbName's search service if it exists and
// indexes relationships; storage events don't create one.
func (db *DB) relationshipSearchService(dbName string) *search.Service {
	db.searchServicesMu.RLock()
	entry := db.searchServices[dbName]
	db.searchServicesMu.RUnlock()
	if entry == nil || !entry.svc.RelationshipSearchEnabled() {
		return nil
	}
	return entry.svc
}
