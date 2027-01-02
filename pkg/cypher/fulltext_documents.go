// Author: Codex implementation lane, 2026-10-26 (NOR-148).
// Author of change relevance: #1683 review-correction lane (DeepSeek), 2026-11-02 (NOR-148).
package cypher

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/orneryd/nornicdb/internal/jsontext"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

type fulltextHit struct {
	id       string
	score    float64
	node     *storage.Node
	edge     *storage.Edge
	document *search.FulltextDocument
}

// fulltextTarget is what a full-text question of one kind reads through an index: the
// labels or relationship types and the properties, as the schema declares them now.
type fulltextTarget struct {
	name               string
	labels, properties []string
	relationships      bool
	// declaration is the index in the schema, nil for one that needs none.
	declaration *storage.FulltextIndex
	// alone says that the question reads the corpus for itself at once, and waits for nothing.
	alone bool
}

// fulltextIndexLooks is how often a question that waits for the corpus of an index looks
// this index up, because it was dropped or declared anew meanwhile. After that it reads for
// itself: who drops and declares an index again and again keeps no question waiting for ever.
const fulltextIndexLooks = 3

// defaultFulltextProperties are searched where a node index declares none.
var defaultFulltextProperties = []string{"content", "text", "title", "name", "description", "body", "summary", "path", "workerRole", "requirements"}

// askFulltextIndex looks the index up and answers a question of either procedure: with
// ranked hits, or, where a query names no words, with the rows it puts into result. An
// index that is dropped or declared anew while the question waits for its corpus is
// looked up again, so that the answer is the one it would get now: that of the new
// index, or that there is none.
//
// An index of the other kind, or one that needs no declaration, has no labels or types
// for the question. It reads every node or relationship then.
func (e *StorageExecutor) askFulltextIndex(ctx context.Context, name, query string, relationships bool, opts fulltextQueryOptions, result *ExecuteResult) ([]fulltextHit, error) {
	wildcard := isFulltextWildcard(query)
	presence, isPresence := fulltextFieldPresenceQuery(query)
	for look := 1; ; look++ {
		target := fulltextTarget{name: name, relationships: relationships, alone: look > fulltextIndexLooks}
		index, declared := readFulltextIndexDefinition(ctx, e.storage.GetSchema(), name)
		if declared {
			target.declaration, target.properties = index, index.Properties
			if target.labels = index.Labels; relationships {
				target.labels = index.RelationshipTypes
			}
		}
		if err := requireFulltextIndex(name, declared && (relationships || len(target.properties) > 0)); err != nil {
			return nil, err
		}
		if !relationships && len(target.properties) == 0 {
			target.properties = defaultFulltextProperties
		}
		if fulltextPresenceOutsideIndex(isPresence, presence, target.properties) {
			return nil, nil
		}
		if wildcard || isPresence {
			return nil, e.fulltextUnrankedRows(ctx, target, wildcard, presence, opts, result)
		}
		if hits, err := e.fulltextHits(ctx, target, query, opts); !errors.Is(err, search.ErrFulltextIndexChanged) {
			return hits, err
		}
	}
}

// withFulltextDocuments acquires one node/relationship corpus. The search
// service owns retained documents and their body document frequencies; the
// existing parser and evaluator remain the authority for the dialect's matching
// and scores. read receives the service's accepted read context, and this
// dialect forwards it to every document, entity and population read. entityRows
// asks for the documents' nodes or relationships beside them.
func (e *StorageExecutor) withFulltextDocuments(ctx context.Context, target fulltextTarget, ordered, entityRows bool, read func(context.Context, search.FulltextDocuments) error) error {
	svc := e.search()
	// A transaction reads its own snapshot and staged writes. Never install
	// that view as the executor's long-lived search service. A resolver that
	// disables search likewise owns no retained service.
	requestLocal := svc == nil && (e.searchResolver != nil || e.inTransaction(ctx))
	if requestLocal {
		svc = search.NewService(e.storage, search.DefaultVectorDimensions, nil)
		svc.SetLogger(e.logger())
		defer svc.Close()
	} else if svc == nil {
		svc = e.newUnmanagedSearchService(search.DefaultVectorDimensions)
	}
	if ordered {
		scope := search.FulltextDocumentScope{QueryNodes: e.queryNodeReader(ctx, e.storage) != nil, Relationships: target.relationships, Ordered: true}
		return svc.ReadFulltextDocuments(ctx, e.storage, scope, nil, read)
	}
	// Decay and REVEAL can change the visible corpus without a graph write.
	// Its owner remains the same, but its document view is request-scoped.
	engine := e.storage
	fresh := requestLocal || target.alone
	var policyRequest *auth.FineGrainedRequest
	var policySource storage.Engine
	if request := e.fineGrainedGraph; request != nil {
		if e.fineGrainedSource != nil && search.SharedCorpusVisible(request, e.executionDatabaseName(ctx), target.relationships) {
			engine = e.fineGrainedSource
		} else if !requestLocal && e.fineGrainedSource != nil && request.Fingerprint != "" {
			policyRequest, policySource = request, e.fineGrainedSource
		} else {
			fresh = true
		}
	}
	if storageHasDecayFiltering(engine) {
		fresh = true
	}
	scope, build := fulltextCorpus(svc.StorageEngine(), target)
	scope.QueryNodes, scope.EntityRows = e.queryNodeReader(ctx, engine) != nil, entityRows
	scope.Fresh = fresh
	scope.PolicyRequest, scope.PolicySource = policyRequest, policySource
	return svc.ReadFulltextDocuments(ctx, engine, scope, build, read)
}

// fulltextCorpus is the one description of an index's corpus: for a read, and for the
// preparation of the index before anybody reads it. engine is the storage of the search
// service, whose schema tells how long the index is declared.
func fulltextCorpus(engine storage.Engine, target fulltextTarget) (search.FulltextDocumentScope, search.FulltextDocumentBuilder) {
	// Schema identities use the same lossless string owner as catalog/schema
	// persistence, including admitted unpaired UTF16 units. A normalized JSON
	// replacement character cannot certify that two definitions are equal.
	labels, properties := target.labels, target.properties
	definition, _ := jsontext.Marshal([][]string{labels, properties})
	name := "nodes:" + target.name
	if target.relationships {
		name = "relationships:" + target.name
	}
	declared := func() any {
		schema := engine.GetSchema()
		if schema == nil {
			return target.declaration
		}
		index, _ := schema.GetFulltextIndex(target.name)
		return index
	}
	candidate := func(node *storage.Node, edge *storage.Edge) bool { return fulltextIndexMember(node, edge, labels) }
	build := func(node *storage.Node, edge *storage.Edge) *search.FulltextDocument {
		if !candidate(node, edge) {
			return nil
		}
		doc := buildFulltextDoc(node, edge, properties)
		if doc == nil {
			return nil
		}
		return &search.FulltextDocument{Text: doc.contentLower, Tokens: doc.contentTokenN, Value: doc, MatchFields: doc.properties, RetainedBytes: doc.retainedSize}
	}
	return search.FulltextDocumentScope{NodeLabels: labels, Properties: append([]string{}, properties...), Name: name, Definition: string(definition), Relationships: target.relationships, Candidate: candidate, Declaration: target.declaration, Declared: declared}, build
}

// PrepareFulltextIndexes has svc prepare the corpus of every declared full-text index
// of its database that has none, one after the other. It returns when that is
// done, with what failed. Where search prepares nothing ahead, the first question does.
func PrepareFulltextIndexes(ctx context.Context, svc *search.Service) error {
	if !svc.PreparesAhead() {
		return nil
	}
	return prepareFulltextIndexes(ctx, svc, func(string) bool { return true })
}

// ExpectFulltextIndexes tells svc which indexes are declared now. The corpora of all
// others end. Where indexes are prepared ahead (PreparesAhead), those that await their
// first corpus are shown as POPULATING until PrepareFulltextIndexes is done with them.
func ExpectFulltextIndexes(svc *search.Service) {
	engine := svc.StorageEngine()
	schema := engine.GetSchema()
	var scopes []search.FulltextDocumentScope
	if schema != nil && !storageHasDecayFiltering(engine) && svc.PreparesAhead() {
		for _, name := range schema.FulltextIndexNames() {
			if scope, _, exists := declaredFulltextCorpus(engine, schema, name); exists {
				scopes = append(scopes, scope)
			}
		}
	}
	svc.ExpectFulltextDocuments(scopes...)
}

// declaredFulltextCorpus is the corpus of an index as the schema defines it now.
func declaredFulltextCorpus(engine storage.Engine, schema *storage.SchemaManager, name string) (search.FulltextDocumentScope, search.FulltextDocumentBuilder, bool) {
	index, exists := schema.GetFulltextIndex(name)
	if !exists {
		return search.FulltextDocumentScope{}, nil, false
	}
	target := fulltextTarget{name: name, labels: index.Labels, properties: index.Properties, declaration: index}
	if len(index.RelationshipTypes) > 0 {
		target.labels, target.relationships = index.RelationshipTypes, true
	}
	scope, build := fulltextCorpus(engine, target)
	return scope, build, true
}

// fulltextIndexState is what SHOW INDEXES and db.indexes say of a full-text index. It is the
// only one that shows the state, so a kept result that rests on it is noted here.
func (e *StorageExecutor) fulltextIndexState(ctx context.Context, name string) (state string, percent float64) {
	if svc, schema := e.search(), e.storage.GetSchema(); svc != nil && schema != nil {
		e.noteFulltextStates(ctx, svc)
		if ready, percent := fulltextIndexReady(svc, schema, name); !ready {
			return "POPULATING", percent
		}
	}
	return "ONLINE", 100
}

func fulltextIndexReady(svc *search.Service, schema *storage.SchemaManager, name string) (ready bool, percent float64) {
	if storageHasDecayFiltering(svc.StorageEngine()) {
		return true, 100 // no copy is retained, every search reads what is visible now
	}
	scope, _, exists := declaredFulltextCorpus(svc.StorageEngine(), schema, name)
	if !exists {
		return true, 100
	}
	return svc.FulltextDocumentsReady(scope)
}

// awaitFulltextIndexes waits until the full-text index name, or every one if it is
// empty, is ONLINE. An index that is declared anew meanwhile is waited for as well, and
// one that is dropped is not there any more. In a transaction it waits for the indexes
// that were there before; one that the transaction creates has no copy until it commits.
func (e *StorageExecutor) awaitFulltextIndexes(ctx context.Context, name string, deadline time.Time) error {
	svc := e.search()
	if svc == nil {
		return nil
	}
	waiting, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for pending := true; pending; {
		pending = false
		if err := prepareFulltextIndexes(waiting, svc, func(index string) bool {
			if name != "" && index != name {
				return false
			}
			ready, _ := fulltextIndexReady(svc, e.storage.GetSchema(), index)
			pending = pending || !ready
			return !ready
		}); err != nil {
			if ctx.Err() == nil && waiting.Err() != nil {
				return newSemanticError("Neo.ClientError.Procedure.ProcedureCallFailed", "ProcedureCallFailed", "Expected index to come online within a reasonable time.")
			}
			return err
		}
	}
	if name != "" {
		if _, declared := e.storage.GetSchema().GetFulltextIndex(name); !declared {
			return indexNotFoundError(name)
		}
	}
	return nil
}

func prepareFulltextIndexes(ctx context.Context, svc *search.Service, wanted func(name string) bool) error {
	engine := svc.StorageEngine()
	schema := engine.GetSchema()
	if schema == nil || storageHasDecayFiltering(engine) {
		return nil
	}
	var failed error
	for _, name := range schema.FulltextIndexNames() {
		scope, build, exists := declaredFulltextCorpus(engine, schema, name)
		if !exists || !wanted(name) {
			continue
		}
		// One that fails does not keep the others from being prepared.
		failed = errors.Join(failed, svc.PrepareFulltextDocuments(ctx, scope, build))
	}
	return failed
}

// followFulltextIndexes has the database's search service follow a change of the
// declared full-text indexes once it is committed: it lets go of the corpora of those
// that are gone, and prepares the new ones in the background. An executor without a
// service leaves both to the first read.
func (e *StorageExecutor) followFulltextIndexes(ctx context.Context) error {
	svc := e.search()
	if svc == nil {
		return nil
	}
	return e.afterCommit(ctx, func(ctx context.Context) error {
		ExpectFulltextIndexes(svc)
		svc.RunBackgroundTask(func() { _ = PrepareFulltextIndexes(svc.LifetimeContext(), svc) })
		return nil
	})
}

// fulltextIndexMember is the index's label or relationship-type membership, the
// one test that decides whether an entity can be one of its documents or rows.
// At most one of node and edge is non-nil.
func fulltextIndexMember(node *storage.Node, edge *storage.Edge, labels []string) bool {
	if edge != nil {
		return matchesRelationshipTypes(edge, labels)
	}
	return node != nil && matchesLabels(node, labels)
}

// fulltextUnrankedRows evaluates the original raw-row predicates during
// acquisition. Only accepted output rows are constructed, in release order.
func (e *StorageExecutor) fulltextUnrankedRows(ctx context.Context, target fulltextTarget, wildcard bool, property string, opts fulltextQueryOptions, result *ExecuteResult) error {
	if opts.limit == 0 {
		return nil
	}
	labels, properties := target.labels, target.properties
	page := fulltextRowPage{result: result, opts: opts}
	return e.withFulltextDocuments(ctx, target, true, true, func(readCtx context.Context, source search.FulltextDocuments) error {
		if target.relationships {
			// VisitEdges checks readCtx before each relationship, as VisitNodes does.
			return source.VisitEdges(readCtx, func(edge *storage.Edge) error {
				if !fulltextIndexMember(nil, edge, labels) {
					return nil
				}
				var matched bool
				if wildcard {
					matched = len(properties) == 0 || edgeHasAnyNonEmptyProperty(edge, properties)
				} else {
					matched = edgeHasNonEmptyProperty(edge, property)
				}
				if !matched {
					return nil
				}
				if page.append([]any{e.procedureRelationship(edge), float64(1)}) {
					return storage.ErrIterationStopped
				}
				return nil
			})
		}
		return source.VisitNodes(readCtx, func(node *storage.Node) error {
			if !fulltextIndexMember(node, nil, labels) {
				return nil
			}
			var matched bool
			if wildcard {
				matched = extractTextContent(node, properties) != ""
			} else {
				matched = nodeHasNonEmptyProperty(node, property)
			}
			if matched {
				if page.append([]any{node, float64(1)}) {
					return storage.ErrIterationStopped
				}
			}
			return nil
		})
	})
}

func (e *StorageExecutor) fulltextHits(ctx context.Context, target fulltextTarget, query string, opts fulltextQueryOptions) ([]fulltextHit, error) {
	parsed, err := ParseFulltextQuery(query)
	if err != nil {
		return nil, err
	}
	if parsed.IsEmpty() {
		return nil, nil
	}
	var hits []fulltextHit
	identities := !target.relationships && opts.demand.read == search.HitNodeIdentity
	err = e.withFulltextDocuments(ctx, target, false, !identities, func(readCtx context.Context, corpus search.FulltextDocuments) error {
		hits = nil
		// The service supplies exact complete-corpus body frequencies; candidate
		// selection never substitutes final-match counts for those score inputs.
		frequencies, err := corpus.BodyDocumentFrequencies(readCtx, parsed.PrimaryTerms())
		if err != nil {
			return err
		}
		evalCtx := &ftEvalCtx{DefaultFields: target.properties, avgDocLen: corpus.AverageLength(), totalDocs: corpus.Count(), docFreq: frequencies}
		if err := search.ReadFulltextCandidates(readCtx, corpus, parsed.root, fulltextLiteralReader{}, func(id string, document *search.FulltextDocument) error {
			matched, score := parsed.Match(evalCtx, document.Value.(*ftDoc))
			if !matched {
				return nil
			}
			if score <= 0 {
				score = 1
			}
			hits = append(hits, fulltextHit{id: id, score: score, document: document})
			return nil
		}); err != nil {
			return err
		}
		sort.Slice(hits, func(i, j int) bool {
			if hits[i].score == hits[j].score {
				return hits[i].id < hits[j].id
			}
			return hits[i].score > hits[j].score
		})
		hits = hits[min(opts.skip, len(hits)):]
		if opts.limit >= 0 && opts.limit < len(hits) {
			hits = hits[:opts.limit]
		}
		if !target.relationships {
			rows := make([]search.FulltextRow, len(hits))
			for i := range hits {
				rows[i] = search.FulltextRow{ID: hits[i].id, Document: hits[i].document}
				hits[i].document = nil
			}
			var nodes []*storage.Node
			if identities {
				nodes, err = search.RowIdentities(readCtx, storage.DatabaseOf(e.storage), rows)
			} else if properties := opts.demand.projection(); properties != nil {
				read := corpus.RowNodes
				if opts.demand.read == search.HitNodeValues {
					read = corpus.RowValues
				}
				nodes, err = read(readCtx, rows, properties)
			} else {
				metadata, readOnly := statementReadsMetadata(ctx)
				nodes, err = corpus.RowWholeNodes(readCtx, rows, metadata && readOnly)
			}
			if err != nil {
				return err
			}
			for i := range hits {
				hits[i].node = nodes[i]
			}
			return nil
		}
		for i := range hits {
			node, edge, err := corpus.Entity(readCtx, hits[i].id, hits[i].document)
			if err != nil {
				return err
			}
			hits[i].node, hits[i].edge = node, edge
			hits[i].document = nil
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return hits, nil
}
