// Author: #1683 implementation lane (Codex), 2026-11-01.
package search

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// FulltextRetentionStatus describes an optional procedure corpus. Released
// indexes remain searchable: the same acquisition reads their data from storage.
type FulltextRetentionStatus struct {
	Index         string `json:"index"`
	Relationships bool   `json:"relationships"`
	Retained      bool   `json:"retained"`
	StorageReads  bool   `json:"storage_reads"`
	Documents     int    `json:"documents"`
	Bytes         int64  `json:"estimated_bytes"`
	MemoryUsed    int64  `json:"memory_used_bytes"`
	MemoryLimit   int64  `json:"memory_limit_bytes"`
	MemorySource  string `json:"memory_source"`
}

func (s *Service) documentOwner() *fulltextDocumentOwner {
	s.fulltextDocumentsMu.Lock()
	defer s.fulltextDocumentsMu.Unlock()
	if s.Closed() {
		return nil
	}
	if s.fulltextDocuments == nil {
		o := newFulltextDocumentOwner()
		o.closed = s.lifecycleCtx.Done()
		o.reportTransition = s.reportFulltextTransition
		o.follow = func(projection *fulltextDocumentProjection) bool { return s.followFulltextCorpus(o, projection) }
		o.cache = memory.RegisterRetainedCache(s.memoryPolicy, o.releaseDocuments)
		s.fulltextDocuments = o
	}
	return s.fulltextDocuments
}

// knownDocumentOwner returns the owner, or nil while no index was declared or asked for:
// a service without one registers nothing.
func (s *Service) knownDocumentOwner() *fulltextDocumentOwner {
	s.fulltextDocumentsMu.Lock()
	defer s.fulltextDocumentsMu.Unlock()
	return s.fulltextDocuments
}

// FulltextRetention returns the current optional-copy state for the existing
// database search status owner. Reading status never initializes an index.
func (s *Service) FulltextRetention() []FulltextRetentionStatus {
	if s == nil {
		return nil
	}
	o := s.knownDocumentOwner()
	if o == nil {
		return nil
	}
	o.changes.Lock()
	result := make([]FulltextRetentionStatus, 0, len(o.registrations))
	for _, r := range o.registrations {
		if r.status != nil {
			result = append(result, *r.status)
		}
	}
	o.changes.Unlock()
	sort.Slice(result, func(i, j int) bool {
		if result[i].Index == result[j].Index {
			return !result[i].Relationships && result[j].Relationships
		}
		return result[i].Index < result[j].Index
	})
	return result
}

// released reports whether the copy of r was given up for want of memory.
func (o *fulltextDocumentOwner) released(r *fulltextRegistration) bool {
	o.changes.Lock()
	defer o.changes.Unlock()
	return r.status != nil && r.status.StorageReads
}

// releaseDocuments detaches whole generations under the metadata mutex, without
// waiting for a reader or mutating its view. That reader now owns request data
// only: registry identity prevents it from reinstalling the detached generation.
func (o *fulltextDocumentOwner) releaseDocuments(budget memory.Budget) {
	o.changes.Lock()
	report := false
	for _, r := range o.registrations {
		if r.policy {
			o.endLocked(r)
			continue
		}
		if r.projection == nil {
			continue
		}
		if r.status == nil || !r.status.StorageReads {
			index, relationships := fulltextRetentionIdentity(r.name)
			r.status = &FulltextRetentionStatus{Index: index, Relationships: relationships, StorageReads: true,
				MemoryUsed: budget.Used, MemoryLimit: budget.Limit, MemorySource: budget.Source}
			report = o.queueTransition(*r.status, false) || report
		}
		// Do not touch projection.view: an active lease may still be evaluating
		// it. Taking the copy out is the cache's complete retirement. A first
		// preparation is not going to go on, so nobody waits for it.
		r.expected = false
		o.detachLocked(r)
	}
	o.changes.Unlock()
	if report {
		o.reportTransitions()
	}
}

func (o *fulltextDocumentOwner) retireDocuments() {
	o.changes.Lock()
	for _, r := range o.registrations {
		o.endLocked(r)
	}
	o.changes.Unlock()
}

func (o *fulltextDocumentOwner) admitDocuments(projection *fulltextDocumentProjection, view *fulltextDocumentView) {
	// The estimate is the resident documents plus their hash table and the one
	// retained frequency set this view may hold.
	bytes := view.retainedBytes + int64(len(view.documents))*192 + fulltextFrequencyBytes(view.frequencies)
	if view.literals != nil {
		bytes += view.literals.retainedBytes()
	}
	// The read reaches here after it materialized this generation, so the
	// physical usage the budget observes already contains it. Admitting the
	// corpus as forecast growth would charge it twice and demand room for a
	// second corpus: a released corpus near the limit could then never refill,
	// and every read would repopulate the whole corpus, be denied, and release
	// it again. Admit the resident copy against current usage and keep bytes as
	// the reported estimate. Refill keeps its own hysteresis: released
	// still selects the stricter recovered-capacity threshold.
	budget, allowed := o.cache.Admission(0, o.released(projection.registration))
	if !allowed {
		o.releaseDocuments(budget)
		return
	}
	o.changes.Lock()
	if !o.holdsLocked(projection) {
		o.changes.Unlock()
		return
	}
	select {
	case <-o.closed:
		o.changes.Unlock()
		return
	default:
	}
	r := projection.registration
	refilled := r.status != nil && r.status.StorageReads
	index, relationships := fulltextRetentionIdentity(r.name)
	status := FulltextRetentionStatus{Index: index, Relationships: relationships, Retained: true,
		Documents: view.documentCount(), Bytes: bytes, MemoryUsed: budget.Used, MemoryLimit: budget.Limit, MemorySource: budget.Source}
	r.status = &status
	report := refilled && o.queueTransition(status, true)
	o.changes.Unlock()
	if report {
		o.reportTransitions()
	}
}

func fulltextRetentionIdentity(name string) (string, bool) {
	kind, index, qualified := strings.Cut(name, ":")
	if !qualified {
		return name, false
	}
	return index, kind == "relationships"
}

type fulltextRetentionTransition struct {
	status   FulltextRetentionStatus
	refilled bool
}

// queueTransition is called with changes held. One caller drains committed
// transitions in order, outside all owner locks. Reentrant logger consumers can
// query status or search without recursively acquiring a held owner mutex.
func (o *fulltextDocumentOwner) queueTransition(status FulltextRetentionStatus, refilled bool) bool {
	o.transitions = append(o.transitions, fulltextRetentionTransition{status: status, refilled: refilled})
	if o.reporting {
		return false
	}
	o.reporting = true
	return true
}

func (o *fulltextDocumentOwner) reportTransitions() {
	for {
		o.changes.Lock()
		if len(o.transitions) == 0 {
			o.transitions, o.reporting = nil, false
			o.changes.Unlock()
			return
		}
		next := o.transitions[0]
		o.transitions[0] = fulltextRetentionTransition{}
		o.transitions = o.transitions[1:]
		o.changes.Unlock()
		o.reportTransition(next.status, next.refilled)
	}
}

// fulltextDatabase names the database in a line for the operator.
func (s *Service) fulltextDatabase() string {
	database := s.cacheNamespace
	if database == "" {
		if namespaced, ok := s.engine.(interface{ Namespace() string }); ok {
			database = namespaced.Namespace()
		}
	}
	if database == "" {
		database = "unscoped"
	}
	return database
}

func (s *Service) reportFulltextTransition(status FulltextRetentionStatus, refilled bool) {
	database := s.fulltextDatabase()
	message := "Full-text retained copies released: database=%q index=%q relationships=%t memory_used_bytes=%d memory_limit_bytes=%d memory_source=%s; searches on this index now read from storage"
	level := slog.LevelWarn
	if refilled {
		message = "Full-text retained copies refilled: database=%q index=%q relationships=%t memory_used_bytes=%d memory_limit_bytes=%d memory_source=%s; searches on this index reuse the maintained corpus"
		level = slog.LevelInfo
	}
	s.logEvent(context.Background(), level, localization.SearchOperatorEvent(message,
		database, status.Index, status.Relationships, status.MemoryUsed, status.MemoryLimit, status.MemorySource))
}

func fulltextDocumentBytes(doc *FulltextDocument) int64 {
	if doc.RetainedBytes > 0 {
		return doc.RetainedBytes
	}
	return int64(len(doc.Text)) + 128
}

func (v *fulltextDocumentView) captureImage(doc *FulltextDocument, id string, node *storage.Node, edge *storage.Edge) {
	if !v.captureImages {
		return
	}
	if v.images == nil {
		v.images = make(map[*FulltextDocument]fulltextDocumentChange)
	}
	v.images[doc] = fulltextDocumentChange{id: id, node: node, edge: edge}
}

var errFulltextRowUnavailable = errors.New("search: admitted full-text row unavailable")

// Entity materializes an emitted row on the caller's context. A population
// already holds its original image for this request; a reuse hydrates from its
// short-certified committed capture. It never obtains a later live image. A
// callback may be reevaluated once through the original population if a
// captured row is unavailable.
func (d FulltextDocuments) Entity(ctx context.Context, id string, document *FulltextDocument) (*storage.Node, *storage.Edge, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if image, exists := d.view.images[document]; exists {
		return image.node, image.edge, nil
	}
	if !d.certified() {
		return nil, nil, errFulltextRowUnavailable
	}
	var node *storage.Node
	var edge *storage.Edge
	var err error
	if d.view.relationships {
		edge, err = ReadHit(ctx, storage.EdgeID(id), d.readRowEdge)
	} else {
		node, err = ReadHit(ctx, storage.NodeID(id), d.readRowNode)
	}
	if err != nil {
		return nil, nil, err
	}
	if node == nil && edge == nil || !d.certified() {
		// Absence is the native stream's visibility/decode disposition;
		// reacquire the population instead of serving an uncertified row.
		return nil, nil, errFulltextRowUnavailable
	}
	return node, edge, nil
}

// certified reports whether rows can still be read as the documents were: from
// the snapshot they were certified for, or, for the documents of a policy, while
// the graph is at their revision.
func (d FulltextDocuments) certified() bool {
	if d.policyGraph == nil {
		return d.snapshot != nil
	}
	current, ok := d.policyGraph.GraphMutationVersion()
	return ok && current == d.policyVersion
}

func (d FulltextDocuments) readRowNode(ctx context.Context, id storage.NodeID) (node *storage.Node, err error) {
	if d.policyGraph != nil {
		if reader, ok := d.acquisition.engine.(storage.QueryNodeReader); d.view.queryNodes && ok {
			return reader.GetQueryNode(ctx, id)
		}
		return d.acquisition.engine.GetNode(ctx, id)
	}
	if reader, ok := d.snapshot.(storage.QueryNodeReader); d.view.queryNodes && ok {
		node, err = reader.GetQueryNode(ctx, id)
	} else {
		node, err = d.snapshot.ReadNode(ctx, id)
	}
	queryprofile.EntityReadResult(queryprofile.Access(ctx, queryprofile.KindNodeByIDSeek, ""), node, err)
	return node, err
}

func (d FulltextDocuments) readRowEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	if d.policyGraph != nil {
		return d.acquisition.engine.GetEdge(ctx, id)
	}
	edge, err := d.snapshot.ReadEdge(ctx, id)
	queryprofile.EntityReadResult(queryprofile.Access(ctx, queryprofile.KindRelationshipByIDSeek, ""), edge, err)
	return edge, err
}

// FulltextRow names one row a caller returns: a document it was given and the
// ID of its entity.
type FulltextRow struct {
	ID       string
	Document *FulltextDocument
}

// RowIdentities is the nodes of rows with no more than their ID and database. It
// reads nothing: these documents are those of the nodes that exist and are
// visible to the reader at the revision the read was certified for.
func RowIdentities(ctx context.Context, database string, rows []FulltextRow) ([]*storage.Node, error) {
	identities, nodes := identityNodes(database, len(rows)), make([]*storage.Node, len(rows))
	for index := range rows {
		if err := hitCancellation(ctx, index); err != nil {
			return nil, err
		}
		identities[index].ID = storage.NodeID(rows[index].ID)
		nodes[index] = &identities[index]
	}
	return nodes, nil
}

// RowNodes materializes the nodes of rows, in their order, as Entity does, but
// together and with only properties. The nodes belong to the caller.
func (d FulltextDocuments) RowNodes(ctx context.Context, rows []FulltextRow, properties []string) ([]*storage.Node, error) {
	return d.rowNodes(ctx, rows, storage.NodeSelection{Properties: append([]string{}, properties...)}, false)
}

// RowValues is RowNodes for a caller that uses no more than the ID and the values: labels
// and timestamps can be missing.
func (d FulltextDocuments) RowValues(ctx context.Context, rows []FulltextRow, properties []string) ([]*storage.Node, error) {
	return d.rowNodes(ctx, rows, storage.NodeSelection{Properties: append([]string{}, properties...), ValuesOnly: true}, false)
}

// RowWholeNodes is RowNodes with all properties, and with the vectors unless
// metadata says that the caller does without.
func (d FulltextDocuments) RowWholeNodes(ctx context.Context, rows []FulltextRow, metadata bool) ([]*storage.Node, error) {
	return d.rowNodes(ctx, rows, storage.NodeSelection{}, metadata)
}

func (d FulltextDocuments) rowNodes(ctx context.Context, rows []FulltextRow, selection storage.NodeSelection, metadata bool) ([]*storage.Node, error) {
	nodes, properties := make([]*storage.Node, len(rows)), selection.Properties
	var positions []int
	for index, row := range rows {
		if err := hitCancellation(ctx, index); err != nil {
			return nil, err
		}
		if image, exists := d.view.images[row.Document]; exists {
			nodes[index] = selectedNodeCopy(image.node, properties)
			continue
		}
		positions = append(positions, index)
		selection.IDs = append(selection.IDs, storage.NodeID(row.ID))
	}
	if len(positions) == 0 {
		return nodes, ctx.Err()
	}
	read := d.selectRowNodes
	if properties == nil && !metadata && !d.view.queryNodes {
		// No selection returns vectors.
		read = func(context.Context, storage.NodeSelection, func(int, *storage.Node) error) error {
			return storage.ErrNotImplemented
		}
	}
	if !d.certified() {
		return nil, errFulltextRowUnavailable
	}
	found := 0
	answered, err := selectHits(ctx, selection, read, func(position int, node *storage.Node) {
		found++
		nodes[positions[position]] = node
	})
	if !answered {
		for _, index := range positions {
			node, _, err := d.Entity(ctx, rows[index].ID, rows[index].Document)
			if err != nil {
				return nil, err
			}
			nodes[index] = storage.CopyNode(node)
		}
		return nodes, nil
	}
	if err == nil && (found != len(positions) || !d.certified()) {
		err = errFulltextRowUnavailable // the documents are acquired anew
	}
	if err != nil {
		queryprofile.Access(ctx, queryprofile.KindNodeBatchByIDSeek, "").Add(0, 1)
		return nil, err
	}
	queryprofile.Access(ctx, queryprofile.KindNodeBatchByIDSeek, "").Add(int64(found), 1)
	return nodes, nil
}

func (d FulltextDocuments) selectRowNodes(ctx context.Context, selection storage.NodeSelection, visit func(position int, node *storage.Node) error) error {
	if d.policyGraph != nil {
		return storage.ReadNodeSelectionThrough(ctx, d.acquisition.engine, selection, visit)
	}
	reader, ok := d.snapshot.(storage.NodeSelectionReader)
	if !ok {
		return storage.ErrNotImplemented
	}
	return reader.ReadNodeSelection(ctx, selection, visit)
}

// selectedNodeCopy is a detached copy of node with only properties.
func selectedNodeCopy(node *storage.Node, properties []string) *storage.Node {
	if node == nil {
		return nil
	}
	if properties == nil {
		return storage.CopyNode(node)
	}
	selected := *node
	selected.DropVectors()
	selected.Properties = make(map[string]any, len(properties))
	for _, property := range properties {
		if value, ok := node.Properties[property]; ok {
			selected.Properties[property] = value
		}
	}
	return storage.CopyNode(&selected)
}
