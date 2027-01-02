// Author: #1683 implementation lane (Codex), 2026-11-01.
package search

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// FulltextRetentionStatus describes the copy of a full-text index. StorageReads says that it
// was given up for want of memory while nobody used it: the next search reads it again.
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
		o.cache = memory.RegisterRetainedCache(s.memoryPolicy, o.release)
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

// givenUp reports whether the copy of r was given up for want of memory.
func (o *fulltextDocumentOwner) givenUp(r *fulltextRegistration) bool {
	o.changes.Lock()
	defer o.changes.Unlock()
	return r.status != nil && r.status.StorageReads
}

// release gives up the copies that may go (mayGoLocked), for the owner of the memory budget
// (memory.RetainedCache), which decides when. gone is about how much memory they held, and
// spared how much those hold that stay and that nobody uses at this moment.
func (o *fulltextDocumentOwner) release(budget memory.Budget, wanted bool) (gone, spared int64) {
	report, now := false, time.Now()
	o.changes.Lock()
	last := o.lastUsedLocked()
	for _, r := range o.registrations {
		if !r.mayGoLocked(now, wanted, last) {
			if r.projection != nil && r.users == 0 {
				spared += r.bytes
			}
			continue
		}
		gone += r.bytes
		if r.policy {
			o.endLocked(r)
			continue
		}
		report = o.tellLocked(r, FulltextRetentionStatus{StorageReads: true}, budget, !wanted) || report
		o.expectLocked(r, false)
		o.detachLocked(r)
	}
	o.changes.Unlock()
	if report {
		o.reportTransitions()
	}
	return gone, spared
}

// tellLocked notes what is told of the copy of r. It tells whether the caller has to report
// that the copy went, or that one came back whose going was reported (reportTransitions).
// reported is false for one that only makes room for the copy of a question: with several
// indexes that do not fit together that is every question.
func (o *fulltextDocumentOwner) tellLocked(r *fulltextRegistration, status FulltextRetentionStatus, budget memory.Budget, reported bool) (report bool) {
	gone := r.status != nil && r.status.StorageReads
	if gone && status.StorageReads {
		return false
	}
	status.Index, status.Relationships = fulltextRetentionIdentity(r.name)
	status.MemoryUsed, status.MemoryLimit, status.MemorySource = budget.Used, budget.Limit, budget.Source
	r.status = &status
	if status.StorageReads {
		r.reported = r.reported || reported
		return reported && o.queueTransition(status, false)
	}
	came := r.reported
	r.reported = false
	return came && o.queueTransition(status, true)
}

func (o *fulltextDocumentOwner) retireDocuments() {
	o.changes.Lock()
	for _, r := range o.registrations {
		o.endLocked(r)
	}
	clear(o.sizes)
	o.changes.Unlock()
}

// fulltextCopyBytes estimates the resident documents with their hash table, the one
// retained frequency set and the literal index.
func fulltextCopyBytes(view *fulltextDocumentView) int64 {
	bytes := view.retainedBytes + int64(len(view.documents))*192 + fulltextFrequencyBytes(view.frequencies)
	if view.literals != nil {
		bytes += view.literals.retainedBytes()
	}
	if len(view.images) > 0 {
		bytes += view.retainedBytes // the entities beside their documents
	}
	return bytes
}

// accountDocuments notes the size of a copy that was made or changed. The caller holds its
// lease. A copy that is in use stays, however short memory is. One for limited rights is
// told to nobody.
func (o *fulltextDocumentOwner) accountDocuments(projection *fulltextDocumentProjection, view *fulltextDocumentView) {
	bytes, budget := fulltextCopyBytes(view), o.cache.Budget()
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
	r.sizedLocked(bytes)
	report := !r.policy && o.tellLocked(r, FulltextRetentionStatus{Retained: true, Documents: view.documentCount(), Bytes: bytes}, budget, true)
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
	message := "Full-text retained copies released: database=%q index=%q relationships=%t memory_used_bytes=%d memory_limit_bytes=%d memory_source=%s; memory is short and no search used this copy; the next search on this index reads it again"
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
	selected := node.SelectProperties(properties)
	selected.DropVectors()
	return storage.CopyNode(selected)
}
