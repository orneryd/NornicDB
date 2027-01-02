package storage

import "context"

// Count-store reads (NOR177).
//
// The derived counters answer a read only while they count the rows that read
// returns. A user database hides every node carrying an internal label (a label
// starting with "_"), while the counters keep counting such a node's labels and
// its relationships. Asking "does this scope hold a hidden node?" through one
// read and then reading a counter through another answered two different
// observations: a CREATE committed between them made count() report rows no read
// returns (k+1 while the same pattern returned k rows).
//
// CountStoreReadEngine answers both halves from ONE persisted snapshot and ONE
// buffered view, under the existing count-family read holds, so its answer
// describes the rows of one consistent point. No key, state or migration is
// added: the read composes the canonical label, edge-type and positional
// (label, type) counter readers.
//
// A store that cannot establish the answer (a custom view with no counter
// implementation, a transaction whose staged writes it cannot attribute) reports
// DescribesRows false, and the read falls back to the rows themselves.
//
// An explicit transaction reads its counters at its own pinned snapshot
// (CountStoreReadScope): the rows such a read returns are the ones its begin
// boundary holds, not the current ones, so the current counters describe them
// only until a peer commits into the transaction's namespace. The capability
// keeps the count in the counter keyspace across such a commit instead of
// materializing the counted population.

// CountStoreReadKind selects the counter family a count-store read asks for.
type CountStoreReadKind uint8

const (
	// CountStoreNodesByLabel counts the nodes carrying Name as a label.
	CountStoreNodesByLabel CountStoreReadKind = iota + 1
	// CountStoreRelationshipsByType counts the relationships of Types, or of
	// every relationship type the scope holds when Types is empty.
	CountStoreRelationshipsByType
	// CountStoreRelationshipsByStartLabel counts the relationships of Types
	// whose start endpoint carries Name as a label.
	CountStoreRelationshipsByStartLabel
	// CountStoreRelationshipsByEndLabel counts the relationships of Types
	// whose end endpoint carries Name as a label.
	CountStoreRelationshipsByEndLabel
)

// CountStoreReadRequest is one count-store read.
type CountStoreReadRequest struct {
	// Kind is the counter family to read.
	Kind CountStoreReadKind
	// Namespace is the database to count. An empty Namespace counts across
	// every namespace, as NodeCountByLabel and EdgeCountByType do.
	Namespace string
	// Name is the node label of a CountStoreNodesByLabel read, or the endpoint
	// label of a positional (label, type) read.
	Name string
	// Types are the relationship types to sum, or empty for every type.
	Types []string
	// HiddenLabelPrefix is the label prefix of the nodes the reading scope
	// hides: the counters describe the read's rows only while the scope holds
	// no relevant node carrying such a label. An empty prefix hides none, as
	// the system database's reads do, and the counters answer directly.
	HiddenLabelPrefix string
	// Estimate marks a read that only orders a search. Without it a statement that
	// writes gets no answer (BadgerTransaction.MutationReadsTracked): a counter hands
	// out no node, and the write would rest on none.
	Estimate bool
	// Scope is the snapshot capability of the explicit transaction this read
	// belongs to: when set, the native engine answers Count at that
	// transaction's own snapshot, plus the contribution the transaction's
	// staged writes hold when the capability is consumed, instead of from the
	// current counters. Only BadgerTransaction.ScopeCountStoreRead issues one;
	// it is opaque, it is valid only for the originating engine and for this
	// exact read, and it certifies nothing unless the native counter kernel
	// consumed it (CountStoreReadScope.DescribesSnapshot). A reader that does
	// not consume it returns an answer this field cannot certify.
	Scope *CountStoreReadScope
}

// CountStoreRead is the answer to one count-store read.
type CountStoreRead struct {
	// Count is a query result only when DescribesRows is true. For node-to-node
	// patterns this can exclude links to relationships using the same snapshot.
	// Otherwise the caller counts visible rows. EdgeCountByType gives raw totals.
	Count int64
	// DescribesRows reports whether Count describes the rows a read in the same
	// scope returns. False leaves the count to the rows themselves.
	DescribesRows bool
}

// CountStoreReadEngine is an optional extension interface for count-store reads
// whose counter value and visibility describe one consistent observation.
//
// Implementations answer Count from one persisted snapshot and one buffered
// view. Endpoints, reads with a decay filter or a temporal viewport, and scopes
// the store cannot prove are the caller's to decline.
//
// A request carrying a Scope belongs to one explicit transaction: the native
// implementation answers it at that transaction's snapshot, through the same
// reader chain a caller reads everything else through. An implementation that
// forwards the request unchanged lets the native engine answer it; an
// implementation that builds its own answer, or changes the request, leaves the
// capability unconsumed, and the caller must not treat the answer as the
// transaction's.
//
// Example:
//
//	reader, ok := engine.(storage.CountStoreReadEngine)
//	if ok {
//		answer, err := reader.ReadCountStore(ctx, storage.CountStoreReadRequest{
//			Kind:              storage.CountStoreNodesByLabel,
//			Name:              "Person",
//			HiddenLabelPrefix: "_",
//		})
//		if err == nil && answer.DescribesRows {
//			return answer.Count
//		}
//	}
type CountStoreReadEngine interface {
	ReadCountStore(ctx context.Context, request CountStoreReadRequest) (CountStoreRead, error)
}
