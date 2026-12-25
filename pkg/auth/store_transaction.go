package auth

import (
	"bytes"
	"context"
	"slices"

	"github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/txphase"
)

// WithStoreTransaction runs system-node mutations in the same BadgerTransaction
// used by Cypher GRANT/REVOKE. An explicit transaction's engine supplies its
// existing view; otherwise this function owns begin, commit and rollback.
// Callers publish their in-memory state only after this function succeeds.
func WithStoreTransaction(ctx context.Context, engine storage.Engine, mutate func(storage.Engine) error) error {
	return withStoreTransaction(ctx, engine, mutate, false)
}

// withFineGrainedStoreTransaction commits in the existing journal or
// replication owner when the system database is backed by one.
func withFineGrainedStoreTransaction(ctx context.Context, engine storage.Engine, mutate func(storage.Engine) error) error {
	return withStoreTransaction(ctx, engine, mutate, true)
}

// storeTransactionOwner is an engine that runs mutate in a transaction of its own
// or in the one that is open already, and hands mutate its view.
type storeTransactionOwner interface {
	WithStoreTransaction(context.Context, func(storage.Engine) error) error
}

func withStoreTransaction(ctx context.Context, engine storage.Engine, mutate func(storage.Engine) error, fineGrained bool) error {
	inner := engine
	namespace := ""
	seen := make(map[storage.Engine]bool)
	for inner != nil && !seen[inner] {
		seen[inner] = true
		if owner, ok := inner.(storeTransactionOwner); ok {
			if _, nested := owner.(*accountedStore); nested {
				return mutate(engine) // the enclosing call accounts for it
			}
			// In an explicit transaction a change counts as soon as that holds it.
			accounted := &accountedStore{Engine: engine}
			err := owner.WithStoreTransaction(ctx, func(view storage.Engine) error {
				if inner == engine {
					accounted.Engine = view
				}
				return mutate(accounted)
			})
			if err == nil {
				accounted.report(ctx)
			}
			return err
		}
		if scoped, ok := inner.(*storage.NamespacedEngine); ok && namespace == "" {
			namespace = scoped.Namespace()
		}
		if wrapper, ok := inner.(storage.EngineUnwrapper); ok {
			inner = wrapper.GetInnerEngine()
			continue
		}
		break
	}
	beginner, ok := inner.(interface {
		BeginTransaction(context.Context, storage.BeginRequest) (*storage.BadgerTransaction, error)
	})
	if !ok {
		return storage.ErrNotImplemented
	}
	if drainer, ok := inner.(interface{ FlushWriteBehind(context.Context) error }); ok {
		if err := drainer.FlushWriteBehind(ctx); err != nil {
			return err
		}
	}
	tx, err := beginner.BeginTransaction(ctx, storage.OrdinaryBegin)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if namespace != "" {
		if err := tx.SetNamespace(namespace); err != nil {
			return err
		}
	}
	var scoped storage.Engine = &storeTransaction{Engine: inner, tx: tx}
	if namespace != "" {
		scoped = storage.NewNamespacedEngine(scoped, namespace)
	}
	accounted := &accountedStore{Engine: scoped}
	if err := mutate(accounted); err != nil {
		return err
	}
	if fineGrained && tx.HasPendingNodeMutations() {
		if route, ok := storage.EntityCommitSubmitterFor(engine); ok && route.RequiresSubmission {
			if route.CheckAdmission != nil {
				if err := route.CheckAdmission(); err != nil {
					return err
				}
			}
			prepared, err := tx.PrepareEntityCommit(ctx, storage.EntityCommitRequest{LogicalID: tx.ID})
			if err != nil {
				return err
			}
			defer prepared.Abort()
			receipt, err := route.Submitter.SubmitEntityCommit(ctx, prepared, nil)
			if err != nil {
				return err
			}
			// After acceptance the transaction can publish independently.
			// Wait for settlement before releasing the directory write order.
			accounted.report(ctx) // accepted, whatever its settlement reports
			return receipt.Wait(context.WithoutCancel(ctx))
		}
	}
	if err := tx.CommitContext(ctx); err != nil {
		return err
	}
	accounted.report(ctx)
	return nil
}

// storeTransaction adapts only system-node operations; it owns no separate
// transaction implementation. All reads and writes go to BadgerTransaction.
type storeTransaction struct {
	storage.Engine
	tx *storage.BadgerTransaction
}

func (s *storeTransaction) CreateNode(ctx context.Context, node *storage.Node) (storage.NodeID, error) {
	return s.tx.CreateNode(ctx, node)
}

func (s *storeTransaction) UpdateNode(ctx context.Context, updateRequest storage.NodeUpdateRequest) error {
	return s.tx.UpdateGraphNode(ctx, updateRequest)
}

func (s *storeTransaction) DeleteNode(ctx context.Context, id storage.NodeID) error {
	return s.tx.DeleteGraphNode(ctx, id, storage.CascadeEdges)
}
func (s *storeTransaction) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return s.tx.GetNode(ctx, id)
}
func (s *storeTransaction) GetNodesByLabel(ctx context.Context, label string) ([]*storage.Node, error) {
	return s.tx.GetNodesByLabel(ctx, label)
}
func (s *storeTransaction) AllNodes(ctx context.Context) ([]*storage.Node, error) {
	return s.tx.AllNodes(ctx)
}

func (s *storeTransaction) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	return s.tx.StreamNodesWithOptions(ctx, opts, visit)
}

// accountedStore is the one place that decides whether a mutation of users, roles
// or rights has changed something, for an explicit transaction and for one of its
// own alike. A write counts once it has succeeded and leaves something else than
// was there: neither a deletion that found nothing nor a GRANT that writes the
// same record again does.
type accountedStore struct {
	storage.Engine
	changed bool
}

var (
	_ storage.EngineUnwrapper = (*accountedStore)(nil)
	_ storage.EventSubscriber = (*accountedStore)(nil)
)

// GetInnerEngine implements storage.EngineUnwrapper.
func (s *accountedStore) GetInnerEngine() storage.Engine { return s.Engine }

// SubscribeEvents implements storage.EventSubscriber through the store behind it.
func (s *accountedStore) SubscribeEvents(handlers storage.EventHandlers) error {
	return storage.SubscribeEvents(s.Engine, handlers)
}

// Namespace is that of the store behind it, "" for one without.
func (s *accountedStore) Namespace() string {
	if scoped, ok := s.Engine.(interface{ Namespace() string }); ok {
		return scoped.Namespace()
	}
	return ""
}

// WithStoreTransaction runs a nested mutation in the transaction that is open.
func (s *accountedStore) WithStoreTransaction(_ context.Context, mutate func(storage.Engine) error) error {
	return mutate(s)
}

func (s *accountedStore) CreateNode(ctx context.Context, node *storage.Node) (storage.NodeID, error) {
	id, err := s.Engine.CreateNode(ctx, node)
	s.changed = s.changed || err == nil
	return id, err
}

func (s *accountedStore) UpdateNode(ctx context.Context, update storage.NodeUpdateRequest) error {
	same := storedAlike(update.Before, update.After)
	err := s.Engine.UpdateNode(ctx, update)
	s.changed = s.changed || err == nil && !same
	return err
}

func (s *accountedStore) DeleteNode(ctx context.Context, id storage.NodeID) error {
	err := s.Engine.DeleteNode(ctx, id)
	s.changed = s.changed || err == nil
	return err
}

// report tells the statement of ctx, once.
func (s *accountedStore) report(ctx context.Context) {
	if s.changed {
		txphase.Administered(ctx)
	}
}

// storedAlike reports whether both nodes have the same labels and properties. They
// are compared as they are encoded: a number has another Go type when it is read
// back than when it was set.
func storedAlike(before, after *storage.Node) bool {
	if before == nil || after == nil || !slices.Equal(before.Labels, after.Labels) {
		return false
	}
	was, err := convert.PropertyJSON.Marshal(before.Properties)
	if err != nil {
		return false
	}
	is, err := convert.PropertyJSON.Marshal(after.Properties)
	return err == nil && bytes.Equal(was, is)
}
