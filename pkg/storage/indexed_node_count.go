package storage

import (
	"context"

	"github.com/orneryd/hbdb"
	"github.com/orneryd/nornicdb/internal/queryprofile"
)

// IndexedNodeCountRequest specifies a label, an indexed property and the
// values of an equality or IN predicate within one database.
type IndexedNodeCountRequest struct {
	Namespace         string
	Label             string
	Property          string
	Values            []any
	HiddenLabelPrefix string
}

// IndexedNodeCountReader certifies counts when postings describe the visible
// population of one storage snapshot.
type IndexedNodeCountReader interface {
	ReadIndexedNodeCount(context.Context, IndexedNodeCountRequest) (int64, bool, error)
}

// ReadIndexedNodeCount counts completed postings without loading node bodies.
// It declines when publication, visibility or index completeness is uncertain.
func (b *BadgerEngine) ReadIndexedNodeCount(ctx context.Context, request IndexedNodeCountRequest) (int64, bool, error) {
	if len(request.Values) == 0 || len(request.Values) > 64 {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "index value count outside shortcut bounds")
		return 0, false, ctx.Err()
	}
	var count int64
	complete, err := b.readIndexedNodeCountCut(ctx, request, func(schema *SchemaManager, _ *badger.Txn) (bool, error) {
		var complete bool
		var err error
		count, complete, err = schema.countScalarIndexKeys(ctx, request)
		return complete, err
	})
	return count, complete, err
}

// readIndexedNodeCountCut checks one physical snapshot against the live
// property postings. Both scalar and grouped reads use the same cut proof.
func (b *BadgerEngine) readIndexedNodeCountCut(ctx context.Context, request IndexedNodeCountRequest, read func(*SchemaManager, *badger.Txn) (bool, error)) (bool, error) {
	switch {
	case request.Namespace == "":
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "namespace not resolved")
		return false, ctx.Err()
	case b.writeBehind != nil:
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "write-behind overlay")
		return false, ctx.Err()
	case b.visibilityFiltered():
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "storage visibility filter")
		return false, ctx.Err()
	}
	if err := b.pendingNamespaceConflict(request.Namespace); err != nil {
		return false, err
	}
	db, err := b.beginHelperTxn()
	if err != nil {
		return false, err
	}
	defer b.work.Leave()
	view, cut, err := db.beginTxn(false)
	if err != nil {
		return false, err
	}
	defer db.endRead(cut)
	defer view.Discard()
	if db.oracle.lastAssigned() != cut || db.oracle.stage.pendingCount() != 0 {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "publication in progress")
		return false, ctx.Err()
	}
	schema := b.lookupNamespaceSchema(request.Namespace)
	if schema == nil {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "property index unavailable")
		return false, ctx.Err()
	}
	revision := schema.revision.Load()
	complete, err := read(schema, view)
	if err != nil || !complete {
		return false, err
	}
	if request.HiddenLabelPrefix != "" {
		hidden, err := b.scopeHasRelevantHiddenInTxn(ctx, view, CountStoreReadRequest{
			Kind: CountStoreNodesByLabel, Namespace: request.Namespace, Name: request.Label,
			HiddenLabelPrefix: request.HiddenLabelPrefix,
		})
		if err != nil {
			return false, err
		}
		if hidden {
			queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "hidden nodes may appear in postings")
			return false, nil
		}
	}
	if db.oracle.lastAssigned() != cut || schema.revision.Load() != revision ||
		b.lookupNamespaceSchema(request.Namespace) != schema || b.visibilityFiltered() {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "publication, schema or visibility changed")
		return false, ctx.Err()
	}
	if err := b.pendingNamespaceConflict(request.Namespace); err != nil {
		return false, err
	}
	return true, ctx.Err()
}

func (sm *SchemaManager) countScalarIndexKeys(ctx context.Context, request IndexedNodeCountRequest) (int64, bool, error) {
	idx, found, err := sm.GetPropertyIndex(ctx, request.Label, request.Property)
	if err != nil {
		return 0, false, err
	}
	if !found {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "property index unavailable")
		return 0, false, nil
	}
	if err := idx.mu.RLockContext(ctx); err != nil {
		return 0, false, err
	}
	defer idx.mu.RUnlock()
	if idx.dropped.Load() || idx.unfilled.Load() {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "property index retired or incomplete")
		return 0, false, nil
	}
	var count int64
	for i, value := range request.Values {
		switch value.(type) {
		case nil:
			continue
		case string, bool:
		default:
			queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "unsupported index value type")
			return 0, false, nil
		}
		for _, previous := range request.Values[:i] {
			if previous == value {
				value = nil
				break
			}
		}
		if value != nil {
			if _, incomplete := idx.incompleteValues[value]; incomplete {
				queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "value postings incomplete")
				return 0, false, nil
			}
			count += int64(len(idx.values[value]))
		}
	}
	return count, true, ctx.Err()
}

// ReadIndexedNodeCount confines the count to the current database.
func (n *NamespacedEngine) ReadIndexedNodeCount(ctx context.Context, request IndexedNodeCountRequest) (int64, bool, error) {
	request.Namespace = n.namespace
	return readIndexedNodeCount(ctx, n.inner, request)
}

// ReadIndexedNodeCount forwards the count to the committed storage view.
func (w *WALEngine) ReadIndexedNodeCount(ctx context.Context, request IndexedNodeCountRequest) (int64, bool, error) {
	return readIndexedNodeCount(ctx, w.engine, request)
}

// ReadIndexedNodeCount forwards the indexed count through tracing.
func (t *TracedEngine) ReadIndexedNodeCount(ctx context.Context, request IndexedNodeCountRequest) (int64, bool, error) {
	return readIndexedNodeCount(ctx, t.Engine, request)
}

func readIndexedNodeCount(ctx context.Context, store Engine, request IndexedNodeCountRequest) (int64, bool, error) {
	if reader, ok := store.(IndexedNodeCountReader); ok {
		return reader.ReadIndexedNodeCount(ctx, request)
	}
	queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "storage view cannot certify postings")
	return 0, false, ctx.Err()
}
