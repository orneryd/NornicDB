package storage

import (
	"context"

	"github.com/orneryd/hbdb"
	"github.com/orneryd/nornicdb/internal/queryprofile"
)

// IndexedNodeCountGroup is the number of nodes sharing a value. A nil value
// represents nodes without that indexed property.
type IndexedNodeCountGroup struct {
	Value any
	Count int64
}

// IndexedNodeGroupCountReader counts every scalar value from an exact index.
type IndexedNodeGroupCountReader interface {
	ReadIndexedNodeGroupCounts(context.Context, IndexedNodeCountRequest) ([]IndexedNodeCountGroup, bool, error)
}

// ReadIndexedNodeGroupCounts counts groups without reading node bodies when
// the label counter and complete text or Boolean postings share a valid cut.
func (b *BadgerEngine) ReadIndexedNodeGroupCounts(ctx context.Context, req IndexedNodeCountRequest) ([]IndexedNodeCountGroup, bool, error) {
	var groups []IndexedNodeCountGroup
	complete, err := b.readIndexedNodeCountCut(ctx, req, func(schema *SchemaManager, view *badger.Txn) (bool, error) {
		found, listed, ok, err := schema.countIndexGroups(ctx, req)
		if err != nil || !ok {
			return false, err
		}
		labelCount, err := b.sumCountStoreInTxn(ctx, view, CountStoreReadRequest{
			Kind: CountStoreNodesByLabel, Namespace: req.Namespace, Name: req.Label,
		})
		if err != nil {
			return false, err
		}
		if labelCount < listed {
			queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "postings exceed label population")
			return false, nil
		}
		groups = found
		if missing := labelCount - listed; missing > 0 {
			groups = append(groups, IndexedNodeCountGroup{Count: missing})
		}
		return true, nil
	})
	if !complete || err != nil {
		return nil, false, err
	}
	return groups, true, nil
}

func (sm *SchemaManager) countIndexGroups(ctx context.Context, req IndexedNodeCountRequest) ([]IndexedNodeCountGroup, int64, bool, error) {
	idx, ok, err := sm.GetPropertyIndex(ctx, req.Label, req.Property)
	if err != nil {
		return nil, 0, false, err
	}
	if !ok {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "property index unavailable")
		return nil, 0, false, nil
	}
	if err := idx.mu.RLockContext(ctx); err != nil {
		return nil, 0, false, err
	}
	defer idx.mu.RUnlock()
	if idx.dropped.Load() || idx.unfilled.Load() || len(idx.incompleteValues) > 0 {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "property index retired or incomplete")
		return nil, 0, false, nil
	}
	groups := make([]IndexedNodeCountGroup, 0, len(idx.values))
	var total int64
	var cancellation bulkReadCancellation
	for value, posting := range idx.values {
		if err := cancellation.check(ctx); err != nil {
			return nil, 0, false, err
		}
		if len(posting) == 0 {
			continue
		}
		switch value.(type) {
		case string, bool:
		default:
			queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "unsupported index value type")
			return nil, 0, false, nil
		}
		count := int64(len(posting))
		groups = append(groups, IndexedNodeCountGroup{Value: value, Count: count})
		total += count
	}
	return groups, total, true, ctx.Err()
}

// ReadIndexedNodeGroupCounts confines grouping to this database.
func (n *NamespacedEngine) ReadIndexedNodeGroupCounts(ctx context.Context, request IndexedNodeCountRequest) ([]IndexedNodeCountGroup, bool, error) {
	request.Namespace = n.namespace
	return readIndexedNodeGroupCounts(ctx, n.inner, request)
}

// ReadIndexedNodeGroupCounts forwards grouping to the committed view.
func (w *WALEngine) ReadIndexedNodeGroupCounts(ctx context.Context, request IndexedNodeCountRequest) ([]IndexedNodeCountGroup, bool, error) {
	return readIndexedNodeGroupCounts(ctx, w.engine, request)
}

// ReadIndexedNodeGroupCounts forwards index grouping through tracing.
func (t *TracedEngine) ReadIndexedNodeGroupCounts(ctx context.Context, request IndexedNodeCountRequest) ([]IndexedNodeCountGroup, bool, error) {
	return readIndexedNodeGroupCounts(ctx, t.Engine, request)
}

func readIndexedNodeGroupCounts(ctx context.Context, store Engine, request IndexedNodeCountRequest) ([]IndexedNodeCountGroup, bool, error) {
	if reader, ok := store.(IndexedNodeGroupCountReader); ok {
		return reader.ReadIndexedNodeGroupCounts(ctx, request)
	}
	queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "storage view cannot certify postings")
	return nil, false, ctx.Err()
}
