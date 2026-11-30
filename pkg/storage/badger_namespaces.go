package storage

import (
	"bytes"
	"context"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

// ListNamespaces returns the set of database namespaces currently present in this
// Badger engine, derived from the cached per-namespace node/edge counters.
//
// Namespaces are returned without the trailing ':' (e.g., "nornic", "db2").
func (b *BadgerEngine) ListNamespaces() []string {
	if !b.work.Enter() {
		return nil
	}
	// Keep both counter maps alive until discovery finishes. Checking that the
	// engine is open alone does not stop Close from releasing them mid-read.
	defer b.work.Leave()

	seen := make(map[string]struct{})

	b.namespaceCountsMu.RLock()
	for prefix := range b.namespaceNodeCounts {
		if name := strings.TrimSuffix(prefix, ":"); name != "" {
			seen[name] = struct{}{}
		}
	}
	for prefix := range b.namespaceEdgeCounts {
		if name := strings.TrimSuffix(prefix, ":"); name != "" {
			seen[name] = struct{}{}
		}
	}
	b.namespaceCountsMu.RUnlock()

	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	return out
}

// ProbeUnprefixedEntityIDs checks physical node and relationship keys in
// native storage. The supported result distinguishes engines that require
// a logical scan from a native store with no unprefixed entities.
func ProbeUnprefixedEntityIDs(ctx context.Context, engine Engine) (found, supported bool, err error) {
	for {
		switch store := engine.(type) {
		case *WALEngine:
			engine = store.GetInnerEngine()
		case *TracedEngine:
			engine = store.GetInnerEngine()
		case *MemoryEngine:
			engine = store.BadgerEngine
		case *BadgerEngine:
			found, err = store.hasUnprefixedEntityIDs(ctx)
			return found, true, err
		default:
			return false, false, nil
		}
	}
}

func (b *BadgerEngine) hasUnprefixedEntityIDs(ctx context.Context) (bool, error) {
	var nodes capturedNodes
	var edges capturedEdges
	var captureErr error
	view, err := b.captureReadView(ctx, func(w *WriteBehindBuffer) {
		captureErr = nodes.capture(ctx, b, w, storedRead, "")
		if captureErr == nil {
			captureErr = edges.capture(ctx, b, w, storedRead, "", "")
		}
	}, readViewOptions{scopeKind: readPrefixScope})
	if err != nil {
		return false, err
	}
	if captureErr != nil {
		view.Close()
		return false, captureErr
	}
	found := false
	err = view.readAndClose(ctx, func(txn *badger.Txn) error {
		var cancellation bulkReadCancellation
		for _, node := range nodes.nodes {
			if err := cancellation.check(ctx); err != nil {
				return err
			}
			if !strings.ContainsRune(string(node.ID), ':') {
				found = true
				return nil
			}
		}
		for _, edge := range edges.edges {
			if err := cancellation.check(ctx); err != nil {
				return err
			}
			if !strings.ContainsRune(string(edge.ID), ':') {
				found = true
				return nil
			}
		}
		for _, kind := range [...]byte{prefixNode, prefixEdge} {
			prefix := []byte{kind}
			it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
			defer it.Close()
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				if err := cancellation.check(ctx); err != nil {
					return err
				}
				key := it.Item().Key()
				if len(key) <= 1 || bytes.IndexByte(key[1:], ':') >= 0 {
					continue
				}
				if (kind == prefixNode && nodes.touched[NodeID(key[1:])]) ||
					(kind == prefixEdge && edges.touched[EdgeID(key[1:])]) {
					continue
				}
				found = true
				return nil
			}
		}
		return ctx.Err()
	})
	return found, err
}
