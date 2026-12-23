package storage

import (
	"errors"
	"reflect"
	"slices"

	"github.com/dgraph-io/badger/v4"
)

// A damaged native store can retain the complete create batch but lose
// its logical receipt. Only the store's own accepted journal may repair
// that receipt. Compare every persisted image in the same transaction
// that restores the marker. Never turn a conflicting CREATE into an update.
func (b *BadgerEngine) recoverCreateReceipt(env EntityTransactionEnvelope, ops []Operation) (bool, error) {
	if env.LogicalTxID == "" || len(ops) == 0 || len(env.VectorReferences.entries) != 0 || env.capture.mode != ChangeCaptureOff {
		return false, nil
	}
	if !env.capture.decided && b.ChangeCapture(env.Namespace) != ChangeCaptureOff {
		return false, nil
	}
	for _, op := range ops {
		if op.Type != OpCreateNode || op.Node == nil || namespaceForNodeID(op.Node.ID) != env.Namespace {
			return false, nil
		}
	}
	repaired := false
	err := b.db.Update(func(txn *badger.Txn) error {
		var seen map[NodeID]struct{}
		for _, op := range ops {
			want := op.Node
			item, err := txn.Get(nodeKey(want.ID))
			if errors.Is(err, badger.ErrKeyNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
			// A malformed batch containing two identical creates must
			// still pass through ordinary conflict validation.
			if seen == nil {
				seen = make(map[NodeID]struct{}, len(ops))
			}
			if _, duplicate := seen[want.ID]; duplicate {
				return nil
			}
			seen[want.ID] = struct{}{}
			got, err := b.readNodeItemInTxn(txn, item, want.ID, nodeItemFullEmbeddings, nodeBodyCacheNoAdmit, false, nil)
			if err != nil {
				return err
			}
			if got.ID != want.ID || !slices.Equal(got.Labels, want.Labels) || !got.CreatedAt.Equal(want.CreatedAt) || !got.UpdatedAt.Equal(want.UpdatedAt) ||
				!reflect.DeepEqual(got.Properties, want.Properties) || !reflect.DeepEqual(got.NamedEmbeddings, want.NamedEmbeddings) ||
				!reflect.DeepEqual(got.ChunkEmbeddings, want.ChunkEmbeddings) || !reflect.DeepEqual(got.EmbedMeta, want.EmbedMeta) {
				return nil
			}
		}
		repaired = true
		return txn.Set(bufferedCommitMarkerKey(env.Namespace, "", env.LogicalTxID), []byte{1})
	})
	return repaired, err
}
