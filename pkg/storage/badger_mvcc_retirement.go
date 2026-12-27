package storage

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/dgraph-io/badger/v4"
)

// recordReusedNumericID remembers a pre-existing numeric binding before
// staging a create with a caller-supplied ID. The transaction can outlive a
// pruning pass even when it opened after the old entity was deleted. Its
// label or adjacency keys must still use the same binding at publication.
func (tx *BadgerTransaction) recordReusedNumericID(kind bufferedEntityKind, id string) {
	key := entityWriteLockKey(kind, id).entityWriteIdentity()
	number, found := tx.engine.idDict.lookupEntityNumber(key)
	if !found {
		return
	}
	if tx.reusedNumericIDs == nil {
		tx.reusedNumericIDs = make(map[entityWriteLockIdentity]uint64, 1)
	}
	if _, recorded := tx.reusedNumericIDs[key]; !recorded {
		tx.reusedNumericIDs[key] = number
	}
}

// validateReusedNumericIDs runs under final entity authority, which retirement
// also requires. It leaves ordinary reads and freshly allocated IDs alone.
func (tx *BadgerTransaction) validateReusedNumericIDs(ctx context.Context) error {
	for key, expected := range tx.reusedNumericIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		number, found := tx.engine.idDict.lookupEntityNumber(key)
		if !found || number != expected {
			return fmt.Errorf("%w: numeric ID binding changed before publication", ErrConflict)
		}
	}
	return nil
}

func (d *idDictionary) lookupEntityNumber(key entityWriteLockIdentity) (uint64, bool) {
	if key.kind == edgeWriteLockKind {
		return d.lookupEdgeNumID(EdgeID(key.id))
	}
	return d.lookupNodeNumID(NodeID(key.id))
}

// mvccRetiredID is the in-memory effect of deleting a tombstoned entity.
// It is applied at the physical commit boundary, before a newer writer can
// see the freed number or try to reuse the deleted string ID.
type mvccRetiredID struct {
	number  uint64
	kind    byte
	recycle bool
}

func (b *BadgerEngine) writePruneFloor(txn *badger.Txn, logical []byte, version MVCCVersion, state *mvccPruneReaders) error {
	if err := txn.Set(mvccPruneFloorKey(logical), encodeMVCCSortVersion(version)); err != nil {
		return err
	}
	if state != nil {
		copy(state.floor[:], logical)
	}
	return nil
}

func (b *BadgerEngine) stageMVCCRetirement(txn *badger.Txn, logical []byte) (mvccRetiredID, error) {
	retired := mvccRetiredID{number: binary.BigEndian.Uint64(logical[1:]), kind: freelistKindNode}
	if logical[0] == prefixMVCCEdge {
		retired.kind = freelistKindEdge
	}
	head, err := mvccEntityHeadKey(logical)
	if err != nil {
		return retired, err
	}
	if err := txn.Delete(head); err != nil {
		return retired, err
	}
	if err := txn.Delete(mvccPruneFloorKey(logical)); err != nil {
		return retired, err
	}
	retired.recycle, err = b.idDict.stageRetiredNumber(txn, retired.kind, retired.number)
	return retired, err
}

func (b *BadgerEngine) publishMVCCRetirement(logical []byte, retired mvccRetiredID) {
	var floorKey [9]byte
	copy(floorKey[:], logical)
	b.mvccFloorKeysMu.Lock()
	delete(b.mvccFloorKeys, floorKey)
	b.mvccFloorKeysMu.Unlock()
	if retired.recycle {
		b.idDict.publishRetiredNumber(retired.kind, retired.number)
	}
}

func (b *BadgerEngine) lockMVCCRetirement(ctx context.Context, entities writtenEntities) (func(), error) {
	var id string
	if len(entities.nodes) > 0 {
		id = string(entities.nodes[0])
	} else if len(entities.edges) > 0 {
		id = string(entities.edges[0])
	}
	namespace, _, bound := ParseDatabasePrefix(id)
	if !bound {
		return func() {}, nil
	}
	footprint := entityAuthorityFootprint{
		nodes: entities.nodes, edges: entities.edges, nodeBodies: entities.nodes, edgeBodies: entities.edges,
	}
	keys, err := entityCommitKeys(ctx, footprint)
	if err != nil {
		return nil, err
	}
	return b.GetSchemaForNamespace(namespace).acquireUniqueConstraintCommitLocks(ctx, newEngineWriteLockOwner(), keys)
}
