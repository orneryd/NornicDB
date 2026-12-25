package storage

import (
	"errors"
	"fmt"
	"github.com/dgraph-io/badger/v4"
	"github.com/tinylib/msgp/msgp"
)

// ErrMissingLiveEntityBody reports an accepted receipt whose live entity body
// is absent from Badger. Recovery must rebuild the store from verified recovery
// artifacts rather than serving or publishing a partial baseline.
var ErrMissingLiveEntityBody = errors.New("wal: accepted commit references a live entity missing its stored body")

type recoveryReceiptProjection struct {
	bufferedReceiptRead
	changes []byte
}

// recoveryReceiptKey recognizes only the current writer's ordinary entity
// records. The WAL reader already checked the frame and its checksum or AEAD.
// Decode no operations here: a physical receipt for this database and logical
// ID means they cannot be submitted again. Unknown layouts, compact payloads,
// schema changes and managed references still use the full semantic decoder.
func recoveryReceiptKey(data []byte) (recoveryReceiptProjection, bool) {
	var none recoveryReceiptProjection
	codec, body, ok, err := splitSerializationHeader(data)
	if err != nil || !ok || codec != serializerIDMsgpack {
		return none, false
	}
	fields, body, err := msgp.ReadMapHeaderBytes(body)
	if err != nil || (fields != 1 && fields != 2) {
		return none, false
	}
	// Read only scalar values and a borrowed byte slice. Exact field names and
	// order rule out duplicate keys whose last value might change the identity.
	readKey := func(expected string) bool {
		var key []byte
		key, body, err = msgp.ReadStringZC(body)
		return err == nil && string(key) == expected
	}
	if !readKey("Payload") {
		return none, false
	}
	payload, body, err := msgp.ReadBytesZC(body)
	if err != nil {
		return none, false
	}
	if fields == 2 {
		if !readKey("Capture") {
			return none, false
		}
		capture, rest, e := msgp.ReadUint8Bytes(body)
		if e != nil || capture > uint8(ChangeCaptureFull)+1 {
			return none, false
		}
		body = rest
	}
	if len(body) != 0 {
		return none, false
	}
	fields, body, err = msgp.ReadMapHeaderBytes(payload)
	if err != nil || fields != 5 || !readKey("Mode") {
		return none, false
	}
	mode, body, err := msgp.ReadUint8Bytes(body)
	if err != nil || !EntityCommitMode(mode).valid() || !readKey("Version") {
		return none, false
	}
	version, body, err := msgp.ReadUint16Bytes(body)
	if err != nil || version != EntityTransactionVersion || !readKey("Namespace") {
		return none, false
	}
	ns, body, err := msgp.ReadStringZC(body)
	if err != nil || len(ns) == 0 || !readKey("LogicalTxID") {
		return none, false
	}
	id, body, err := msgp.ReadStringZC(body)
	if err != nil || len(id) == 0 || !readKey("Changes") {
		return none, false
	}
	count, _, err := msgp.ReadArrayHeaderBytes(body)
	if err != nil || count == 0 || validateMessagePackValue(payload, maxTransportPropertyDepth+6) != nil {
		return none, false
	}
	return recoveryReceiptProjection{bufferedReceiptRead{namespace: string(ns), logicalID: string(id)}, body}, true
}

// unappliedEntityRecord checks physical storage only, after the preceding
// buffered batch has flushed. A nil operation list means already applied.
func (b *BadgerEngine) unappliedEntityRecord(data []byte, authority walPropertyAuthority, schema **SnapshotSchema) (EntityTransactionEnvelope, []Operation, error) {
	var envelope EntityTransactionEnvelope
	var request bufferedReceiptRead
	var projected bool
	var projection recoveryReceiptProjection
	// Imported records always undergo full semantic validation before
	// consulting the receiving store's receipts.
	if authority == walOwnDirectoryAtOpen {
		projection, projected = recoveryReceiptKey(data)
		request = projection.bufferedReceiptRead
	}
	decode := func() (EntityTransactionEnvelope, []Operation, error) {
		var record walEntityCommitData
		if err := decodeRecoveryPayload(data, &record); err != nil {
			return EntityTransactionEnvelope{}, nil, err
		}
		*schema = record.Schema
		return record.decode()
	}
	var ops []Operation
	var err error
	if !projected {
		envelope, ops, err = decode()
		if err != nil {
			return envelope, nil, err
		}
		request = bufferedReceiptRead{namespace: envelope.Namespace, logicalID: envelope.LogicalTxID}
	}
	receipt, err := b.observeBufferedCommitReceipt(b.work.Context(), request)
	if err == nil && receipt.present && authority == walOwnDirectoryAtOpen {
		err = b.checkAppliedBodies(projection.changes, ops)
	}
	if err != nil || receipt.present {
		return envelope, nil, err
	}
	if projected {
		return decode()
	}
	return envelope, ops, nil
}

// A receipt prevents duplicate execution, but damaged historical stores can
// retain it without a live body. Refuse to serve or replace the recovery
// baseline in that case. Never resurrect an entity deleted by a later write.
// Check only keys in one read transaction, without loading values or vectors.
func (b *BadgerEngine) checkAppliedBodies(changes []byte, ops []Operation) error {
	return b.withView(func(txn *badger.Txn) error {
		check := func(node bool, id string) error {
			var key []byte
			if node {
				key = nodeKey(NodeID(id))
			} else {
				key = edgeKey(EdgeID(id))
			}
			_, err := txn.Get(key)
			if err != badger.ErrKeyNotFound {
				return err
			}
			var head MVCCHead
			if node {
				head, err = b.loadNodeMVCCHeadInTxn(txn, NodeID(id))
			} else {
				head, err = b.loadEdgeMVCCHeadInTxn(txn, EdgeID(id))
			}
			if errors.Is(err, ErrNotFound) || head.Tombstoned {
				// Retiring a namespace can remove both the head and the body.
				return nil
			}
			if err != nil {
				return err
			}
			return fmt.Errorf("%w; preserve the store and recover from a verified snapshot and journal: %w", ErrMissingLiveEntityBody, ErrInvalidData)
		}
		if changes == nil {
			for _, op := range ops {
				switch op.Type {
				case OpCreateNode, OpUpdateNode:
					if err := check(true, string(op.NodeID)); err != nil {
						return err
					}
				case OpCreateEdge, OpUpdateEdge:
					if err := check(false, string(op.EdgeID)); err != nil {
						return err
					}
				}
			}
			return nil
		}
		// Only current, structurally validated MessagePack reaches here.
		// Deletes have an ID but no Node or Edge image.
		count, rest, err := msgp.ReadArrayHeaderBytes(changes)
		if err != nil {
			return err
		}
		for range count {
			rest, err = walkEncodedMap(rest, func(k, v []byte) ([]byte, error) {
				if (string(k) != "Node" && string(k) != "Edge") || msgp.IsNil(v) {
					return msgp.Skip(v)
				}
				return walkEncodedMap(v, func(field, data []byte) ([]byte, error) {
					if string(field) != "ID" {
						return msgp.Skip(data)
					}
					id, next, err := msgp.ReadStringZC(data)
					if err != nil {
						return nil, err
					}
					return next, check(string(k) == "Node", string(id))
				})
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
}
