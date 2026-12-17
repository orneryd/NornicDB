package storage

import "github.com/tinylib/msgp/msgp"

// recoveryReceiptKey recognizes only the current writer's ordinary entity
// records. The WAL reader already checked the frame and its checksum or AEAD.
// Decode no operations here: a physical receipt for this database and logical
// ID means they cannot be submitted again. Unknown layouts, compact payloads,
// schema changes and managed references still use the full semantic decoder.
func recoveryReceiptKey(data []byte) (bufferedReceiptRead, bool) {
	var none bufferedReceiptRead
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
	return bufferedReceiptRead{namespace: string(ns), logicalID: string(id)}, true
}

// unappliedEntityRecord checks physical storage only, after the preceding
// buffered batch has flushed. A nil operation list means already applied.
func (b *BadgerEngine) unappliedEntityRecord(data []byte, authority walPropertyAuthority) (EntityTransactionEnvelope, []Operation, error) {
	var envelope EntityTransactionEnvelope
	var request bufferedReceiptRead
	var projected bool
	// Imported records always undergo full semantic validation before
	// consulting the receiving store's receipts.
	if authority == walOwnDirectoryAtOpen {
		request, projected = recoveryReceiptKey(data)
	}
	decode := func() (EntityTransactionEnvelope, []Operation, error) {
		var record walEntityCommitData
		if err := decodeRecoveryPayload(data, &record); err != nil {
			return EntityTransactionEnvelope{}, nil, err
		}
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
	if err != nil || receipt.present {
		return envelope, nil, err
	}
	if projected {
		return decode()
	}
	return envelope, ops, nil
}
