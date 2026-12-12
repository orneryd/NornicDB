package storage

import "bytes"

// WALRecordPolicy is how a WAL frames the journal records it creates
// (NOR-412). NewWAL copies it from WALConfig.RecordPolicy, and no code
// assigns the WAL's copy afterwards.
//
// The copy is read by encodeNewRecord, where it decides whether a record that
// does not fit one frame is refused or written in parts, and by
// journalsLargeRecords. The readers do not consult it, and maintenance that
// rewrites a stored record keeps the form the record was stored in. One
// operation, the managed vector anchor, spans frames whatever the policy
// (walRecordMaySpan).
type WALRecordPolicy uint8

const (
	// WALRecordsStandard, the zero value: a record is one frame, and a
	// record that does not fit one is refused with the frame-size error
	// (walMaxEntrySize). A WAL has this policy unless its configuration
	// asks for WALRecordsLarge, which nornicdb.Open does for a standalone
	// server only.
	WALRecordsStandard WALRecordPolicy = iota

	// WALRecordsLarge writes a record that does not fit one frame as a
	// spanned record (frame version 7): consecutive part frames that the
	// readers assemble into one record before they deliver it
	// (walRecordAssembler). A record that fits one frame is encoded to the
	// same bytes as under WALRecordsStandard (encodeWALEntryPayload).
	// nornicdb.Open selects it for a standalone server and the standard
	// policy for every other mode.
	WALRecordsLarge
)

// encodeNewRecord encodes a record this WAL creates now, under the policy it
// was constructed with, for every operation whose framing that policy alone
// decides (walRecordMaySpan).
func (w *WAL) encodeNewRecord(buf *bytes.Buffer, entry *WALEntry) (walRecordFrames, error) {
	payload, err := w.layoutNewRecord(buf, entry)
	if err != nil {
		return walRecordFrames{}, err
	}
	return payload.appendFrames(buf, entry)
}

// appendFrames borrows the serialized data until appendRecordLocked returns.
// Spanned records detach their metadata before reusing the entry buffer.
func (payload walEntryPayload) appendFrames(buf *bytes.Buffer, entry *WALEntry) (walRecordFrames, error) {
	if !payload.large {
		return walRecordFrames{layout: &payload}, nil
	}
	return payload.frames(buf, entry, true)
}

// reusePrivateEnvelope places frames in the admitted appender's private buffer.
// Spanned records prefer their existing scratch when it fits every part.
func (r *walRecordFrames) reusePrivateEnvelope(cipher *walFrameCipher, data []byte) {
	if len(data) <= maxWALBatchFrameScratchBytes {
		return
	}
	if p := r.layout; p != nil {
		n := walFrameAlignedLen(cipher, p.size(), walFormatVersionCurrent)
		if n <= int64(cap(data)) {
			p.placeFrameBody(cipher, data[:n:n], &p.data)
			r.batchScratch = &p.frameScratch
		}
		return
	}

	var total int
	var needsSpace bool
	for i := range r.parts {
		part := &r.parts[i]
		size := walFrameAlignedLen(cipher, part.size(), walFormatVersionSpanned)
		if part.partData == nil || size > int64(cap(data)-total) {
			return
		}
		total += int(size)
		needsSpace = needsSpace || size > int64(cap(r.localScratch))
	}
	if !needsSpace {
		return
	}
	// Each part's last piece borrows its consecutive portion of data. Moving
	// those pieces from last to first preserves every source until its turn.
	// The other pieces are the logical length fields and its detached header.
	for i := len(r.parts) - 1; i >= 0; i-- {
		part := &r.parts[i]
		start := total - int(walFrameAlignedLen(cipher, part.size(), walFormatVersionSpanned))
		part.placeFrameBody(cipher, data[start:total:total], &part.partData.pieces[3])
		total = start
	}
}

// The body is the last piece in the frame's plaintext. Move it before the
// writer fills the headers and trailer, and before any in-place encryption.
func (p *walEntryPayload) placeFrameBody(cipher *walFrameCipher, frame []byte, body *[]byte) {
	start := walAtomicHeaderLen + p.size() - len(*body)
	if cipher != nil {
		start += cipher.aead.NonceSize()
	}
	dst := frame[start : start+len(*body)]
	copy(dst, *body)
	*body = dst
	p.frameScratch = frame
}

// layoutNewRecord lays out the record this WAL would write for entry under its
// policy: the entry payload and whether that payload needs more than one frame.
// The append that must decide before it writes a spanned record asks this
// (appendDecidingLargeRecord) and cuts the frames only after the decision, so
// the record it writes is the one it laid out.
func (w *WAL) layoutNewRecord(buf *bytes.Buffer, entry *WALEntry) (walEntryPayload, error) {
	return layoutWALEntryPayload(buf, entry, w.recordPolicy == WALRecordsLarge || walRecordMaySpan(entry.Operation))
}

// walRecordMaySpan reports whether a record of op is written in parts whatever
// record policy this WAL was constructed with. It is the one exception to the
// policy, and it belongs to the record's own approved capability rather than to
// the journal: the managed vector anchor carries an acknowledged node's managed
// embedding state (B30), which no record policy bounds, so the standard policy's
// 16 MiB one-frame limit cannot hold it. Every other operation keeps that
// limit: an ordinary OpCreateNode or OpUpdateNode record that does not fit one
// frame is still refused by encodeWALEntryPayload under WALRecordsStandard.
func walRecordMaySpan(op OperationType) bool {
	return op == opManagedVectorAnchor
}

// encodeStoredRecord re-encodes a record a WAL already holds, for maintenance
// that rewrites its file. The record keeps the form it was stored in whatever
// policy the WAL writes new records with: a spanned record stays spanned, and a
// one-frame record is encoded by the one-frame encoder. The caller writes
// the layout before the next visit reuses either buffer.
func encodeStoredRecord(buf *bytes.Buffer, entry *WALEntry) (walRecordFrames, error) {
	layout, err := layoutWALEntryPayload(buf, entry, entry.framingVersion == walFormatVersionSpanned)
	if err != nil {
		return walRecordFrames{}, err
	}
	return layout.appendFrames(buf, entry)
}
