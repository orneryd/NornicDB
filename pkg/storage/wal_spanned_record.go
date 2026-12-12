package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
)

// A spanned record is one logical WAL record whose encoded payload does not
// fit one frame (walMaxEntrySize). It is written as count consecutive part
// frames under one hold of the WAL mutex (NOR-412). Every part:
//
//   - is an ordinary atomic frame whose version byte is walFormatVersionSpanned,
//     so a build that does not know that version refuses the log
//     ("unsupported WAL version") instead of reading the part as a record
//     of an operation it does not know;
//   - carries an ordinary entry payload with operation OpRecordPart and the
//     logical record's own sequence, timestamp and database, so sequence-based
//     cuts (snapshot truncation, segment retention) keep or drop the record
//     whole;
//   - holds [index:4 LE][count:4 LE] and the next chunk of the logical
//     payload, which is the payload a single frame would have held.
//
// A record that fits one frame is written as one frame of
// walFormatVersionCurrent, with the payload the one-frame encoder gives it.
// Only the last part completes a record: a group that ends early is dropped
// by readers and cut by tail repair.
const (
	walFormatVersionSpanned uint8         = 7
	OpRecordPart            OperationType = "record_part"
	walSpannedPartHeaderLen               = 8
)

// walSpannedChunkBytes is the largest logical-payload chunk one part carries.
// Its frame payload adds the part header, the JSON entry header and the eight
// length bytes, for which 64 KiB are left here; a part that still does not
// fit one frame is refused by the one-frame encoder. One test lowers it.
var walSpannedChunkBytes = int(walMaxEntrySize) - 64*1024

// walFrameVersionReadable reports whether this build reads a frame version.
func walFrameVersionReadable(version uint8) bool {
	return version == walFormatVersionCurrent || version == walFormatVersionSpanned
}

// walRecordFrames is one encoded record ready to write: the single frame of a
// record that fits one, or the part frames of a spanned record.
type walRecordFrames struct {
	localScratch []byte
	single       []byte
	parts        []walEntryPayload
	// An append can consume this layout before releasing its entry buffer.
	layout       *walEntryPayload
	batchScratch *[]byte
}

// encodeWALRecord turns one logical entry into physical frames for the
// writers that create or rewrite records (encodeNewRecord: append,
// forced-flush append and batch; encodeStoredRecord: the snapshot truncation
// rewrite). A record that fits one frame is the payload the one-frame encoder
// returns, with nothing added. Without spanning a larger record is refused by
// that encoder. The returned payloads are owned by the caller.
func encodeWALRecord(buf *bytes.Buffer, entry *WALEntry, spanning bool) (walRecordFrames, error) {
	payload, err := layoutWALEntryPayload(buf, entry, spanning)
	if err != nil {
		return walRecordFrames{}, err
	}
	return payload.frames(buf, entry, false)
}

// walPartData borrows the serialized portions of a logical record and owns
// its part index. The physical writer copies them into the final frame.
type walPartData struct {
	index  [walSpannedPartHeaderLen]byte
	pieces [4][]byte
}

func (p *walPartData) copyTo(dst []byte) {
	n := copy(dst, p.index[:])
	for _, piece := range p.pieces {
		n += copy(dst[n:], piece)
	}
}

func (p *walPartData) checksum() uint32 {
	crc := crc32Checksum(p.index[:])
	for _, piece := range p.pieces {
		crc = crc32.Update(crc, crc32Table, piece)
	}
	return crc
}

// frames cuts the entry's payload into the frames its record is written as: the
// single frame of a record that fits one, or the part frames of a spanned
// record. buf is the caller's entry buffer, reused for each part's own header.
// The parts are cut from the payload's pieces, so the logical payload is never
// joined into a buffer of its own.
func (p walEntryPayload) frames(buf *bytes.Buffer, entry *WALEntry, borrow bool) (walRecordFrames, error) {
	if !p.large {
		return walRecordFrames{single: p.join()}, nil
	}
	// Every part's payload is encoded with buf, so the logical header is
	// detached from buf before the first part is cut.
	payload := p
	payload.own()
	total := payload.size()
	chunk := walSpannedChunkBytes
	// A near-limit database header must retain its existing admission result.
	// Only repartition when even the largest original part is guaranteed to fit.
	headerBound := uint64(maxAppendHeaderSize) + 6*uint64(len(OpRecordPart)) + 6*uint64(len(entry.Database))
	if borrow && total > chunk && cap(p.frameScratch) > 0 && uint64(chunk)+walSpannedPartHeaderLen+8+headerBound <= uint64(walMaxEntrySize) {
		// Account for the entry lengths, part index, AEAD, atomic frame and alignment.
		room := cap(p.frameScratch) - int(headerBound) - (8 + walSpannedPartHeaderLen + walEncryptedFrameOverhead + 21 + int(walAlignment) - 1)
		originalParts := 1 + (total-1)/chunk
		// Keep the original part count. If the tail cannot fit that partition,
		// the existing record-local allocator handles the original chunks.
		if room >= 1+(total-1)/originalParts {
			chunk = min(chunk, room)
		}
	}
	count := (total + chunk - 1) / chunk
	if count < 2 || count > math.MaxUint32 {
		return walRecordFrames{}, &walRecordRejection{cause: fmt.Errorf("wal: record of %d bytes cannot be spanned", total)}
	}
	parts := make([]walEntryPayload, 0, count)
	for i := 0; i < count; i++ {
		start, end := i*chunk, min((i+1)*chunk, total)
		dataSize := walSpannedPartHeaderLen + end - start
		data := walPartData{pieces: payload.rangePieces(start, end)}
		binary.LittleEndian.PutUint32(data.index[0:4], uint32(i))
		binary.LittleEndian.PutUint32(data.index[4:8], uint32(count))
		part := WALEntry{
			Sequence:  entry.Sequence,
			Timestamp: entry.Timestamp,
			Operation: OpRecordPart,
			Database:  entry.Database,
		}
		if borrow {
			part.Checksum = data.checksum()
		} else {
			part.Data = make([]byte, dataSize)
			data.copyTo(part.Data)
			part.Checksum = crc32Checksum(part.Data)
		}
		partPayload, err := layoutWALEntryPayloadSized(buf, &part, dataSize, false)
		if err != nil {
			return walRecordFrames{}, err
		}
		if borrow {
			partPayload.partData = &data
		}
		// Detach the part header before reusing buf.
		partPayload.own()
		parts = append(parts, partPayload)
	}
	return walRecordFrames{parts: parts, localScratch: p.frameScratch}, nil
}

// write emits each validated layout directly into its final atomic frame.
func (r walRecordFrames) write(w io.Writer, cipher *walFrameCipher) (int64, error) {
	if r.parts == nil {
		return writeWALFrameDataWithScratch(cipher, w, r.single, r.layout, walFormatVersionCurrent, r.batchScratch)
	}
	// Part writes are sequential and io.Writer releases its input on return.
	// Keep the larger frame buffer local to this logical record.
	partScratch := r.localScratch
	var total int64
	for i := range r.parts {
		scratch := &partScratch
		if len(r.parts[i].frameScratch) > 0 {
			scratch = &r.parts[i].frameScratch
		}
		n, err := writeWALFrameDataWithScratch(cipher, w, nil, &r.parts[i], walFormatVersionSpanned, scratch)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

// walRecordAssembler joins the parts of a spanned record. A reader feeds it
// each decoded frame entry in file order with its frame version; it returns
// a logical entry when the entry is complete.
type walRecordAssembler struct {
	seq     uint64
	count   uint32
	next    uint32
	payload []byte
	dropped int
}

// add accepts one decoded frame entry. complete is false while a spanned
// record is still open. An open group that is followed by an ordinary record
// or by the first part of another record is incomplete: it is dropped and
// counted.
func (a *walRecordAssembler) add(entry WALEntry, version uint8) (logical WALEntry, complete bool, err error) {
	if version != walFormatVersionSpanned {
		// Only the frame version makes a part. An entry of any other version
		// is returned as an ordinary record whatever its operation is called;
		// an open group before it is dropped.
		a.drop()
		return entry, true, nil
	}
	if entry.Operation != OpRecordPart || len(entry.Data) < walSpannedPartHeaderLen {
		return WALEntry{}, false, fmt.Errorf("%w: malformed spanned frame at seq %d", ErrWALCorrupted, entry.Sequence)
	}
	index := binary.LittleEndian.Uint32(entry.Data[0:4])
	count := binary.LittleEndian.Uint32(entry.Data[4:8])
	piece := entry.Data[walSpannedPartHeaderLen:]
	if count < 2 || index >= count {
		return WALEntry{}, false, fmt.Errorf("%w: spanned part %d of %d at seq %d", ErrWALCorrupted, index, count, entry.Sequence)
	}
	if index == 0 {
		a.drop()
		a.seq, a.count, a.next = entry.Sequence, count, 1
		// Grow with the parts actually read: a damaged count must not size
		// an allocation.
		a.payload = append([]byte(nil), piece...)
	} else {
		if a.payload == nil || entry.Sequence != a.seq || count != a.count || index != a.next {
			return WALEntry{}, false, fmt.Errorf("%w: spanned part %d of %d at seq %d does not continue its record", ErrWALCorrupted, index, count, entry.Sequence)
		}
		a.payload = append(a.payload, piece...)
		a.next++
	}
	if a.next < a.count {
		return WALEntry{}, false, nil
	}
	payload, seq := a.payload, a.seq
	a.reset()
	// The logical entry remembers that it was stored spanned, so maintenance
	// that rewrites it keeps that form (encodeStoredRecord).
	if _, err := processWALEntryPayload(walPayloadDecode, nil, &logical, payload, walFormatVersionSpanned); err != nil {
		return WALEntry{}, false, fmt.Errorf("%w: spanned record at seq %d: %v", ErrWALCorrupted, seq, err)
	}
	if logical.Sequence != seq {
		return WALEntry{}, false, fmt.Errorf("%w: spanned record at seq %d holds seq %d", ErrWALCorrupted, seq, logical.Sequence)
	}
	if logical.Checksum != crc32Checksum(logical.Data) {
		return WALEntry{}, false, fmt.Errorf("%w: data checksum mismatch at seq %d", ErrWALChecksumFailed, seq)
	}
	return logical, true, nil
}

// open reports whether a spanned record has started but not completed.
func (a *walRecordAssembler) open() bool { return a.payload != nil }

// drop discards an open group and counts it.
func (a *walRecordAssembler) drop() {
	if a.payload != nil {
		a.dropped++
		a.reset()
	}
}

func (a *walRecordAssembler) reset() {
	a.seq, a.count, a.next, a.payload = 0, 0, 0, nil
}
