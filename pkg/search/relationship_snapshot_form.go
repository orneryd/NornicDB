package search

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/orneryd/nornicdb/internal/gobcodec"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/vmihailenco/msgpack/v5"
)

// relationshipFileForm is what a relationship snapshot is, by its first bytes.
// Every reader of the file asks relationshipFileFormOf and nothing else.
type relationshipFileForm int

const (
	relationshipFileUnknown relationshipFileForm = iota // no form a version wrote
	relationshipFileSealed                              // sealed, in its frame (relationship_snapshot_seal.go)
	relationshipFileMsgpack                             // today's form of a plaintext store
	relationshipFileGob                                 // historical; converted when the operator allows it
)

func relationshipFileFormOf(file io.ReaderAt) (relationshipFileForm, error) {
	if sealed, err := isSealedRelationshipSnapshot(file); err != nil || sealed {
		return relationshipFileSealed, err
	}
	head := make([]byte, 2*9+3) // two gob numbers and the start of a struct
	n, err := file.ReadAt(head, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return relationshipFileUnknown, err
	}
	head = head[:n]
	switch {
	case len(head) > 1 && head[0] == 0x82 && (head[1] == 0xa6 || head[1] == 0xa7):
		// A map of two fields, of which the first is Format or Entries.
		return relationshipFileMsgpack, nil
	case startsGobType(head):
		return relationshipFileGob, nil
	}
	return relationshipFileUnknown, nil
}

// startsGobType reports whether head begins a gob stream of a struct: the length
// of the first message, a negative type number, which announces a type (odd in
// gob's form of signed numbers), and the start of a struct's description with the
// struct's name.
func startsGobType(head []byte) bool {
	length, rest, ok := gobNumber(head)
	if !ok || length == 0 {
		return false
	}
	number, rest, ok := gobNumber(rest)
	return ok && number&1 == 1 && len(rest) >= 3 && string(rest[:3]) == "\x03\x01\x01"
}

// gobNumber reads one unsigned number of a gob stream: one byte up to 127, else
// the negated count of its bytes and these.
func gobNumber(data []byte) (number uint64, rest []byte, ok bool) {
	if len(data) == 0 {
		return 0, nil, false
	}
	if data[0] <= 0x7f {
		return uint64(data[0]), data[1:], true
	}
	count := 256 - int(data[0])
	if count > 8 || len(data) <= count {
		return 0, nil, false
	}
	for _, b := range data[1 : 1+count] {
		number = number<<8 | uint64(b)
	}
	return number, data[1+count:], true
}

// readRelationshipFile reads the snapshot of a store; path names it in errors. A
// file that is damaged, of no known form, or not of the store's kind is
// ErrSavedFileRejected: its vectors are derived data and are made again. Only an
// intact historical file is kept for the operator
// (ErrRelationshipSnapshotUpgradeRequired). An error of the disk stays one.
func readRelationshipFile(file *os.File, path string, cipher *storage.SearchCheckpointCipher) (relationshipVectorsFile, error) {
	form, err := relationshipFileFormOf(file)
	if err != nil {
		return relationshipVectorsFile{}, err
	}
	stored, err := decodeRelationshipFile(file, path, form, cipher)
	switch {
	case err != nil:
		return relationshipVectorsFile{}, err
	case form == relationshipFileGob:
		return relationshipVectorsFile{}, fmt.Errorf("%w: %s", ErrRelationshipSnapshotUpgradeRequired, path)
	case stored.Format != relationshipVectorsFormat:
		return relationshipVectorsFile{}, nil // of a version that saved no chunk spans
	}
	return stored, nil
}

// decodeRelationshipFile decodes the whole file, whose form is known.
func decodeRelationshipFile(file *os.File, path string, form relationshipFileForm, cipher *storage.SearchCheckpointCipher) (relationshipVectorsFile, error) {
	stored, err := relationshipVectorsFile{}, error(nil)
	switch {
	case form == relationshipFileSealed && cipher == nil:
		err = errors.New("it is encrypted and this database is not")
	case form == relationshipFileSealed:
		stored, err = openRelationshipSnapshot(file, cipher)
	case form == relationshipFileUnknown:
		err = errors.New("it is of no known form")
	case cipher != nil:
		err = storage.ErrSnapshotEncryptionNotEncrypted
	case form == relationshipFileGob:
		err = gobcodec.Decode(io.NewSectionReader(file, 0, 1<<62), &stored, gobcodec.RejectTrailing)
	default:
		stored, err = decodeRelationshipSnapshot(io.NewSectionReader(file, 0, 1<<62))
	}
	if err == nil && stored.Format != 1 && stored.Format != relationshipVectorsFormat {
		err = fmt.Errorf("unsupported relationship snapshot format %d", stored.Format)
	}
	if err != nil {
		var pathErr *os.PathError
		if !errors.As(err, &pathErr) {
			err = fmt.Errorf("%w: %s: %w", ErrSavedFileRejected, path, err)
		}
		return relationshipVectorsFile{}, err
	}
	return stored, nil
}

// decodeRelationshipSnapshot reads exactly one MessagePack snapshot.
func decodeRelationshipSnapshot(src io.Reader) (relationshipVectorsFile, error) {
	var stored relationshipVectorsFile
	reader := bufio.NewReaderSize(src, 64*1024)
	decoder := msgpack.NewDecoder(reader)
	decoder.DisallowUnknownFields(true)
	if err := decoder.Decode(&stored); err != nil {
		return relationshipVectorsFile{}, err
	}
	if _, err := reader.ReadByte(); err == nil {
		return relationshipVectorsFile{}, errors.New("trailing data after relationship snapshot")
	} else if !errors.Is(err, io.EOF) {
		return relationshipVectorsFile{}, err
	}
	return stored, nil
}
