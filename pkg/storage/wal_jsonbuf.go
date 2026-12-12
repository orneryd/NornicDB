package storage

import (
	"bytes"
	"sync"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
)

var walJSONBufPool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

// Use the same retention limit as the value encoder. Otherwise a large
// transaction can leave its entire envelope in the pool for small headers.
func putWALBuffer(buf *bytes.Buffer) {
	if buf.Cap() <= defaultSnapshotRecordSize {
		walJSONBufPool.Put(buf)
	}
}

// marshalJSONCompact writes v as JSON into buf without a trailing newline and
// returns the resulting byte slice.
//
// It uses json.Encoder to reuse the provided buffer across calls (reducing
// allocations versus json.Marshal) and trims the newline that Encoder adds.
func marshalJSONCompact(buf *bytes.Buffer, v any) ([]byte, error) {
	buf.Reset()
	enc := valueconvert.PropertyJSON.NewEncoder(buf)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	b := buf.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		buf.Truncate(len(b) - 1)
	}
	return buf.Bytes(), nil
}
