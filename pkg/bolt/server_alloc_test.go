package bolt

import (
	"bufio"
	"io"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
)

var boltAllocSink error

func TestWriteRecordNoFlush_Allocs_SmallRowIsZero(t *testing.T) {
	session := &Session{
		server: &Server{config: DefaultConfig()},
		writer: bufio.NewWriterSize(io.Discard, 64*1024),
	}
	rows := [][]any{[]any{int64(1), "Alice", int64(30)}}

	// Prime any one-time allocations (buffer growth) outside measurement.
	if err := session.sendRecordsBatched(t.Context(), rows, "nornic"); err != nil {
		t.Fatal(err)
	}

	allocs := testing.AllocsPerRun(1000, func() {
		boltAllocSink = session.sendRecordsBatched(t.Context(), rows, "nornic")
	})

	if allocs != 0 {
		t.Fatalf("expected 0 allocations, got %f", allocs)
	}
}

func TestWriteRecordNoFlush_Allocs_LargeRowIsZero(t *testing.T) {
	session := &Session{
		server: &Server{config: DefaultConfig()},
		writer: bufio.NewWriterSize(io.Discard, 64*1024),
	}

	node := &storage.Node{
		ID:     "n1",
		Labels: []string{"Person", "Employee"},
		Properties: map[string]any{
			"name":  "Alice",
			"age":   int64(30),
			"title": "Staff Engineer",
		},
	}
	rows := [][]any{[]any{node, "ok", float64(3.14159)}}

	if err := session.sendRecordsBatched(t.Context(), rows, "nornic"); err != nil {
		t.Fatal(err)
	}

	allocs := testing.AllocsPerRun(500, func() {
		boltAllocSink = session.sendRecordsBatched(t.Context(), rows, "nornic")
	})

	if allocs != 0 {
		t.Fatalf("expected 0 allocations, got %f", allocs)
	}
}

func TestWriteMessageNoFlush_Allocs_IsZero(t *testing.T) {
	session := &Session{
		server: &Server{config: DefaultConfig()},
		writer: bufio.NewWriterSize(io.Discard, 64*1024),
	}

	msg := make([]byte, 1024)
	msg[0] = 0xB1
	msg[1] = MsgRecord

	allocs := testing.AllocsPerRun(1000, func() {
		boltAllocSink = session.writeMessageNoFlush(msg)
	})

	if allocs != 0 {
		t.Fatalf("expected 0 allocations, got %f", allocs)
	}
}
