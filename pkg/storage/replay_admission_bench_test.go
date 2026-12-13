package storage

import (
	"fmt"
	"strings"
	"testing"

	"github.com/dgraph-io/badger/v4"
)

func BenchmarkReplayBodyAdmission(b *testing.B) {
	for _, count := range []int{1, 128} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			benchmarkReplayBodyAdmission(b, count)
		})
	}
}

func benchmarkReplayBodyAdmission(b *testing.B, count int) {
	eng := benchEngine(b)
	states := commitStates{nodes: make(map[NodeID]commitEntityState[*Node], count)}
	for i := range count {
		id := NodeID(fmt.Sprintf("test:document-%d", i))
		node := &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{
			"body": strings.Repeat(fmt.Sprintf("%08d", i), 4096),
			"list": []any{int64(i), "value", true},
		}}
		states.nodes[id] = commitEntityState[*Node]{after: node}
	}
	ctx := b.Context()
	check := func(txn *badger.Txn) error {
		return eng.replayedBodyLimitError(ctx, txn, txn, "test", states, 128<<20)
	}
	if err := eng.withUpdate(ctx, updateRequest{}, check); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := eng.withUpdate(ctx, updateRequest{}, check); err != nil {
			b.Fatal(err)
		}
	}
}

// The fixture has 4 MiB of source text and the update transaction itself
// allocates about 2 MiB. Materializing encoded copies took over 17 MB.
func TestReplayBodyAdmissionAllocationBound(t *testing.T) {
	result := testing.Benchmark(func(b *testing.B) { benchmarkReplayBodyAdmission(b, 128) })
	if got := result.AllocedBytesPerOp(); got > 6<<20 {
		t.Fatalf("replay admission allocated %d bytes for 128 documents, budget %d", got, 6<<20)
	}
}
