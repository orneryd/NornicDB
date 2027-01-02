package search

import (
	"math"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A copy stays although more than 95 per cent of the runtime's limit are in use, when most
// of that is garbage: also one that nobody has used for some seconds, and however often the
// observer looks. The limit, the observer and the garbage are real.
func TestFulltextGarbageCostsNoCopy(t *testing.T) {
	limit, percent := debug.SetMemoryLimit(math.MaxInt64), debug.SetGCPercent(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(limit); debug.SetGCPercent(percent) })
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 200)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	_, err := checkedRead(t.Context(), svc, store, index, false)
	require.NoError(t, err)
	inUse := func() int64 {
		samples := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}}
		metrics.Read(samples)
		return int64(samples[0].Value.Uint64() - samples[1].Value.Uint64())
	}
	runtime.GC()
	live := inUse()
	time.Sleep(1500 * time.Millisecond) // nobody asks
	for range 6 {
		debug.SetMemoryLimit(math.MaxInt64)
		runtime.GC() // of the round before
		var garbage []byte
		for made := int64(0); made < 2*live+128<<20; made += 1 << 20 {
			garbage = make([]byte, 1<<20)
			for i := 0; i < len(garbage); i += 4096 {
				garbage[i] = 1
			}
		}
		runtime.KeepAlive(garbage)
		// Nothing is allocated from here on, so the runtime has no reason to collect before
		// the observer has looked, every quarter of a second.
		used := inUse()
		debug.SetMemoryLimit(used * 100 / 98)
		time.Sleep(400 * time.Millisecond)
		status := svc.FulltextRetention()
		require.Len(t, status, 1)
		require.True(t, status[0].Retained, "the copy went for garbage: %d MiB in use, %d MiB when it was alone", used>>20, live>>20)
	}
}
