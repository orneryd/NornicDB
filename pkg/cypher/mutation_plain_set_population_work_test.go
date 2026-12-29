package cypher

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// This observer does not block, mutate policy or substitute errors. The first
// storage frame distinguishes the reader's one entry check from nested storage
// cancellation checks, so a single image is not counted repeatedly.
type mutationPopulationWorkContext struct {
	context.Context
	imageEntries    atomic.Int64
	projectedChecks atomic.Int64
}

func (probe *mutationPopulationWorkContext) Err() error {
	var pcs [96]uintptr
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs[:])])
	firstStorage, population, projected := "", false, false
	for {
		frame, more := frames.Next()
		name := frame.Function
		if strings.Contains(name, "/pkg/storage.") && firstStorage == "" {
			firstStorage = name
		}
		population = population || strings.HasSuffix(name, ".(*BadgerTransaction).mutationPopulationNodeReader.func1")
		projected = projected || strings.HasSuffix(name, ".(*BadgerTransaction).getCommittedNodeProjectedLocked")
		if !more {
			break
		}
	}
	if strings.HasSuffix(firstStorage, ".(*BadgerTransaction).mutationPopulationNodeReader.func1") {
		probe.imageEntries.Add(1)
	}
	if population && projected {
		// Nonzero witness only: nested checks can occur more than once/image.
		probe.projectedChecks.Add(1)
	}
	return probe.Context.Err()
}

func runMutationPlainSetPopulationWork(t *testing.T, noise int, scanControl bool) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	seed := []string{"CREATE (:Doc{id:'n',x:0}),(:Doc{id:'key-b',taken:0})"}
	if noise > 0 {
		seed = append(seed, fmt.Sprintf("UNWIND range(1,%d) AS i CREATE (:Doc{id:'noise-'+toString(i),noise:true,x:0})", noise))
	}
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, seed)
	const held = "MERGE(k:Doc{id:'key-b'}) SET k.taken=coalesce(k.taken,0)+1"
	_, err := peer.Execute(ctx, held, nil)
	require.NoError(t, err)
	if noise > 0 {
		result, err := peer.Execute(ctx, "MATCH(d:Doc{noise:true}) SET d.x=d.x+1 RETURN count(d)", nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(noise)}}, result.Rows)
	}
	_, err = peer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, held, nil)
	require.NoError(t, err)
	view, native := nativeTransactionView(writer.storage)
	require.True(t, native)
	require.True(t, view.MutationReadOwner().MutationPopulationNeedsCheck())
	query := "MATCH(n:Doc{id:'n'}) SET n.x=n.x+1 RETURN n.x"
	if scanControl {
		// No equality index for noise: the general population guard must run.
		query = "MATCH(n:Doc{noise:true}) SET n.checked=1 RETURN n.id"
	}
	probe := &mutationPopulationWorkContext{Context: ctx}
	result, actionErr := writer.Execute(probe, query, nil)
	_, commitErr := writer.Execute(ctx, "COMMIT", nil) // deliberately attempted even if action fails
	durable, readErr := setup.Execute(ctx, "MATCH(n:Doc{id:'n'}),(k:Doc{id:'key-b'}) RETURN n.x,k.taken", nil)
	noiseResult, noiseErr := setup.Execute(ctx, "MATCH(d:Doc{noise:true}) RETURN count(d),coalesce(sum(d.x),0),coalesce(sum(d.checked),0)", nil)
	noisePredicate := "d.x=1 AND d.checked IS NULL"
	if scanControl {
		noisePredicate = "d.x=1 AND d.checked=1"
	}
	exactNoise, exactNoiseErr := setup.Execute(ctx, "MATCH(d:Doc{noise:true}) WHERE "+noisePredicate+" RETURN count(d)", nil)
	t.Logf("noise=%d scan_control=%v image_entries=%d projected_checks=%d action=%v commit=%v read=%v durable=%v noise_read=%v noise_durable=%v", noise, scanControl, probe.imageEntries.Load(), probe.projectedChecks.Load(), actionErr, commitErr, readErr, durable, noiseErr, noiseResult)
	t.Logf("exact_noise=%v exact_noise_error=%v predicate=%s", exactNoise, exactNoiseErr, noisePredicate)
	require.NoError(t, readErr)
	require.NoError(t, noiseErr)
	require.NoError(t, exactNoiseErr)
	require.Equal(t, [][]any{{int64(noise)}}, exactNoise.Rows, "every noise node has the exact expected durable property values")
	require.NoError(t, actionErr)
	require.NoError(t, commitErr)
	if scanControl {
		require.Len(t, result.Rows, noise)
		expectedIDs := make([][]any, noise)
		for index := range expectedIDs {
			expectedIDs[index] = []any{fmt.Sprintf("noise-%d", index+1)}
		}
		require.ElementsMatch(t, expectedIDs, result.Rows, "each noise identity is returned exactly once")
		require.Equal(t, [][]any{{int64(0), int64(2)}}, durable.Rows)
		require.Equal(t, [][]any{{int64(noise), int64(noise), int64(noise)}}, noiseResult.Rows)
		require.Positive(t, probe.imageEntries.Load(), "actual reader entry witness, not just a configured mixed cut")
		require.Positive(t, probe.projectedChecks.Load(), "actual projected pinned-read stack must be observed")
	} else {
		require.Equal(t, [][]any{{int64(1)}}, result.Rows)
		require.Equal(t, [][]any{{int64(1), int64(2)}}, durable.Rows)
		require.Equal(t, [][]any{{int64(noise), int64(noise), int64(0)}}, noiseResult.Rows)
	}
	return probe.imageEntries.Load()
}

func TestMutationPlainSetPopulationWorkWitness(t *testing.T) {
	runMutationPlainSetPopulationWork(t, 4, true)
}

func TestMutationPlainSetPopulationWorkIgnoresOtherUniqueKeys(t *testing.T) {
	var baseline, changed int64
	if !t.Run("no_noise", func(t *testing.T) { baseline = runMutationPlainSetPopulationWork(t, 0, false) }) {
		return
	}
	if !t.Run("sixteen_other_keys", func(t *testing.T) { changed = runMutationPlainSetPopulationWork(t, 16, false) }) {
		return
	}
	t.Logf("population_reader_entries baseline=%d unrelated16=%d", baseline, changed)
	require.LessOrEqual(t, changed, baseline, "unrelated unique-key updates must not add population body reads to this point target")
}
