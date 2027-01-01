package cypher

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// This context schedules only the real canonical compiler's cancellation
// check. It does not replace compilation, cache publication, or owner.close.
type mutationProgramCompileBarrier struct {
	context.Context
	entered, release chan struct{}
	once             sync.Once
}

func (barrier *mutationProgramCompileBarrier) Err() error {
	pc, _, _, ok := runtime.Caller(1)
	if ok && strings.HasSuffix(runtime.FuncForPC(pc).Name(), "(*rowValueCompiler).compile") {
		barrier.once.Do(func() {
			close(barrier.entered)
			select {
			case <-barrier.release:
			case <-barrier.Context.Done():
			}
		})
	}
	return barrier.Context.Err()
}

func TestMutationReadProgramActualCompilerCloseJoins(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	owner := &mutationReadUseOwner{}
	owner.programMemory.memory.scope = &tracker.root
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	barrier := &mutationProgramCompileBarrier{Context: ctx, entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(barrier.release) }) }
	var joined sync.WaitGroup
	defer func() { cancel(); release(); joined.Wait(); owner.close() }()
	result := make(chan *rowValueProgram, 1)
	joined.Add(1)
	go func() {
		defer joined.Done()
		result <- (mutationReadUseFrame{owner: owner}).valueProgram(barrier, "n.score+1")
	}()
	select {
	case <-barrier.entered:
	case <-ctx.Done():
		t.Fatal("actual canonical compiler did not reach its context check", ctx.Err())
	}
	require.Positive(t, tracker.statementResident.Load())
	closed := make(chan struct{})
	joined.Add(1)
	go func() { defer joined.Done(); owner.close(); close(closed) }()
	require.Eventually(t, func() bool { owner.mu.Lock(); defer owner.mu.Unlock(); return owner.closed }, 5*time.Second, time.Millisecond, "close must seal the owner before joining its compiler")
	select {
	case <-closed:
		t.Fatal("owner released an in-flight compiler")
	default:
	}
	require.Positive(t, tracker.statementResident.Load(), "in-flight backing remains charged until the compiler joins")
	release()
	joined.Wait()
	failed, ok := (<-result).root.(*mutationReadUseFailedNode)
	require.True(t, ok)
	require.Error(t, failed.err)
	require.Empty(t, owner.programs.programs)
	require.Zero(t, tracker.used.Load())
	require.Zero(t, tracker.statementResident.Load())
}

func TestMutationReadProgramMapPublicationQuota(t *testing.T) {
	const expression = "n.score"
	probe := compileMutationReadUseValue(t.Context(), expression)
	_, body, err := mutationReadProgramNode(probe.root, expression, false)
	require.NoError(t, err)
	quota := int64(len(expression)) + int64(unsafe.Sizeof(rowValueProgram{})) + body
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: quota})
	owner := &mutationReadUseOwner{}
	owner.programMemory.memory.scope = &tracker.root
	defer owner.close()
	var refusal error
	reservations := 0
	var reservedBytes int64
	policy := &profileProgramOwnership[*rowValueProgram]{prepare: owner.prepareProgram, retain: owner.retainProgram, release: owner.programMemory.give, valid: owner.validProgram, failed: owner.failedProgram}
	policy.reserve = func(bytes int64) error {
		reservations++
		reservedBytes = bytes
		refusal = owner.programMemory.grow(bytes)
		return refusal
	}
	result := owner.programs.programOwned(t.Context(), expression, compileMutationReadUseValue, policy)
	require.Equal(t, 1, reservations, "refusal must occur at map publication, after retained AST reservation succeeded")
	require.Equal(t, mapHeaderBytes+mapEntryBytes+stringHeaderBytes+int64(unsafe.Sizeof(probe)), reservedBytes)
	requireMemoryError(t, refusal, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	require.ErrorIs(t, result.root.(*mutationReadUseFailedNode).err, refusal)
	require.ErrorIs(t, owner.failure, refusal)
	require.Empty(t, owner.programs.programs)
	owner.close()
	require.Zero(t, tracker.used.Load())
	require.Zero(t, tracker.statementResident.Load())
}

func TestMutationReadProgramCompactionPreservesCanonicalValues(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "cache-semantic")
	node := &storage.Node{ID: "n", Labels: []string{"Counted"}, Properties: map[string]any{"score": int64(3), "name": "alpha", "items": []any{int64(4), int64(5)}, "address": map[string]any{"city": "Mesa"}}}
	_, err := store.CreateNode(t.Context(), node)
	require.NoError(t, err)
	_, err = store.CreateNode(t.Context(), &storage.Node{ID: "m", Properties: map[string]any{"score": int64(8)}})
	require.NoError(t, err)
	edge := &storage.Edge{ID: "r", StartNode: "n", EndNode: "m", Type: "LINK"}
	require.NoError(t, store.CreateEdge(t.Context(), edge))
	executor := NewStorageExecutor(store)
	row := pipelineRow{"n": node, "r": edge}
	for _, expression := range []string{
		"n.score", "n.score+1", "n.address.city", "[n.score,1,'\\u0061\\u0062']", "coalesce(n.score,0)",
		"abs(n.score)", "startNode(r).score", "endNode(r)", "n:Counted", "n.score IN [1,2]", "n.name STARTS WITH 'a'",
		"CASE WHEN n.score>0 THEN 1 ELSE 0 END", "[x IN n.items | x]", "n.score IS NULL",
		"n.score>0 AND n.score<10", "n.items[0]", "{value:n.score}", "COUNT { RETURN 1 }",
	} {
		t.Run(expression, func(t *testing.T) {
			tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1 << 20})
			owner := &mutationReadUseOwner{}
			owner.programMemory.memory.scope = &tracker.root
			defer owner.close()
			ordinary := compileProfileRowValue(t.Context(), expression)
			owned := (mutationReadUseFrame{owner: owner}).valueProgram(t.Context(), expression)
			require.NoError(t, owner.failure)
			beforeRow, afterRow := make(pipelineRow, len(row)), make(pipelineRow, len(row))
			for key, value := range row {
				beforeRow[key], afterRow[key] = value, value
			}
			// Subquery programs consume the canonical row-owned statement context,
			// not the operation context argument (the existing adapter contract).
			beforeRow[rowStatementContextKey] = withExpressionFailureSlot(t.Context())
			afterRow[rowStatementContextKey] = withExpressionFailureSlot(t.Context())
			before, found, err := ordinary.root.eval(t.Context(), executor, beforeRow, nil)
			require.NoError(t, err)
			require.True(t, found)
			after, ownedFound, ownedErr := owned.root.eval(t.Context(), executor, afterRow, nil)
			require.NoError(t, ownedErr)
			require.Equal(t, found, ownedFound)
			require.Equal(t, before, after)
			owner.close()
			require.Zero(t, tracker.used.Load())
			require.Zero(t, tracker.statementResident.Load())
		})
	}
}
