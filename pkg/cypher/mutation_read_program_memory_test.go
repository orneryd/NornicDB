package cypher

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
)

func TestMutationReadProgramOwnsExactExpressionAndLiteralBacking(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	owner := &mutationReadUseOwner{}
	owner.programMemory.memory.scope = &tracker.root
	defer owner.close()
	frame := mutationReadUseFrame{owner: owner}
	container := strings.Repeat("unused", 10000) + "coalesce(n.score, '\\u0061\\u0062')"
	expression := container[len(container)-len("coalesce(n.score, '\\u0061\\u0062')"):]
	program := frame.valueProgram(t.Context(), expression)
	require.NotNil(t, program)
	require.Nil(t, owner.failure)
	require.Len(t, owner.programs.programs, 1)
	var key string
	for text, cached := range owner.programs.programs {
		key = text
		require.Same(t, program, cached)
	}
	require.Equal(t, expression, key)
	_, borrowed := borrowedExpressionOffset(container, key)
	require.False(t, borrowed, "the cache must not retain the unrelated enclosing query buffer")
	_, body, err := mutationReadProgramNode(program.root, key, false)
	require.NoError(t, err)
	policy := int64(unsafe.Sizeof(profileProgramOwnership[*rowValueProgram]{})) + 6*2*int64(unsafe.Sizeof(uintptr(0)))
	expected := policy + int64(len(key)) + int64(unsafe.Sizeof(rowValueProgram{})) + body + mapHeaderBytes + mapEntryBytes + stringHeaderBytes + int64(unsafe.Sizeof(program))
	require.Equal(t, expected, owner.programMemory.memory.held)
	require.Equal(t, expected, tracker.statementResident.Load())
	for n := 0; n < 10; n++ {
		require.Same(t, program, frame.valueProgram(t.Context(), expression))
	}
	require.Equal(t, expected, owner.programMemory.memory.held, "hits do not reserve another AST")
	owner.close()
	require.Nil(t, owner.programs.programs)
	require.Zero(t, tracker.statementResident.Load())
	require.Zero(t, tracker.used.Load())
}

func TestMutationReadProgramRefusesUnpublishedASTAtExactQuota(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 64 << 10})
	owner := &mutationReadUseOwner{}
	owner.programMemory.memory.scope = &tracker.root
	defer owner.close()
	frame := mutationReadUseFrame{owner: owner}
	items := make([]string, 1000)
	for i := range items {
		items[i] = "n.score"
	}
	program := frame.valueProgram(t.Context(), "["+strings.Join(items, ",")+"]")
	require.NotNil(t, program)
	failed, ok := program.root.(*mutationReadUseFailedNode)
	require.True(t, ok)
	requireMemoryError(t, failed.err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	require.Empty(t, owner.programs.programs, "a refused candidate cannot become a cache entry")
	require.ErrorIs(t, owner.failure, failed.err)
	again := frame.valueProgram(t.Context(), "n.score")
	require.ErrorIs(t, again.root.(*mutationReadUseFailedNode).err, failed.err)
	owner.close()
	require.Zero(t, tracker.used.Load())
	require.Zero(t, tracker.statementResident.Load())
}

func TestMutationReadProgramConcurrentDuplicatePublication(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	owner := &mutationReadUseOwner{}
	owner.programMemory.memory.scope = &tracker.root
	defer owner.close()
	policy := &profileProgramOwnership[*rowValueProgram]{prepare: owner.prepareProgram, retain: owner.retainProgram, reserve: owner.programMemory.grow, release: owner.programMemory.give, valid: owner.validProgram, failed: owner.failedProgram}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const workers = 8
	entered := make(chan struct{}, workers)
	release := make(chan struct{})
	results := make(chan *rowValueProgram, workers)
	var joined sync.WaitGroup
	var released sync.Once
	unblock := func() { released.Do(func() { close(release) }) }
	defer func() { cancel(); unblock(); joined.Wait() }()
	for n := 0; n < workers; n++ {
		joined.Add(1)
		go func() {
			defer joined.Done()
			results <- owner.programs.programOwned(ctx, "n.score", func(ctx context.Context, expression string) *rowValueProgram {
				entered <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
				}
				return compileMutationReadUseValue(ctx, expression)
			}, policy)
		}()
	}
	// Every compiler candidate is unpublished before the simultaneous release.
	for n := 0; n < workers; n++ {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("compiler candidates did not reach the publication barrier:", ctx.Err())
		}
	}
	unblock()
	joined.Wait()
	close(results)
	var winner *rowValueProgram
	for program := range results {
		if winner == nil {
			winner = program
		}
		require.Same(t, winner, program)
	}
	require.Nil(t, owner.failure)
	require.Len(t, owner.programs.programs, 1)
	_, body, err := mutationReadProgramNode(winner.root, "n.score", false)
	require.NoError(t, err)
	// Use the actually owned key for borrowing, not equal literal text.
	for key := range owner.programs.programs {
		_, body, err = mutationReadProgramNode(winner.root, key, false)
		require.NoError(t, err)
	}
	expected := int64(len("n.score")) + int64(unsafe.Sizeof(rowValueProgram{})) + body + mapHeaderBytes + mapEntryBytes + stringHeaderBytes + int64(unsafe.Sizeof(winner))
	require.Equal(t, expected, owner.programMemory.memory.held, "all seven duplicate candidates released their own backing")
	owner.close()
	require.Zero(t, tracker.used.Load())
	require.Zero(t, tracker.statementResident.Load())
}

func TestMutationReadProgramCancelledCandidateNeverPublishes(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	owner := &mutationReadUseOwner{}
	owner.programMemory.memory.scope = &tracker.root
	defer owner.close()
	ctx, cancel := context.WithCancel(t.Context())
	policy := &profileProgramOwnership[*rowValueProgram]{prepare: owner.prepareProgram, retain: owner.retainProgram, reserve: owner.programMemory.grow, release: owner.programMemory.give, valid: owner.validProgram, failed: owner.failedProgram}
	result := owner.programs.programOwned(ctx, "n.score", func(inner context.Context, expression string) *rowValueProgram {
		program := compileMutationReadUseValue(inner, expression)
		cancel()
		return program
	}, policy)
	require.ErrorIs(t, result.root.(*mutationReadUseFailedNode).err, context.Canceled)
	require.Empty(t, owner.programs.programs)
	require.Zero(t, owner.programMemory.memory.held)
	require.Zero(t, tracker.statementResident.Load())
	owner.close()
}

// The decoded payload is intentionally backed by a much larger builder. The
// retained owner must compact it rather than charge its short visible length
// while keeping the original capacity alive.
func TestMutationReadProgramCompactsDecodedLiteralBacking(t *testing.T) {
	var builder strings.Builder
	builder.Grow(4096)
	builder.WriteString("ab")
	original := builder.String()
	node := rowConstNode{value: original}
	_, bytes, err := mutationReadProgramNode(node, "unrelated", false)
	require.NoError(t, err)
	require.Equal(t, int64(unsafe.Sizeof(node))+stringHeaderBytes+2, bytes)
	owned, actual, err := mutationReadProgramNode(node, "unrelated", true)
	require.NoError(t, err)
	require.Equal(t, bytes, actual)
	value := owned.(rowConstNode).value.(string)
	require.Equal(t, "ab", value)
	require.NotEqual(t, uintptr(unsafe.Pointer(unsafe.StringData(original))), uintptr(unsafe.Pointer(unsafe.StringData(value))))
}

func TestMutationReadProgramObservedCompilerFamilies(t *testing.T) {
	for _, expression := range []string{
		"n.score", "n.score+1", "n.address.city", "[n.score,1,'abc']", "coalesce(n.score,0)",
		"abs(n.score)", "n:Counted", "n.score IN [1,2]", "n.name STARTS WITH 'a'",
		"startNode(r).score", "endNode(r)", "COUNT { MATCH(n) RETURN n }",
		"CASE WHEN n.score>0 THEN 1 ELSE 0 END", "[x IN n.items | x]", "n.score IS NULL",
		"n.score>0 AND n.score<10", "n.items[0]", "{value:n.score}",
	} {
		t.Run(expression, func(t *testing.T) {
			tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1 << 20})
			owner := &mutationReadUseOwner{}
			owner.programMemory.memory.scope = &tracker.root
			defer owner.close()
			program := (mutationReadUseFrame{owner: owner}).valueProgram(t.Context(), expression)
			require.NotNil(t, program)
			require.NoError(t, owner.failure)
			require.Len(t, owner.programs.programs, 1)
			owner.close()
			require.Zero(t, tracker.used.Load())
			require.Zero(t, tracker.statementResident.Load())
		})
	}
}
