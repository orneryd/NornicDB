package cypher

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMutationReadProgramPublicQuotaCannotCommit(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 64 << 10})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
		"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0})",
	})
	_, err := peer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "MATCH(m:Doc{id:'m'}) SET m.copy=7", nil)
	require.NoError(t, err)
	// One actual named derived input forces the canonical observed evaluator;
	// the remaining constants do not add native property-selector demands.
	elements := make([]string, 1000)
	elements[0] = "total"
	for index := 1; index < len(elements); index++ {
		elements[index] = "1"
	}
	query := "MATCH(n:Counted) WITH count(n) AS total MATCH(m:Doc{id:'m'}) SET m.payload=[" + strings.Join(elements, ",") + "]"
	_, actionErr := writer.Execute(ctx, query, nil)
	_, commitErr := writer.Execute(ctx, "COMMIT", nil)
	durable, readErr := setup.Execute(ctx, "MATCH(m:Doc{id:'m'}) RETURN m.copy,size(m.payload)", nil)
	// Log both transaction stages and compact durable payload size before any
	// feature assertion, so a preexisting refusal cannot be mislabeled new RED.
	t.Logf("action=%v commit=%v durable=%v read=%v elements=%d", actionErr, commitErr, durable, readErr, len(elements))
	require.NoError(t, readErr)
	requireMemoryError(t, actionErr, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	require.Error(t, commitErr, "ignoring a retained-program quota failure cannot commit earlier staged writes")
	require.Equal(t, [][]any{{int64(-1), nil}}, durable.Rows)
	requirePoolsEmpty(t, "test")
}
