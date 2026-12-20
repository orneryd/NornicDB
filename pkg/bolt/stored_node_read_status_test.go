package bolt

import (
	"errors"
	"fmt"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/internal/testfixture/storagefault"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestBoltStoredNodeReadFailureUsesDatabaseStatus(t *testing.T) {
	err := fmt.Errorf("query scan: %w", &storage.StoredNodeReadError{
		ID: "damaged:n1", Cause: errors.New("stored body cannot be decoded"),
	})
	code, message := nornicerrors.RenderStatusWithFallback(err, nil, nornicerrors.ResultStreamStatus)
	require.Equal(t, "Neo.DatabaseError.Statement.ExecutionFailed", code)
	require.Contains(t, message, "damaged:n1")
}

func TestBoltStoredNodeReadFailureOnWire(t *testing.T) {
	base := fixtureowner.OwnChecked(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	_, err := base.CreateNode(t.Context(), &storage.Node{ID: "damaged:n1", Labels: []string{"Doc"}})
	require.NoError(t, err)
	fault := storagefault.NewReadFailureEngine(base, base, &storage.StoredNodeReadError{
		ID: "damaged:n1", Cause: errors.New("stored body cannot be decoded"),
	})
	_, port := startBoltIntegrationServer(t, fault, boltIntegrationAutocommit)
	conn := openBoltTestConn(t, port)
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	fault.SetFailure(storagefault.NodeStreamRead)
	require.NoError(t, SendRun(t, conn, "MATCH (n) RETURN n", nil, nil))
	code, message, err := AssertFailure(t, conn)
	require.NoError(t, err)
	require.Equal(t, "Neo.DatabaseError.Statement.ExecutionFailed", code)
	require.Contains(t, message, "damaged:n1")
}
