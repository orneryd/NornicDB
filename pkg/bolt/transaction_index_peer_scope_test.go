package bolt

import (
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestBoltExplicitIndexedSeekAfterPeerCommit(t *testing.T) {
	base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	_, port := startBoltIntegrationServer(t, storage.NewNamespacedEngine(base, "tenant"), boltIntegrationExplicitTx)
	setup := openBoltTestConn(t, port)
	runBoltQueryWithParams(t, setup, "CREATE INDEX peer_person_id FOR (n:PeerPerson) ON (n.id)", nil)
	runBoltQueryWithParams(t, setup, "UNWIND range(0, 127) AS i CREATE (:PeerPerson {id: toString(i)})", nil)
	reader := openBoltTestConn(t, port)
	require.NoError(t, SendBegin(t, reader, nil))
	require.NoError(t, ReadSuccess(t, reader))
	require.Equal(t, [][]any{{"127"}}, runBoltQueryWithParams(t, reader, "MATCH (n:PeerPerson {id:'127'}) RETURN n.id AS id", nil))
	peer := openBoltTestConn(t, port)
	runBoltQueryWithParams(t, peer, "CREATE (:PeerPerson {id:'later'})", nil)
	require.Equal(t, [][]any{{"127"}}, runBoltQueryWithParams(t, reader, "MATCH (n:PeerPerson {id:'127'}) RETURN n.id AS id", nil))
	require.Empty(t, runBoltQueryWithParams(t, reader, "MATCH (n:PeerPerson {id:'later'}) RETURN n.id AS id", nil))
	require.NoError(t, SendRollback(t, reader))
	require.NoError(t, ReadSuccess(t, reader))
}
