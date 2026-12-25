package server

import (
	"context"
	"net"
	"testing"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/bolt"
	nornicConfig "github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// databaseRoutes reaches databases through every protocol of one server, with
// real Bolt and gRPC clients.
type databaseRoutes struct {
	server *Server
	users  *auth.Authenticator
	bolt   string
	grpc   *grpc.ClientConn
}

func startDatabaseRoutes(t *testing.T, server *Server, users *auth.Authenticator) *databaseRoutes {
	t.Helper()
	server.config.Features = &nornicConfig.FeatureFlagsConfig{
		QdrantGRPCEnabled: true, QdrantGRPCListenAddr: "127.0.0.1:0",
		QdrantGRPCMaxVectorDim: 4096, QdrantGRPCMaxBatchPoints: 1000, QdrantGRPCMaxTopK: 1000,
	}
	require.NoError(t, server.Start())
	connection, err := grpc.NewClient(server.qdrantGRPCServer.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })

	// Bolt as cmd/nornicdb connects it to the HTTP server's access control.
	config := bolt.DefaultConfig()
	adapter := bolt.NewAuthenticatorAdapter(users)
	adapter.SetGetEffectivePermissions(server.GetEffectivePermissions)
	config.SetRequestAuthenticator(adapter)
	config.RequireAuth = true
	config.DatabaseExecutorOptions = server.DatabaseScopedExecutorOptions
	boltServer := bolt.NewWithDatabaseManager(config, nil, server.GetDatabaseManager())
	boltServer.SetDatabaseAccessModeResolver(server.GetDatabaseAccessModeForRoles)
	boltServer.SetResolvedAccessResolver(server.GetResolvedAccessForRoles)
	boltServer.SetDatabaseCreatedHandler(server.DatabaseCreated)
	if server.fineGrainedRuntime != nil {
		boltServer.SetFineGrainedAdmission(server.FineGrainedAdmission())
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- boltServer.Serve(listener) }()
	t.Cleanup(func() { _ = boltServer.Close(); <-done })
	return &databaseRoutes{server: server, users: users, bolt: "bolt://" + listener.Addr().String(), grpc: connection}
}

// create makes a database, which is also a Qdrant collection, with one node.
func (r *databaseRoutes) create(t *testing.T, database string) {
	t.Helper()
	require.NoError(t, r.server.qdrantGRPCServer.CollectionStore().Create(t.Context(), database, 4, qpb.Distance_Cosine))
	engine, err := r.server.dbManager.GetStorage(database)
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: "doc", Labels: []string{"Doc"}, Properties: map[string]any{"content": "content of " + database}})
	require.NoError(t, err)
}

func (r *databaseRoutes) boltRows(t *testing.T, token, database, query string) ([]*neo4j.Record, error) {
	t.Helper()
	driver, err := neo4j.NewDriverWithContext(r.bolt, neo4j.BearerAuth(token))
	require.NoError(t, err)
	defer driver.Close(context.Background())
	session := driver.NewSession(t.Context(), neo4j.SessionConfig{DatabaseName: database})
	defer session.Close(context.Background())
	result, err := session.Run(t.Context(), query, nil)
	if err != nil {
		return nil, err
	}
	return result.Collect(t.Context())
}
