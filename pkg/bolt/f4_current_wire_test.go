package bolt

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Real TCP sessions select the production database-scoped transaction adapter.
// No injected transactional test executor or retrying driver API participates.
func TestF4CurrentBoltWire(t *testing.T) {
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=t.taken+1"
	for _, tc := range []struct {
		name, seed, peer, action string
		fresh                    int64
		harmless, direct         bool
	}{
		{"range", "CREATE (:Counted {score:0})", "MATCH(n:Counted) SET n.score=5", "MATCH(n:Counted) WHERE n.score>2 WITH count(n) AS total MATCH(m:Doc{id:'m'}) SET m.copy=total", 1, false, false},
		{"filtered", "", "CREATE (:Counted {score:5})", "MATCH(n:Counted) WHERE n.score>10 WITH count(n) AS total MATCH(m:Doc{id:'m'}) SET m.copy=total", 0, true, false},
		{"prelock_count", "", "CREATE (:Counted {score:5})", "MATCH(n:Counted) WITH count(n) AS total " + held + " WITH total MATCH(m:Doc{id:'m'}) SET m.copy=total", 1, false, false},
		{"direct_noop_commit", "CREATE (:Counted {score:15})", "MATCH(n:Counted) SET n.score=16", "MATCH(n:Counted) WITH n.score AS score " + held + " WITH score MATCH(m:Doc{id:'m'}) SET m.copy=score-score", 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			t.Cleanup(cancel)
			users, _, fixture, _ := boltProductionFixture(t)
			_, err := users.CreateUser(ctx, "f4-admin", "password123", []auth.Role{auth.RoleAdmin})
			require.NoError(t, err)
			base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir()}))
			require.NoError(t, err)
			manager, err := multidb.NewDatabaseManager(ctx, base, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, manager.Close()) })
			config := *fixture.config
			config.Port, config.RequireAuth = 0, true
			server := NewWithDatabaseManager(&config, &mockExecutor{}, manager)
			server.SetResolvedAccessResolver(fixture.resolvedAccessResolver)
			server.SetDatabaseAccessModeResolver(func(roles []string) auth.DatabaseAccessMode {
				return auth.NewAllowlistDatabaseAccessMode(map[string][]string{
					string(auth.RoleAdmin): {manager.DefaultDatabaseName()},
				}, roles)
			})
			port := serveBoltIntegrationServer(t, server)
			open := func() net.Conn {
				conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", boltIntegrationAddr(port))
				require.NoError(t, err)
				t.Cleanup(func() { _ = conn.Close() })
				deadline, _ := ctx.Deadline()
				require.NoError(t, conn.SetDeadline(deadline))
				require.NoError(t, PerformHandshakeWithTesting(t, conn))
				require.NoError(t, SendHello(t, conn, map[string]string{"scheme": "basic", "principal": "f4-admin", "credentials": "password123"}))
				require.NoError(t, ReadSuccess(t, conn))
				return conn
			}
			begin := func(conn net.Conn) {
				require.NoError(t, SendBegin(t, conn, map[string]any{"db": manager.DefaultDatabaseName()}))
				require.NoError(t, ReadSuccess(t, conn))
			}
			run := func(conn net.Conn, query string) [][]any {
				rows, err := runBoltQueryRows(t, conn, query, nil)
				require.NoError(t, err, query)
				return rows
			}
			observer, writer, peer := open(), open(), open()
			// Setup is also an explicit production-selected wire transaction.
			begin(observer)
			run(observer, "CREATE CONSTRAINT doc_id FOR(n:Doc) REQUIRE n.id IS UNIQUE")
			nor213BoltCommit(t, observer)
			begin(observer)
			run(observer, "CREATE (:Doc{id:'n',x:0}),(:Doc{id:'m',copy:-1}),(:Doc{id:'key-b',taken:0})")
			if tc.seed != "" {
				run(observer, tc.seed)
			}
			nor213BoltCommit(t, observer)
			begin(writer)
			require.Equal(t, [][]any{{int64(0)}}, run(writer, "MATCH(n:Doc{id:'n'}) RETURN n.x"))
			begin(peer)
			run(peer, held)
			if !tc.direct {
				run(peer, tc.peer)
			}
			nor213BoltCommit(t, peer)
			begin(observer)
			freshQuery := "MATCH(n:Counted) RETURN count(n)"
			expectedFresh := int64(1)
			if tc.name == "range" {
				freshQuery = "MATCH(n:Counted) WHERE n.score>2 RETURN count(n)"
			}
			if tc.name == "filtered" {
				freshQuery = "MATCH(n:Counted) WHERE n.score>10 RETURN count(n)"
				expectedFresh = 0
			}
			if tc.direct {
				freshQuery = "MATCH(n:Counted) RETURN n.score"
				expectedFresh = 15
			}
			require.Equal(t, [][]any{{expectedFresh}}, run(observer, freshQuery))
			nor213BoltCommit(t, observer)
			if tc.name == "range" || tc.name == "filtered" {
				run(writer, held)
			}
			t.Logf("F4_WIRE_SCENARIO case=%s", tc.name)
			_, actionErr := runBoltQueryRows(t, writer, tc.action, nil)
			if tc.direct {
				require.NoError(t, actionErr, "establish successful action before changing its native source")
				begin(peer)
				run(peer, tc.peer) // No key-b acquisition: the writer owns it now.
				nor213BoltCommit(t, peer)
				begin(observer)
				require.Equal(t, [][]any{{int64(16)}}, run(observer, "MATCH(n:Counted) RETURN n.score"))
				nor213BoltCommit(t, observer)
			}
			// Send actual COMMIT even after failed RUN/PULL; do not reset/retry it.
			require.NoError(t, SendCommit(t, writer))
			commitType, commitData, err := ReadMessage(writer)
			require.NoError(t, err)
			commitCode := ""
			if commitType == MsgFailure {
				metadata, _, err := decodePackStreamMap(commitData, 0)
				require.NoError(t, err)
				commitCode, _ = metadata["code"].(string)
			}
			begin(observer)
			stored := run(observer, "MATCH(m:Doc{id:'m'}),(t:Doc{id:'key-b'}) RETURN m.copy,t.taken")
			nor213BoltCommit(t, observer)
			t.Logf("F4_WIRE_OUTCOME case=%s action=%v commitType=%x commitCode=%s durable=%v", tc.name, actionErr, commitType, commitCode, stored)
			if tc.direct {
				require.NoError(t, actionErr, "native direct/no-op source guard must remain COMMIT-timed")
				require.Equal(t, MsgFailure, commitType)
				require.Equal(t, nornicerrors.TransientOutdated, commitCode)
				require.Equal(t, [][]any{{int64(-1), int64(1)}}, stored)
				return
			}
			if tc.harmless {
				require.NoError(t, actionErr)
				require.Equal(t, MsgSuccess, commitType)
				require.Equal(t, [][]any{{int64(0), int64(2)}}, stored)
				return
			}
			if actionErr != nil {
				require.True(t, strings.HasPrefix(actionErr.Error(), nornicerrors.TransientOutdated+":"), "%v", actionErr)
				require.Equal(t, MsgIgnored, commitType, "failed Bolt state ignores COMMIT until RESET; never publish")
				require.Equal(t, [][]any{{int64(-1), int64(1)}}, stored)
			} else if commitType == MsgFailure {
				require.Equal(t, nornicerrors.TransientOutdated, commitCode)
				require.Equal(t, [][]any{{int64(-1), int64(1)}}, stored)
			} else {
				require.Equal(t, MsgSuccess, commitType)
				require.Equal(t, [][]any{{tc.fresh, int64(2)}}, stored, "a successful wire commit must not publish stale count")
			}
		})
	}
}
