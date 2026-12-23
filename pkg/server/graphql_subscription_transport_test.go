package server

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestInstrumentedGraphQLSubscription(t *testing.T) {
	for _, limit := range []int64{0, 8 << 30} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			s, a := setupTestServerWithDatabaseConfig(t, func(cfg *nornicdb.Config) { cfg.Memory.ApplicationSoftMax = limit }, nil)
			s.config.Address = "127.0.0.1"
			if limit > 0 {
				// Supply a deterministic sample also on hosts without Linux cgroups.
				s.memoryPolicy = memory.NewPolicy(limit, 0, time.Minute, func() (memory.Sample, error) { return memory.Sample{Used: 1}, nil }, time.Now)
				require.NoError(t, s.memoryPolicy.Refresh())
			}
			s.SetHTTPMetrics(observability.NewHTTPMetrics(prometheus.NewRegistry(), false))
			startTestHTTPServer(t, s)
			d := websocket.Dialer{Subprotocols: []string{"graphql-transport-ws"}, HandshakeTimeout: 5 * time.Second}
			conn, resp, err := d.DialContext(t.Context(), "ws://"+s.Addr()+"/graphql", http.Header{"Authorization": {"Bearer " + getAuthToken(t, a, "admin")}})
			if resp != nil {
				defer resp.Body.Close()
				require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
			}
			require.NoError(t, err)
			defer conn.Close()
			require.Equal(t, "graphql-transport-ws", conn.Subprotocol())
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
			require.NoError(t, conn.WriteJSON(map[string]string{"type": "connection_init"}))
			var ack struct{ Type string }
			require.NoError(t, conn.ReadJSON(&ack))
			require.Equal(t, "connection_ack", ack.Type)
			require.NoError(t, conn.WriteJSON(map[string]any{"type": "subscribe", "id": "one", "payload": map[string]string{"query": "subscription { nodeCreated(labels:[\"LiveDoc\"]) { id } }"}}))
			// The protocol has no subscription-ready acknowledgement. Publish until
			// the first event, then require a second distinct event on this operation.
			type event struct {
				Type, ID string
				Payload  struct {
					Data struct{ NodeCreated struct{ ID string } }
				}
			}
			events := make(chan event, 2)
			readError := make(chan error, 1)
			go func() {
				for range 2 {
					var e event
					if err := conn.ReadJSON(&e); err != nil {
						readError <- err
						return
					}
					events <- e
				}
			}()
			ticker := time.NewTicker(40 * time.Millisecond)
			defer ticker.Stop()
			seen := map[string]bool{}
			for len(seen) < 2 {
				select {
				case err := <-readError:
					require.NoError(t, err)
				case e := <-events:
					require.Equal(t, "next", e.Type)
					require.Equal(t, "one", e.ID)
					id := e.Payload.Data.NodeCreated.ID
					require.NotEmpty(t, id)
					require.False(t, seen[id])
					seen[id] = true
				case <-ticker.C:
					_, err := s.db.ExecuteCypher(t.Context(), "CREATE (:LiveDoc)", nil)
					require.NoError(t, err)
				}
			}
			require.NoError(t, conn.WriteJSON(map[string]string{"type": "complete", "id": "one"}))
		})
	}
}
