package replication

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type metricsByteStorage struct{ *MockStorage }

func (s *metricsByteStorage) TotalWALPayloadBytes() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var total uint64
	for _, entry := range s.walEntries {
		if entry != nil && entry.Command != nil {
			total += uint64(len(entry.Command.Data))
		}
	}
	return total
}

func TestHAWALPayloadLagTracksPartialAcknowledgementAndReopen(t *testing.T) {
	engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	dir := filepath.Join(t.TempDir(), "wal")
	adapter, err := NewStorageAdapterWithWAL(engine, dir)
	require.NoError(t, err)
	adapter.walMu.Lock()
	for _, payload := range []string{"one", "twooo", "seventh"} {
		_, err = adapter.appendProjectionLocked(replicationWALRecord{
			Timestamp: time.Now().UnixNano(),
			Command:   &Command{Type: CmdUnknown, Data: []byte(payload)},
		}, projectionIdentity{})
		if err != nil {
			break
		}
	}
	adapter.walMu.Unlock()
	require.NoError(t, err)
	require.NoError(t, adapter.FlushWAL())
	require.Equal(t, uint64(15), adapter.TotalWALPayloadBytes())

	streamer := NewWALStreamer(adapter, 2)
	lag, known := streamer.LagBytes()
	require.True(t, known)
	require.Equal(t, int64(15), lag)
	entries, err := streamer.GetPendingEntries(2)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	streamer.AcknowledgeBatch(entries, entries[0].Position)
	lag, known = streamer.LagBytes()
	require.True(t, known)
	require.Equal(t, int64(12), lag)
	streamer.AcknowledgeBatch(entries, entries[0].Position) // duplicate ack
	streamer.AcknowledgeBatch(entries, entries[1].Position)
	lag, known = streamer.LagBytes()
	require.True(t, known)
	require.Equal(t, int64(7), lag)
	require.NoError(t, adapter.Close())

	reopened, err := NewStorageAdapterWithWAL(engine, dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	require.Equal(t, uint64(15), reopened.TotalWALPayloadBytes())
	lag, known = NewWALStreamer(reopened, 2).LagBytes()
	require.True(t, known)
	require.Equal(t, int64(15), lag) // new streamer has no persisted peer ack
}

func TestHAPrimaryHeartbeatPublishesPeerLagAndContact(t *testing.T) {
	const peer = "127.0.0.1:4700"
	store := &metricsByteStorage{NewMockStorage()}
	store.walPosition = 10
	for i := uint64(1); i <= 10; i++ {
		store.walEntries = append(store.walEntries, &WALEntry{
			Position: i, Command: &Command{Data: []byte("data")},
		})
	}
	config := DefaultConfig()
	config.Mode = ModeHAStandby
	config.NodeID = "primary-metrics"
	config.HAStandby.Role = "primary"
	config.HAStandby.PeerAddr = peer
	primary, err := NewHAStandbyReplicator(config, store)
	require.NoError(t, err)
	primary.walStreamer.AcknowledgeBatch(store.walEntries[:5], 5)
	conn := &MockPeerConn{connected: true, simulatedWALPos: 5, simulatedLag: 5}
	primary.standbyConn = conn
	registry := prometheus.NewRegistry()
	bag := observability.NewReplicationMetrics(registry, "ha_standby", false)
	primary.SetReplicatorMetrics(bag, nil)

	before := time.Now()
	primary.sendHeartbeat(t.Context())
	require.Equal(t, float64(5), testutil.ToFloat64(bag.LagEntries.WithLabelValues(peer)))
	require.Equal(t, float64(20), testutil.ToFloat64(bag.LagBytes.WithLabelValues(peer)))
	contact := testutil.ToFloat64(bag.LastContactSeconds.WithLabelValues(peer))
	require.GreaterOrEqual(t, contact, float64(before.Unix()))
	count, err := testutil.GatherAndCount(registry, "nornicdb_replication_rtt_seconds")
	require.NoError(t, err)
	require.Equal(t, 1, count)

	// The timestamp must remain at the last successful contact while local
	// writes increase lag. The alert's time() subtraction can then age it.
	conn.mu.Lock()
	conn.heartbeatErr = errors.New("standby unavailable")
	conn.mu.Unlock()
	store.mu.Lock()
	for i := uint64(11); i <= 13; i++ {
		store.walEntries = append(store.walEntries, &WALEntry{
			Position: i, Command: &Command{Data: []byte("data")},
		})
	}
	store.walPosition = 13
	store.mu.Unlock()
	primary.sendHeartbeat(t.Context())
	require.Equal(t, float64(8), testutil.ToFloat64(bag.LagEntries.WithLabelValues(peer)))
	require.Equal(t, float64(32), testutil.ToFloat64(bag.LagBytes.WithLabelValues(peer)))
	require.Equal(t, contact, testutil.ToFloat64(bag.LastContactSeconds.WithLabelValues(peer)))
	conn.mu.Lock()
	conn.connected = false
	conn.mu.Unlock()
	store.mu.Lock()
	store.walEntries = append(store.walEntries, &WALEntry{
		Position: 14, Command: &Command{Data: []byte("data")},
	})
	store.walPosition = 14
	store.mu.Unlock()
	primary.sendHeartbeat(t.Context())
	require.Equal(t, float64(9), testutil.ToFloat64(bag.LagEntries.WithLabelValues(peer)))
	require.Equal(t, float64(36), testutil.ToFloat64(bag.LagBytes.WithLabelValues(peer)))
	require.Equal(t, contact, testutil.ToFloat64(bag.LastContactSeconds.WithLabelValues(peer)))

	primary.walStreamer.AcknowledgeBatch(store.walEntries[5:], 14)
	conn.mu.Lock()
	conn.connected = true
	conn.heartbeatErr = nil
	conn.simulatedWALPos = 14
	conn.mu.Unlock()
	primary.sendHeartbeat(t.Context())
	require.Equal(t, float64(0), testutil.ToFloat64(bag.LagEntries.WithLabelValues(peer)))
	require.Equal(t, float64(0), testutil.ToFloat64(bag.LagBytes.WithLabelValues(peer)))
	require.GreaterOrEqual(t, testutil.ToFloat64(bag.LastContactSeconds.WithLabelValues(peer)), contact)
}

func TestHAPrimaryNeverConnectedPublishesMissingContact(t *testing.T) {
	const peer = "127.0.0.1:4702"
	store := &metricsByteStorage{NewMockStorage()}
	store.walPosition = 1
	store.walEntries = []*WALEntry{{Position: 1, Command: &Command{Data: []byte("data")}}}
	config := DefaultConfig()
	config.Mode = ModeHAStandby
	config.NodeID = "primary-never-connected"
	config.HAStandby.Role = "primary"
	config.HAStandby.PeerAddr = peer
	primary, err := NewHAStandbyReplicator(config, store)
	require.NoError(t, err)
	registry := prometheus.NewRegistry()
	bag := observability.NewReplicationMetrics(registry, "ha_standby", false)
	primary.SetReplicatorMetrics(bag, nil)

	primary.sendHeartbeat(t.Context())
	count, err := testutil.GatherAndCount(registry, "nornicdb_replication_last_contact_seconds")
	require.NoError(t, err)
	require.Equal(t, 1, count, "a disconnected peer must create a visible contact series")
	require.Equal(t, float64(1), testutil.ToFloat64(bag.LagEntries.WithLabelValues(peer)))
	require.Equal(t, float64(4), testutil.ToFloat64(bag.LagBytes.WithLabelValues(peer)))
	require.Zero(t, testutil.ToFloat64(bag.LastContactSeconds.WithLabelValues(peer)),
		"time() minus zero must alert when a standby has never connected")
}

func TestHAStandbyHeartbeatPublishesStablePeerContact(t *testing.T) {
	const peer = "127.0.0.1:4701"
	store := NewMockStorage()
	store.walPosition = 5
	config := DefaultConfig()
	config.Mode = ModeHAStandby
	config.NodeID = "standby-metrics"
	config.HAStandby.Role = "standby"
	config.HAStandby.PeerAddr = peer
	standby, err := NewHAStandbyReplicator(config, store)
	require.NoError(t, err)
	registry := prometheus.NewRegistry()
	bag := observability.NewReplicationMetrics(registry, "ha_standby", false)
	standby.SetReplicatorMetrics(bag, nil)

	before := time.Now()
	resp, err := standby.HandleHeartbeat(&HeartbeatRequest{NodeID: "untrusted-label", WALPosition: 10})
	require.NoError(t, err)
	require.Equal(t, int64(5), resp.Lag)
	require.Equal(t, float64(5), testutil.ToFloat64(bag.LagEntries.WithLabelValues(peer)))
	require.GreaterOrEqual(t, testutil.ToFloat64(bag.LastContactSeconds.WithLabelValues(peer)), float64(before.Unix()))
	count, err := testutil.GatherAndCount(registry, "nornicdb_replication_lag_entries")
	require.NoError(t, err)
	require.Equal(t, 1, count, "remote supplied node ID must not create a second label")
}
