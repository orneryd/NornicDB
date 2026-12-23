package lifecycle

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// stubLifecycleStorageEngine is the minimum LifecycleStorageEngine
// implementation to construct an MVCCLifecycleManager. The lifecycle
// loop will call it but for the methods exercised in these unit
// tests (Pause/Resume/Status/etc.) the implementation does not need
// to do anything beyond returning safe defaults.
type stubLifecycleStorageEngine struct {
	freeSpaceErr error
	freeBytes    int64
}

func (s *stubLifecycleStorageEngine) IterateMVCCHeads(ctx context.Context, yield func(logicalKey []byte, head storage.MVCCHead) error) error {
	return nil
}
func (s *stubLifecycleStorageEngine) IterateMVCCVersions(ctx context.Context, logicalKey []byte, yield func(version storage.MVCCVersion, tombstoned bool, sizeBytes int64) error) error {
	return nil
}
func (s *stubLifecycleStorageEngine) DeleteMVCCVersion(ctx context.Context, logicalKey []byte, version storage.MVCCVersion) error {
	return nil
}
func (s *stubLifecycleStorageEngine) WriteMVCCHead(ctx context.Context, logicalKey []byte, head storage.MVCCHead) error {
	return nil
}
func (s *stubLifecycleStorageEngine) ReadMVCCHead(ctx context.Context, logicalKey []byte) (storage.MVCCHead, error) {
	return storage.MVCCHead{}, nil
}
func (s *stubLifecycleStorageEngine) DataDirFreeSpace() (int64, error) {
	return s.freeBytes, s.freeSpaceErr
}

func newTestLifecycleManager(t *testing.T) *MVCCLifecycleManager {
	t.Helper()
	cfg := LifecycleConfig{
		Enabled:       true,
		CycleInterval: time.Hour, // long enough to never tick during tests
	}
	mgr := NewMVCCLifecycleManager(cfg, &stubLifecycleStorageEngine{freeBytes: 1 << 30})
	t.Cleanup(func() { mgr.StopLifecycle() })
	return mgr
}

func TestMVCCLifecycleManager_PauseResume(t *testing.T) {
	mgr := newTestLifecycleManager(t)

	// Initially not paused.
	require.False(t, mgr.isPaused())

	mgr.PauseLifecycle()
	require.True(t, mgr.isPaused())

	mgr.ResumeLifecycle()
	require.False(t, mgr.isPaused())
}

func TestMVCCLifecycleManager_IsLifecycleEnabled(t *testing.T) {
	mgr := newTestLifecycleManager(t)
	require.True(t, mgr.IsLifecycleEnabled())

	disabled := NewMVCCLifecycleManager(LifecycleConfig{Enabled: false}, &stubLifecycleStorageEngine{})
	t.Cleanup(func() { disabled.StopLifecycle() })
	require.False(t, disabled.IsLifecycleEnabled())
}

func TestMVCCLifecycleManager_ReaderRegistry_DelegateRegister(t *testing.T) {
	mgr := newTestLifecycleManager(t)

	registry := mgr.ReaderRegistry()
	require.NotNil(t, registry)
	require.Equal(t, int64(0), registry.ActiveCount())

	dereg := mgr.RegisterSnapshotReader(storage.SnapshotReaderInfo{ReaderID: "r1"})
	require.NotNil(t, dereg)
	require.Equal(t, int64(1), registry.ActiveCount())
	dereg()
	require.Equal(t, int64(0), registry.ActiveCount())
}

func TestMVCCLifecycleManager_LifecycleStatus(t *testing.T) {
	mgr := newTestLifecycleManager(t)
	mgr.PauseLifecycle()

	status := mgr.LifecycleStatus()
	require.True(t, status["enabled"].(bool))
	require.True(t, status["paused"].(bool))
	require.NotNil(t, status["pressure_band"])
	require.NotNil(t, status["cycle_interval"])
}

func TestMVCCLifecycleManager_TopLifecycleDebtKeys_EmptyByDefault(t *testing.T) {
	mgr := newTestLifecycleManager(t)
	got := mgr.TopLifecycleDebtKeys(10)
	require.Empty(t, got, "no plan run yet ⇒ no debt keys")
}

func TestMVCCLifecycleManager_TriggerPruneNow_Disabled(t *testing.T) {
	disabled := NewMVCCLifecycleManager(LifecycleConfig{Enabled: false}, &stubLifecycleStorageEngine{})
	t.Cleanup(func() { disabled.StopLifecycle() })

	err := disabled.TriggerPruneNow(context.Background())
	require.NoError(t, err, "prune-now is a no-op when lifecycle is disabled")
}

func TestMVCCLifecycleManager_AcquireSnapshotReader_Allowed(t *testing.T) {
	mgr := newTestLifecycleManager(t)
	dereg, err := mgr.AcquireSnapshotReader(storage.SnapshotReaderInfo{
		ReaderID:  "ok-reader",
		StartTime: time.Now(),
	})
	require.NoError(t, err)
	require.NotNil(t, dereg)
	dereg()
}

func TestMVCCLifecycleManager_EvaluateSnapshotReader_BoundaryCases(t *testing.T) {
	mgr := newTestLifecycleManager(t)
	graceful, hard := mgr.EvaluateSnapshotReader(storage.SnapshotReaderInfo{
		ReaderID:  "fresh",
		StartTime: time.Now(),
	})
	require.False(t, graceful, "fresh reader is not yet over the limit")
	require.False(t, hard)
}

func TestMVCCLifecycleManager_SetLifecycleSchedule_Validation(t *testing.T) {
	mgr := newTestLifecycleManager(t)
	require.NoError(t, mgr.SetLifecycleSchedule(0)) // 0 → disable automatic
	require.NoError(t, mgr.SetLifecycleSchedule(5*time.Minute))

	// Negative is rejected.
	require.Error(t, mgr.SetLifecycleSchedule(-time.Second))
}

func TestPressureTracksDataDirFreeSpace(t *testing.T) {
	const gib = 1 << 30
	cfg := DefaultLifecycleConfig()
	cfg.PressureEnterWindow, cfg.PressureExitWindow = 0, 0
	disk := &stubLifecycleStorageEngine{freeBytes: 100 * gib}
	m := NewMVCCLifecycleManager(cfg, disk)
	check := func(pinned int64, want storage.PressureBand) {
		t.Helper()
		m.metrics.BytesPinnedByOldestReader.Store(pinned)
		require.Equal(t, want, m.pressure.Update())
		require.Equal(t, want, m.Status()["pressure_band"])
	}
	check(6*gib, storage.PressureNormal)
	check(15*gib-1, storage.PressureNormal)
	check(15*gib, storage.PressureHigh)
	check(25*gib, storage.PressureHigh)
	check(35*gib, storage.PressureCritical)
	check(28*gib+1, storage.PressureCritical)
	check(28*gib, storage.PressureHigh)
	check(12*gib+1, storage.PressureHigh)
	check(12*gib, storage.PressureNormal)
	disk.freeSpaceErr = context.Canceled
	check(6*gib, storage.PressureHigh)
	check(25*gib, storage.PressureCritical)
	disk.freeSpaceErr = nil
	check(6*gib, storage.PressureNormal)
	disk.freeBytes = 100*gib + 1
	check(15*gib, storage.PressureNormal)
	check(15*gib+1, storage.PressureHigh)
}

func TestPressureResetsInterruptedExit(t *testing.T) {
	p := NewPressureController(PressureConfig{HighEnterBytes: 10, HighExitBytes: 8, CriticalEnterBytes: 20, CriticalExitBytes: 16, PressureExitWindow: time.Hour}, nil, nil)
	for _, band := range []storage.PressureBand{storage.PressureHigh, storage.PressureCritical} {
		p.currentBand = band
		p.pinnedBytes = func() int64 { return 18 }
		p.highExitStart = time.Now().Add(-2 * time.Hour)
		p.criticalExitStart = p.highExitStart
		require.Equal(t, band, p.Update())
		p.pinnedBytes = nil
		require.Equal(t, band, p.Update())
	}
}

func TestPressureScaledDebounce(t *testing.T) {
	cfg := DefaultLifecycleConfig()
	m := NewMVCCLifecycleManager(cfg, &stubLifecycleStorageEngine{freeBytes: 100 << 30})
	p := m.pressure
	m.metrics.UpdatePinnedBytes(35 << 30)
	require.Equal(t, storage.PressureNormal, p.Update())
	p.criticalEnterStart = time.Now().Add(-cfg.PressureEnterWindow)
	require.Equal(t, storage.PressureCritical, p.Update())
	m.metrics.UpdatePinnedBytes(28 << 30)
	require.Equal(t, storage.PressureCritical, p.Update())
	p.criticalExitStart = time.Now().Add(-cfg.PressureExitWindow)
	require.Equal(t, storage.PressureHigh, p.Update())
	m.metrics.UpdatePinnedBytes(12 << 30)
	require.Equal(t, storage.PressureHigh, p.Update())
	p.highExitStart = time.Now().Add(-cfg.PressureExitWindow)
	require.Equal(t, storage.PressureNormal, p.Update())
}
