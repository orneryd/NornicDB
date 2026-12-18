package lifecycle

import (
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// PressureConfig contains thresholds and debounce windows.
type PressureConfig struct {
	HighEnterBytes      int64
	HighExitBytes       int64
	CriticalEnterBytes  int64
	CriticalExitBytes   int64
	PressureEnterWindow time.Duration
	PressureExitWindow  time.Duration
}

// PressureController manages lifecycle pressure bands with hysteresis.
type PressureController struct {
	mu                 sync.Mutex
	currentBand        storage.PressureBand
	config             PressureConfig
	highEnterStart     time.Time
	highExitStart      time.Time
	criticalEnterStart time.Time
	criticalExitStart  time.Time
	pinnedBytes        func() int64
	freeSpace          func() int64
}

// NewPressureController creates a pressure controller.
func NewPressureController(config PressureConfig, pinnedBytes func() int64, freeSpace func() int64) *PressureController {
	// An operator-specified threshold set remains absolute, including disabled
	// bands. Scaling only part of a set could invert the high and critical bands.
	defaults := DefaultLifecycleConfig()
	if config.HighEnterBytes != defaults.HighEnterBytes || config.HighExitBytes != defaults.HighExitBytes ||
		config.CriticalEnterBytes != defaults.CriticalEnterBytes || config.CriticalExitBytes != defaults.CriticalExitBytes {
		freeSpace = nil
	}
	return &PressureController{currentBand: storage.PressureNormal, config: config, pinnedBytes: pinnedBytes, freeSpace: freeSpace}
}

// pressureThresholds applies the free-space share to the default band.
// Compare whole bytes inclusively: round entry up and exit down. Split
// before multiplying so even a MaxInt64 filesystem size fits.
func pressureThresholds(free, percent, enter, exit int64) (int64, int64) {
	if free <= 0 {
		return enter, exit
	}
	scaled := free/100*percent + (free%100*percent+99)/100
	if scaled <= enter {
		return enter, exit
	}
	return scaled, scaled/5*4 + scaled%5*4/5
}

// Update recalculates the current band using hysteresis.
func (p *PressureController) Update() storage.PressureBand {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	pinned := int64(0)
	if p.pinnedBytes != nil {
		pinned = p.pinnedBytes()
	}
	var free int64
	if p.freeSpace != nil {
		free = p.freeSpace()
	}
	highEnter, highExit := pressureThresholds(free, 15, p.config.HighEnterBytes, p.config.HighExitBytes)
	criticalEnter, criticalExit := pressureThresholds(free, 35, p.config.CriticalEnterBytes, p.config.CriticalExitBytes)
	critical := criticalEnter > 0 && pinned >= criticalEnter
	high := highEnter > 0 && pinned >= highEnter
	switch p.currentBand {
	case storage.PressureNormal:
		if critical {
			if p.criticalEnterStart.IsZero() {
				p.criticalEnterStart = now
			}
			if now.Sub(p.criticalEnterStart) >= p.config.PressureEnterWindow {
				p.currentBand = storage.PressureCritical
			}
		} else if high {
			if p.highEnterStart.IsZero() {
				p.highEnterStart = now
			}
			if now.Sub(p.highEnterStart) >= p.config.PressureEnterWindow {
				p.currentBand = storage.PressureHigh
			}
		}
	case storage.PressureHigh:
		if critical {
			if p.criticalEnterStart.IsZero() {
				p.criticalEnterStart = now
			}
			if now.Sub(p.criticalEnterStart) >= p.config.PressureEnterWindow {
				p.currentBand = storage.PressureCritical
			}
		} else if pinned <= highExit {
			if p.highExitStart.IsZero() {
				p.highExitStart = now
			}
			if now.Sub(p.highExitStart) >= p.config.PressureExitWindow {
				p.currentBand = storage.PressureNormal
			}
		}
	case storage.PressureCritical:
		if pinned <= criticalExit {
			if p.criticalExitStart.IsZero() {
				p.criticalExitStart = now
			}
			if now.Sub(p.criticalExitStart) >= p.config.PressureExitWindow {
				if pinned > highExit {
					p.currentBand = storage.PressureHigh
				} else {
					p.currentBand = storage.PressureNormal
				}
			}
		}
	}
	if p.currentBand != storage.PressureHigh || pinned > highExit || critical {
		p.highExitStart = time.Time{}
	}
	if p.currentBand != storage.PressureCritical || pinned > criticalExit {
		p.criticalExitStart = time.Time{}
	}
	if !critical {
		p.criticalEnterStart = time.Time{}
	}
	if !high {
		p.highEnterStart = time.Time{}
	}
	return p.currentBand
}

// CurrentBand returns the current pressure band.
func (p *PressureController) CurrentBand() storage.PressureBand {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.currentBand
}

// ShouldRejectLongSnapshot decides whether a snapshot should be rejected under pressure.
func (p *PressureController) ShouldRejectLongSnapshot(snapshotAge time.Duration, maxLifetime time.Duration) bool {
	switch p.CurrentBand() {
	case storage.PressureHigh:
		return maxLifetime > 0 && snapshotAge > maxLifetime
	case storage.PressureCritical:
		return maxLifetime > 0 && snapshotAge > maxLifetime/2
	default:
		return false
	}
}

// ShouldExpireReader decides whether a reader should be expired.
func (p *PressureController) ShouldExpireReader(reader storage.SnapshotReaderInfo, maxLifetime time.Duration) (graceful bool, hard bool) {
	age := time.Since(reader.StartTime)
	switch p.CurrentBand() {
	case storage.PressureHigh:
		return maxLifetime > 0 && age > maxLifetime, false
	case storage.PressureCritical:
		return maxLifetime > 0 && age > maxLifetime/2, maxLifetime > 0 && age > maxLifetime
	default:
		return false, false
	}
}
