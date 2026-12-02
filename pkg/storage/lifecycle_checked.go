package storage

import "context"

// MVCCLifecycleEngineWithError is the composite lifecycle contract. A
// participant that cannot be opened must not look like a successful status or
// control operation. Ordinary engines retain the original optional interface.
type MVCCLifecycleEngineWithError interface {
	RegisterSnapshotReader(SnapshotReaderInfo) (func(), error)
	LifecycleStatus() (map[string]interface{}, error)
	TriggerPruneNow(context.Context) error
	PauseLifecycle() error
	ResumeLifecycle() error
}

// ReadLifecycleStatus preserves errors through wrappers while retaining the
// ordinary disabled status for engines without lifecycle support.
func ReadLifecycleStatus(engine Engine) (map[string]interface{}, error) {
	if checked, ok := engine.(interface {
		ReadLifecycleStatus() (map[string]interface{}, error)
	}); ok {
		return checked.ReadLifecycleStatus()
	}
	if checked, ok := engine.(MVCCLifecycleEngineWithError); ok {
		return checked.LifecycleStatus()
	}
	if legacy, ok := engine.(MVCCLifecycleEngine); ok {
		return legacy.LifecycleStatus(), nil
	}
	return map[string]interface{}{"enabled": false}, nil
}

// RegisterSnapshotReaderChecked preserves participant errors through wrapper
// layers and returns a no-op release when lifecycle is unsupported.
func RegisterSnapshotReaderChecked(engine Engine, info SnapshotReaderInfo) (func(), error) {
	if checked, ok := engine.(interface {
		RegisterSnapshotReaderChecked(SnapshotReaderInfo) (func(), error)
	}); ok {
		return checked.RegisterSnapshotReaderChecked(info)
	}
	if checked, ok := engine.(MVCCLifecycleEngineWithError); ok {
		return checked.RegisterSnapshotReader(info)
	}
	if legacy, ok := engine.(MVCCLifecycleEngine); ok {
		return legacy.RegisterSnapshotReader(info), nil
	}
	return func() {}, nil
}

// PauseLifecycleChecked reports an unavailable composite participant rather
// than acknowledging only the constituents that happened to open.
func PauseLifecycleChecked(engine Engine) error {
	if checked, ok := engine.(interface{ PauseLifecycleChecked() error }); ok {
		return checked.PauseLifecycleChecked()
	}
	if checked, ok := engine.(MVCCLifecycleEngineWithError); ok {
		return checked.PauseLifecycle()
	}
	if legacy, ok := engine.(MVCCLifecycleEngine); ok {
		legacy.PauseLifecycle()
	}
	return nil
}

// ResumeLifecycleChecked reports an unavailable composite participant rather
// than acknowledging only the constituents that happened to open.
func ResumeLifecycleChecked(engine Engine) error {
	if checked, ok := engine.(interface{ ResumeLifecycleChecked() error }); ok {
		return checked.ResumeLifecycleChecked()
	}
	if checked, ok := engine.(MVCCLifecycleEngineWithError); ok {
		return checked.ResumeLifecycle()
	}
	if legacy, ok := engine.(MVCCLifecycleEngine); ok {
		legacy.ResumeLifecycle()
	}
	return nil
}
