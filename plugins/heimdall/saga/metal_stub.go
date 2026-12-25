//go:build !darwin || !cgo

package saga

import "errors"

func openMetal() (projector, error) {
	return nil, errors.New("SAGA Metal needs macOS with cgo enabled")
}
