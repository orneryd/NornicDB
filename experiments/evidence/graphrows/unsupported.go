//go:build graphmetal && (!darwin || !cgo)

package graphrows

import "errors"

func init() {
	openAccelerator = func(*model) (accelerator, error) {
		return nil, errors.New("graphmetal requires macOS with cgo and a Metal device")
	}
}
