//go:build !linux && !darwin

package arithmetic

import "errors"

func Open(string) (*Engine, error) {
	return nil, errors.New("Lean arithmetic is unavailable on this platform")
}
