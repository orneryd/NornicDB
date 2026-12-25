//go:build !linux && !darwin && !windows

package audit

func renameNew(string, string) error { return errNoAtomicMove }
