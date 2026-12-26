//go:build linux || darwin

package arithmetic

import (
	"fmt"

	"github.com/ebitengine/purego"
)

// Open loads a trusted operator-configured Lean shared library in-process.
func Open(path string) (*Engine, error) {
	library, err := purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_LOCAL)
	if err != nil {
		return nil, fmt.Errorf("load Lean arithmetic: %w", err)
	}
	symbol, err := purego.Dlsym(library, "saga_arithmetic_v1")
	if err != nil {
		_ = purego.Dlclose(library)
		return nil, fmt.Errorf("load Lean arithmetic entry point: %w", err)
	}
	engine := new(Engine)
	purego.RegisterFunc(&engine.evaluate, symbol)
	answer, _, err := engine.Answer("1 + 1")
	if err != nil {
		return nil, fmt.Errorf("Lean arithmetic startup calculation: %w", err)
	}
	if answer != "2" {
		return nil, fmt.Errorf("Lean arithmetic startup calculation returned %q, want 2", answer)
	}
	// The initialized Lean runtime remains loaded for the host's lifetime.
	return engine, nil
}
