package testfixture

import (
	"errors"
	"strings"
	"testing"
)

type failingDiagnosticWriter struct {
	err   error
	calls int
}

func (w *failingDiagnosticWriter) Write(p []byte) (int, error) { w.calls++; return 0, w.err }

func TestStoreBoundaryCheckReportsLeakDiagnosticWriteError(t *testing.T) {
	b := BeginStoreBoundary()
	w := &failingDiagnosticWriter{err: errors.New("diagnostic writer failed")}
	if got := b.Check(7, w, "clean"); got != 7 || w.calls != 0 {
		t.Fatalf("clean check returned %d, writes %d", got, w.calls)
	}
	b.start--
	var caught any
	func() { defer func() { caught = recover() }(); b.Check(0, w, "broken-output") }()
	err, ok := caught.(error)
	if !ok || !errors.Is(err, w.err) || !strings.Contains(err.Error(), "broken-output") || !strings.Contains(err.Error(), "1 Badger store") || w.calls != 1 {
		t.Fatalf("panic=%v writes=%d", caught, w.calls)
	}
}
