package testfixture

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"testing"
)

// lifetimeEntry captures the concrete constructor result. Cleanup observes
// whether that exact resource actually closed; names and closure syntax are
// never accepted as evidence of a completed lifetime.
type lifetimeEntry struct {
	resource    Closer
	closedError error
	site        string
}

// Track registers a fixture with its actual testing.T, B or F. Owner remains
// an interface so existing shared helpers can pass their testing owner through;
// a synthetic boundary cannot replace a real test boundary at runtime.
func Track[T Closer](owner Owner, resource T, closedError error) T {
	testingOwner := requireTestingOwner(owner, resource)
	testingOwner.Helper()
	return track(probeContext(testingOwner), testingOwner, resource, closedError, lifetimeSite())
}

// TrackResult preserves an error-returning constructor's original results.
// Its curried form keeps the constructor as the only argument and registers a
// non-nil resource even when a constructor returns an error with that resource.
func TrackResult[T Closer](owner Owner, closedError error) func(T, error) (T, error) {
	testingOwner := requireTestingOwner(owner, nil)
	testingOwner.Helper()
	site := lifetimeSite()
	return func(resource T, err error) (T, error) {
		return track(probeContext(testingOwner), testingOwner, resource, closedError, site), err
	}
}

// OwnResult registers and closes an error-returning fixture at its real test
// boundary. Constructor errors and concrete resources are returned unchanged.
func OwnResult[T Closer](owner Owner, closedError error) func(T, error) (T, error) {
	testingOwner := requireTestingOwner(owner, nil)
	testingOwner.Helper()
	site := lifetimeSite()
	return func(resource T, err error) (T, error) {
		return ownResult(testingOwner, resource, closedError, site), err
	}
}

// OwnResult3 also preserves the recovery metadata returned beside an engine.
func OwnResult3[T Closer, U any](owner Owner, closedError error) func(T, U, error) (T, U, error) {
	testingOwner := requireTestingOwner(owner, nil)
	testingOwner.Helper()
	site := lifetimeSite()
	return func(resource T, result U, err error) (T, U, error) {
		return ownResult(testingOwner, resource, closedError, site), result, err
	}
}

func ownResult[T Closer](owner testing.TB, resource T, closedError error, site string) T {
	resource = track(probeContext(owner), owner, resource, closedError, site)
	if hasLifetimeResource(resource) {
		Own(owner, resource)
	}
	return resource
}

// TrackProcess is reserved for the process leak detector's deliberate control.
// The repository constructor-entry lint lists that one entrance explicitly.
// Ordinary fixtures must use Track and their real testing owner.
func TrackProcess[T Closer](owner *Boundary, resource T, closedError error) T {
	if owner == nil {
		panic(disposalMessage("test fixture requires a non-nil process boundary", resource))
	}
	return track(context.Background(), owner, resource, closedError, lifetimeSite())
}

// probeContext keeps the test's values for the post-test closed-state probe,
// which runs in Cleanup after the test context is already canceled.
func probeContext(owner testing.TB) context.Context {
	return context.WithoutCancel(owner.Context())
}

func lifetimeSite() string {
	_, file, line, _ := runtime.Caller(2)
	return fmt.Sprintf("%s:%d", file, line)
}

func requireTestingOwner(owner Owner, resource Closer) testing.TB {
	switch concrete := owner.(type) {
	case *testing.T:
		if concrete != nil {
			return concrete
		}
	case *testing.B:
		if concrete != nil {
			return concrete
		}
	case *testing.F:
		if concrete != nil {
			return concrete
		}
	}
	panic(disposalMessage("test fixture requires its actual testing.T, testing.B or testing.F owner", resource))
}

func hasLifetimeResource(resource Closer) bool {
	value := reflect.ValueOf(resource)
	return value.IsValid() && !(value.Kind() == reflect.Pointer && value.IsNil())
}

func disposalMessage(message string, resource Closer) string {
	if hasLifetimeResource(resource) {
		if err := resource.Close(); err != nil {
			message += fmt.Sprintf("; disposal failed: %v", err)
		}
	}
	return message
}

func track[T Closer](probe context.Context, owner Owner, resource T, closedError error, site string) T {
	if !hasLifetimeResource(resource) {
		return resource
	}
	entry := lifetimeEntry{resource: resource, closedError: closedError, site: site}
	owner.Cleanup(func() { entry.audit(probe, owner) })
	return resource
}

func (entry lifetimeEntry) isClosed(probe context.Context) (bool, bool) {
	if resource, ok := entry.resource.(interface{ IsClosed() bool }); ok {
		return resource.IsClosed(), true
	}
	if resource, ok := entry.resource.(interface {
		NodeCount(context.Context) (int64, error)
	}); ok && entry.closedError != nil {
		_, err := resource.NodeCount(probe)
		return errors.Is(err, entry.closedError), true
	}
	return false, false
}

func (entry lifetimeEntry) audit(probe context.Context, owner Owner) {
	owner.Helper()
	closed, supported := entry.isClosed(probe)
	if closed {
		return
	}
	message := "test fixture still open at cleanup: constructed at " + entry.site
	if !supported {
		message = "test fixture has no closed-state probe: constructed at " + entry.site
	}
	message = disposalMessage(message, entry.resource)
	if checked, ok := owner.(interface{ Errorf(string, ...any) }); ok {
		checked.Errorf("%s", message)
		return
	}
	panic(message)
}
