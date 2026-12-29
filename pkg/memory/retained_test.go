// Author: #1683 implementation lane (Codex), 2026-11-01.
package memory

import (
	"math"
	"runtime/debug"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRetainedBudgetUsesCanonicalCapacity(t *testing.T) {
	policy := NewPolicy(1<<20, math.MaxInt64, time.Hour, func() (Sample, error) { return Sample{Used: 1}, nil }, time.Now)
	require.NoError(t, policy.Refresh())
	var released atomic.Bool
	cache := RegisterRetainedCache(policy, func(Budget) { released.Store(true) })
	defer cache.Close()
	_, allowed := cache.Admission(1, true)
	require.False(t, allowed, "refill must not wrap a large configured admission headroom")
	require.True(t, released.Load())
	_, err := policy.Reserve(1)
	require.ErrorIs(t, err, ErrLimitExceeded)
}

func TestRetainedCopiesReleasedBeforeAdmission(t *testing.T) {
	for _, entry := range []string{"reserve", "wire_growth", "wire_limit"} {
		t.Run(entry, func(t *testing.T) {
			var used atomic.Int64
			used.Store(64 << 10)
			policy := NewPolicy(1<<20, 64<<10, time.Hour, func() (Sample, error) { return Sample{Used: used.Load()}, nil }, time.Now)
			require.NoError(t, policy.Refresh())
			var released atomic.Bool
			cache := RegisterRetainedCache(policy, func(budget Budget) {
				// This observation must be possible without a recursive admission
				// mutex: cache retirement is outside the policy's reservation lock.
				_ = policy.Reserved()
				if budget.Source == "application" {
					released.Store(true)
				}
			})
			defer cache.Close()
			lease, err := policy.ReserveWireRequest(1, 1024)
			require.NoError(t, err)
			defer lease.Release()
			switch entry {
			case "reserve":
				_, err = policy.Reserve(2 << 20)
			case "wire_growth":
				err = lease.GrowWireRequest(1<<20, 1<<20)
			case "wire_limit":
				used.Store(1 << 20)
				require.NoError(t, policy.Refresh())
				_, err = lease.WireLimit()
			}
			require.ErrorIs(t, err, ErrLimitExceeded)
			require.True(t, released.Load(), "another workload was denied while optional data was still installed")
		})
	}
}

// The observer ends when the last registration is given back, and not at its next look.
func TestRetainedMemoryObserverEndsWithTheLastRegistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for range 2 { // and it begins anew
			first := RegisterRetainedCache(nil, func(Budget) {})
			second := RegisterRetainedCache(nil, func(Budget) {})
			start := time.Now()
			first.Close()
			observed := func() bool {
				retainedCaches.Lock()
				defer retainedCaches.Unlock()
				return retainedCaches.ended != nil
			}
			require.True(t, observed(), "a registration is left")
			second.Close()
			second.Close()
			require.False(t, observed())
			require.Zero(t, time.Since(start))
		}
	}) // which fails while a goroutine is left
}

// A look at the budget of a policy lets nothing be collected. A refusal does, also that
// of an optional copy.
func TestOnlyARefusalReclaimsMemory(t *testing.T) {
	const limit = 1 << 20
	for name, refused := range map[string]func(*testing.T, *Policy, *RetainedCache){
		"a look": nil,
		"a reservation": func(t *testing.T, policy *Policy, _ *RetainedCache) {
			_, err := policy.Reserve(1)
			require.ErrorIs(t, err, ErrLimitExceeded)
		},
		"a wire request": func(t *testing.T, policy *Policy, _ *RetainedCache) {
			_, err := (&Lease{policy: policy}).WireLimit()
			require.ErrorIs(t, err, ErrLimitExceeded)
		},
		"a copy": func(t *testing.T, _ *Policy, cache *RetainedCache) {
			_, allowed := cache.Admission(0, false)
			require.False(t, allowed)
		},
	} {
		t.Run(name, func(t *testing.T) {
			collected := 0
			policy := NewPolicy(limit, 0, time.Hour, func() (Sample, error) { return Sample{Used: limit}, nil }, time.Now)
			policy.recovery.reclaim = func() { collected++ }
			cache := RegisterRetainedCache(policy, func(Budget) {})
			defer cache.Close()
			require.NoError(t, policy.Refresh())
			ReleaseRetainedCaches(policy, 0) // gives the copy up
			require.NoError(t, policy.Refresh())
			require.Zero(t, collected, "nothing was refused")
			if refused != nil {
				refused(t, policy, cache)
				require.NoError(t, policy.Refresh())
				require.Equal(t, 1, collected)
			}
		})
	}
}

// The runtime's limit refuses a copy first. The application's policy takes note of that
// if its own memory is short as well.
func TestACopyRefusedByTheRuntimeReclaimsForTheApplication(t *testing.T) {
	const limit = 1 << 20
	for _, test := range []struct {
		name      string
		policy    func(sample func() (Sample, error)) *Policy
		used      int64
		collected int
	}{
		{"both refuse", func(sample func() (Sample, error)) *Policy { return NewPolicy(limit, 0, time.Hour, sample, time.Now) }, limit, 1},
		{"the application has plenty", func(sample func() (Sample, error)) *Policy { return NewPolicy(limit, 0, time.Hour, sample, time.Now) }, 1, 0},
		{"no limit for the application", func(sample func() (Sample, error)) *Policy { return NewPolicy(0, 0, time.Hour, sample, time.Now) }, limit, 0},
		{"no policy", func(func() (Sample, error)) *Policy { return nil }, limit, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			collected := 0
			policy := test.policy(func() (Sample, error) { return Sample{Used: test.used}, nil })
			if policy != nil {
				policy.recovery.reclaim = func() { collected++ }
			}
			cache := RegisterRetainedCache(policy, func(Budget) {})
			defer cache.Close()
			require.NoError(t, policy.Refresh())
			defer debug.SetMemoryLimit(debug.SetMemoryLimit(limit)) // less than any process has
			budget, allowed := cache.Admission(0, false)
			require.False(t, allowed)
			require.Equal(t, "runtime", budget.Source)
			require.Equal(t, test.collected > 0, policy != nil && policy.recovery.pressure)
			require.NoError(t, policy.Refresh())
			require.Equal(t, test.collected, collected)
		})
	}
}
