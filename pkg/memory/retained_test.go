// Author: #1683 implementation lane (Codex), 2026-11-01.
package memory

import (
	"math"
	"runtime"
	"runtime/debug"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// oneCopy is an owner of one copy that nobody uses.
func oneCopy(release func(Budget)) func(Budget, bool) (int64, int64) {
	return func(budget Budget, _ bool) (int64, int64) { release(budget); return 0, 0 }
}

func TestRetainedBudgetUsesCanonicalCapacity(t *testing.T) {
	policy := NewPolicy(1<<20, math.MaxInt64, time.Hour, func() (Sample, error) { return Sample{Used: 1}, nil }, time.Now)
	require.NoError(t, policy.Refresh())
	var released atomic.Bool
	cache := RegisterRetainedCache(policy, oneCopy(func(Budget) { released.Store(true) }))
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
			cache := RegisterRetainedCache(policy, oneCopy(func(budget Budget) {
				// This observation must be possible without a recursive admission
				// mutex: cache retirement is outside the policy's reservation lock.
				_ = policy.Reserved()
				if budget.Source == "application" {
					released.Store(true)
				}
			}))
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
			first := RegisterRetainedCache(nil, oneCopy(func(Budget) {}))
			second := RegisterRetainedCache(nil, oneCopy(func(Budget) {}))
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
			cache := RegisterRetainedCache(policy, oneCopy(func(Budget) {}))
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
			cache := RegisterRetainedCache(policy, oneCopy(func(Budget) {}))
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

// Garbage is no need of memory, whatever the runtime lets pile up before it collects.
func TestNeededMemoryLeavesGarbageOut(t *testing.T) {
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	fill := func() []byte {
		data := make([]byte, 64<<20)
		for i := 0; i < len(data); i += 4096 {
			data[i] = 1
		}
		return data
	}
	runtime.GC()
	before := neededMemory()
	for range 4 {
		runtime.KeepAlive(fill())
	}
	after := neededMemory()
	require.Less(t, after-before, int64(16<<20), "256 MiB that nobody holds")
	held := fill()
	runtime.GC()
	after = neededMemory()
	require.Greater(t, after-before, int64(48<<20), "64 MiB that somebody holds")
	runtime.KeepAlive(held)
}

// While memory is short every owner is asked for what nobody has used for some time, by both
// limits, and nobody collects for that. Each time it is the same question, whatever went
// before. With room, or for a growth that makes no sense, nobody is asked.
func TestUnusedCopiesGoWhileMemoryIsShort(t *testing.T) {
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	const limit = 1 << 30
	var used atomic.Int64
	used.Store(1)
	policy := NewPolicy(limit, 0, time.Hour, func() (Sample, error) { return Sample{Used: used.Load()}, nil }, time.Now)
	other := NewPolicy(limit, 0, time.Hour, func() (Sample, error) { return Sample{Used: 1}, nil }, time.Now)
	require.NoError(t, policy.Refresh())
	require.NoError(t, other.Refresh())
	asked := map[string]int{}
	owner := func(name string, policy *Policy) *RetainedCache {
		cache := RegisterRetainedCache(policy, func(budget Budget, wanted bool) (int64, int64) {
			asked[name+" "+budget.Source]++
			if wanted {
				asked[name+" wanted"]++
			}
			return 0, 0
		})
		t.Cleanup(cache.Close)
		return cache
	}
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(math.MaxInt64))
	cache := owner("a", policy)
	owner("b", policy)
	owner("c", other)
	ReleaseRetainedCaches(policy, 1)
	ReleaseRetainedCaches(policy, -1)
	cache.MakeRoom(1)
	require.Empty(t, asked, "there is room")
	_, allowed := cache.Admission(-1, false)
	require.False(t, allowed)
	require.Empty(t, asked)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	used.Store(limit)
	require.NoError(t, policy.Refresh())
	require.Equal(t, map[string]int{"a application": 1, "b application": 1}, asked)
	ReleaseRetainedCaches(policy, 0)
	require.Equal(t, 2, asked["a application"], "memory is short until a collection shows what went")
	clear(asked)
	cache.MakeRoom(1)
	require.Equal(t, map[string]int{"a application": 1, "a wanted": 1, "b application": 1, "b wanted": 1}, asked)
	clear(asked)
	debug.SetMemoryLimit(1)
	ReleaseRetainedCaches(nil, 0)
	require.Equal(t, 1, asked["a runtime"]*asked["b runtime"]*asked["c runtime"], "the limit of the process concerns all")
	runtime.ReadMemStats(&after)
	require.Equal(t, before.NumForcedGC, after.NumForcedGC, "nobody collects for that")
}

// File cache and garbage fill the application's limit in any busy process, and a look at the
// memory gives no copy up for them. A request is refused by all memory in use, so the
// unused copies make room for it by that same measure, however little is missing.
func TestAnUnusedCopyGoesBeforeARequestIsRefused(t *testing.T) {
	const mib = 1 << 20
	for name, request := range map[string]func(*Policy, *Lease) error{
		"reserve": func(policy *Policy, _ *Lease) error { _, err := policy.Reserve(2 * mib); return err },
		"adjust":  func(_ *Policy, lease *Lease) error { return lease.Adjust(2 * mib) },
		"wire":    func(_ *Policy, lease *Lease) error { return lease.GrowWireRequest(mib/2+16<<10, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			sample := Sample{Used: 50 * mib, Reclaimable: 20 * mib}
			policy := NewPolicy(100*mib, 10*mib, time.Hour, func() (Sample, error) { return sample, nil }, time.Now)
			gone := false
			defer RegisterRetainedCache(policy, oneCopy(func(Budget) { gone = true })).Close()
			require.NoError(t, policy.Refresh())
			lease, err := policy.Reserve(1)
			require.NoError(t, err)
			defer lease.Release()
			for _, used := range []int64{89 * mib, 95 * mib} { // 1 MiB too little, and beyond the margin
				gone, sample.Used = false, used
				require.NoError(t, policy.Refresh())
				ReleaseRetainedCaches(policy, 0)
				require.False(t, gone, "garbage and file cache alone cost no copy")
				require.ErrorIs(t, request(policy, lease), ErrLimitExceeded)
				require.True(t, gone, "the request is refused while a copy stands that nobody uses")
			}
			gone, sample.Used = false, 70*mib
			require.NoError(t, policy.Refresh())
			require.NoError(t, request(policy, lease))
			require.False(t, gone, "there is room")
		})
	}
}

// Each owner spares a copy, of 3 MiB. Spared ones go for a request that has its room by that,
// no more of them than it takes, and none for one that is refused all the same. What goes
// without that counts first. The limit of the process refuses no request.
func TestSparedCopiesGoForARequestThatHasItsRoomByThat(t *testing.T) {
	const mib = 1 << 20
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(math.MaxInt64))
	for name, test := range map[string]struct{ used, unused, request, stay int64 }{
		"there is room":      {used: 80, request: 2, stay: 3},
		"one is enough":      {used: 89, request: 2, stay: 2},
		"two are needed":     {used: 89, request: 6, stay: 1},
		"all are too little": {used: 89, request: 12, stay: 3},
		"without them":       {used: 89, unused: 5, request: 2, stay: 3},
	} {
		t.Run(name, func(t *testing.T) {
			policy := NewPolicy(100*mib, 10*mib, time.Hour, func() (Sample, error) { return Sample{Used: test.used * mib}, nil }, time.Now)
			var stay int64
			owner := func(policy *Policy) {
				unused, spared := test.unused*mib, int64(3*mib)
				stay++
				cache := RegisterRetainedCache(policy, func(_ Budget, wanted bool) (gone, left int64) {
					if gone, unused = unused, 0; wanted && spared > 0 {
						gone, spared = gone+spared, 0
						stay--
					}
					return gone, spared
				})
				t.Cleanup(cache.Close)
			}
			for range 3 {
				owner(policy)
			}
			require.NoError(t, policy.Refresh())
			_, err := policy.Reserve(test.request * mib)
			require.Equal(t, test.used+test.request > 90, err != nil, "the next reading of the memory shows what went")
			require.Equal(t, test.stay, stay)
			debug.SetMemoryLimit(1)
			_, _ = policy.Reserve(1)
			debug.SetMemoryLimit(math.MaxInt64)
			require.Equal(t, test.stay, stay)
		})
	}
}

// Two questions with a measure each, by both limits. What goes for a copy that somebody needs
// is decided by what is needed: garbage and file cache cost no copy. Whether a copy that only
// one user can use again may be kept is decided by all memory in use.
func TestGarbageCostsNoCopyAndLeavesNoRoomToKeepOne(t *testing.T) {
	const mib = 1 << 20
	gone := false
	t.Run("application", func(t *testing.T) {
		defer debug.SetMemoryLimit(debug.SetMemoryLimit(math.MaxInt64))
		sample := Sample{}
		policy := NewPolicy(100*mib, 10*mib, time.Hour, func() (Sample, error) { return sample, nil }, time.Now)
		cache := RegisterRetainedCache(policy, oneCopy(func(Budget) { gone = true }))
		defer cache.Close()
		for _, test := range []struct {
			sample     Sample
			growth     int64
			room, goes bool
		}{
			{sample: Sample{Used: 50 * mib, Reclaimable: 30 * mib}, growth: 10 * mib, room: true},
			{sample: Sample{Used: 85 * mib, Reclaimable: 30 * mib}, growth: 5 * mib, room: true},
			{sample: Sample{Used: 85 * mib, Reclaimable: 30 * mib}, growth: 5*mib + 1},
			{sample: Sample{Used: 99 * mib, Reclaimable: 30 * mib}},
			{sample: Sample{Used: 85 * mib}, growth: 5*mib + 1, goes: true},
		} {
			sample = test.sample
			require.NoError(t, policy.Refresh())
			gone = false
			require.Equal(t, test.room, cache.MakeRoom(test.growth), "%+v", test)
			require.Equal(t, test.goes, gone, "%+v", test)
		}
	})
	t.Run("runtime", func(t *testing.T) {
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
		defer debug.SetMemoryLimit(debug.SetMemoryLimit(math.MaxInt64))
		cache := RegisterRetainedCache(nil, oneCopy(func(Budget) { gone = true }))
		defer cache.Close()
		debug.FreeOSMemory()
		for range 64 {
			garbage := make([]byte, mib)
			garbage[0] = 1
		}
		_, used := readMemory()
		gone = false
		debug.SetMemoryLimit(used * 2)
		require.True(t, cache.MakeRoom(mib))
		debug.SetMemoryLimit(used + used/50)
		require.False(t, cache.MakeRoom(mib), "the garbage is in the way")
		require.False(t, gone, "and costs no copy")
	})
}

// Memory is taken and collected, or given back, while the copies go. Whether there is room to
// keep one is what one reading after that says, and not put together from two.
func TestRoomIsReadOnceAfterTheCopiesWent(t *testing.T) {
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(math.MaxInt64))
	const mib = 1 << 20
	fill := func() []byte {
		data := make([]byte, 64*mib)
		for i := 0; i < len(data); i += 4096 {
			data[i] = 1
		}
		debug.FreeOSMemory()
		return data
	}
	var held []byte
	for name, test := range map[string]struct {
		before, then func()
		limit        int64 // above what is in use before
		room         bool
	}{
		"taken":      {before: func() {}, then: func() { held = fill() }, limit: 32 * mib},
		"given back": {before: func() { held = fill() }, then: func() { held = nil; debug.FreeOSMemory() }, limit: -32 * mib, room: true},
	} {
		t.Run(name, func(t *testing.T) {
			held = nil
			debug.SetMemoryLimit(math.MaxInt64)
			debug.FreeOSMemory()
			test.before()
			sample := Sample{Used: 100 * mib}
			policy := NewPolicy(100*mib, mib, time.Hour, func() (Sample, error) { return sample, nil }, time.Now)
			require.NoError(t, policy.Refresh())
			cache := RegisterRetainedCache(policy, func(_ Budget, wanted bool) (int64, int64) {
				if wanted && sample.Used > 1 {
					sample.Used = 1
					require.NoError(t, policy.Refresh())
					test.then()
				}
				return 0, 0
			})
			defer cache.Close()
			_, used := readMemory()
			debug.SetMemoryLimit(used + test.limit)
			require.Equal(t, test.room, cache.MakeRoom(mib))
			require.EqualValues(t, 1, sample.Used)
			runtime.KeepAlive(held)
		})
	}
}

// A transport that asks for the size it has already gives nothing up.
func TestNoCopyGoesForNothing(t *testing.T) {
	const mib = 1 << 20
	policy := NewPolicy(128*mib, 0, time.Hour, func() (Sample, error) { return Sample{Used: 32 * mib}, nil }, time.Now)
	require.NoError(t, policy.Refresh())
	gone := false
	defer RegisterRetainedCache(policy, oneCopy(func(Budget) { gone = true })).Close()
	lease, err := policy.ReserveWireRequest(16*mib, 0)
	require.NoError(t, err)
	defer lease.Release()
	require.NoError(t, lease.GrowWireRequest(16*mib, 0))
	require.False(t, gone)
}
