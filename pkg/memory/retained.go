// Author: #1683 implementation lane (Codex), 2026-11-01.
package memory

import (
	"math"
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"
	"weak"
)

// Budget describes an existing memory boundary, not a separately configured
// cache limit. Runtime usage is what a collection cannot give back (neededMemory).
// Application usage retains Policy's physical sample/ancestor semantics.
type Budget struct {
	Source    string
	Used      int64
	Limit     int64
	Headroom  int64
	Available int64
	Fresh     bool
}

// RuntimeBudget observes the limit already installed by configuration (including
// NORNICDB_MEMORY_LIMIT and GOMEMLIMIT). No limit is installed or changed here.
func RuntimeBudget() Budget { return runtimeBudget(neededMemory()) }

// runtimeBudget is the runtime's limit with used of it taken.
func runtimeBudget(used int64) Budget {
	limit := debug.SetMemoryLimit(-1)
	if limit == math.MaxInt64 {
		return Budget{Source: "runtime", Used: used, Limit: limit, Fresh: true, Available: math.MaxInt64}
	}
	// An unused copy is given up before the runtime reaches its configured
	// boundary. Work ahead of a question requires this same margin twice.
	return Budget{Source: "runtime", Used: used, Limit: limit, Available: limit - used, Headroom: limit / 20, Fresh: true}
}

// neededMemory is the memory in use that a collection cannot give back: what the last
// one left alive, and everything that is not heap. Garbage and free pages do not count.
// Under a limit the runtime lets the heap grow to about 97 per cent of it before it
// collects, and gives free pages back from 95 per cent on, so memory in use is near the
// limit in every busy process and says nothing about a shortage. The runtime's own goal
// is computed from the same sum (memoryLimitHeapGoal in runtime/mgcpacer.go). What was
// allocated since the last collection counts as garbage until the next one, which the
// runtime makes by itself unless collecting is switched off and there is no limit.
func neededMemory() int64 {
	needed, _ := readMemory()
	return needed
}

// collectableMemory is what is in use besides.
func collectableMemory() int64 {
	needed, used := readMemory()
	return used - needed
}

func readMemory() (needed, used int64) {
	samples := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"},
		{Name: "/memory/classes/heap/free:bytes"}, {Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/gc/heap/live:bytes"}}
	metrics.Read(samples)
	value := func(i int) int64 { return int64(samples[i].Value.Uint64()) }
	used = value(0) - value(1)
	needed = used - value(2) - value(3) + value(4)
	return max(0, min(used, needed)), used
}

// RuntimeLiveHeapHeadroom is what the applied runtime limit leaves above the needed
// memory, or -1 without a limit. range() and the write queue of a search index build
// reserve from it.
func RuntimeLiveHeapHeadroom() int64 {
	budget := RuntimeBudget()
	if budget.Limit == math.MaxInt64 {
		return -1
	}
	return max(0, budget.Available)
}

// retainedBudget is the application's limit for a look at the memory: what comes back when it
// is wanted does not count as used.
func (p *Policy) retainedBudget() Budget {
	budget, reclaimable := p.requestBudget()
	budget.Used -= reclaimable
	budget.Available += reclaimable
	return budget
}

// requestBudget is the application's limit as a request meets it (reserveLocked): all memory
// in use counts. reclaimable is the part of it that comes back when it is wanted.
func (p *Policy) requestBudget() (budget Budget, reclaimable int64) {
	if p == nil || p.limit <= 0 {
		return Budget{Fresh: true, Available: math.MaxInt64}, 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	_, err := p.reservationCapacityLocked()
	return Budget{Source: "application", Used: max(p.sample.Used, p.baseline), Limit: p.limit,
		Headroom: p.headroom, Available: p.availableLocked() - p.reserved, Fresh: err != ErrStaleSample}, p.sample.Reclaimable
}

func (b Budget) permits(growth int64, ahead bool) bool {
	if !b.Fresh || b.Available <= b.Headroom || growth < 0 {
		return false
	}
	available := b.Available - b.Headroom
	if ahead {
		if available <= b.Headroom {
			return false
		}
		available -= b.Headroom
	}
	return growth <= available
}

// RetainedCache is a lifecycle registration for the copies of one owner: reconstructible data.
// release gives up those that nobody uses and that the owner does not spare for the next
// question. If room is wanted for a copy that somebody needs now, or for a request, every one
// goes that is not in use at this moment. One that is in use always stays: whoever needs it
// would make it again, and more than once. gone is about how much memory went, and spared how
// much of the rest nobody uses at this moment.
type RetainedCache struct {
	id      uint64
	policy  *Policy
	release func(budget Budget, wanted bool) (gone, spared int64)
	closed  atomic.Bool
}

var retainedCaches = struct {
	sync.Mutex
	entries map[uint64]weak.Pointer[RetainedCache]
	next    uint64
	// ended ends the observer when it is closed. It is nil while none is there.
	ended chan struct{}
	count atomic.Int64
}{entries: make(map[uint64]weak.Pointer[RetainedCache])}

// RegisterRetainedCache binds an optional copy to the existing admission owner.
// The process observer exists only while live registrations exist. Weak entries
// cannot extend a database/service lifetime, including callers that omit Close.
func RegisterRetainedCache(policy *Policy, release func(budget Budget, wanted bool) (gone, spared int64)) *RetainedCache {
	c := &RetainedCache{policy: policy, release: release}
	retainedCaches.Lock()
	retainedCaches.next++
	c.id = retainedCaches.next
	retainedCaches.entries[retainedCaches.next] = weak.Make(c)
	retainedCaches.count.Add(1)
	if retainedCaches.ended == nil {
		retainedCaches.ended = make(chan struct{})
		go observeRetainedMemory(retainedCaches.ended)
	}
	retainedCaches.Unlock()
	return c
}

// Close unregisters this cache. Its owner releases its own data at shutdown. The
// observer ends with the last registration.
func (c *RetainedCache) Close() {
	if c == nil {
		return
	}
	c.closed.Store(true)
	retainedCaches.Lock()
	if _, exists := retainedCaches.entries[c.id]; exists {
		delete(retainedCaches.entries, c.id)
		retainedCaches.count.Add(-1)
	}
	endIdleObserverLocked()
	retainedCaches.Unlock()
}

// endIdleObserverLocked ends the observer when no registration is left.
func endIdleObserverLocked() {
	if len(retainedCaches.entries) == 0 && retainedCaches.ended != nil {
		close(retainedCaches.ended)
		retainedCaches.ended = nil
	}
}

// Admission reports whether there is room for optional data that nobody has asked for yet,
// and returns the strictest existing budget. It never reserves or denies the work of a
// request. ahead asks for twice the margin.
func (c *RetainedCache) Admission(growth int64, ahead bool) (Budget, bool) {
	if c == nil || c.closed.Load() {
		return Budget{}, false
	}
	runtimeBudget, application := RuntimeBudget(), c.policy.retainedBudget()
	for _, b := range []Budget{runtimeBudget, application} {
		if !b.permits(growth, ahead) {
			c.policy.refusedRetention()
			ReleaseRetainedCaches(c.policy, growth)
			return b, false
		}
	}
	return c.strictest(runtimeBudget, application), true
}

// MakeRoom gives up every copy that no question uses at this moment, if there is no room for
// growth bytes that a question takes now. It takes them in any case: nothing waits. What is
// needed decides that, as everywhere here: garbage costs no copy.
//
// room answers another question: may a copy be kept that only one user can use again? That
// takes memory that nobody has in use, so all memory in use counts, garbage too. Questions
// that come together would each find the room that the garbage of the others takes. The shared
// copy is kept in any case, as the one that was used last, so who makes that does not ask.
func (c *RetainedCache) MakeRoom(growth int64) (room bool) {
	application := c.policy.retainedBudget()
	if !RuntimeBudget().permits(growth, false) || !application.permits(growth, false) {
		releaseCopies(c.policy, application, growth, true)
	}
	_, used := readMemory()
	application, _ = c.policy.requestBudget()
	return runtimeBudget(used).permits(growth, false) && application.permits(growth, false)
}

// Look does now what the observer does at its next look, for an owner that has just ceased to
// use a copy that it would not spare.
func (c *RetainedCache) Look() { ReleaseRetainedCaches(c.policy, 0) }

// Budget returns the strictest existing budget of this cache.
func (c *RetainedCache) Budget() Budget {
	return c.strictest(RuntimeBudget(), c.policy.retainedBudget())
}

func (c *RetainedCache) strictest(runtimeBudget, application Budget) Budget {
	if application.Limit > 0 && application.Available-application.Headroom < runtimeBudget.Available-runtimeBudget.Headroom {
		return application
	}
	return runtimeBudget
}

// ReleaseRetainedCaches gives up the copies that nobody has used for some time, if forecast
// does not fit. It is the look of the observer, and of work that nobody waits for. How much
// that gives back shows after the next whole collection that the runtime makes by itself, and
// nobody reckons with it before: until then memory is short, and the same rule holds. It
// neither waits for a request nor changes a policy's sample/reservation arithmetic.
func ReleaseRetainedCaches(policy *Policy, forecast int64) {
	releaseCopies(policy, policy.retainedBudget(), forecast, false)
}

// releaseForRequest does the same before the application admits or refuses a request, by the
// measure of that decision. A refused request is an error for somebody, and a copy that is
// read again is only slower. So the spared copies go too, as many as it takes, if the request
// has its room by that. If it would be refused all the same, they stay.
func (p *Policy) releaseForRequest(forecast int64) {
	budget, _ := p.requestBudget()
	gone, spared := releaseCopies(p, budget, forecast, false)
	budget.Available += gone
	without := budget
	without.Available += spared
	if budget.permits(forecast, false) || !without.permits(forecast, false) {
		return
	}
	for _, c := range registeredRetainedCaches() {
		if c.policy == p && !budget.permits(forecast, false) {
			gone, _ := c.release(budget, true)
			budget.Available += gone
		}
	}
}

// releaseCopies has the copies go that may, if forecast does not fit: about gone bytes. spared
// is how much of the rest under the application's limit nobody uses at this moment.
func releaseCopies(policy *Policy, application Budget, forecast int64, wanted bool) (gone, spared int64) {
	if forecast < 0 || retainedCaches.count.Load() == 0 {
		return 0, 0
	}
	release := func(budget Budget, concerns func(*RetainedCache) bool) (spared int64) {
		if budget.permits(forecast, false) {
			return 0
		}
		for _, c := range registeredRetainedCaches() {
			if concerns(c) {
				went, stays := c.release(budget, wanted)
				gone, spared = gone+went, spared+stays
			}
		}
		return spared
	}
	release(RuntimeBudget(), func(*RetainedCache) bool { return true })
	if policy != nil {
		spared = release(application, func(c *RetainedCache) bool { return c.policy == policy })
	}
	return gone, spared
}

func registeredRetainedCaches() []*RetainedCache {
	retainedCaches.Lock()
	defer retainedCaches.Unlock()
	owners := make([]*RetainedCache, 0, len(retainedCaches.entries))
	for id, ref := range retainedCaches.entries {
		owner := ref.Value()
		if owner == nil || owner.closed.Load() {
			delete(retainedCaches.entries, id)
			retainedCaches.count.Add(-1)
			continue
		}
		owners = append(owners, owner)
	}
	return owners
}

func observeRetainedMemory(ended <-chan struct{}) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ended:
			return
		case <-ticker.C:
		}
		// Application sampling remains with Policy.Run/Refresh. This one
		// process observer covers the runtime limit even with admission off.
		_ = registeredRetainedCaches()
		ReleaseRetainedCaches(nil, 0)
		// Owners that were dropped without Close leave no registration either.
		retainedCaches.Lock()
		endIdleObserverLocked()
		retainedCaches.Unlock()
	}
}
