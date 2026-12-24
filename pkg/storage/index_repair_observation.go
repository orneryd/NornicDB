package storage

import "sync/atomic"

// Optional test seams for the index-repair candidate evaluator and pinned
// projected-body reader. They stay nil in production and only make the
// operation count of repair lookups deterministic in regressions.
var (
	indexRepairCandidateHook atomic.Pointer[func(NodeID)]
	indexRepairProjectedHook atomic.Pointer[func(NodeID)]
)

func runIndexRepairCandidateHook(id NodeID) {
	if hook := indexRepairCandidateHook.Load(); hook != nil {
		(*hook)(id)
	}
}

func runIndexRepairProjectedReadHook(id NodeID) {
	if hook := indexRepairProjectedHook.Load(); hook != nil {
		(*hook)(id)
	}
}

func setIndexRepairCandidateHook(hook func(NodeID)) func() {
	previous := indexRepairCandidateHook.Swap(&hook)
	return func() {
		if previous == nil {
			indexRepairCandidateHook.Store(nil)
		} else {
			indexRepairCandidateHook.Store(previous)
		}
	}
}

func setIndexRepairProjectedReadHook(hook func(NodeID)) func() {
	previous := indexRepairProjectedHook.Swap(&hook)
	return func() {
		if previous == nil {
			indexRepairProjectedHook.Store(nil)
		} else {
			indexRepairProjectedHook.Store(previous)
		}
	}
}
