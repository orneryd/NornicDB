package knowledgepolicy

import (
	"context"
	"hash/maphash"
	"time"
)

// QueryAccess supplies optional HTTP observations for ON ACCESS. These are
// caller-provided labels, never identities for authorization or tenant selection.
type QueryAccess struct{ Session, Agent string }
type queryAccessKey struct{}

// WithQueryAccess attaches observation labels for materialized query results.
// For example, WithQueryAccess(ctx, QueryAccess{Session:"chat-1"}).
func WithQueryAccess(ctx context.Context, value QueryAccess) context.Context {
	if value == (QueryAccess{}) {
		return ctx
	}
	return context.WithValue(ctx, queryAccessKey{}, value)
}

// QueryAccessFrom returns the observation labels attached by WithQueryAccess.
func QueryAccessFrom(ctx context.Context) QueryAccess {
	v, _ := ctx.Value(queryAccessKey{}).(QueryAccess)
	return v
}

type accessRun struct {
	labels QueryAccess
	count  counter
}

// IncrementQueryAccess records a labeled access. All labeled observations for
// an entity take the same shard, so draining shards cannot reorder A, B, A.
// Adjacent equal labels share a run. No request contexts are retained.
func (a *AccessAccumulator) IncrementQueryAccess(id string, labels QueryAccess) {
	if labels == (QueryAccess{}) {
		a.IncrementAccess(id)
		return
	}
	if !a.enabled {
		return
	}
	s := &a.shards[maphash.String(a.labelSeed, id)%uint64(len(a.shards))]
	s.mu.Lock()
	d, fresh := s.delta(id)
	d.accessCount++
	d.lastAccessedAt = d.lastAccessedAt.merge(timestamp(time.Now().UnixNano()))
	n := len(d.runs)
	if n > 0 && d.runs[n-1].labels == labels {
		d.runs[n-1].count++
	} else {
		d.runs = append(d.runs, accessRun{labels, 1})
	}
	s.mu.Unlock()
	if fresh {
		a.checkBufferFull()
	}
}
