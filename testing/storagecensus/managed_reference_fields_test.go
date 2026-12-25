package storagecensus

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/ssa"
)

func TestManagedReferenceFieldClassificationsAreExact(t *testing.T) {
	p, _ := ssaFixture(t, `package storage
 type semanticTransactionNode struct { ChunkEmbeddings, unreviewed [][]float32 }
 func (n *semanticTransactionNode) encode() { n.ChunkEmbeddings=nil; n.unreviewed=nil }
 type semanticTransactionNodeLookalike struct { ChunkEmbeddings [][]float32 }
 func (n *semanticTransactionNodeLookalike) encode() { n.ChunkEmbeddings=nil }
 type walManagedAnchorBucket struct { next, unreviewed uint8 }
 func (c *walManagedAnchorBucket) advance() { c.next++; c.unreviewed++ }
 type walManagedAnchorBucketLookalike struct { next uint8 }
 func (c *walManagedAnchorBucketLookalike) advance() { c.next++ }
 type walManagedVectorDirtyFilter struct { bits, unreviewed [8]byte }
 func (f *walManagedVectorDirtyFilter) mark() { f.bits[0]++; f.unreviewed[0]++ }
 type walManagedVectorDirtyFilterLookalike struct { bits [8]byte }
 func (f *walManagedVectorDirtyFilterLookalike) mark() { f.bits[0]++ }
 type walManagedAnchorCache struct { auditEpoch, unreviewed [8]uint64 }
 func (c *walManagedAnchorCache) invalidate() { c.auditEpoch[0]++; c.unreviewed[0]++ }
 type walManagedAnchorCacheLookalike struct { auditEpoch [8]uint64 }
 func (c *walManagedAnchorCacheLookalike) invalidate() { c.auditEpoch[0]++ }
 type walManagedAnchorSlot struct { generation, unreviewed uint64 }
 func (s *walManagedAnchorSlot) rebase() { s.generation++; s.unreviewed++ }
 type walManagedAnchorSlotLookalike struct { generation uint64 }
 func (s *walManagedAnchorSlotLookalike) rebase() { s.generation++ }
 type BadgerEngine struct { nodeCount int }
 func (b *BadgerEngine) unauthorized() { b.nodeCount++ }
 func CensusFixtureUses(n *semanticTransactionNode, look *semanticTransactionNodeLookalike, c *walManagedAnchorBucket, other *walManagedAnchorBucketLookalike, f *walManagedVectorDirtyFilter, fl *walManagedVectorDirtyFilterLookalike, cache *walManagedAnchorCache, cacheLook *walManagedAnchorCacheLookalike, slot *walManagedAnchorSlot, slotLook *walManagedAnchorSlotLookalike, b *BadgerEngine) { n.encode(); look.encode(); c.advance(); other.advance(); f.mark(); fl.mark(); cache.invalidate(); cacheLook.invalidate(); slot.rebase(); slotLook.rebase(); b.unauthorized() }
 `, "pkg/storage", ssa.SanityCheckFunctions, importableFixture)
	report := &Report{}
	(&analysis{p: p}).checkFields(report)
	violations := strings.Join(report.Violations, "\n")
	expected := map[string]string{
		"pkg/storage.semanticTransactionNode.ChunkEmbeddings": "WAL reference encoding scratch",
		"pkg/storage.walManagedAnchorBucket.next":             "WAL proof-cache replacement cursor",
		"pkg/storage.walManagedVectorDirtyFilter.bits":        "WAL snapshot dirty filter",
		"pkg/storage.walManagedAnchorCache.auditEpoch":        "WAL proof-cache audit epoch",
		"pkg/storage.walManagedAnchorSlot.generation":         "WAL proof-cache snapshot generation",
	}
	found := map[string]string{}
	for _, write := range report.FieldWrites {
		if _, approved := expected[write.Field]; approved {
			found[write.Field] = write.Class
		}
	}
	require.Equal(t, expected, found, "only reviewed proof fields must be classified")
	for field := range expected {
		require.NotContains(t, violations, "unclassified field: "+field+" ")
	}
	for _, field := range []string{
		"pkg/storage.semanticTransactionNode.unreviewed",
		"pkg/storage.semanticTransactionNodeLookalike.ChunkEmbeddings",
		"pkg/storage.walManagedAnchorBucket.unreviewed",
		"pkg/storage.walManagedAnchorBucketLookalike.next",
		"pkg/storage.walManagedVectorDirtyFilter.unreviewed",
		"pkg/storage.walManagedVectorDirtyFilterLookalike.bits",
		"pkg/storage.walManagedAnchorCache.unreviewed",
		"pkg/storage.walManagedAnchorCacheLookalike.auditEpoch",
		"pkg/storage.walManagedAnchorSlot.unreviewed",
		"pkg/storage.walManagedAnchorSlotLookalike.generation",
	} {
		require.Contains(t, violations, "unclassified field: "+field+" ")
	}
	require.Contains(t, violations, "unowned entity-count change: pkg/storage.BadgerEngine.nodeCount ")
}
