package storage

import "maps"

// embeddingLabelPolicy is what was set for one database. What was not set for it follows
// the default of the server (embeddingLabelPolicies.of).
type embeddingLabelPolicy struct {
	hasSwitch bool // SetDatabaseEmbeddingsEnabled
	disabled  bool
	hasLabels bool // SetEmbeddingLabelPolicy
	include   map[string]struct{}
	exclude   map[string]struct{}
}

// admitsLike reports whether both embed the same.
func (p embeddingLabelPolicy) admitsLike(other embeddingLabelPolicy) bool {
	return p.disabled == other.disabled && maps.Equal(p.include, other.include) && maps.Equal(p.exclude, other.exclude)
}

// embeddingLabelPolicies holds the default of the server under "".
type embeddingLabelPolicies map[string]embeddingLabelPolicy

// ShareEmbeddingPolicies makes b ask owner for the policies of its databases. A server has
// one table for all its stores, so what is set for a database holds whether its own store
// can be used at that moment or not. Call it before b is in use.
func (b *BadgerEngine) ShareEmbeddingPolicies(owner *BadgerEngine) {
	if owner != b {
		b.embeddingPolicyOwner = owner
	}
}

func (b *BadgerEngine) policyOwner() *BadgerEngine {
	for b.embeddingPolicyOwner != nil {
		b = b.embeddingPolicyOwner
	}
	return b
}

// embeddingPolicies is the rule in effect, for reading. updateEmbeddingLabelPolicy alone
// publishes one.
func (b *BadgerEngine) embeddingPolicies() *embeddingLabelPolicies {
	return b.policyOwner().embeddingRules.Load()
}

// embeddingPolicy returns the policy in effect for a database.
func (b *BadgerEngine) embeddingPolicy(namespace string) embeddingLabelPolicy {
	return b.embeddingPolicies().of(namespace)
}

// of is the one place that gives the policy in effect for a database: what was set for it,
// and the default of the server for the rest, also when that changes later.
func (p *embeddingLabelPolicies) of(namespace string) embeddingLabelPolicy {
	if p == nil {
		return embeddingLabelPolicy{}
	}
	policy, server := (*p)[namespace], (*p)[""]
	if !policy.hasSwitch {
		policy.disabled = server.disabled
	}
	if !policy.hasLabels {
		policy.include, policy.exclude = server.include, server.exclude
	}
	return policy
}

// SetEmbeddingLabelPolicy sets the managed-embedding label filter for a database.
// An empty include list allows all labels; exclusion always takes precedence.
// Returns whether the rule in effect changed.
func (b *BadgerEngine) SetEmbeddingLabelPolicy(namespace string, include, exclude []string) bool {
	policy := embeddingLabelPolicy{
		include: make(map[string]struct{}, len(include)),
		exclude: make(map[string]struct{}, len(exclude)),
	}
	for _, label := range include {
		policy.include[label] = struct{}{}
	}
	for _, label := range exclude {
		policy.exclude[label] = struct{}{}
	}
	return b.updateEmbeddingLabelPolicy(namespace, func(current embeddingLabelPolicy) embeddingLabelPolicy {
		current.hasLabels, current.include, current.exclude = true, policy.include, policy.exclude
		return current
	})
}

// SetDatabaseEmbeddingsEnabled changes admission for one database without
// deleting its existing vectors. Returns whether the setting changed.
func (b *BadgerEngine) SetDatabaseEmbeddingsEnabled(namespace string, enabled bool) bool {
	return b.updateEmbeddingLabelPolicy(namespace, func(policy embeddingLabelPolicy) embeddingLabelPolicy {
		policy.hasSwitch, policy.disabled = true, !enabled
		return policy
	})
}

// updateEmbeddingLabelPolicy owns copy-on-write publication. A retry reapplies
// only the caller's fields to the latest policy, preserving concurrent edits.
// What changes nothing is not published. It returns whether the rule in effect changed.
func (b *BadgerEngine) updateEmbeddingLabelPolicy(namespace string, update func(embeddingLabelPolicy) embeddingLabelPolicy) bool {
	rules := &b.policyOwner().embeddingRules
	for {
		old := rules.Load()
		updated := make(embeddingLabelPolicies)
		if old != nil {
			for name, policy := range *old {
				updated[name] = policy
			}
		}
		current := updated[namespace]
		next := update(current)
		if next.hasSwitch == current.hasSwitch && next.hasLabels == current.hasLabels && next.admitsLike(current) {
			return false
		}
		updated[namespace] = next
		if rules.CompareAndSwap(old, &updated) {
			return !updated.of(namespace).admitsLike(old.of(namespace))
		}
	}
}

// IsDatabaseEmbeddingsEnabled reports per-database generation admission.
func (b *BadgerEngine) IsDatabaseEmbeddingsEnabled(namespace string) bool {
	return !b.embeddingPolicy(namespace).disabled
}

// allows reports whether nodes with these labels are embedded.
func (p embeddingLabelPolicy) allows(labels []string) bool {
	if p.disabled {
		return false
	}
	matched := len(p.include) == 0
	for _, label := range labels {
		if _, excluded := p.exclude[label]; excluded {
			return false
		}
		if _, included := p.include[label]; included {
			matched = true
		}
	}
	return matched
}

// SetEmbeddingsEnabled toggles the pending-embed index. When false, CreateNode
// and UpsertNode skip the pendingEmbedKey write on user nodes — no embed worker
// will consume the marker when embeddings are globally disabled, so the Set is
// pure write amplification. Wired from the server at startup alongside the
// decay flag (see pkg/nornicdb/db.go). It is a setting of the start: it is not part of the rule
// that a commit compares (embedding_marks.go), so set it before anything is written. What is
// switched while a server runs is a database (SetDatabaseEmbeddingsEnabled).
func (b *BadgerEngine) SetEmbeddingsEnabled(enabled bool) {
	b.embeddingsEnabled.Store(enabled)
}

// IsEmbeddingsEnabled reports whether the engine should maintain the pending-
// embed index.
func (b *BadgerEngine) IsEmbeddingsEnabled() bool {
	return b.embeddingsEnabled.Load()
}

// EmbeddingAdmission is what the settings say about a node, or about a whole database.
type EmbeddingAdmission uint8

const (
	EmbeddingAdmitted    EmbeddingAdmission = iota
	EmbeddingSwitchedOff                    // its database is, until it is switched on
	EmbeddingExcluded                       // the system database, a label, or a node that needs none
)

// AdmitsEmbedding is the one rule for what is embedded at all. Whether it is embedded now
// is not decided here. Without a node the answer is for the database as a whole. The
// database is named, as an ID need not hold it.
func (b *BadgerEngine) AdmitsEmbedding(database string, node *Node) EmbeddingAdmission {
	policy := b.embeddingPolicy(database)
	switch {
	case database == "system":
		return EmbeddingExcluded
	case policy.disabled:
		return EmbeddingSwitchedOff
	case node != nil && !(NodeNeedsEmbedding(node) && policy.allows(node.Labels)):
		return EmbeddingExcluded
	}
	return EmbeddingAdmitted
}

// shouldIndexPendingEmbed is AdmitsEmbedding for a stored node, whose ID holds its database.
// A write and a scan ask it for the pending index. With embeddings off no index is kept, and
// nothing is written there.
func (b *BadgerEngine) shouldIndexPendingEmbed(node *Node) bool {
	return node != nil && b.embeddingsEnabled.Load() && b.AdmitsEmbedding(namespaceForNodeID(node.ID), node) == EmbeddingAdmitted
}
