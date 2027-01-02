package storage

import (
	"context"
	"fmt"
)

// bindSingleUniqueIndexLocked links node UNIQUE validation to the same
// postings used by its equality seek. On older definitions this can be a
// standalone index that already covers exactly this label and property.
func (sm *SchemaManager) bindSingleUniqueIndexLocked(ctx context.Context, c Constraint) error {
	if c.Type != ConstraintUnique || c.EffectiveEntityType() != ConstraintEntityNode || len(c.Properties) != 1 {
		return nil
	}
	property := c.Properties[0]
	key := nodePropertyKey{label: c.Label, property: property}
	if sm.uniqueConstraints[key] != nil {
		return nil
	}
	index, found, err := sm.arity1PropertyIndexLocked(ctx, c.Label, property)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("UNIQUE constraint %q has no backing equality index", c.Name)
	}
	sm.uniqueConstraints[key] = &UniqueConstraint{Name: c.Name, Label: c.Label, Property: property, index: index}
	return nil
}

// replaceDroppedSharedUniqueIndexLocked preserves a legacy constraint that
// reused a standalone index. The owned name takes over only if the schema
// write succeeds; the accepted path transfers the postings without copying.
func (sm *SchemaManager) replaceDroppedSharedUniqueIndexLocked(index *PropertyIndex) (before, after *UniqueConstraint) {
	if len(index.Properties) != 1 {
		return nil, nil
	}
	key := nodePropertyKey{label: index.Label, property: index.Properties[0]}
	if constraint := sm.uniqueConstraints[key]; constraint != nil && constraint.index == index {
		before = constraint
	}
	if before == nil {
		return nil, nil
	}
	constraint := sm.constraints[before.Name]
	name := constraint.OwnedIndex
	if name == "" {
		name = before.Name
	}
	owned := &PropertyIndex{
		Name: name, Label: index.Label, Properties: index.Properties,
		OwningConstraint: before.Name, keysDirty: true,
	}
	owned.unfilled.Store(true)
	after = &UniqueConstraint{Name: before.Name, Label: before.Label, Property: before.Property, index: owned}
	sm.uniqueConstraints[key] = after
	sm.compositeIndexes[name] = owned
	return before, after
}

// moveUniqueIndexPopulation transfers a retiring arity-one index under the
// schema write admission. Old snapshots won't use its replacement: a fresh
// fill number makes them retain their established storage-read fallback.
func moveUniqueIndexPopulation(source, target *PropertyIndex) {
	// Readers may already have selected the standalone index. Retire it
	// before any read can mistake the transferred posting map for a miss.
	source.leaveSchema()
	source.mu.Lock()
	defer source.mu.Unlock()
	target.values, source.values = source.values, nil
	target.fractions, target.besideCommits = source.fractions, source.besideCommits
	target.sharedValues, source.sharedValues = source.sharedValues, nil
	target.incompleteValues, source.incompleteValues = source.incompleteValues, nil
	source.sortedNonNilKeys = nil
	source.keysDirty = true
	source.keyChanges, source.keyBuild = sortedKeyChanges{}, nil
	source.orderedRevision++
	if source.filledAt.Load() != 0 && !source.unfilled.Load() {
		target.markFilled()
	}
	target.uniqueValuesComplete.Store(source.uniqueValuesComplete.Load())
}
