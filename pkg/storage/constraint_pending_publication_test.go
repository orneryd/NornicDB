package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type constraintPublicationSource struct {
	pendingWriteSource
	beforeTrack func([]nodePropertyKey)
}

func (s constraintPublicationSource) trackPendingValues(ctx context.Context, pairs []nodePropertyKey) error {
	s.beforeTrack(pairs)
	return s.pendingWriteSource.trackPendingValues(ctx, pairs)
}

// Observe the real pending-source boundary synchronously. Tracking must happen
// before the constraint becomes visible, including through the direct API.
func TestConstraintTracksPendingBeforePublication(t *testing.T) {
	for _, path := range []string{"transaction", "bundle", "unique", "constraint"} {
		t.Run(path, func(t *testing.T) {
			b := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true, lowMemory: true})
			sm := b.GetSchemaForNamespace("test")
			bufferedCreate(t, b, &Node{ID: "test:holder", Labels: []string{"Doc"}, Properties: map[string]interface{}{"k": "x"}})
			calls := 0
			sm.pendingWrites.Store(&pendingWriteAttachment{namespace: "test", source: constraintPublicationSource{
				pendingWriteSource: b.writeBehind,
				beforeTrack: func(pairs []nodePropertyKey) {
					for _, pair := range pairs {
						if pair == (nodePropertyKey{label: "Doc", property: "k"}) {
							if calls == 0 {
								_, published := sm.constraints["uk"]
								require.False(t, published, "UNIQUE became visible before its pending holders were indexed")
							}
							calls++
							break
						}
					}
				},
			}})
			c := Constraint{Name: "uk", Type: ConstraintUnique, Label: "Doc", Properties: []string{"k"}}
			switch path {
			case "transaction":
				tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
				require.NoError(t, err)
				defer tx.Rollback()
				require.NoError(t, tx.SetNamespace("test"))
				view, err := tx.Schema(OrdinarySchemaChanges)
				require.NoError(t, err)
				require.NoError(t, view.AddConstraint(c))
				require.NoError(t, tx.StageSchemaChanges())
				require.NoError(t, tx.Commit())
			case "bundle":
				require.NoError(t, sm.AddConstraintContractBundle(ConstraintContract{Name: "contract", TargetEntityType: "NODE", TargetLabelOrType: "Doc"}, []Constraint{c}, nil, false))
			case "unique":
				require.NoError(t, sm.AddUniqueConstraint("uk", "Doc", "k"))
			default:
				require.NoError(t, sm.AddConstraint(c))
			}
			require.Positive(t, calls, "new constraint pairs were never tracked")
			tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			require.NoError(t, tx.SetNamespace("test"))
			_, err = tx.CreateNode(t.Context(), &Node{ID: "test:duplicate", Labels: []string{"Doc"}, Properties: map[string]interface{}{"k": "x"}})
			if err == nil {
				err = tx.Commit()
			}
			require.Error(t, err, "a buffered holder must prevent a duplicate after schema publication")
		})
	}
}
