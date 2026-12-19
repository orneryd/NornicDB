package storage

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func BenchmarkConstraintAdmissionBatch(b *testing.B) {
	for _, size := range []int{1000, 4000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			ctx := b.Context()
			denied := errors.New("denied")
			c := Constraint{Name: "unique", Label: "Doc", Type: ConstraintUnique, Properties: []string{"key"}}
			props := map[string]any{"key": "value"}
			b.ReportAllocs()
			for b.Loop() {
				tx := new(BadgerTransaction)
				for range size {
					write := WithConstraintAdmission(ctx, denied)
					RecordConstraintAdmission(write, ConstraintEntityNode, []string{"Doc"}, []Constraint{c})
					tx.rememberConstraintAdmissionLocked(write)
				}
				commit := tx.constraintAdmissionContext(ctx)
				for range size {
					if err := validateConstraintAdmission(commit, c, props); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func TestConstraintAdmissionBatch(t *testing.T) {
	tx := new(BadgerTransaction)
	c := Constraint{Name: "unique", Label: "Doc", Type: ConstraintUnique, Properties: []string{"key"}}
	denied := errors.New("new constraint")
	for i := range 200 {
		write := WithConstraintAdmission(t.Context(), denied)
		RecordConstraintAdmission(write, ConstraintEntityNode, []string{"Doc"}, []Constraint{c})
		tx.rememberConstraintAdmissionLocked(write)
		if i == 50 {
			other := WithConstraintAdmission(t.Context(), errors.New("different kind"))
			RecordConstraintAdmission(other, ConstraintEntityRelationship, []string{"Doc"}, nil)
			tx.rememberConstraintAdmissionLocked(other)
		}
	}
	props := map[string]any{"key": 1}
	commit := tx.constraintAdmissionContext(t.Context())
	require.NoError(t, validateConstraintAdmission(commit, c, props))
	changed := c
	changed.Name = "replacement"
	require.ErrorIs(t, validateConstraintAdmission(commit, changed, props), denied)
	late := errors.New("later write did not see this constraint")
	write := WithConstraintAdmission(t.Context(), late)
	RecordConstraintAdmission(write, ConstraintEntityNode, []string{"Doc"}, nil)
	tx.rememberConstraintAdmissionLocked(write)
	require.ErrorIs(t, validateConstraintAdmission(tx.constraintAdmissionContext(t.Context()), c, props), late)
}
