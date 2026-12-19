package storage

import (
	"context"
	"slices"
	"sync"
)

type constraintAdmissionKey struct{}

type constraintAdmissionScope struct {
	kind  ConstraintEntityType
	label string
}

type constraintAdmission struct {
	mu       sync.Mutex
	denied   error
	observed map[constraintAdmissionScope][]Constraint
}

type constraintAdmissionError struct{ denied error }

func (e *constraintAdmissionError) Error() string { return e.denied.Error() }
func (e *constraintAdmissionError) Unwrap() error { return e.denied }

// WithConstraintAdmission binds a fine-grained write's schema observation to
// the storage validation of that same write. If a new uniqueness rule appears
// between authorization and validation, storage refuses before comparing any
// values. The caller supplies its own authorization error classification.
func WithConstraintAdmission(ctx context.Context, denied error) context.Context {
	return context.WithValue(ctx, constraintAdmissionKey{}, &constraintAdmission{
		denied: denied, observed: make(map[constraintAdmissionScope][]Constraint),
	})
}

// RecordConstraintAdmission records the first schema view checked for each
// label/type in this write. A later precheck in a bulk write cannot widen that
// view for an earlier entity after an administrator adds a constraint.
func RecordConstraintAdmission(ctx context.Context, kind ConstraintEntityType, labels []string, constraints []Constraint) {
	admission, _ := ctx.Value(constraintAdmissionKey{}).(*constraintAdmission)
	if admission == nil {
		return
	}
	admission.mu.Lock()
	defer admission.mu.Unlock()
	for _, label := range labels {
		scope := constraintAdmissionScope{kind: kind, label: label}
		if _, seen := admission.observed[scope]; seen {
			continue
		}
		var observed []Constraint
		for _, constraint := range constraints {
			if constraint.EffectiveEntityType() != kind || constraint.Label != label {
				continue
			}
			if constraint.Type != ConstraintUnique && constraint.Type != ConstraintNodeKey && constraint.Type != ConstraintRelationshipKey {
				continue
			}
			constraint.Properties = slices.Clone(constraint.Properties)
			observed = append(observed, constraint)
		}
		admission.observed[scope] = observed
	}
}

func validateConstraintAdmission(ctx context.Context, constraint Constraint, properties map[string]any) error {
	if constraint.Type != ConstraintUnique && constraint.Type != ConstraintNodeKey && constraint.Type != ConstraintRelationshipKey {
		return nil
	}
	for _, key := range constraint.Properties {
		if properties[key] == nil {
			return nil // No complete key can produce a uniqueness outcome.
		}
	}
	switch value := ctx.Value(constraintAdmissionKey{}).(type) {
	case *constraintAdmission:
		return value.check(constraint)
	case commitConstraintAdmissions:
		scope := constraintAdmissionScope{kind: constraint.EffectiveEntityType(), label: constraint.Label}
		for _, view := range value[scope] {
			if !observedRule(view.rules, constraint) {
				return &constraintAdmissionError{denied: view.denied}
			}
		}
	}
	return nil
}

type constraintObservation struct {
	rules  []Constraint
	denied error
}

type commitConstraintAdmissions map[constraintAdmissionScope][]constraintObservation

func sameAdmissionRule(a, b Constraint) bool {
	return a.Name == b.Name && a.Type == b.Type && a.Label == b.Label && slices.Equal(a.Properties, b.Properties)
}

func (a *constraintAdmission) check(constraint Constraint) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.observedConstraintLocked(constraint) {
		return &constraintAdmissionError{denied: a.denied}
	}
	return nil
}

func (a *constraintAdmission) observedConstraintLocked(constraint Constraint) bool {
	observed, seen := a.observed[constraintAdmissionScope{kind: constraint.EffectiveEntityType(), label: constraint.Label}]
	if !seen {
		return true // This write did not need a precheck for this label.
	}
	return observedRule(observed, constraint)
}

func observedRule(observed []Constraint, constraint Constraint) bool {
	for _, prior := range observed {
		if sameAdmissionRule(prior, constraint) {
			return true
		}
	}
	return false
}

// rememberConstraintAdmissionLocked is called under tx.mu by every staged
// node/relationship writer. The per-statement context is not the commit
// context for an explicit or deferred transaction.
func (tx *BadgerTransaction) rememberConstraintAdmissionLocked(ctx context.Context) {
	admission, _ := ctx.Value(constraintAdmissionKey{}).(*constraintAdmission)
	if admission != nil && (len(tx.constraintAdmissions) == 0 || tx.constraintAdmissions[len(tx.constraintAdmissions)-1] != admission) {
		tx.constraintAdmissions = append(tx.constraintAdmissions, admission)
	}
}

func (tx *BadgerTransaction) constraintAdmissionContext(ctx context.Context) context.Context {
	if len(tx.constraintAdmissions) == 0 {
		return ctx
	}
	// Each scope's first observation is immutable once recorded. Only fold
	// identical consecutive views within that scope. If a rule is missing
	// from both, the earlier observation still supplies the rejection.
	views := make(commitConstraintAdmissions)
	for _, a := range tx.constraintAdmissions {
		a.mu.Lock()
		for scope, rules := range a.observed {
			prior := views[scope]
			if len(prior) == 0 || !slices.EqualFunc(prior[len(prior)-1].rules, rules, sameAdmissionRule) {
				views[scope] = append(prior, constraintObservation{rules: rules, denied: a.denied})
			}
		}
		a.mu.Unlock()
	}
	return context.WithValue(ctx, constraintAdmissionKey{}, views)
}

// A commit checks all schema observations before any uniqueness comparison.
// Validation also uses these observations to cover schema publication after
// this first check but before a validator reads its current constraint list.
func (tx *BadgerTransaction) validateRecordedConstraintAdmissions(ctx context.Context) error {
	if len(tx.constraintAdmissions) == 0 {
		return nil
	}
	schema := tx.engine.GetSchemaForNamespace(tx.namespace)
	if schema == nil {
		return nil
	}
	for _, admission := range tx.constraintAdmissions {
		admission.mu.Lock()
		scopes := make([]constraintAdmissionScope, 0, len(admission.observed))
		for scope := range admission.observed {
			scopes = append(scopes, scope)
		}
		admission.mu.Unlock()
		for _, scope := range scopes {
			current, err := schema.GetConstraintsForLabels(ctx, []string{scope.label}, ConstraintUnique, ConstraintNodeKey, ConstraintRelationshipKey)
			if err != nil {
				return err
			}
			for _, constraint := range current {
				if constraint.EffectiveEntityType() != scope.kind || constraint.Label != scope.label {
					continue
				}
				if err := admission.check(constraint); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
