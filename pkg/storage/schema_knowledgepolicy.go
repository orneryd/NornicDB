package storage

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"

	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// stageKnowledgePolicyFamily copies one published family immediately before an
// admitted mutation changes it, so a rejected change restores the published map
// and the values (including any compiled pointers) it still owns. A nil family
// stages as the empty map the mutation creates.
func stageKnowledgePolicyFamily[T any](published map[string]*T) map[string]*T {
	staged := make(map[string]*T, len(published)+1)
	maps.Copy(staged, published)
	return staged
}

// createKnowledgeProfile is the shared create path for knowledge-policy
// profiles (decay bundles, promotion profiles): admit the name (honoring IF NOT
// EXISTS), validate, then stage a copy of the family with the new profile and
// finish the mutation. profiles refers to the schema field, not to a snapshot,
// so the staged copy replaces the published family on acceptance.
func createKnowledgeProfile[T any](
	w *PolicyWriter,
	profiles *map[string]*T,
	name string,
	value T,
	alreadyExists func(string) localization.Message,
	validate func(*T) error,
	ifNotExists bool,
) error {
	lease, admitErr := w.schema.beginSchemaMutation(context.Background())
	if admitErr != nil {
		return admitErr
	}
	if _, exists := (*profiles)[name]; exists {
		lease.release()
		if ifNotExists {
			return nil
		}
		return localizedError(alreadyExists(name), nil)
	}
	return publishKnowledgeProfile(w, lease, profiles, name, value, validate)
}

// alterKnowledgeProfile is the shared update path for knowledge-policy
// profiles: find the named profile, apply the option updates to a copy,
// validate the copy and stage it into a copy of the family before finishing the
// mutation. profiles refers to the schema field, not to a snapshot.
func alterKnowledgeProfile[T any](
	w *PolicyWriter,
	profiles *map[string]*T,
	notFound func(string) localization.Message,
	apply func(*T, map[string]interface{}) error,
	validate func(*T) error,
	name string,
	updates map[string]interface{},
) error {
	lease, admitErr := w.schema.beginSchemaMutation(context.Background())
	if admitErr != nil {
		return admitErr
	}
	profile, ok := (*profiles)[name]
	if !ok {
		lease.release()
		return localizedError(notFound(name), nil)
	}
	updated := *profile
	if err := apply(&updated, updates); err != nil {
		lease.release()
		return err
	}
	return publishKnowledgeProfile(w, lease, profiles, name, updated, validate)
}

// publishKnowledgeProfile validates and stages the owned next profile under
// the caller's admitted lease. Create and alter retain their different name
// admission and option handling, but share this one accepted/rejected state
// transition and its compiled-policy publication.
func publishKnowledgeProfile[T any](w *PolicyWriter, lease schemaMutationLease, profiles *map[string]*T, name string, value T, validate func(*T) error) error {
	if err := validate(&value); err != nil {
		lease.release()
		return err
	}
	staged := stageKnowledgePolicyFamily(*profiles)
	staged[name] = &value
	return commitPolicyFamily(w, lease, profiles, staged)
}

// PolicyWriter runs the knowledge-policy changes of one statement and knows
// whether the schema accepted one of them. It is not safe for concurrent use. For
// example, w := schema.PolicyWriter(); err := w.DropDecayProfile("p", true) returns
// no error if there is no such profile, and w.Changed() is false then.
type PolicyWriter struct {
	schema  *SchemaManager
	changed bool
}

// PolicyWriter returns the writer for one statement.
func (sm *SchemaManager) PolicyWriter() *PolicyWriter { return &PolicyWriter{schema: sm} }

// Changed reports whether a definition was accepted that differs from the stored one.
func (w *PolicyWriter) Changed() bool { return w.changed }

// commitPolicyFamily publishes the staged family, or restores the published one
// if the change is rejected. If both are equal there is nothing to write.
func commitPolicyFamily[T any](w *PolicyWriter, lease schemaMutationLease, family *map[string]*T, staged map[string]*T) error {
	published := *family
	if reflect.DeepEqual(published, staged) {
		lease.release()
		return nil
	}
	*family = staged
	err := lease.commitPolicy(func() { *family = published })
	w.changed = w.changed || err == nil
	return err
}

// CreateDecayProfileBundle adds a decay profile bundle to the schema.
func (sm *SchemaManager) CreateDecayProfileBundle(bundle knowledgepolicy.DecayProfileBundle, ifNotExists ...bool) error {
	return sm.PolicyWriter().CreateDecayProfileBundle(bundle, ifNotExists...)
}

// CreateDecayProfileBundle is SchemaManager.CreateDecayProfileBundle for this statement.
func (w *PolicyWriter) CreateDecayProfileBundle(bundle knowledgepolicy.DecayProfileBundle, ifNotExists ...bool) error {
	return createKnowledgeProfile(w, &w.schema.decayProfileBundles, bundle.Name, bundle, localization.StorageSchemaDecayProfileBundleAlreadyExists, validateDecayProfileBundle, len(ifNotExists) > 0 && ifNotExists[0])
}

// CreateDecayProfileBinding adds a decay profile binding to the schema.
func (sm *SchemaManager) CreateDecayProfileBinding(binding knowledgepolicy.DecayProfileBinding, ifNotExists ...bool) error {
	return sm.PolicyWriter().CreateDecayProfileBinding(binding, ifNotExists...)
}

// CreateDecayProfileBinding is SchemaManager.CreateDecayProfileBinding for this statement.
func (w *PolicyWriter) CreateDecayProfileBinding(binding knowledgepolicy.DecayProfileBinding, ifNotExists ...bool) error {
	sm := w.schema
	lease, admitErr := sm.beginSchemaMutation(context.Background())
	if admitErr != nil {
		return admitErr
	}

	if _, exists := sm.decayProfileBindings[binding.Name]; exists {
		lease.release()
		if len(ifNotExists) > 0 && ifNotExists[0] {
			return nil
		}
		return localizedError(localization.StorageSchemaDecayProfileBindingAlreadyExists(binding.Name), nil)
	}

	if binding.ProfileRef != "" {
		if _, ok := sm.decayProfileBundles[binding.ProfileRef]; !ok {
			lease.release()
			return localizedError(localization.StorageSchemaDecayProfileBundleNotFound(binding.ProfileRef), nil)
		}
	}

	if err := sm.validateBindingTarget(&binding); err != nil {
		lease.release()
		return err
	}

	binding = cloneDecayProfileBinding(&binding)
	sort.Strings(binding.TargetLabels)
	staged := stageKnowledgePolicyFamily(sm.decayProfileBindings)
	staged[binding.Name] = &binding
	return commitPolicyFamily(w, lease, &sm.decayProfileBindings, staged)
}

// DropDecayProfile removes a decay profile bundle or binding by name.
func (sm *SchemaManager) DropDecayProfile(name string, ifExists ...bool) error {
	return sm.PolicyWriter().DropDecayProfile(name, ifExists...)
}

// DropDecayProfile is SchemaManager.DropDecayProfile for this statement.
func (w *PolicyWriter) DropDecayProfile(name string, ifExists ...bool) error {
	sm := w.schema
	lease, admitErr := sm.beginSchemaMutation(context.Background())
	if admitErr != nil {
		return admitErr
	}

	if _, exists := sm.decayProfileBundles[name]; exists {
		if sm.isBundleReferenced(name) {
			lease.release()
			return localizedError(localization.StorageSchemaDecayProfileBundleReferenced(name), nil)
		}
		staged := stageKnowledgePolicyFamily(sm.decayProfileBundles)
		delete(staged, name)
		return commitPolicyFamily(w, lease, &sm.decayProfileBundles, staged)
	}

	if _, exists := sm.decayProfileBindings[name]; exists {
		staged := stageKnowledgePolicyFamily(sm.decayProfileBindings)
		delete(staged, name)
		return commitPolicyFamily(w, lease, &sm.decayProfileBindings, staged)
	}

	lease.release()
	if len(ifExists) > 0 && ifExists[0] {
		return nil
	}
	return localizedError(localization.StorageSchemaDecayProfileNotFound(name), nil)
}

// AlterDecayProfile updates options on an existing decay profile bundle.
func (sm *SchemaManager) AlterDecayProfile(name string, updates map[string]interface{}) error {
	return sm.PolicyWriter().AlterDecayProfile(name, updates)
}

// AlterDecayProfile is SchemaManager.AlterDecayProfile for this statement.
func (w *PolicyWriter) AlterDecayProfile(name string, updates map[string]interface{}) error {
	return alterKnowledgeProfile(w, &w.schema.decayProfileBundles, localization.StorageSchemaDecayProfileBundleNotFound, applyBundleUpdates, validateDecayProfileBundle, name, updates)
}

// AlterDecayProfileBinding replaces the target and APPLY definition of an existing binding.
func (sm *SchemaManager) AlterDecayProfileBinding(name string, replacement knowledgepolicy.DecayProfileBinding) error {
	return sm.PolicyWriter().AlterDecayProfileBinding(name, replacement)
}

// AlterDecayProfileBinding is SchemaManager.AlterDecayProfileBinding for this statement.
func (w *PolicyWriter) AlterDecayProfileBinding(name string, replacement knowledgepolicy.DecayProfileBinding) error {
	sm := w.schema
	lease, admitErr := sm.beginSchemaMutation(context.Background())
	if admitErr != nil {
		return admitErr
	}

	existing, ok := sm.decayProfileBindings[name]
	if !ok {
		lease.release()
		return localizedError(localization.StorageSchemaDecayProfileNotFound(name), nil)
	}

	replacement.Name = name
	replacement.Order = existing.Order
	if replacement.ProfileRef != "" {
		if _, ok := sm.decayProfileBundles[replacement.ProfileRef]; !ok {
			lease.release()
			return localizedError(localization.StorageSchemaDecayProfileBundleNotFound(replacement.ProfileRef), nil)
		}
	}
	if err := sm.validateBindingTarget(&replacement); err != nil {
		lease.release()
		return err
	}

	replacement = cloneDecayProfileBinding(&replacement)
	sort.Strings(replacement.TargetLabels)
	staged := stageKnowledgePolicyFamily(sm.decayProfileBindings)
	staged[name] = &replacement
	return commitPolicyFamily(w, lease, &sm.decayProfileBindings, staged)
}

// ShowDecayProfiles returns all stored decay profile bundles and bindings.
func (sm *SchemaManager) ShowDecayProfiles() ([]knowledgepolicy.DecayProfileBundle, []knowledgepolicy.DecayProfileBinding) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	bundles := sortedPolicyCopies(sm.decayProfileBundles, nil,
		func(a, b *knowledgepolicy.DecayProfileBundle) int { return strings.Compare(a.Name, b.Name) })
	bindings := sortedPolicyCopies(sm.decayProfileBindings, cloneDecayProfileBinding,
		func(a, b *knowledgepolicy.DecayProfileBinding) int { return strings.Compare(a.Name, b.Name) })

	return bundles, bindings
}

// CreatePromotionProfile adds a promotion profile to the schema.
func (sm *SchemaManager) CreatePromotionProfile(profile knowledgepolicy.PromotionProfileDef, ifNotExists ...bool) error {
	return sm.PolicyWriter().CreatePromotionProfile(profile, ifNotExists...)
}

// CreatePromotionProfile is SchemaManager.CreatePromotionProfile for this statement.
func (w *PolicyWriter) CreatePromotionProfile(profile knowledgepolicy.PromotionProfileDef, ifNotExists ...bool) error {
	return createKnowledgeProfile(w, &w.schema.promotionProfiles, profile.Name, profile, localization.StorageSchemaPromotionProfileAlreadyExists, validatePromotionProfile, len(ifNotExists) > 0 && ifNotExists[0])
}

// DropPromotionProfile removes a promotion profile by name.
func (sm *SchemaManager) DropPromotionProfile(name string, ifExists ...bool) error {
	return sm.PolicyWriter().DropPromotionProfile(name, ifExists...)
}

// DropPromotionProfile is SchemaManager.DropPromotionProfile for this statement.
func (w *PolicyWriter) DropPromotionProfile(name string, ifExists ...bool) error {
	sm := w.schema
	lease, admitErr := sm.beginSchemaMutation(context.Background())
	if admitErr != nil {
		return admitErr
	}

	if _, exists := sm.promotionProfiles[name]; !exists {
		lease.release()
		if len(ifExists) > 0 && ifExists[0] {
			return nil
		}
		return localizedError(localization.StorageSchemaPromotionProfileNotFound(name), nil)
	}

	if sm.isPromotionProfileReferenced(name) {
		lease.release()
		return localizedError(localization.StorageSchemaPromotionProfileReferenced(name), nil)
	}

	staged := stageKnowledgePolicyFamily(sm.promotionProfiles)
	delete(staged, name)
	return commitPolicyFamily(w, lease, &sm.promotionProfiles, staged)
}

// AlterPromotionProfile updates options on an existing promotion profile.
func (sm *SchemaManager) AlterPromotionProfile(name string, updates map[string]interface{}) error {
	return sm.PolicyWriter().AlterPromotionProfile(name, updates)
}

// AlterPromotionProfile is SchemaManager.AlterPromotionProfile for this statement.
func (w *PolicyWriter) AlterPromotionProfile(name string, updates map[string]interface{}) error {
	return alterKnowledgeProfile(w, &w.schema.promotionProfiles, localization.StorageSchemaPromotionProfileNotFound, applyPromotionProfileUpdates, validatePromotionProfile, name, updates)
}

// ShowPromotionProfiles returns all stored promotion profiles.
func (sm *SchemaManager) ShowPromotionProfiles() []knowledgepolicy.PromotionProfileDef {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	profiles := make([]knowledgepolicy.PromotionProfileDef, 0, len(sm.promotionProfiles))
	for _, value := range sm.promotionProfiles {
		profiles = append(profiles, *value)
	}
	slices.SortFunc(profiles, func(a, b knowledgepolicy.PromotionProfileDef) int { return strings.Compare(a.Name, b.Name) })
	return profiles
}

// validatePromotionRulesLocked is shared by CREATE and definition replacement.
// Validate every WHEN before publishing any of them. The scorer cannot
// distinguish a broken expression from a rule that matched no entities.
func (sm *SchemaManager) validatePromotionRulesLocked(rules []knowledgepolicy.PromotionPolicyWhenClause) error {
	for _, clause := range rules {
		if clause.ProfileRef != "" {
			if _, ok := sm.promotionProfiles[clause.ProfileRef]; !ok {
				return localizedError(localization.StorageSchemaPromotionProfileWhenClauseNotFound(clause.ProfileRef), nil)
			}
		}
		if err := knowledgepolicy.ValidatePromotionPredicate(clause.Predicate); err != nil {
			return &schemaAdmissionError{
				code:  "Neo.ClientError.Statement.SyntaxError",
				cause: localizedError(localization.CypherKnowledgePolicyInvalidValue("WHEN predicate", err.Error(), false), err),
			}
		}
	}
	return nil
}

// CreatePromotionPolicy adds a promotion policy to the schema.
func (sm *SchemaManager) CreatePromotionPolicy(policy knowledgepolicy.PromotionPolicyDef, ifNotExists ...bool) error {
	return sm.PolicyWriter().CreatePromotionPolicy(policy, ifNotExists...)
}

// CreatePromotionPolicy is SchemaManager.CreatePromotionPolicy for this statement.
func (w *PolicyWriter) CreatePromotionPolicy(policy knowledgepolicy.PromotionPolicyDef, ifNotExists ...bool) error {
	sm := w.schema
	lease, admitErr := sm.beginSchemaMutation(context.Background())
	if admitErr != nil {
		return admitErr
	}

	if _, exists := sm.promotionPolicies[policy.Name]; exists {
		lease.release()
		if len(ifNotExists) > 0 && ifNotExists[0] {
			return nil
		}
		return localizedError(localization.StorageSchemaPromotionPolicyAlreadyExists(policy.Name), nil)
	}

	if err := sm.validatePromotionRulesLocked(policy.WhenClauses); err != nil {
		lease.release()
		return err
	}

	policy = clonePromotionPolicy(&policy)
	sort.Strings(policy.TargetLabels)
	staged := stageKnowledgePolicyFamily(sm.promotionPolicies)
	staged[policy.Name] = &policy
	return commitPolicyFamily(w, lease, &sm.promotionPolicies, staged)
}

// DropPromotionPolicy removes a promotion policy by name.
func (sm *SchemaManager) DropPromotionPolicy(name string, ifExists ...bool) error {
	return sm.PolicyWriter().DropPromotionPolicy(name, ifExists...)
}

// DropPromotionPolicy is SchemaManager.DropPromotionPolicy for this statement.
func (w *PolicyWriter) DropPromotionPolicy(name string, ifExists ...bool) error {
	sm := w.schema
	lease, admitErr := sm.beginSchemaMutation(context.Background())
	if admitErr != nil {
		return admitErr
	}

	if _, exists := sm.promotionPolicies[name]; !exists {
		lease.release()
		if len(ifExists) > 0 && ifExists[0] {
			return nil
		}
		return localizedError(localization.StorageSchemaPromotionPolicyNotFound(name), nil)
	}

	staged := stageKnowledgePolicyFamily(sm.promotionPolicies)
	delete(staged, name)
	return commitPolicyFamily(w, lease, &sm.promotionPolicies, staged)
}

// ValidatePromotionPolicyOptions accepts only a boolean enabled option.
// For example, ValidatePromotionPolicyOptions(map[string]interface{}{"enabled": false})
// succeeds, while unknown options and non-boolean enabled values return errors.
func ValidatePromotionPolicyOptions(updates map[string]interface{}) error {
	for key, value := range updates {
		if key != "enabled" {
			return localizedError(localization.StorageSchemaUnknownOption(key), nil)
		}
		if _, ok := value.(bool); !ok {
			return localizedError(localization.StorageSchemaOptionBooleanRequired(key), nil)
		}
	}
	return nil
}

// AlterPromotionPolicy updates an existing promotion policy.
// Invalid options are rejected before changing the policy or persisting schema.
func (sm *SchemaManager) AlterPromotionPolicy(name string, updates map[string]interface{}) error {
	return sm.PolicyWriter().AlterPromotionPolicy(name, updates)
}

// AlterPromotionPolicy is SchemaManager.AlterPromotionPolicy for this statement.
func (w *PolicyWriter) AlterPromotionPolicy(name string, updates map[string]interface{}) error {
	sm := w.schema
	lease, admitErr := sm.beginSchemaMutation(context.Background())
	if admitErr != nil {
		return admitErr
	}

	existing, ok := sm.promotionPolicies[name]
	if !ok {
		lease.release()
		return localizedError(localization.StorageSchemaPromotionPolicyNotFound(name), nil)
	}
	if err := ValidatePromotionPolicyOptions(updates); err != nil {
		lease.release()
		return err
	}

	// The published value is copied before editing: an in-place edit would stay
	// visible through the published pointer even after a rejected persistence.
	updated := clonePromotionPolicy(existing)
	if v, ok := updates["enabled"]; ok {
		if b, ok := v.(bool); ok {
			updated.Enabled = b
		}
	}
	staged := stageKnowledgePolicyFamily(sm.promotionPolicies)
	staged[name] = &updated
	return commitPolicyFamily(w, lease, &sm.promotionPolicies, staged)
}

// AlterPromotionPolicyDefinition replaces the target and APPLY definition of an existing policy.
func (sm *SchemaManager) AlterPromotionPolicyDefinition(name string, replacement knowledgepolicy.PromotionPolicyDef) error {
	return sm.PolicyWriter().AlterPromotionPolicyDefinition(name, replacement)
}

// AlterPromotionPolicyDefinition is SchemaManager.AlterPromotionPolicyDefinition for this statement.
func (w *PolicyWriter) AlterPromotionPolicyDefinition(name string, replacement knowledgepolicy.PromotionPolicyDef) error {
	sm := w.schema
	lease, admitErr := sm.beginSchemaMutation(context.Background())
	if admitErr != nil {
		return admitErr
	}

	existing, ok := sm.promotionPolicies[name]
	if !ok {
		lease.release()
		return localizedError(localization.StorageSchemaPromotionPolicyNotFound(name), nil)
	}

	if err := sm.validatePromotionRulesLocked(replacement.WhenClauses); err != nil {
		lease.release()
		return err
	}

	replacement.Name = name
	replacement.Enabled = existing.Enabled
	replacement = clonePromotionPolicy(&replacement)
	sort.Strings(replacement.TargetLabels)
	staged := stageKnowledgePolicyFamily(sm.promotionPolicies)
	staged[name] = &replacement
	return commitPolicyFamily(w, lease, &sm.promotionPolicies, staged)
}

// ShowPromotionPolicies returns all stored promotion policies.
func (sm *SchemaManager) ShowPromotionPolicies() []knowledgepolicy.PromotionPolicyDef {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	return sortedPolicyCopies(sm.promotionPolicies, clonePromotionPolicy,
		func(a, b *knowledgepolicy.PromotionPolicyDef) int { return strings.Compare(a.Name, b.Name) })
}

// GetBindingTable returns the current compiled binding table, or nil if not built.
func (sm *SchemaManager) GetBindingTable() *knowledgepolicy.BindingTable {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.bindingTable
}

// SetBindingTable replaces the compiled binding table.
func (sm *SchemaManager) SetBindingTable(bt *knowledgepolicy.BindingTable) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.bindingTable = bt
}

// compileBindingTableLocked compiles a candidate without publishing it.
// Callers propagate errors before persistence and publish only accepted tables.
// REQUIRES: caller owns sm exclusively or holds sm.mu.
func (sm *SchemaManager) compileBindingTableLocked() (*knowledgepolicy.BindingTable, error) {
	return knowledgepolicy.BuildBindingTable(
		sm.decayProfileBundles,
		sm.decayProfileBindings,
		sm.promotionProfiles,
		sm.promotionPolicies,
	)
}

func (sm *SchemaManager) isBundleReferenced(name string) bool {
	for _, b := range sm.decayProfileBindings {
		if b.ProfileRef == name {
			return true
		}
	}
	return false
}

func (sm *SchemaManager) isPromotionProfileReferenced(name string) bool {
	for _, p := range sm.promotionPolicies {
		for _, wc := range p.WhenClauses {
			if wc.ProfileRef == name {
				return true
			}
		}
	}
	return false
}

func (sm *SchemaManager) validateBindingTarget(binding *knowledgepolicy.DecayProfileBinding) error {
	if binding.IsEdge {
		for _, existingBinding := range sm.decayProfileBindings {
			if existingBinding.IsEdge && existingBinding.TargetEdgeType == binding.TargetEdgeType && existingBinding.Name != binding.Name {
				return localizedError(localization.StorageSchemaDecayEdgeBindingConflict(binding.TargetEdgeType, existingBinding.Name), nil)
			}
		}
	} else if !binding.IsWildcard && len(binding.TargetLabels) > 0 {
		targetKey := sortedLabelKey(binding.TargetLabels)
		for _, existingBinding := range sm.decayProfileBindings {
			if !existingBinding.IsEdge && !existingBinding.IsWildcard && sortedLabelKey(existingBinding.TargetLabels) == targetKey && existingBinding.Name != binding.Name {
				return localizedError(localization.StorageSchemaDecayLabelBindingConflict(binding.TargetLabels, existingBinding.Name), nil)
			}
		}
	}

	for _, rule := range binding.PropertyRules {
		if sm.isPropertyInStructuralIndex(binding.TargetLabels, rule.PropertyPath) {
			return localizedError(localization.StorageSchemaDecayStructuralIndexConflict(rule.PropertyPath), nil)
		}
	}

	return nil
}

func (sm *SchemaManager) isPropertyInStructuralIndex(labels []string, property string) bool {
	for _, label := range labels {
		key := label + ":" + property
		if _, ok := sm.rangeIndexes[key]; ok {
			return true
		}
	}
	for _, idx := range sm.compositeIndexes {
		if idx.OwningConstraint != "" {
			continue
		}
		for _, label := range labels {
			if idx.Label != label {
				continue
			}
			for _, prop := range idx.Properties {
				if prop == property {
					return true
				}
			}
		}
	}
	return false
}

func sortedLabelKey(labels []string) string {
	sorted := make([]string, len(labels))
	copy(sorted, labels)
	sort.Strings(sorted)
	return strings.Join(sorted, "\x00")
}

func validateDecayProfileBundle(b *knowledgepolicy.DecayProfileBundle) error {
	if b.Name == "" {
		return localizedError(localization.StorageSchemaDecayProfileBundleNameRequired(), nil)
	}
	if !knowledgepolicy.ValidDecayFunctions[b.Function] {
		return localizedError(localization.StorageSchemaInvalidDecayFunction(b.Function), nil)
	}
	if !knowledgepolicy.ValidScoreFromModes[b.ScoreFrom] {
		return localizedError(localization.StorageSchemaInvalidScoreFromMode(b.ScoreFrom), nil)
	}
	if !knowledgepolicy.ValidScopeTypes[b.Scope] {
		return localizedError(localization.StorageSchemaInvalidScopeType(b.Scope), nil)
	}
	if b.ScoreFrom == knowledgepolicy.ScoreFromCustom && b.ScoreFromProperty == "" {
		return localizedError(localization.StorageSchemaScoreFromPropertyRequired(), nil)
	}
	if b.VisibilityThreshold < 0 || b.VisibilityThreshold > 1 {
		return localizedError(localization.StorageSchemaVisibilityThresholdOutOfRange(b.VisibilityThreshold), nil)
	}
	if b.ScoreFloor < 0 || b.ScoreFloor > 1 {
		return localizedError(localization.StorageSchemaScoreFloorOutOfRange(b.ScoreFloor), nil)
	}
	return nil
}

func validatePromotionProfile(p *knowledgepolicy.PromotionProfileDef) error {
	if p.Name == "" {
		return localizedError(localization.StorageSchemaPromotionProfileNameRequired(), nil)
	}
	if !knowledgepolicy.ValidScopeTypes[p.Scope] {
		return localizedError(localization.StorageSchemaInvalidScopeType(p.Scope), nil)
	}
	if p.Multiplier < 0 {
		return localizedError(localization.StorageSchemaMultiplierNonNegative(p.Multiplier), nil)
	}
	if p.ScoreCap < 0 || p.ScoreCap > 1 {
		return localizedError(localization.StorageSchemaScoreCapOutOfRange(p.ScoreCap), nil)
	}
	if p.ScoreFloor < 0 || p.ScoreFloor > 1 {
		return localizedError(localization.StorageSchemaScoreFloorOutOfRange(p.ScoreFloor), nil)
	}
	return nil
}

// ApplyDecayProfileOptions returns a validated updated bundle without modifying
// the input. Invalid options return an error and the original bundle.
// For example, updated, err := ApplyDecayProfileOptions(bundle,
// map[string]interface{}{"halfLifeSeconds": int64(3600)}) changes its half life.
func ApplyDecayProfileOptions(bundle knowledgepolicy.DecayProfileBundle, updates map[string]interface{}) (knowledgepolicy.DecayProfileBundle, error) {
	updated := bundle
	if err := applyBundleUpdates(&updated, updates); err != nil {
		return bundle, err
	}
	if err := validateDecayProfileBundle(&updated); err != nil {
		return bundle, err
	}
	return updated, nil
}

func applyBundleUpdates(bundle *knowledgepolicy.DecayProfileBundle, updates map[string]interface{}) error {
	for k, v := range updates {
		switch k {
		case "scope":
			scope, ok := v.(string)
			if !ok {
				return localizedError(localization.StorageSchemaInvalidScopeType(v), nil)
			}
			bundle.Scope = knowledgepolicy.ScopeType(scope)
		case "halfLifeSeconds":
			if n, ok := toInt64(v); ok {
				bundle.HalfLifeSeconds = n
			} else {
				return localizedError(localization.CypherKnowledgePolicyInvalidValue(k, fmt.Sprint(v), false), nil)
			}
		case "visibilityThreshold":
			if f, ok := toFloat64(v); ok {
				bundle.VisibilityThreshold = f
			} else {
				return localizedError(localization.CypherKnowledgePolicyInvalidValue(k, fmt.Sprint(v), false), nil)
			}
		case "scoreFloor":
			if f, ok := toFloat64(v); ok {
				bundle.ScoreFloor = f
			} else {
				return localizedError(localization.CypherKnowledgePolicyInvalidValue(k, fmt.Sprint(v), false), nil)
			}
		case "function":
			if s, ok := v.(string); ok {
				fn := knowledgepolicy.DecayFunction(s)
				if !knowledgepolicy.ValidDecayFunctions[fn] {
					return localizedError(localization.StorageSchemaInvalidDecayFunction(s), nil)
				}
				bundle.Function = fn
			} else {
				return localizedError(localization.StorageSchemaInvalidDecayFunction(v), nil)
			}
		case "decayEnabled":
			if b, ok := v.(bool); ok {
				bundle.DecayEnabled = b
			} else {
				return localizedError(localization.StorageSchemaOptionBooleanRequired(k), nil)
			}
		case "enabled":
			if b, ok := v.(bool); ok {
				bundle.Enabled = b
			} else {
				return localizedError(localization.StorageSchemaOptionBooleanRequired(k), nil)
			}
		case "scoreFrom":
			if s, ok := v.(string); ok {
				mode := knowledgepolicy.ScoreFromMode(s)
				if !knowledgepolicy.ValidScoreFromModes[mode] {
					return localizedError(localization.StorageSchemaInvalidScoreFromMode(s), nil)
				}
				bundle.ScoreFrom = mode
			} else {
				return localizedError(localization.StorageSchemaInvalidScoreFromMode(v), nil)
			}
		case "scoreFromProperty":
			if s, ok := v.(string); ok {
				bundle.ScoreFromProperty = s
			} else {
				return localizedError(localization.CypherKnowledgePolicyInvalidValue(k, fmt.Sprint(v), false), nil)
			}
		default:
			return localizedError(localization.StorageSchemaUnknownOption(k), nil)
		}
	}
	return nil
}

// ApplyPromotionProfileOptions returns a validated updated profile without
// modifying the input. Invalid options return an error and the input profile.
//
// Example:
//
//	updated, err := ApplyPromotionProfileOptions(profile, map[string]interface{}{"scoreFloor": 0.5})
func ApplyPromotionProfileOptions(profile knowledgepolicy.PromotionProfileDef, updates map[string]interface{}) (knowledgepolicy.PromotionProfileDef, error) {
	updated := profile
	if err := applyPromotionProfileUpdates(&updated, updates); err != nil {
		return profile, err
	}
	if err := validatePromotionProfile(&updated); err != nil {
		return profile, err
	}
	return updated, nil
}

func applyPromotionProfileUpdates(profile *knowledgepolicy.PromotionProfileDef, updates map[string]interface{}) error {
	for k, v := range updates {
		switch k {
		case "scope":
			scope, ok := v.(string)
			if !ok {
				return localizedError(localization.StorageSchemaInvalidScopeType(v), nil)
			}
			profile.Scope = knowledgepolicy.ScopeType(scope)
		case "multiplier":
			if f, ok := toFloat64(v); ok {
				profile.Multiplier = f
			} else {
				return localizedError(localization.CypherKnowledgePolicyInvalidValue(k, fmt.Sprint(v), false), nil)
			}
		case "scoreFloor":
			if f, ok := toFloat64(v); ok {
				profile.ScoreFloor = f
			} else {
				return localizedError(localization.CypherKnowledgePolicyInvalidValue(k, fmt.Sprint(v), false), nil)
			}
		case "scoreCap":
			if f, ok := toFloat64(v); ok {
				profile.ScoreCap = f
			} else {
				return localizedError(localization.CypherKnowledgePolicyInvalidValue(k, fmt.Sprint(v), false), nil)
			}
		case "enabled":
			if b, ok := v.(bool); ok {
				profile.Enabled = b
			} else {
				return localizedError(localization.StorageSchemaOptionBooleanRequired(k), nil)
			}
		default:
			return localizedError(localization.StorageSchemaUnknownOption(k), nil)
		}
	}
	return nil
}

func toInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case float64:
		return int64(n), true
	default:
		return 0, false
	}
}

func toFloat64(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	default:
		return 0, false
	}
}

// sortedPolicyCopies is the owned, deterministic SHOW projection shared by
// every policy family. The caller holds schema.mu; clone retains each family's
// value ownership and receives the stored pointer, so no definition is copied
// into a callback argument and a definition that holds no reference fields is
// copied straight from the stored pointer (nil clone). The sort compares and
// swaps the stored pointers, so the only definition-sized buffer is the
// returned slice itself. The typed sort avoids reflection and auxiliary key
// slices.
func sortedPolicyCopies[T any](stored map[string]*T, clone func(*T) T, compare func(*T, *T) int) []T {
	refs := make([]*T, 0, len(stored))
	for _, value := range stored {
		refs = append(refs, value)
	}
	slices.SortFunc(refs, compare)
	out := make([]T, len(refs))
	if clone == nil {
		for i, ref := range refs {
			out[i] = *ref
		}
	} else {
		for i, ref := range refs {
			out[i] = clone(ref)
		}
	}
	return out
}
