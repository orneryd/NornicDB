// Package storage - Constraint validation when constraints are created.
package storage

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/ctxsort"
	"github.com/orneryd/nornicdb/pkg/localization"
)

func newLocalizedConstraintViolation(constraintType ConstraintType, label string, properties []string, message localization.Message, cause error) *ConstraintViolationError {
	return &ConstraintViolationError{
		Type:       constraintType,
		Label:      label,
		Properties: properties,
		Message:    message.Fallback,
		Cause:      localizedError(message, cause),
	}
}

// ValidateConstraintOnCreationForEngine validates constraints using the Engine interface.
// This allows callers (like Cypher) to validate through wrapper engines (namespaced, WAL, etc.).
func ValidateConstraintOnCreationForEngine(ctx context.Context, engine Engine, c Constraint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.EffectiveEntityType() == ConstraintEntityRelationship {
		return validateRelationshipConstraintOnCreationForEngine(ctx, engine, c)
	}
	switch c.Type {
	case ConstraintUnique:
		return validateUniqueConstraintOnCreationWithEngine(ctx, engine, c)
	case ConstraintNodeKey:
		return validateNodeKeyConstraintOnCreationWithEngine(ctx, engine, c)
	case ConstraintExists:
		return validateExistenceConstraintOnCreationWithEngine(ctx, engine, c)
	case ConstraintTemporal:
		return validateTemporalConstraintOnCreationWithEngine(ctx, engine, c)
	case ConstraintDomain:
		return validateDomainConstraintOnCreationForEngine(ctx, engine, c)
	default:
		return localizedError(localization.StorageValidationUnknownConstraintType(string(c.Type)), nil)
	}
}

// RefreshUniqueConstraintValuesForEngine rebuilds single-property UNIQUE value
// caches from the engine during preparation. A failed or canceled rebuild
// preserves existing caches; successful publication marks every selected cache complete.
func RefreshUniqueConstraintValuesForEngine(ctx context.Context, engine Engine, schema *SchemaManager) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if engine == nil || schema == nil {
		return nil
	}

	if err := schema.mu.RLockContext(ctx); err != nil {
		return err
	}
	uniqueConstraints := make([]*UniqueConstraint, 0, len(schema.uniqueConstraints))
	var cancellation bulkReadCancellation
	for _, uc := range schema.uniqueConstraints {
		if err := cancellation.check(ctx); err != nil {
			schema.mu.RUnlock()
			return err
		}
		uniqueConstraints = append(uniqueConstraints, uc)
	}
	schema.mu.RUnlock()
	return refreshUniqueConstraintValues(ctx, engine, schema, uniqueConstraints)
}

// RefreshUniqueConstraintValuesForConstraintsForEngine rebuilds the value
// caches of just the given single-property UNIQUE constraints (other
// constraint types are ignored) and marks them complete, so writes validate
// through the cache instead of the label-scan fallback. Used after a
// constraint contract with IS UNIQUE entries is admitted: refreshing only the
// contract's own constraints keeps a schema of many contracts from rescanning
// every constrained label on each DDL.
func RefreshUniqueConstraintValuesForConstraintsForEngine(ctx context.Context, engine Engine, schema *SchemaManager, constraints []Constraint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if engine == nil || schema == nil {
		return nil
	}

	if err := schema.mu.RLockContext(ctx); err != nil {
		return err
	}
	uniqueConstraints := make([]*UniqueConstraint, 0, len(constraints))
	selected := make(map[*UniqueConstraint]struct{}, len(constraints))
	var cancellation bulkReadCancellation
	for _, c := range constraints {
		if err := cancellation.check(ctx); err != nil {
			schema.mu.RUnlock()
			return err
		}
		if c.Type != ConstraintUnique || c.EntityType == ConstraintEntityRelationship || len(c.Properties) != 1 {
			continue
		}
		if uc, ok := schema.uniqueConstraints[nodePropertyKey{label: c.Label, property: c.Properties[0]}]; ok {
			if _, duplicate := selected[uc]; duplicate {
				continue
			}
			selected[uc] = struct{}{}
			uniqueConstraints = append(uniqueConstraints, uc)
		}
	}
	schema.mu.RUnlock()
	return refreshUniqueConstraintValues(ctx, engine, schema, uniqueConstraints)
}

func refreshUniqueConstraintValues(ctx context.Context, engine Engine, schema *SchemaManager, uniqueConstraints []*UniqueConstraint) error {
	if len(uniqueConstraints) == 0 {
		return nil
	}

	// Build privately: a failed preparation must preserve every live cache.
	staged := make(map[nodePropertyKey]*UniqueConstraint, len(uniqueConstraints))
	for _, uc := range uniqueConstraints {
		if err := ctx.Err(); err != nil {
			return err
		}
		staged[nodePropertyKey{label: uc.Label, property: uc.Property}] = &UniqueConstraint{
			Name: uc.Name, Label: uc.Label, Property: uc.Property,
			index: &CompositeIndex{Label: uc.Label, Properties: []string{uc.Property}},
		}
	}

	// Only the labels that carry a UNIQUE constraint are read, each through
	// the label-scoped stream with just the constrained properties decoded:
	// a refresh in one database never scans the whole server (AllNodes).
	propertiesByLabel := make(map[string][]string)
	labels := make([]string, 0)
	var cancellation bulkReadCancellation
	for _, uc := range uniqueConstraints {
		if err := cancellation.check(ctx); err != nil {
			return err
		}
		if _, ok := propertiesByLabel[uc.Label]; !ok {
			labels = append(labels, uc.Label)
		}
		if !slices.Contains(propertiesByLabel[uc.Label], uc.Property) {
			propertiesByLabel[uc.Label] = append(propertiesByLabel[uc.Label], uc.Property)
		}
	}
	if err := ctxsort.Sort(ctx, labels, strings.Compare, false); err != nil {
		return err
	}
	for _, label := range labels {
		properties := propertiesByLabel[label]
		var violation error
		// This prospective scan belongs to the caller preparing the definition.
		err := StreamStoredNodesByLabelProjected(ctx, engine, label, properties, func(node *Node) error {
			if node == nil {
				return nil
			}
			// Pinned by docs/plans/consumer-pinned-error-contract-plan.md §2.3 and
			// TestRefreshUniqueConstraint_KeepsPrefixedIDs_UnderNamespacedEngine. Removing
			// EnsureNodeIDDatabasePrefixForEngine re-introduces a known false-UNIQUE failure
			// mode for namespaced engines (the cache holds unprefixed IDs while transaction
			// commit validation passes prefixed IDs).
			storageNodeID := EnsureNodeIDDatabasePrefixForEngine(engine, node.ID)
			for _, propName := range properties {
				propValue, ok := node.Properties[propName]
				if !ok {
					continue
				}
				constraint := staged[nodePropertyKey{label: label, property: propName}]
				// Nodes that share a value under an accepted definition are all filed as its
				// holders, as at any other start.
				if _, err := constraint.checkValue(ctx, propValue, storageNodeID, pendingWriteView{}); err != nil && ctx.Value(acceptedDefinitionKey{}) == nil {
					violation = localizedError(localization.StorageValidationRefreshUniqueFailed(err), err)
					return violation
				}
				if err := constraint.index.IndexNode(ctx, storageNodeID, node.Properties); err != nil {
					return err
				}
			}
			return nil
		})
		if violation != nil {
			return violation
		}
		if err != nil {
			return localizedError(localization.StorageValidationRefreshUniqueScanFailed(err), err)
		}
	}

	// Acquire all publication locks before replacing any cache. Once admitted,
	// the local map swaps complete as one publication without cancellation.
	if err := schema.mu.LockContext(ctx); err != nil {
		return err
	}
	defer schema.mu.Unlock()
	// The unlocked scan may have reentered schema DDL. Never publish a
	// captured cache after its canonical constraint was dropped or replaced.
	for _, uc := range uniqueConstraints {
		if err := ctx.Err(); err != nil {
			return err
		}
		if schema.uniqueConstraints[nodePropertyKey{label: uc.Label, property: uc.Property}] != uc {
			return ErrConflict
		}
	}
	locked := 0
	defer func() {
		for _, uc := range uniqueConstraints[:locked] {
			uc.index.mu.Unlock()
		}
	}()
	for _, uc := range uniqueConstraints {
		if err := uc.index.mu.LockContext(ctx); err != nil {
			return err
		}
		locked++
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, uc := range uniqueConstraints {
		idx := uc.index
		stagedIndex := staged[nodePropertyKey{label: uc.Label, property: uc.Property}].index
		idx.values, idx.sharedValues = stagedIndex.values, stagedIndex.sharedValues
		idx.fractions = stagedIndex.fractions
		schema.putInByHandLocked(idx)
		idx.incompleteValues = nil
		idx.sortedNonNilKeys = nil
		idx.keysDirty = true
		idx.keyChanges, idx.keyBuild = sortedKeyChanges{}, nil
		idx.orderedRevision++
		idx.markFilled()
	}
	return nil
}

// isValueInAllowedList checks if a value matches any in the allowed values list.
func isValueInAllowedList(value interface{}, allowedValues []interface{}) bool {
	for _, allowed := range allowedValues {
		if compareValues(value, allowed) {
			return true
		}
	}
	return false
}

// constraintCreationNodes owns the stored-node population and localized read
// failure for creation-time integrity checks. The preparing caller owns this lifetime;
// statement cancellation must not interrupt an integrity scan after acceptance.
func constraintCreationNodes(ctx context.Context, engine Engine, label string) ([]*Node, error) {
	nodes, err := GetStoredNodesByLabel(ctx, engine, label)
	if err != nil {
		return nil, localizedError(localization.StorageValidationScanNodesFailed(err), err)
	}
	return nodes, nil
}

// validateDomainConstraintOnCreationForEngine validates that all existing nodes satisfy the domain constraint.
func validateDomainConstraintOnCreationForEngine(ctx context.Context, engine Engine, c Constraint) error {
	if len(c.Properties) != 1 {
		return localizedError(localization.StorageValidationDomainPropertyCount(len(c.Properties)), nil)
	}
	if len(c.AllowedValues) == 0 {
		return localizedError(localization.StorageValidationDomainAllowedValuesRequired(), nil)
	}

	property := c.Properties[0]

	nodes, err := constraintCreationNodes(ctx, engine, c.Label)
	if err != nil {
		return err
	}

	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		value := node.Properties[property]
		if value == nil {
			continue // NULL is valid for domain constraints
		}
		if !isValueInAllowedList(value, c.AllowedValues) {
			message := localization.StorageValidationDomainNodeInvalid(string(node.ID), property, value, c.AllowedValues)
			return newLocalizedConstraintViolation(ConstraintDomain, c.Label, []string{property}, message, nil)
		}
	}

	return nil
}

// validateUniqueConstraintOnCreation checks all existing nodes for duplicates.
func validateUniqueConstraintOnCreationWithEngine(ctx context.Context, engine Engine, c Constraint) error {
	if len(c.Properties) > 1 {
		return validateNodeKeyConstraintOnCreationWithEngine(ctx, engine, c)
	}
	if len(c.Properties) != 1 {
		return localizedError(localization.StorageValidationUniquePropertyCount(len(c.Properties)), nil)
	}

	property := c.Properties[0]
	seen := make(constraintCreationValues)

	// Scan all nodes with this label
	nodes, err := constraintCreationNodes(ctx, engine, c.Label)
	if err != nil {
		return err
	}

	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		value := node.Properties[property]
		if value == nil {
			continue // NULL values don't violate uniqueness
		}

		// Constraint-creation validation is a context-free native Go API.
		if existingNodeID, found, err := seen.add(ctx, string(node.ID), []interface{}{value}); err != nil {
			return err
		} else if found {
			message := localization.StorageValidationNodeUniqueDuplicate(string(existingNodeID), string(node.ID), property, value)
			return newLocalizedConstraintViolation(ConstraintUnique, c.Label, []string{property}, message, &sharedValueError{string(existingNodeID), string(node.ID)})
		}

	}

	return nil
}

// validateNodeKeyConstraintOnCreation checks all existing nodes for duplicate composite keys.
func validateNodeKeyConstraintOnCreationWithEngine(ctx context.Context, engine Engine, c Constraint) error {
	if len(c.Properties) < 1 {
		return localizedError(localization.StorageValidationNodeKeyPropertyRequired(), nil)
	}

	seen := make(constraintCreationValues)
	var duplicate error // of an accepted definition, whose other nodes may still miss a property

	nodes, err := constraintCreationNodes(ctx, engine, c.Label)
	if err != nil {
		return err
	}

	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Extract all property values
		values := make([]interface{}, len(c.Properties))
		hasAllValues := true

		for i, prop := range c.Properties {
			val := node.Properties[prop]
			if val == nil {
				if c.Type == ConstraintUnique {
					hasAllValues = false
					break
				}
				message := localization.StorageValidationNodeKeyNullCreation(string(node.ID), prop)
				return newLocalizedConstraintViolation(ConstraintNodeKey, c.Label, c.Properties, message, nil)
			}
			values[i] = val
		}

		if !hasAllValues {
			continue
		}

		// Constraint-creation validation is a context-free native Go API.
		if existingID, found, err := seen.add(ctx, string(node.ID), values); err != nil {
			return err
		} else if found {
			message := localization.StorageValidationNodeKeyDuplicateCreation(existingID, string(node.ID), c.Properties, values)
			if c.Type == ConstraintUnique {
				message = localization.StorageValidationNodeCompositeKeyExisting(c.Properties, values, existingID)
			}
			violation := newLocalizedConstraintViolation(c.Type, c.Label, c.Properties, message, &sharedValueError{existingID, string(node.ID)})
			if ctx.Value(acceptedDefinitionKey{}) == nil {
				return violation
			}
			if duplicate == nil {
				duplicate = violation
			}
		}

	}

	return duplicate
}

// validateExistenceConstraintOnCreation checks all existing nodes have the required property.
func validateExistenceConstraintOnCreationWithEngine(ctx context.Context, engine Engine, c Constraint) error {
	if len(c.Properties) != 1 {
		return localizedError(localization.StorageValidationExistsPropertyCount(len(c.Properties)), nil)
	}

	property := c.Properties[0]

	nodes, err := constraintCreationNodes(ctx, engine, c.Label)
	if err != nil {
		return err
	}

	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		value := node.Properties[property]
		if value == nil {
			message := localization.StorageValidationNodeExistsMissingCreation(string(node.ID), property)
			return newLocalizedConstraintViolation(ConstraintExists, c.Label, []string{property}, message, nil)
		}
	}

	return nil
}

// validateTemporalConstraintOnCreationWithEngine enforces no-overlap for temporal intervals.
// Every property before the trailing (valid_from, valid_to) pair forms the
// grouping key (see temporalKeySpec).
func validateTemporalConstraintOnCreationWithEngine(ctx context.Context, engine Engine, c Constraint) error {
	spec, ok := splitTemporalKeySpec(c.Properties)
	if !ok {
		return localizedError(localization.StorageValidationTemporalPropertiesAtLeastThree(), nil)
	}

	nodes, err := constraintCreationNodes(ctx, engine, c.Label)
	if err != nil {
		return err
	}

	groups := temporalCreationGroups{spec: spec}
	byKey := make(map[int][]temporalInterval)
	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		keyVal, missing := spec.keyValue(node.Properties)
		if missing != "" {
			message := localization.StorageValidationTemporalNodeKeyNullCreation(string(node.ID), missing)
			return newLocalizedConstraintViolation(ConstraintTemporal, c.Label, c.Properties, message, nil)
		}
		key := groups.groupFor(keyVal)

		interval, ok := spec.interval(node.Properties)
		if !ok {
			return temporalBoundsViolation(c, node.Properties)
		}
		interval.nodeID = node.ID
		byKey[key] = append(byKey[key], interval)
	}

	for _, intervals := range byKey {
		if err := ctx.Err(); err != nil {
			return err
		}
		sort.Slice(intervals, func(i, j int) bool {
			return intervals[i].start.Before(intervals[j].start)
		})
		for i := 1; i < len(intervals); i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			prev := intervals[i-1]
			curr := intervals[i]
			if intervalsOverlap(prev, curr) {
				message := localization.StorageValidationTemporalNodesOverlapCreation(string(prev.nodeID), string(curr.nodeID))
				return newLocalizedConstraintViolation(ConstraintTemporal, c.Label, c.Properties, message, nil)
			}
		}
	}

	return nil
}

// RelationshipConstraint represents a constraint on relationship properties.
type RelationshipConstraint struct {
	Name       string
	Type       ConstraintType
	RelType    string // Relationship type (e.g., "KNOWS", "FOLLOWS")
	Properties []string
}

// ValidateRelationshipConstraint validates relationship property constraints
// while ctx owns preparation, before the new constraint is accepted.
func (b *BadgerEngine) ValidateRelationshipConstraint(ctx context.Context, rc RelationshipConstraint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	switch rc.Type {
	case ConstraintUnique:
		return b.validateUniqueRelationshipConstraint(ctx, rc)
	case ConstraintExists:
		return b.validateExistenceRelationshipConstraint(ctx, rc)
	default:
		return localizedError(localization.StorageValidationRelationshipConstraintTypeUnsupported(string(rc.Type)), nil)
	}
}

// validateUniqueRelationshipConstraint checks relationship property uniqueness
// over the edges of rc.RelType only (streamed from the edge type index).
func (b *BadgerEngine) validateUniqueRelationshipConstraint(ctx context.Context, rc RelationshipConstraint) error {
	if len(rc.Properties) != 1 {
		return localizedError(localization.StorageValidationRelationshipUniquePropertyCount(), nil)
	}
	return runRelEdgeCheck(ctx, b, rc.RelType, newRelUniquenessCheck(ctx, Constraint{
		Type:       ConstraintUnique,
		Label:      rc.RelType,
		Properties: rc.Properties,
	}))
}

// validateExistenceRelationshipConstraint checks required relationship
// properties over the edges of rc.RelType only.
func (b *BadgerEngine) validateExistenceRelationshipConstraint(ctx context.Context, rc RelationshipConstraint) error {
	if len(rc.Properties) != 1 {
		return localizedError(localization.StorageValidationRelationshipExistsPropertyCount(), nil)
	}
	property := rc.Properties[0]
	return runRelEdgeCheck(ctx, b, rc.RelType, relEdgeCheck{visit: ofType(rc.RelType, func(edge *Edge) error {
		if edge.Properties[property] == nil {
			message := localization.StorageValidationRelationshipExistsMissing(string(edge.ID), property)
			return newLocalizedConstraintViolation(ConstraintExists, rc.RelType, []string{property}, message, nil)
		}
		return nil
	})})
}

// PropertyTypeConstraint represents a type constraint on properties.
type PropertyTypeConstraint struct {
	Name         string               `json:"name"`
	EntityType   ConstraintEntityType `json:"entity_type,omitempty"` // defaults to NODE when empty
	Label        string               `json:"label"`                 // label for nodes, relationship type for relationships
	Property     string               `json:"property"`
	ExpectedType PropertyType         `json:"expected_type"`
}

// EffectiveEntityType returns the entity type, defaulting to NODE for backward compatibility.
func (c PropertyTypeConstraint) EffectiveEntityType() ConstraintEntityType {
	if c.EntityType == "" {
		return ConstraintEntityNode
	}
	return c.EntityType
}

// PropertyType represents the expected type of a property.
type PropertyType string

const (
	PropertyTypeString   PropertyType = "STRING"
	PropertyTypeInteger  PropertyType = "INTEGER"
	PropertyTypeFloat    PropertyType = "FLOAT"
	PropertyTypeBoolean  PropertyType = "BOOLEAN"
	PropertyTypeDate     PropertyType = "DATE"
	PropertyTypeDateTime PropertyType = "DATETIME" // Legacy alias for zoned datetime
	// Neo4j temporal property type constraints.
	PropertyTypeZonedDateTime PropertyType = "ZONED DATETIME"
	PropertyTypeLocalDateTime PropertyType = "LOCAL DATETIME"
	PropertyTypeLocalTime     PropertyType = "LOCAL TIME"
	PropertyTypeZonedTime     PropertyType = "ZONED TIME"
	PropertyTypeDuration      PropertyType = "DURATION"
	PropertyTypePoint         PropertyType = "POINT"
)

// PropertyTypeUnionSeparator separates the member types of a union property
// type ("STRING | INTEGER", Neo4j's normalized spelling): a value satisfies
// the union when it satisfies any member.
const PropertyTypeUnionSeparator = " | "

// typedPropertyKinds is the TypedPropertyValue kind each typed scalar
// property type requires.
var typedPropertyKinds = map[PropertyType]string{
	PropertyTypeLocalTime: "local-time",
	PropertyTypeZonedTime: "time",
	PropertyTypeDuration:  "duration",
	PropertyTypePoint:     "point",
}

// ValidatePropertyType checks if a value matches the expected type: one
// property type, LIST<T NOT NULL>, or a union of them (any member).
// Handles JSON/MessagePack serialization quirks where integers become float64.
func ValidatePropertyType(value interface{}, expectedType PropertyType) error {
	if value == nil {
		return nil // NULL is valid for any type
	}
	if members := strings.Split(string(expectedType), PropertyTypeUnionSeparator); len(members) > 1 {
		for _, member := range members {
			if validateSinglePropertyType(value, PropertyType(member)) == nil {
				return nil
			}
		}
		return localizedError(localization.StorageValidationExpectedType(string(expectedType), fmt.Sprintf("%T", value)), nil)
	}
	return validateSinglePropertyType(value, expectedType)
}

// validateSinglePropertyType checks a non-null value against one property
// type (not a union).
func validateSinglePropertyType(value interface{}, expectedType PropertyType) error {
	if kind, typed := typedPropertyKinds[expectedType]; typed {
		if propertyValueKind(value) == kind {
			return nil
		}
		return localizedError(localization.StorageValidationExpectedType(string(expectedType), fmt.Sprintf("%T", value)), nil)
	}
	switch expectedType {
	case PropertyTypeString:
		if _, ok := value.(string); !ok {
			return localizedError(localization.StorageValidationExpectedType("STRING", fmt.Sprintf("%T", value)), nil)
		}
	case PropertyTypeInteger:
		switch v := value.(type) {
		case int, int32, int64:
			return nil
		case float64:
			// JSON/MessagePack deserializes integers as float64
			// Accept if it's a whole number
			if v == float64(int64(v)) {
				return nil
			}
			return localizedError(localization.StorageValidationExpectedType("INTEGER", fmt.Sprintf("%T", value)), nil)
		case float32:
			// Also check float32 for whole numbers
			if v == float32(int32(v)) {
				return nil
			}
			return localizedError(localization.StorageValidationExpectedType("INTEGER", fmt.Sprintf("%T", value)), nil)
		default:
			return localizedError(localization.StorageValidationExpectedType("INTEGER", fmt.Sprintf("%T", value)), nil)
		}
	case PropertyTypeFloat:
		switch value.(type) {
		case float32, float64:
			return nil
		default:
			return localizedError(localization.StorageValidationExpectedType("FLOAT", fmt.Sprintf("%T", value)), nil)
		}
	case PropertyTypeBoolean:
		if _, ok := value.(bool); !ok {
			return localizedError(localization.StorageValidationExpectedType("BOOLEAN", fmt.Sprintf("%T", value)), nil)
		}
	case PropertyTypeDate:
		if propertyValueKind(value) == "date" {
			return nil
		}
		switch v := value.(type) {
		case time.Time:
			return nil
		case string:
			if _, err := time.Parse("2006-01-02", strings.TrimSpace(v)); err == nil {
				return nil
			}
			return localizedError(localization.StorageValidationExpectedType("DATE", fmt.Sprintf("%T", value)), nil)
		default:
			return localizedError(localization.StorageValidationExpectedType("DATE", fmt.Sprintf("%T", value)), nil)
		}
	case PropertyTypeDateTime, PropertyTypeZonedDateTime:
		if propertyValueKind(value) == "zoned-date-time" {
			return nil
		}
		switch v := value.(type) {
		case time.Time:
			return nil
		case string:
			if isZonedDateTimeString(v) {
				return nil
			}
			return localizedError(localization.StorageValidationExpectedType("ZONED DATETIME", fmt.Sprintf("%T", value)), nil)
		default:
			return localizedError(localization.StorageValidationExpectedType("ZONED DATETIME", fmt.Sprintf("%T", value)), nil)
		}
	case PropertyTypeLocalDateTime:
		if propertyValueKind(value) == "local-date-time" {
			return nil
		}
		switch v := value.(type) {
		case string:
			if isLocalDateTimeString(v) {
				return nil
			}
			return localizedError(localization.StorageValidationExpectedType("LOCAL DATETIME", fmt.Sprintf("%T", value)), nil)
		default:
			return localizedError(localization.StorageValidationExpectedType("LOCAL DATETIME", fmt.Sprintf("%T", value)), nil)
		}
	default:
		if element, ok := ListElementPropertyType(expectedType); ok {
			return validateListPropertyType(value, expectedType, element)
		}
		return localizedError(localization.StorageValidationUnknownPropertyType(string(expectedType)), nil)
	}

	return nil
}

// ListPropertyType returns the canonical LIST<T NOT NULL> property type for a
// scalar element type.
func ListPropertyType(element PropertyType) PropertyType {
	return PropertyType("LIST<" + string(element) + " NOT NULL>")
}

// ListElementPropertyType reports the element type of a LIST<T NOT NULL>
// property type.
func ListElementPropertyType(pt PropertyType) (PropertyType, bool) {
	s := string(pt)
	if !strings.HasPrefix(s, "LIST<") || !strings.HasSuffix(s, " NOT NULL>") {
		return "", false
	}
	element := PropertyType(strings.TrimSuffix(strings.TrimPrefix(s, "LIST<"), " NOT NULL>"))
	if element == "" {
		return "", false
	}
	return element, true
}

func validateListPropertyType(value interface{}, listType, element PropertyType) error {
	rv := reflect.ValueOf(value)
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return localizedError(localization.StorageValidationExpectedType(string(listType), fmt.Sprintf("%T", value)), nil)
	}
	for i := 0; i < rv.Len(); i++ {
		item := rv.Index(i).Interface()
		if item == nil {
			return localizedError(localization.StorageValidationExpectedType(string(listType), "list containing null"), nil)
		}
		if err := ValidatePropertyType(item, element); err != nil {
			return localizedError(localization.StorageValidationExpectedType(string(listType), fmt.Sprintf("list containing %T", item)), nil)
		}
	}
	return nil
}

func propertyValueKind(value interface{}) string {
	typed, ok := value.(TypedPropertyValue)
	if !ok {
		return ""
	}
	return typed.PropertyValueKind()
}

func isZonedDateTimeString(raw string) bool {
	s := strings.TrimSpace(strings.Trim(raw, "'\""))
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
	} {
		if _, err := time.Parse(layout, s); err == nil {
			return true
		}
	}
	return false
}

func isLocalDateTimeString(raw string) bool {
	s := strings.TrimSpace(strings.Trim(raw, "'\""))
	for _, layout := range []string{
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	} {
		if _, err := time.Parse(layout, s); err == nil {
			return true
		}
	}
	return false
}

// ValidatePropertyTypeConstraintOnCreationForEngine validates type constraints using Engine.
func ValidatePropertyTypeConstraintOnCreationForEngine(ctx context.Context, engine Engine, ptc PropertyTypeConstraint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ptc.EffectiveEntityType() == ConstraintEntityRelationship {
		return validateRelPropertyTypeOnCreationForEngine(ctx, engine, ptc)
	}

	// The stored type scan belongs to the caller preparing the constraint.
	nodes, err := GetStoredNodesByLabel(ctx, engine, ptc.Label)
	if err != nil {
		return localizedError(localization.StorageValidationScanNodesFailed(err), err)
	}

	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		value := node.Properties[ptc.Property]
		if err := ValidatePropertyType(value, ptc.ExpectedType); err != nil {
			return localizedError(localization.StorageValidationNodePropertyInvalid(string(node.ID), ptc.Property, err), err)
		}
	}

	return nil
}

// validateRelPropertyTypeOnCreationForEngine validates property type
// constraints on relationships, streaming only the edges of ptc.Label.
func validateRelPropertyTypeOnCreationForEngine(ctx context.Context, engine Engine, ptc PropertyTypeConstraint) error {
	return runRelEdgeCheck(ctx, engine, ptc.Label, newRelPropertyTypeCheck(ptc))
}
