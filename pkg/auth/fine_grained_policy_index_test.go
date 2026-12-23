package auth

import (
	"fmt"
	"testing"
)

// fgacLinearDecision is the frozen pre-optimisation Decision: it scans every
// grant assigned to the action with Scope.matches. It is the oracle for the
// compiled grant index, so any rule the index skips or adds is a regression.
func fgacLinearDecision(a FineGrainedAccess, actionID string, resource FineGrainedResource) (allowed, denied bool) {
	action, known := a.actions[actionID]
	if !known || !resource.validFor(action) {
		return false, false
	}
	if a.boostedDatabase != "" && a.boostedDatabase == resource.DatabaseID && boostedGraphAction(actionID, action) {
		return true, false
	}
	for _, definition := range a.grants[actionID] {
		if definition.Scope.matches(resource, a.nativeABAC, a.nativeTags) {
			if definition.Deny {
				return false, true
			}
			allowed = true
		}
	}
	return allowed, false
}

type fgacEquivalenceAccess struct {
	name   string
	access FineGrainedAccess
}

type fgacEquivalenceResource struct {
	resource FineGrainedResource
	tags     []string
}

// fgacEquivalencePolicy compiles one catalog that carries every decision
// dimension the index must preserve: the 170 single-property grants of the
// reported workload, wildcard type and property grants, multilabel grants,
// entity-specific grants, predicates (including NATIVE TAG), denials on node,
// relationship, database and DBMS scopes, property patterns, a home-database
// grant, legacy privilege bindings and two databases.
func fgacEquivalencePolicy(t *testing.T) *FineGrainedPolicy {
	t.Helper()
	definitions := []FineGrainedEntitlement{
		{ID: "person-traverse", Action: "graph.node.traverse", Scope: FineGrainedScope{
			Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Person"}}},
		{ID: "node-traverse-wildcard-types", Action: "graph.node.traverse", Scope: FineGrainedScope{
			Kind: FineGrainedNode, DatabaseID: "db"}},
		{ID: "node-traverse-home", Action: "graph.node.traverse", Scope: FineGrainedScope{
			Kind: FineGrainedNode, HomeDatabase: true}},
		{ID: "node-traverse-native-tag", Action: "graph.node.traverse", Scope: FineGrainedScope{
			Kind: FineGrainedNode, DatabaseID: "other",
			Predicate: &FineGrainedPredicate{Property: "department", Operator: "NATIVE TAG"}}},
		{ID: "node-read-wildcard", Action: "graph.node.property.read", Scope: FineGrainedScope{
			Kind: FineGrainedNode, DatabaseID: "other"}},
		{ID: "document-title", Action: "graph.node.property.read", Scope: FineGrainedScope{
			Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Tracked", "Document"},
			Properties: []string{"title", "slug"}}},
		{ID: "document-entity-title", Action: "graph.node.property.read", Scope: FineGrainedScope{
			Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Document"},
			EntityIDs: []string{"doc-1"}, Properties: []string{"title"}}},
		{ID: "document-published", Action: "graph.node.property.read", Scope: FineGrainedScope{
			Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Document"},
			Predicate: &FineGrainedPredicate{Property: "status", Operator: "=", Value: "published"}}},
		{ID: "deny-document-title", Action: "graph.node.property.read", Deny: true, Scope: FineGrainedScope{
			Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Document"},
			Properties: []string{"title"}}},
		{ID: "deny-draft-other", Action: "graph.node.property.read", Deny: true, Scope: FineGrainedScope{
			Kind: FineGrainedNode, DatabaseID: "other",
			Predicate: &FineGrainedPredicate{Property: "status", Operator: "=", Value: "draft"}}},
		{ID: "node-embedding-read", Action: "graph.node.embedding.read", Scope: FineGrainedScope{
			Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Person"}}},
		{ID: "relationship-traverse-knows", Action: "graph.relationship.traverse", Scope: FineGrainedScope{
			Kind: FineGrainedRelationship, DatabaseID: "db", Types: []string{"KNOWS"}}},
		{ID: "relationship-read-since", Action: "graph.relationship.property.read", Scope: FineGrainedScope{
			Kind: FineGrainedRelationship, DatabaseID: "db", Types: []string{"KNOWS"},
			Properties: []string{"since"}}},
		{ID: "relationship-read-wildcard", Action: "graph.relationship.property.read", Scope: FineGrainedScope{
			Kind: FineGrainedRelationship, DatabaseID: "other"}},
		{ID: "deny-relationship-weight", Action: "graph.relationship.property.read", Deny: true,
			Scope: FineGrainedScope{
				Kind: FineGrainedRelationship, DatabaseID: "other", Types: []string{"BLOCKS"},
				Properties: []string{"weight"}}},
		{ID: "database-access-db", Action: "database.access", Scope: FineGrainedScope{
			Kind: FineGrainedDatabase, DatabaseID: "db"}},
		{ID: "database-access-wildcard", Action: "database.access", Scope: FineGrainedScope{
			Kind: FineGrainedDatabase}},
		{ID: "deny-database-access-other", Action: "database.access", Deny: true, Scope: FineGrainedScope{
			Kind: FineGrainedDatabase, DatabaseID: "other"}},
		{ID: "transaction-show-db", Action: "database.transaction.show", Scope: FineGrainedScope{
			Kind: FineGrainedDatabase, DatabaseID: "db", Properties: []string{"tx-1"}}},
		{ID: "procedure-execute-pattern", Action: "dbms.procedure.execute", Scope: FineGrainedScope{
			Kind: FineGrainedDBMS, PropertyPatterns: []string{"db.*", "app.index"}}},
		{ID: "deny-procedure-drop", Action: "dbms.procedure.execute", Deny: true, Scope: FineGrainedScope{
			Kind: FineGrainedDBMS, Properties: []string{"db.drop"}}},
		{ID: "security-policy-manage", Action: "dbms.security.policy.manage", Scope: FineGrainedScope{
			Kind: FineGrainedDBMS}},
	}
	reader := []string{
		"person-traverse", "node-traverse-wildcard-types", "node-traverse-home", "node-traverse-native-tag",
		"node-read-wildcard", "document-title", "document-entity-title", "document-published",
		"node-embedding-read", "relationship-traverse-knows", "relationship-read-since",
		"relationship-read-wildcard", "database-access-db", "database-access-wildcard",
		"transaction-show-db", "procedure-execute-pattern", "security-policy-manage",
	}
	for index := 0; index < fgacBenchPropertyCount; index++ {
		id := fmt.Sprintf("field-read-%03d", index)
		reader = append(reader, id)
		definitions = append(definitions, FineGrainedEntitlement{
			ID: id, Action: "graph.node.property.read",
			Scope: FineGrainedScope{
				Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Person"},
				Properties: []string{fgacBenchProperty(index)},
			},
		})
	}
	policy, err := CompileFineGrainedPolicy(FineGrainedCoreActions(), FineGrainedCatalog{
		Definitions: definitions,
		Assignments: map[string][]string{
			"reader": reader,
			"denied": {"deny-document-title", "deny-draft-other", "deny-relationship-weight", "deny-database-access-other", "deny-procedure-drop"},
		},
		Privileges: []FineGrainedPrivilege{{
			Name: "legacy-person-status", Role: "legacy", Key: "legacy-key",
			Entitlements: []FineGrainedEntitlement{{
				Action: "graph.node.property.read",
				Scope: FineGrainedScope{
					Kind: FineGrainedNode, DatabaseID: "other", Types: []string{"Person"},
					Properties: []string{"status"},
				},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("compile equivalence catalog: %v", err)
	}
	return policy
}

func fgacEquivalenceAccesses(t *testing.T) []fgacEquivalenceAccess {
	t.Helper()
	policy := fgacEquivalencePolicy(t)
	variants := []struct {
		name   string
		roles  []string
		mutate func(*FineGrainedAccess)
	}{
		{name: "reader", roles: []string{"reader"}},
		{name: "reader+denied", roles: []string{"reader", "denied"}},
		{name: "denied+reader", roles: []string{"denied", "reader"}},
		{name: "reader+native-abac", roles: []string{"reader"},
			mutate: func(a *FineGrainedAccess) { a.nativeABAC, a.nativeTags = true, []string{"eng"} }},
		{name: "reader+native-abac-other-tag", roles: []string{"reader"},
			mutate: func(a *FineGrainedAccess) { a.nativeABAC, a.nativeTags = true, []string{"sales"} }},
		{name: "reader+boosted-db", roles: []string{"reader"},
			mutate: func(a *FineGrainedAccess) { a.boostedDatabase = "db" }},
		{name: "reader+denied+boosted-db", roles: []string{"reader", "denied"},
			mutate: func(a *FineGrainedAccess) { a.boostedDatabase = "db" }},
		{name: "legacy", roles: []string{"legacy"}},
		{name: "admin", roles: []string{"admin"}},
		{name: "no-roles"},
	}
	accesses := make([]fgacEquivalenceAccess, 0, len(variants))
	for _, variant := range variants {
		access := policy.ForRoles(variant.roles)
		if variant.mutate != nil {
			variant.mutate(&access)
		}
		accesses = append(accesses, fgacEquivalenceAccess{name: variant.name, access: access})
	}
	return accesses
}

func fgacEquivalenceResources() []fgacEquivalenceResource {
	var resources []fgacEquivalenceResource
	labelCases := []struct {
		name   string
		types  []string
		parent []string
	}{
		{name: "no-types", parent: []string{"wildcard-types"}},
		{name: "person", types: []string{"Person"}},
		{name: "document", types: []string{"Document"}},
		{name: "tracked+document", types: []string{"Tracked", "Document"}, parent: []string{"multilabel", "document"}},
		{name: "other-label", types: []string{"Other"}},
	}
	entityIDs := []struct {
		name string
		id   string
	}{
		{name: "person-1", id: "person-1"},
		{name: "doc-1", id: "doc-1"},
		{name: "unlisted", id: "entity-x"},
		{name: "creating", id: ""},
	}
	propertyCases := []string{"", "title", "slug", "status", "field-000", "field-042", "field-169", "field-999", "weight"}
	entityProperties := []struct {
		name  string
		props map[string]any
	}{
		{name: "no-properties"},
		{name: "published", props: map[string]any{"status": "published", "department": "eng"}},
		{name: "draft", props: map[string]any{"status": "draft", "department": "eng"}},
	}
	homeDatabases := []string{"db", "other"}
	for _, label := range labelCases {
		for _, entity := range entityIDs {
			for _, property := range propertyCases {
				for _, properties := range entityProperties {
					for _, database := range []string{"db", "other"} {
						for _, home := range homeDatabases {
							resources = append(resources, fgacEquivalenceResource{
								resource: FineGrainedResource{
									Kind: FineGrainedNode, DatabaseID: database, HomeDatabaseID: home,
									Types: label.types, EntityID: entity.id, Property: property,
									EntityProperties: properties.props,
								},
								tags: fgacEquivalenceNodeTags(label.parent, property, database, home),
							})
						}
					}
				}
			}
		}
	}
	for _, edgeType := range []struct {
		name  string
		types []string
		kind  string
	}{
		{name: "no-type", kind: "no-types"},
		{name: "KNOWS", types: []string{"KNOWS"}, kind: "KNOWS"},
		{name: "BLOCKS", types: []string{"BLOCKS"}, kind: "BLOCKS"},
		{name: "OTHER", types: []string{"OTHER"}, kind: "OTHER"},
	} {
		for _, entity := range entityIDs {
			for _, property := range propertyCases {
				for _, properties := range entityProperties {
					for _, database := range []string{"db", "other"} {
						for _, home := range homeDatabases {
							resources = append(resources, fgacEquivalenceResource{
								resource: FineGrainedResource{
									Kind: FineGrainedRelationship, DatabaseID: database, HomeDatabaseID: home,
									Types: edgeType.types, EntityID: entity.id, Property: property,
									EntityProperties: properties.props,
								},
								tags: fgacEquivalenceRelationshipTags(edgeType.kind, property, database, home),
							})
						}
					}
				}
			}
		}
	}
	for _, database := range []string{"db", "other"} {
		for _, property := range []string{"", "tx-1", "workers", "drop"} {
			for _, home := range homeDatabases {
				resources = append(resources, fgacEquivalenceResource{
					resource: FineGrainedResource{
						Kind: FineGrainedDatabase, DatabaseID: database, HomeDatabaseID: home,
						Property: property,
					},
					tags: fgacEquivalencePropertyTag([]string{"database"}, property),
				})
			}
		}
	}
	for _, property := range []string{"", "db.vacuum", "app.index", "db.drop", "other.x"} {
		resources = append(resources, fgacEquivalenceResource{
			resource: FineGrainedResource{Kind: FineGrainedDBMS, Property: property},
			tags:     fgacEquivalencePropertyTag([]string{"dbms"}, property),
		})
	}
	return resources
}

func fgacEquivalencePropertyTag(tags []string, property string) []string {
	if property != "" {
		tags = append(tags, "property@"+property)
	}
	return tags
}

func fgacEquivalenceNodeTags(parent []string, property, database, home string) []string {
	tags := append([]string{"node"}, parent...)
	if property != "" {
		tags = append(tags, "property@"+property)
	}
	if database != home {
		tags = append(tags, "home-mismatch")
	}
	return tags
}

func fgacEquivalenceRelationshipTags(kind, property, database, home string) []string {
	tags := []string{"relationship", "relationship-type@" + kind}
	if property != "" {
		tags = append(tags, "property@"+property)
	}
	if database != home {
		tags = append(tags, "home-mismatch")
	}
	return tags
}

func fgacEquivalenceActions() []string {
	actions := make([]string, 0, len(FineGrainedCoreActions())+1)
	for _, action := range FineGrainedCoreActions() {
		actions = append(actions, action.ID)
	}
	return append(actions, "graph.node.unknown")
}

// TestFineGrainedDecisionMatchesLinearScan proves the compiled grant index
// returns exactly the pre-optimisation decisions for every action, resource
// and principal in the coverage population, and reports that the population
// actually exercises each preserved semantic.
func TestFineGrainedDecisionMatchesLinearScan(t *testing.T) {
	accesses := fgacEquivalenceAccesses(t)
	actions := fgacEquivalenceActions()
	resources := fgacEquivalenceResources()
	coverage := map[string]int{}
	compared := 0
	for _, access := range accesses {
		for _, resource := range resources {
			tags := make(map[string]bool, len(resource.tags))
			for _, tag := range resource.tags {
				tags[tag] = true
			}
			for _, action := range actions {
				wantAllowed, wantDenied := fgacLinearDecision(access.access, action, resource.resource)
				gotAllowed, gotDenied := access.access.Decision(action, resource.resource)
				compared++
				if gotAllowed != wantAllowed || gotDenied != wantDenied {
					t.Fatalf("principal %s action %s resource %+v: Decision=(%t,%t) want (%t,%t)",
						access.name, action, resource.resource, gotAllowed, gotDenied, wantAllowed, wantDenied)
				}
				for _, outcome := range []struct {
					name    string
					matched bool
				}{{"allowed", gotAllowed}, {"denied", gotDenied}} {
					if !outcome.matched {
						continue
					}
					coverage[outcome.name]++
					for _, tag := range resource.tags {
						coverage[outcome.name+" "+tag]++
					}
					coverage[outcome.name+" action@"+action]++
				}
				if gotAllowed {
					switch {
					case action == "graph.node.property.read" && tags["property@field-042"]:
						coverage["single-property-grant allowed"]++
					case action == "graph.node.property.read" && tags["property@field-999"]:
						coverage["wildcard-grant allowed"]++
					case action == "dbms.procedure.execute" && tags["property@db.vacuum"]:
						coverage["property-pattern allowed"]++
					case action == "graph.node.traverse" && tags["multilabel"]:
						coverage["multilabel traversal allowed"]++
					case action == "graph.relationship.property.read":
						coverage["relationship-property allowed"]++
					case action == "graph.relationship.traverse":
						coverage["relationship-traverse allowed"]++
					}
				}
				if gotDenied {
					switch {
					case action == "graph.node.property.read" && tags["property@title"]:
						coverage["node-property deny"]++
					case action == "graph.relationship.property.read" && tags["property@weight"]:
						coverage["relationship-property deny"]++
					case action == "database.access":
						coverage["database deny"]++
					case action == "dbms.procedure.execute":
						coverage["dbms deny"]++
					}
				}
			}
		}
	}
	for _, required := range []string{
		"allowed", "denied",
		"allowed wildcard-types", "allowed multilabel", "allowed property@status",
		"denied home-mismatch",
		"allowed relationship", "denied relationship",
		"allowed database", "denied database", "allowed dbms", "denied dbms",
		"allowed action@graph.node.property.read", "allowed action@graph.node.traverse",
		"allowed action@graph.node.embedding.read", "allowed action@graph.relationship.traverse",
		"allowed action@graph.relationship.property.read", "allowed action@database.access",
		"allowed action@database.transaction.show", "allowed action@dbms.procedure.execute",
		"allowed action@dbms.security.policy.manage",
		"denied action@graph.node.property.read", "denied action@database.access",
		"single-property-grant allowed", "wildcard-grant allowed", "property-pattern allowed",
		"multilabel traversal allowed", "relationship-property allowed", "relationship-traverse allowed",
		"node-property deny", "relationship-property deny", "database deny", "dbms deny",
	} {
		if coverage[required] == 0 {
			t.Errorf("equivalence population did not exercise %q", required)
		}
	}
	t.Logf("compared %d decisions", compared)
}

// TestFineGrainedDecisionIndexedRuleSet covers the reported node-read path on
// the 170-grant reader directly, independent of the oracle.
func TestFineGrainedDecisionIndexedRuleSet(t *testing.T) {
	access := fgacBenchAccess()
	target := FineGrainedResource{
		Kind: FineGrainedNode, DatabaseID: "db", HomeDatabaseID: "db",
		Types: []string{"Person"}, EntityID: "person-1",
	}
	if allowed, denied := access.Decision("graph.node.traverse", target); !allowed || denied {
		t.Fatalf("traverse decision=(%t,%t) want (true,false)", allowed, denied)
	}
	for index := 0; index < fgacBenchPropertyCount; index++ {
		target.Property = fgacBenchProperty(index)
		if allowed, denied := access.Decision("graph.node.property.read", target); !allowed || denied {
			t.Fatalf("granted property %s decision=(%t,%t) want (true,false)", target.Property, allowed, denied)
		}
	}
	target.Property = "field-999"
	if allowed, denied := access.Decision("graph.node.property.read", target); allowed || denied {
		t.Fatalf("ungranted property decision=(%t,%t) want (false,false)", allowed, denied)
	}
	multilabel := target
	multilabel.Types = []string{"Tracked", "Person"}
	multilabel.Property = fgacBenchProperty(42)
	if allowed, denied := access.Decision("graph.node.property.read", multilabel); !allowed || denied {
		t.Fatalf("multilabel granted property decision=(%t,%t) want (true,false)", allowed, denied)
	}
	otherDatabase := target
	otherDatabase.DatabaseID, otherDatabase.Property = "other", fgacBenchProperty(42)
	if allowed, denied := access.Decision("graph.node.property.read", otherDatabase); allowed || denied {
		t.Fatalf("other database decision=(%t,%t) want (false,false)", allowed, denied)
	}
	relationship := FineGrainedResource{
		Kind: FineGrainedRelationship, DatabaseID: "db", HomeDatabaseID: "db",
		Types: []string{"Person"}, EntityID: "edge-1", Property: fgacBenchProperty(42),
	}
	if allowed, denied := access.Decision("graph.node.property.read", relationship); allowed || denied {
		t.Fatalf("relationship kind decision=(%t,%t) want (false,false)", allowed, denied)
	}
}

// TestFineGrainedDecisionNodeReadAllocBudget keeps the reported per-node read
// on the 170-grant rule set allocation free.
func TestFineGrainedDecisionNodeReadAllocBudget(t *testing.T) {
	access := fgacBenchAccess()
	traverse := FineGrainedResource{
		Kind: FineGrainedNode, DatabaseID: "db", HomeDatabaseID: "db",
		Types: []string{"Person"}, EntityID: "person-1",
	}
	read := traverse
	read.Property = fgacBenchProperty(42)
	if !access.Allows("graph.node.traverse", traverse) || !access.Allows("graph.node.property.read", read) {
		t.Fatal("indexed reader is not allowed the granted node read")
	}
	properties := fgacBenchProperties()
	allocs := testing.AllocsPerRun(200, func() {
		for i := 0; i < 8; i++ {
			read.Property = properties[i]
			_, _ = access.Decision("graph.node.property.read", read)
		}
	})
	if allocs != 0 {
		t.Fatalf("node read allocations=%v want 0", allocs)
	}
}
