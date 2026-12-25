package auth

import (
	"fmt"
	"testing"
)

// fgacBenchPropertyCount is the reported rule-set size: one role carrying 170
// single-property node-read grants, which every node read has to evaluate.
const fgacBenchPropertyCount = 170

var fgacBenchDecisionSink int

func fgacBenchProperty(index int) string { return fmt.Sprintf("field-%03d", index) }

func fgacBenchProperties() []string {
	properties := make([]string, fgacBenchPropertyCount)
	for i := range properties {
		properties[i] = fgacBenchProperty(i)
	}
	return properties
}

// fgacBenchPolicy compiles the reported catalog: a Person traverse grant and
// fgacBenchPropertyCount single-property reads on Person, all in one database.
func fgacBenchPolicy() *FineGrainedPolicy {
	definitions := []FineGrainedEntitlement{{
		ID: "read-person-traverse", Action: "graph.node.traverse",
		Scope: FineGrainedScope{Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Person"}},
	}}
	ids := []string{"read-person-traverse"}
	for index, property := range fgacBenchProperties() {
		id := fmt.Sprintf("read-field-%03d", index)
		ids = append(ids, id)
		definitions = append(definitions, FineGrainedEntitlement{
			ID: id, Action: "graph.node.property.read",
			Scope: FineGrainedScope{
				Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Person"},
				Properties: []string{property},
			},
		})
	}
	policy, err := CompileFineGrainedPolicy(GraphFineGrainedActions(), FineGrainedCatalog{
		Definitions: definitions,
		Assignments: map[string][]string{"reader": ids},
	})
	if err != nil {
		panic(err)
	}
	return policy
}

// fgacBenchAccess returns the reported principal for one admitted request.
func fgacBenchAccess() FineGrainedAccess {
	return fgacBenchPolicy().ForRoles([]string{"reader"})
}

// BenchmarkFineGrainedNodeReadPropertyGrants measures one node read against the
// reported rule set: the traverse decision plus the per-property read decision
// that projectNode and readProperties issue for each stored node. Property names
// are prepared up front so the measurement covers only the policy decision.
func BenchmarkFineGrainedNodeReadPropertyGrants(b *testing.B) {
	access := fgacBenchAccess()
	properties := fgacBenchProperties()
	for _, shape := range []struct {
		name   string
		labels []string
	}{
		{name: "label=Person", labels: []string{"Person"}},
		{name: "labels=Tracked+Person", labels: []string{"Tracked", "Person"}},
	} {
		b.Run(shape.name, func(b *testing.B) {
			traverse := FineGrainedResource{
				Kind: FineGrainedNode, DatabaseID: "db", HomeDatabaseID: "db",
				Types: shape.labels, EntityID: "person-1",
			}
			read := traverse
			b.ReportAllocs()
			b.ResetTimer()
			visible := 0
			for i := 0; b.Loop(); i++ {
				read.Property = properties[i%len(properties)]
				if access.Allows("graph.node.traverse", traverse) &&
					access.Allows("graph.node.property.read", read) {
					visible++
				}
			}
			fgacBenchDecisionSink = visible
		})
	}
}

// BenchmarkFineGrainedUnrelatedLabel measures the reported Doc projection.
// None of the Person rules should contribute to the decision.
func BenchmarkFineGrainedUnrelatedLabel(b *testing.B) {
	for _, n := range []int{0, 50, 170} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			p := fgacBenchPolicy()
			const action = "graph.node.property.read"
			grants := p.roles["reader"][action][:n:n]
			defs := append(grants, FineGrainedEntitlement{ID: "docs", Action: action, Scope: FineGrainedScope{Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Doc"}}})
			ids := make([]string, len(defs))
			for i, d := range defs {
				ids[i] = d.ID
			}
			policy, err := CompileFineGrainedPolicy(GraphFineGrainedActions(), FineGrainedCatalog{Definitions: defs, Assignments: map[string][]string{"reader": ids}})
			if err != nil {
				b.Fatal(err)
			}
			access := policy.ForRoles([]string{"reader"})
			resource := FineGrainedResource{Kind: FineGrainedNode, DatabaseID: "db", Types: []string{"Doc"}, EntityID: "d1"}
			b.ReportAllocs()
			for b.Loop() {
				for _, prop := range []string{"title", "text", "field-005", "body", "id"} {
					resource.Property = prop
					if !access.Allows(action, resource) {
						b.Fatal("Doc property denied")
					}
				}
			}
		})
	}
}

func BenchmarkFineGrainedForRolesPropertyGrants(b *testing.B) {
	policy := fgacBenchPolicy()
	for b.Loop() {
		access := policy.ForRoles([]string{"reader"})
		fgacBenchDecisionSink = len(access.grants["graph.node.property.read"])
	}
}
