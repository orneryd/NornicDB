package cypher

import (
	"fmt"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/stretchr/testify/require"
)

// cosineRights is the request of a user of the database test with a role of this catalog.
func cosineRights(t *testing.T, role string) *auth.FineGrainedRequest {
	t.Helper()
	allow := func(id, action string, kind auth.FineGrainedResourceKind) auth.FineGrainedEntitlement {
		return auth.FineGrainedEntitlement{ID: id, Action: action, Scope: auth.FineGrainedScope{Kind: kind}}
	}
	deny := func(id, action string, kind auth.FineGrainedResourceKind, types, properties []string) auth.FineGrainedEntitlement {
		return auth.FineGrainedEntitlement{ID: id, Action: action, Deny: true, Scope: auth.FineGrainedScope{Kind: kind, Types: types, Properties: properties}}
	}
	given := []string{"database", "nodes", "properties", "relationships", "relationship-properties"}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			allow("database", "database.access", auth.FineGrainedDatabase),
			allow("nodes", "graph.node.traverse", auth.FineGrainedNode),
			allow("properties", "graph.node.property.read", auth.FineGrainedNode),
			allow("relationships", "graph.relationship.traverse", auth.FineGrainedRelationship),
			allow("relationship-properties", "graph.relationship.property.read", auth.FineGrainedRelationship),
			deny("no-hidden-node", "graph.node.traverse", auth.FineGrainedNode, []string{"Hidden"}, nil),
			deny("no-secret-vector", "graph.node.property.read", auth.FineGrainedNode, []string{"Secret"}, []string{"embedding"}),
			deny("no-vector", "graph.node.property.read", auth.FineGrainedNode, nil, []string{"embedding"}),
			deny("no-part", "graph.node.property.read", auth.FineGrainedNode, nil, []string{"part"}),
			deny("no-vector-of-a-relationship", "graph.relationship.property.read", auth.FineGrainedRelationship, nil, []string{"vec"}),
		},
		Assignments: map[string][]string{
			"all":                        given,
			"some-nodes-hidden":          append([]string{"no-hidden-node"}, given...),
			"the-vectors-of-some-hidden": append([]string{"no-secret-vector"}, given...),
			"every-vector-hidden":        append([]string{"no-vector", "no-vector-of-a-relationship"}, given...),
			"the-condition-side-hidden":  append([]string{"no-part"}, given...),
		},
	})
	require.NoError(t, err)
	return &auth.FineGrainedRequest{
		Access: policy.ForRoles([]string{role}), Fingerprint: role, DatabaseID: func(name string) string {
			return map[string]string{"test": "the-database"}[name]
		},
	}
}

// A user who may not read a vector does not learn its score from the vector index: the
// answer is that of a store without an index, which works out every score from what the
// user can read.
//
// Without a condition on the score the index never answers such a user, as the view of their
// rights has no counters (cosineIndexKnowsAll). One that got some and did not think of the
// vectors that the user may not read would let the first form here go wrong.
func TestCosineSearchGivesNoScoreOfAHiddenVector(t *testing.T) {
	withRights := func(indexed bool) *demandFixture {
		fixture := cosineFixture(t, 72, indexed)
		for _, statement := range []string{
			// Two of the best of each.
			"MATCH (n:Article) WHERE n.id IN ['id02', 'id10'] SET n:Secret",
			"MATCH (n:Article) WHERE n.id IN ['id06', 'id12'] SET n:Hidden",
			// Everything has a vector, so the index also answers without a condition on the
			// score, but not for a user who may not read all of them.
			"MATCH (n:Article) WHERE n.embedding IS NULL SET n.embedding = [1.0, toFloat(substring(n.id, 2))]",
			"MATCH (a)-[e:NEXT]->(b) WHERE e.vec IS NULL SET e.vec = [1.0, toFloat(substring(e.id, 1))]",
		} {
			_, err := fixture.exec.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
		}
		return fixture
	}
	indexed, plain := withRights(true), withRights(false)
	secret := map[string][]string{"the-vectors-of-some-hidden": {"title 02", "title 10"}, "some-nodes-hidden": {"title 06", "title 12"}}
	for _, role := range []string{"all", "some-nodes-hidden", "the-vectors-of-some-hidden", "every-vector-hidden", "the-condition-side-hidden"} {
		for _, form := range []string{
			"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS t, s ORDER BY s DESC, t LIMIT 5",
			"MATCH (n:Article) WHERE n.embedding IS NOT NULL WITH n, $N AS s RETURN n.title AS t, s ORDER BY s DESC LIMIT 5",
			"MATCH (n:Article) WHERE n.embedding IS NOT NULL RETURN n.title AS t, $N AS s ORDER BY s DESC LIMIT 5",
			"MATCH (n:Article) WITH n, $N AS s WHERE s IS NOT NULL RETURN n.title AS t, s ORDER BY s DESC LIMIT 5",
			"MATCH (n:Article) WITH n, $N AS s WHERE s > 0.5 RETURN n.title AS t, s ORDER BY s DESC LIMIT 5",
			"MATCH (n:Article) WHERE n.embedding IS NOT NULL AND n.part = 1 WITH n, $N AS s RETURN n.title AS t, s ORDER BY s DESC LIMIT 5",
			"MATCH (n:Article) WHERE n.embedding IS NOT NULL AND n.part IS NULL WITH n, $N AS s RETURN n.title AS t, s ORDER BY s DESC LIMIT 5",
			"MATCH (a)-[e:NEXT]->(b) WITH e, a, b, $E AS s RETURN e.title AS t, a.title AS a, b.title AS b, s ORDER BY s DESC, t LIMIT 5",
			"MATCH (a)-[e:NEXT]->(b) WHERE e.vec IS NOT NULL WITH e, a, b, $E AS s RETURN e.title AS t, a.title AS a, b.title AS b, s ORDER BY s DESC LIMIT 5",
			"MATCH (a)-[e:NEXT]->(b) WITH e, $E AS s WHERE s > 0.5 RETURN e.title AS t, s ORDER BY s DESC LIMIT 5",
		} {
			t.Run(role+"/"+form, func(t *testing.T) {
				statement := strings.NewReplacer("$N", "vector.similarity.cosine(n.embedding, [1.0, 3.0])", "$E", "vector.similarity.cosine(e.vec, [1.0, 3.0])").Replace(form)
				ask := func(fixture *demandFixture) *ExecuteResult {
					ctx := auth.WithFineGrainedRequest(t.Context(), cosineRights(t, role))
					result, err := fixture.exec.Execute(ctx, statement, nil)
					require.NoError(t, err)
					return result
				}
				want, got := ask(plain), ask(indexed)
				t.Logf("index %v: %v", indexed.exec.LastHotPathTrace().CosineVectorIndexFastPath, demandRows(got))
				if role == "all" || role == "some-nodes-hidden" {
					require.NotEmpty(t, got.Rows, "the user can read it")
				}
				for _, row := range got.Rows {
					score := row[len(row)-1]
					for _, title := range secret[role] {
						if score != nil && fmt.Sprint(row[0]) == title {
							t.Errorf("LEAK: %v", row)
						}
					}
					if score != nil && role == "every-vector-hidden" {
						t.Errorf("LEAK: %v", row)
					}
				}
				require.Equal(t, demandRows(want), demandRows(got))
			})
		}
	}
}
