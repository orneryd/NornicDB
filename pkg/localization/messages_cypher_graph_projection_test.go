package localization

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/text/language"
)

// The English texts of the graph projection and similarity messages are GDS's,
// word for word, except the last five, NornicDB's own for the similarity of
// rows. The Spanish catalog has them with their values.
func TestCypherGraphProjectionMessages(t *testing.T) {
	languages := []language.Tag{language.AmericanEnglish, language.MustParse("es-ES")}
	manager, err := NewManager(languages, nil)
	require.NoError(t, err)
	for _, testCase := range []struct {
		message Message
		text    string
	}{
		{CypherGraphProceduresInvalidComponentProperty(), "Invalid component spec: expected a valid node property"},
		{CypherGraphProceduresInvalidComponentSpec("Long", "5"), "Invalid component spec: cannot parse type Long with value 5"},
		{CypherGraphProceduresRelationshipTypeEmpty(), "Relationship type cannot be empty"},
		{CypherGraphProceduresInverseTypesNotProjected("[NOPE, X]", "['R']"), "Specified inverseIndexedRelationshipTypes `[NOPE, X]` were not projected in the graph. Projected types are: `['R']`."},
		{CypherGraphProceduresConcurrencyBelowOne("0"), "Valid values for Concurrency are int[1..], Value provided was `0`."},
		{CypherGraphProceduresNodeNotNodeOrInteger("NO_VALUE"), "The node has to be either a NODE or an INTEGER, but got NO_VALUE"},
		{CypherGraphProceduresConfigKeyMissingPair("targetNodeLabels", "sourceNodeLabels"), "The configuration key 'targetNodeLabels' is missing, but 'sourceNodeLabels' is provided. If you really meant to only provide `sourceNodeLabels` with no value for `targetNodeLabels`, you can set `targetNodeLabels` to `NULL`."},
		{CypherGraphProceduresRelationshipTypeNotString("NUMBER"), "The value of `relationshipType` must be `String`, but was `NUMBER`."},
		{CypherGraphProceduresUndirectedTypesNotProjected("[NOPE]", "['__ALL__']"), "Specified undirectedRelationshipTypes `[NOPE]` were not projected in the graph. Projected types are: `['__ALL__']`."},
		{CypherGraphProceduresLabelsTrueDeprecated("sourceNodeLabels", "s"), "Using `true` to load all labels is deprecated, use `{ sourceNodeLabels: labels(s) }` instead"},
		{CypherGraphProceduresUnsupportedConcurrency("String"), "Unsupported Concurrency input of type String"},
		{CypherGraphProceduresConfigParametersMerged(), "The parameters for `nodesConfig` and `relationshipsConfig` have been merged. Update your query by merging the 4th and 5th parameter into one parameter."},
		{CypherGraphProceduresGraphExistsAggregation("a3"), "Graph a3 already exists"},
		{CypherGraphProceduresPropertyTypeUnknown(), "Cannot infer type of property"},
		{CypherGraphProceduresUpperDegreeBelowDegree(), "The value of upperDegreeCutoff cannot be smaller than degreeCutoff"},
		{CypherGraphProceduresInvalidParameterCombination("topK", "bottomK"), "Invalid parameter combination: topK combined with bottomK"},
		{CypherGraphProceduresInvalidSimilarityMetric("NOPE"), "NOPE is not a valid metric. Available metrics include Jaccard and Overlap"},
		{CypherGraphProceduresInvalidScalarType("Boolean"), "Invalid scalar type. Expected Long or Node but found: Boolean"},
		{CypherGraphProceduresInvalidListTypes("[String, Double]"), "Invalid types in list. Expected Longs or Nodes but found [String, Double]"},
		{CypherGraphProceduresLabelNotInGraph("Nope"), "The label `Nope` does not exist in the graph"},
		{CypherGraphProceduresComponentPropertyNotFound("nope", "[comp]"), "Component property `nope` not found in graph with node properties: [comp]"},
		{CypherGraphProceduresLouvainIntermediateConsecutive(), "`includeIntermediateResults` and the `consecutiveIds` option cannot be used at the same time."},
		{CypherGraphProceduresSeedPropertyNotFound("nope", "[seed]"), "Seed property `nope` not found in graph with node properties: [seed]"},
		{CypherGraphProceduresLouvainSeedingConsecutive(), "Seeding and the `consecutiveIds` option cannot be used at the same time."},
		{CypherGraphProceduresSeedPropertyNotLong("fl"), "Provided seeding property `fl` does not comprise exclusively of long values"},
		{CypherGraphProceduresSeedNegative(), "Seeded values should be non-negative"},
		{CypherGraphProceduresNodeIDNegative("-1"), "GDS expects node ids to be positive. But got a negative id of `-1`."},
		{CypherGraphProceduresProjectDistinct(), "Invalid use of DISTINCT with function 'project'"},
		{CypherGraphProceduresInvalidRowSimilarityMetric("PEARSON"), "PEARSON is not a valid metric. Available metrics are JACCARD, OVERLAP, COSINE and RESOURCE_ALLOCATION"},
		{CypherGraphProceduresSimilarityRowNotMap("0", "String"), "Row 0 of the similarity rows must be a map with source and thing, but found: String"},
		{CypherGraphProceduresSimilarityRowKey("0", "kind"), "Row 0 of the similarity rows has the unexpected key `kind`; rows take source, thing and weight"},
		{CypherGraphProceduresSimilarityRowNode("1", "source", "null"), "Row 1 of the similarity rows needs a node or node id for `source`, but found: null"},
		{CypherGraphProceduresSimilarityRowWeight("0", "-1.0"), "Row 0 of the similarity rows has the weight -1.0; a weight must be a finite number of at least 0"},
	} {
		require.Equal(t, testCase.text, testCase.message.Fallback, testCase.message.ID)
		for _, tag := range languages {
			rendered, used, err := manager.Render(WithPreferences(context.Background(), tag), MessageRequest(testCase.message))
			require.NoError(t, err, testCase.message.ID)
			require.Equal(t, tag, used, testCase.message.ID)
			if tag == language.AmericanEnglish {
				require.Equal(t, testCase.text, rendered, testCase.message.ID)
				continue
			}
			for name, value := range testCase.message.Data {
				require.Contains(t, rendered, value, "%s: %s", testCase.message.ID, name)
			}
		}
	}
}
