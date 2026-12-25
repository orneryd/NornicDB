package cypher

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGDSNumericConfigurationKinds(t *testing.T) {
	for _, value := range []interface{}{int8(8), int16(8), int32(8), uint8(8), uint16(8), uint32(8), uint64(8)} {
		cfg, err := fastRPConfiguration(map[string]interface{}{"embeddingDimension": value, "randomSeed": value, "iterationWeights": []interface{}{value}, "propertyRatio": uint8(1), "featureProperties": []interface{}{"f"}})
		require.NoError(t, err, "%T", value)
		require.Equal(t, 8, cfg.EmbeddingDimension)
		require.Equal(t, int64(8), cfg.RandomSeed)
		require.Equal(t, []float64{8}, cfg.IterationWeights)
		require.Equal(t, 1.0, cfg.PropertyRatio)
		projection := newGraphProjection("concurrency", "gds")
		require.NoError(t, new(gdsAggregationProjection).configure(projection, map[string]interface{}{"readConcurrency": value}), "%T", value)
		require.Equal(t, int64(8), projection.Configuration["readConcurrency"])
		count, ok := fastRPConfigInt(value)
		require.True(t, ok)
		require.Equal(t, 8, count)
	}
	// Preserve APOC's existing integral-double and numeric-string coercion.
	for _, value := range []interface{}{3.0, "3"} {
		n, ok := fastRPConfigInt(value)
		require.True(t, ok)
		require.Equal(t, 3, n)
	}
}

func TestGDSConfigurationDoesNotUsePropertyImportBound(t *testing.T) {
	const value int64 = 1<<53 + 2
	cfg, err := fastRPConfiguration(map[string]interface{}{
		"embeddingDimension":    int64(2),
		"iterationWeights":      []interface{}{value},
		"normalizationStrength": value,
		"nodeSelfInfluence":     value,
		"randomSeed":            value,
	})
	require.NoError(t, err)
	require.Equal(t, []float64{float64(value)}, cfg.IterationWeights)
	require.Equal(t, float64(value), cfg.NormalizationStrength)
	require.Equal(t, float64(value), cfg.NodeSelfInfluence)
	require.Equal(t, value, cfg.RandomSeed)

	_, _, _, err = gdsConvertPropertyValue(value, "Float", false)
	require.ErrorContains(t, err, "Cannot safely convert")
}

func TestGDSNumericConfigurationLargeLongs(t *testing.T) {
	e := newGDSSmallGraph(t, make([]map[string]interface{}, 3), []gdsSmallEdge{{"0", "1", "R", nil}}, "'N'", "'R'")
	for _, field := range []string{"normalizationStrength:9007199254740993", "iterationWeights:[9007199254740993]"} {
		result, err := e.Execute(context.Background(), "CALL gds.fastRP.stats('rev',{embeddingDimension:4,"+field+",randomSeed:42,concurrency:1})", nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, 1)
		require.Equal(t, int64(3), result.Rows[0][0])
		configuration := result.Rows[0][3].(map[string]interface{})
		if strings.HasPrefix(field, "normalizationStrength") {
			require.Equal(t, float64(9007199254740992), configuration["normalizationStrength"])
		}
	}
	// Configuration readers allow rounding while property imports retain
	// GDS's strict bound. Stored reads are exercised through the typed owner.
	for _, value := range []interface{}{int64(9007199254740993), []int64{9007199254740993}, []interface{}{int64(9007199254740993), 1.5}} {
		_, _, _, err := gdsConvertPropertyValue(value, "Float", false)
		require.Error(t, err)
	}
}
