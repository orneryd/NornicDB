package adminimport

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// m09CypherValue evaluates one Cypher expression in source and returns the
// value it builds, so a test stores exactly the value Cypher produces.
func m09CypherValue(t *testing.T, exec *cypher.StorageExecutor, expression string) any {
	t.Helper()
	result, err := exec.Execute(context.Background(), "RETURN "+expression+" AS value", nil)
	require.NoError(t, err, expression)
	require.Len(t, result.Rows, 1)
	return result.Rows[0][0]
}

// TestM09CSVTemporalSpatialRoundTrip covers the reported M09 export typing
// defect for single values: a point, a date, a local datetime and a duration
// stored by Cypher must keep their Cypher type and value through the admin CSV
// export and the full import. Text properties that only look like those values
// are the control and stay text.
func TestM09CSVTemporalSpatialRoundTrip(t *testing.T) {
	ctx := context.Background()
	source := newRoundTripSource(t)
	exec := cypher.NewStorageExecutor(source)

	properties := map[string]any{"uid": "n1"}
	for property, expression := range map[string]string{
		"loc":    "point({x: 1.5, y: -0.25})",
		"loc3d":  "point({x: 2.5, y: 1.5, z: 3})",
		"born":   "date('1984-10-11')",
		"local":  "localdatetime('2026-11-20T10:30:00')",
		"dur":    "duration('P3DT4H')",
		"durNeg": "duration('-P1DT2H')",
	} {
		properties[property] = m09CypherValue(t, exec, expression)
	}
	_, err := source.CreateNode(ctx, &storage.Node{ID: "n1", Labels: []string{"Person"}, Properties: properties})
	require.NoError(t, err)
	const pointText = "point({srid:7203, x:1.5, y:-0.25})"
	_, err = source.CreateNode(ctx, &storage.Node{
		ID:         "n2",
		Labels:     []string{"Person"},
		Properties: map[string]any{"uid": "n2", "note": "1984-10-11", "locText": pointText},
	})
	require.NoError(t, err)

	want, err := source.GetNode(ctx, "n1")
	require.NoError(t, err)
	require.IsType(t, cypher.CypherPoint{}, want.Properties["loc"])
	require.IsType(t, cypher.CypherDate{}, want.Properties["born"])
	require.IsType(t, cypher.CypherLocalDateTime{}, want.Properties["local"])
	duration, isDuration := want.Properties["dur"].(*cypher.CypherDuration)
	require.True(t, isDuration, "the stored property must be a duration value, got %T", want.Properties["dur"])
	require.Equal(t, "P3DT4H", duration.String())

	dest, outDir := roundTripNeo4jCSV(t, source)

	nodesCSV := readExportedFile(t, outDir, "nodes.csv")
	for _, header := range []string{"born:date", "dur:duration", "durNeg:duration", "loc:point", "loc3d:point", "local:localdatetime", "locText:string", "note:string"} {
		require.Contains(t, nodesCSV, header)
	}
	for _, header := range []string{"born:string", "dur:string", "durNeg:string", "loc:string", "loc3d:string", "local:string"} {
		require.NotContains(t, nodesCSV, header, "a Cypher temporal or spatial property must not be typed as text")
	}

	got, err := dest.GetNode(ctx, "n1")
	require.NoError(t, err)
	require.Equal(t, want.Properties, got.Properties,
		"a Cypher point, date, local datetime and duration must keep their type and value through export and re-import")

	// The reported reproduction reads each value through Cypher.
	destExec := cypher.NewStorageExecutor(dest)
	for _, query := range []string{
		"MATCH (p:Person {uid: 'n1'}) RETURN p.loc.x, p.loc.y",
		"MATCH (p:Person {uid: 'n1'}) RETURN p.loc3d.x, p.loc3d.y, p.loc3d.z",
		"MATCH (p:Person {uid: 'n1'}) RETURN p.born.year, p.born.month, p.born.day",
		"MATCH (p:Person {uid: 'n1'}) RETURN p.local.year, p.local.hour, p.local.minute",
		"MATCH (p:Person {uid: 'n1'}) RETURN p.dur.days, p.dur.hours",
		"MATCH (p:Person {uid: 'n1'}) RETURN p.durNeg.days, p.durNeg.hours",
	} {
		before, err := exec.Execute(ctx, query, nil)
		require.NoError(t, err, query)
		after, err := destExec.Execute(ctx, query, nil)
		require.NoError(t, err, query)
		require.Equal(t, before.Rows, after.Rows, query)
	}

	control, err := dest.GetNode(ctx, "n2")
	require.NoError(t, err)
	require.Equal(t, map[string]any{"uid": "n2", "note": "1984-10-11", "locText": pointText}, control.Properties,
		"a date-like string and a point-like string must stay strings")
}

// TestM09CSVMixedListRoundTrip covers the reported M09 list typing defect: a
// list column was typed by its first element alone, so a list whose elements
// do not all match that type was written as text the importer could not read
// back. A numeric list widens to the widest numeric element type it holds, and
// a list with no single Neo4j CSV element type is rejected before any package
// file is replaced.
func TestM09CSVMixedListRoundTrip(t *testing.T) {
	ctx := context.Background()

	t.Run("numeric lists keep their numbers", func(t *testing.T) {
		source := newRoundTripSource(t)
		_, err := source.CreateNode(ctx, &storage.Node{
			ID:     "m1",
			Labels: []string{"Numbers"},
			Properties: map[string]any{
				"uid":         "m1",
				"intFloat":    []any{int64(1), 2.5},
				"floatInt":    []any{2.5, int64(1)},
				"intFloatInt": []any{int64(1), 2.5, int64(3)},
				"ints":        []any{int64(1), int64(2)},
				"floats":      []any{1.5, 2.5},
			},
		})
		require.NoError(t, err)

		dest, outDir := roundTripNeo4jCSV(t, source)

		nodesCSV := readExportedFile(t, outDir, "nodes.csv")
		for _, header := range []string{"intFloat:double[]", "floatInt:double[]", "intFloatInt:double[]", "ints:long[]", "floats:double[]"} {
			require.Contains(t, nodesCSV, header)
		}

		got, err := dest.GetNode(ctx, "m1")
		require.NoError(t, err)
		// A list that holds a float is a double[] column, so its integers come
		// back as the same numbers widened to float64; a list of integers keeps
		// its integer elements.
		require.Equal(t, []float64{1, 2.5}, got.Properties["intFloat"])
		require.Equal(t, []float64{2.5, 1}, got.Properties["floatInt"])
		require.Equal(t, []float64{1, 2.5, 3}, got.Properties["intFloatInt"])
		require.Equal(t, []int64{1, 2}, got.Properties["ints"])
		require.Equal(t, []float64{1.5, 2.5}, got.Properties["floats"])
	})

	t.Run("lists of Cypher temporal and spatial values keep their element type", func(t *testing.T) {
		source := newRoundTripSource(t)
		exec := cypher.NewStorageExecutor(source)
		_, err := source.CreateNode(ctx, &storage.Node{
			ID:     "t1",
			Labels: []string{"Temporal"},
			Properties: map[string]any{
				"uid":    "t1",
				"dates":  m09CypherValue(t, exec, "[date('1984-10-11'), date('2020-01-02')]"),
				"locals": m09CypherValue(t, exec, "[localdatetime('2026-11-20T10:30:00')]"),
				"points": m09CypherValue(t, exec, "[point({x: 1.5, y: -0.25}), point({x: 3.0, y: 4.0})]"),
			},
		})
		require.NoError(t, err)
		want, err := source.GetNode(ctx, "t1")
		require.NoError(t, err)

		dest, outDir := roundTripNeo4jCSV(t, source)

		nodesCSV := readExportedFile(t, outDir, "nodes.csv")
		for _, header := range []string{"dates:date[]", "locals:localdatetime[]", "points:point[]"} {
			require.Contains(t, nodesCSV, header)
		}

		got, err := dest.GetNode(ctx, "t1")
		require.NoError(t, err)
		require.Equal(t, want.Properties, got.Properties,
			"a list of one Cypher temporal or spatial type must keep that element type through export and re-import")
	})

	t.Run("a list with no single element type is rejected before any package file is replaced", func(t *testing.T) {
		date := cypher.CypherDate{Time: time.Date(1984, 10, 11, 0, 0, 0, 0, time.UTC)}
		local := cypher.CypherLocalDateTime{Time: time.Date(2026, 11, 20, 10, 30, 0, 0, time.UTC)}
		for _, subject := range []struct {
			name  string
			value []any
		}{
			{name: "long and string", value: []any{int64(1), "two"}},
			{name: "boolean and string", value: []any{true, "yes"}},
			{name: "date and local datetime", value: []any{date, local}},
			{name: "lossy integer and double", value: []any{int64(1<<53 + 1), 2.5}},
		} {
			t.Run(subject.name, func(t *testing.T) {
				source := newRoundTripSource(t)
				_, err := source.CreateNode(ctx, &storage.Node{
					ID:         "x1",
					Labels:     []string{"Mixed"},
					Properties: map[string]any{"uid": "x1", "tags": subject.value},
				})
				require.NoError(t, err)
				requireUnsupportedListTypeExport(t, source, filepath.Join(t.TempDir(), "csv"), "tags")
			})
		}
	})
}

// requireUnsupportedListTypeExport proves export rejected a list whose elements
// share no Neo4j CSV type, naming the property, before replacing any package
// file.
func requireUnsupportedListTypeExport(t *testing.T, source storage.Engine, outDir, property string) {
	t.Helper()
	existing := preserveOpenPackage(t, outDir)
	err := ExportNeo4jCSV(source, Neo4jCSVExportOptions{OutputDir: outDir})
	require.Error(t, err)
	var exportErr *Error
	require.ErrorAs(t, err, &exportErr)
	require.Equal(t, ExitUnsupported, exportErr.ExitCode)
	require.Contains(t, err.Error(), property)
	entries, readErr := os.ReadDir(outDir)
	require.NoError(t, readErr)
	require.Len(t, entries, len(existing), "a rejected export must not publish or replace package files")
	for name, want := range existing {
		got, readErr := os.ReadFile(filepath.Join(outDir, name))
		require.NoError(t, readErr)
		require.Equal(t, want, string(got), name)
	}
}
