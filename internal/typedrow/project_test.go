package typedrow

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProjectionPrecedence(t *testing.T) {
	var row struct {
		Source   string `cypher:"a.originId" json:"wrong"`
		Bare     string `json:"originId,omitempty"`
		Recovery string `cypher:"originid"`
		Untagged string
		Legacy   string `json:"-"`
		private  string
	}
	columns := []string{"b.originId", "a.originId", "ORIGINID", "untagged", "legacy", "private", "unknown", "ignored"}
	values := []any{"forward", "sensor", "upper", "plain", "kept", "hidden", "skip"}
	target := reflect.ValueOf(&row).Elem()
	col, err := Project(target, columns, values, strings.ToLower, func(f reflect.Value, v any) error { f.SetString(v.(string)); return nil })
	require.NoError(t, err)
	require.Empty(t, col)
	require.Equal(t, "sensor", row.Source)
	require.Equal(t, "forward", row.Bare)
	require.Equal(t, "upper", row.Recovery)
	require.Equal(t, "plain", row.Untagged)
	require.Equal(t, "kept", row.Legacy)
	require.Empty(t, row.private)
	failure := errors.New("conversion")
	col, err = Project(target, columns, values, strings.ToLower, func(reflect.Value, any) error { return failure })
	require.ErrorIs(t, err, failure)
	require.Equal(t, "b.originId", col)
}

func TestWideProjection(t *testing.T) {
	var out struct {
		A, B, C, D, E, F, G, H string
		Original               string `cypher:"first.id"`
		Forward                string `cypher:"second.id"`
	}
	_, err := Project(reflect.ValueOf(&out).Elem(), []string{"second.id", "first.id", "n.A"}, []any{"ticket", "sensor", "plain"}, strings.ToLower, func(f reflect.Value, v any) error { f.SetString(v.(string)); return nil })
	require.NoError(t, err)
	require.Equal(t, "sensor", out.Original)
	require.Equal(t, "ticket", out.Forward)
	require.Equal(t, "plain", out.A)
}
