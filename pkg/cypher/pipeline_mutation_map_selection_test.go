package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Native values in a map are selected as native values in a list are. The text
// names the property of the member that it uses, and the commit cannot tell which
// member that was: a change of that property of the unused one can refuse the
// write (TestFormsRefusedWithoutNeed). An accepted one has the right value.
func TestMutationSourceMapSelectionIgnoresUnusedNativeOrigin(t *testing.T) {
	for _, tc := range []struct {
		name, projection, value, horizon, label, input string
		rows                                           int
	}{
		{name: "list", projection: "[head(nodes),last(nodes)]", value: "head(box).value"},
		{name: "map", projection: "{picked:head(nodes),unused:last(nodes)}", value: "box.picked.value"},
		{name: "map_alias", projection: "{picked:head(nodes),unused:last(nodes)}", value: "chosen.value", horizon: "WITH box.picked AS chosen"},
		{name: "map_general_factory", projection: "{picked:head(nodes),unused:last(nodes)}", value: "box.picked.value", label: "$('Out')"},
		{name: "list_general_factory", projection: "[head(nodes),last(nodes)]", value: "head(box).value", label: "$('Out')"},
		{name: "map_batched", projection: "{picked:head(nodes),unused:last(nodes)}", value: "box.picked.value", input: "UNWIND [0,1] AS batch MATCH(n) WITH batch,collect(n) AS nodes", rows: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, setup := newMergeRaceStore(t)
			_, err := setup.Execute(ctx, "CREATE({id:'one',value:7}),({id:'two',value:11})", nil)
			require.NoError(t, err)
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "map-selection")
			pinned, err := writer.Execute(ctx, "MATCH(n) WITH collect(n) AS nodes RETURN head(nodes).value,last(nodes).id", nil)
			require.NoError(t, err)
			require.Len(t, pinned.Rows, 1)
			require.Len(t, pinned.Rows[0], 2)
			chosenValue, unusedID := pinned.Rows[0][0], pinned.Rows[0][1]
			_, err = setup.Execute(ctx, "MATCH(n {id:$id}) SET n.value=99", map[string]interface{}{"id": unusedID})
			require.NoError(t, err)
			input, label := tc.input, tc.label
			if input == "" {
				input = "MATCH(n) WITH collect(n) AS nodes"
			}
			if label == "" {
				label = "Out"
			}
			query := fmt.Sprintf("%s WITH %s AS box %s CREATE(:%s{copy:%s})", input, tc.projection, tc.horizon, label, tc.value)
			expected := [][]interface{}{{chosenValue}}
			if tc.rows == 2 {
				expected = append(expected, []interface{}{chosenValue})
			}
			_, err = writer.Execute(ctx, query, nil)
			require.NoError(t, err)
			if _, err = writer.Execute(ctx, "COMMIT", nil); err != nil {
				require.ErrorIs(t, err, storage.ErrConflict)
				expected = [][]interface{}{}
			}
			got, err := setup.Execute(ctx, "MATCH(out:Out) RETURN out.copy", nil)
			require.NoError(t, err)
			requireMutationFormRows(t, expected, got.Rows, "accepted with the value of the member it used, or refused with nothing")
			peer, err := setup.Execute(ctx, "MATCH(n {id:$id}) RETURN n.value", map[string]interface{}{"id": unusedID})
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(99)}}, peer.Rows)
		})
	}
}

// Narrowing unused native origins must retain consumed body reads and required
// scalar/control inputs that were already computed while constructing the map.
func TestMutationSourceMapSelectionRetainsRequiredReads(t *testing.T) {
	for _, tc := range []struct {
		name, projection, value       string
		changeFirst, retryUsesChanged bool
	}{
		{"selected_native_body", "{picked:head(nodes),unused:last(nodes)}", "box.picked.value", true, true},
		{"retained_scalar_member", "{picked:head(nodes),required:last(nodes).value}", "box.picked.value", false, false},
		{"retained_scalar_map", "{picked:head(nodes).value}", "box.picked", true, true},
		{"map_control", "CASE WHEN last(nodes).value<>99 THEN {picked:head(nodes)} ELSE {picked:last(nodes)} END", "box.picked.value", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, setup := newMergeRaceStore(t)
			_, err := setup.Execute(ctx, "CREATE({id:'one',value:7}),({id:'two',value:11})", nil)
			require.NoError(t, err)
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "map-required")
			pinned, err := writer.Execute(ctx, "MATCH(n) WITH collect(n) AS nodes RETURN head(nodes).value,head(nodes).id,last(nodes).id", nil)
			require.NoError(t, err)
			require.Len(t, pinned.Rows, 1)
			require.Len(t, pinned.Rows[0], 3)
			chosenValue, changedID := pinned.Rows[0][0], pinned.Rows[0][2]
			if tc.changeFirst {
				changedID = pinned.Rows[0][1]
			}
			_, err = setup.Execute(ctx, "MATCH(n {id:$id}) SET n.value=99", map[string]interface{}{"id": changedID})
			require.NoError(t, err)
			query := fmt.Sprintf("MATCH(n) WITH collect(n) AS nodes WITH %s AS box CREATE(:Out{copy:%s})", tc.projection, tc.value)
			_, err = writer.Execute(ctx, query, nil)
			if err == nil {
				_, err = writer.Execute(ctx, "COMMIT", nil)
			}
			require.ErrorIs(t, err, storage.ErrConflict, "a consumed or required old value must stay guarded")
			_, _ = writer.Execute(ctx, "ROLLBACK", nil)
			unchanged, err := setup.Execute(ctx, "MATCH(out:Out) RETURN count(out)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(0)}}, unchanged.Rows)
			peer, err := setup.Execute(ctx, "MATCH(n {id:$id}) RETURN n.value", map[string]interface{}{"id": changedID})
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(99)}}, peer.Rows)
			retry := beginTransactionForStaleWriteTest(t, ctx, store, "map-retry")
			_, err = retry.Execute(ctx, query, nil)
			require.NoError(t, err)
			_, err = retry.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			result, err := setup.Execute(ctx, "MATCH(out:Out) RETURN out.copy", nil)
			require.NoError(t, err)
			if tc.retryUsesChanged {
				chosenValue = int64(99)
			}
			require.Equal(t, [][]interface{}{{chosenValue}}, result.Rows)
		})
	}
}
