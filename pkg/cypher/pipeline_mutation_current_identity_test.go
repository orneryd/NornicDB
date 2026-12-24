package cypher

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationSourceCurrentIdentityRetentionKeepsProtectionBoundary(t *testing.T) {
	require.Equal(t, reflect.TypeOf(struct {
		isEdge         bool
		id             string
		variable       string
		latest         bool
		required       bool
		frozenSnapshot bool
	}{}).Size(), reflect.TypeOf(pipelineEntitySource{}).Size(), "authority metadata reuses existing tuple padding")
	identity := pipelineEntitySource{id: "n", latest: true, currentReadOnly: true}
	for _, value := range []interface{}{&storage.Node{ID: "n"}, []*storage.Node{{ID: "n"}}, map[string]interface{}{"n": &storage.Node{ID: "n"}}} {
		got := pipelineRetainedValueSources(value, []pipelineEntitySource{identity})
		require.True(t, got[0].latest, "native origins remain selectable")
		require.False(t, got[0].frozenSnapshot)
	}
	for _, value := range []interface{}{int64(2), []string{"a", "b"}} {
		input := []pipelineEntitySource{identity}
		got := pipelineRetainedValueSources(value, input)
		require.False(t, got[0].latest)
		require.True(t, got[0].frozenSnapshot)
		require.True(t, input[0].latest, "retention must not mutate the selectable source")
	}
	control := identity
	control.required = true
	got := pipelineRetainedValueSources(&storage.Node{ID: "n"}, []pipelineEntitySource{control})
	require.False(t, got[0].latest)
	require.True(t, got[0].frozenSnapshot, "a selected native entity must retain its required control")
	own := pipelineRetainedValueSources(int64(2), []pipelineEntitySource{{id: "n", latest: true, required: true}})
	require.True(t, own[0].latest, "actual own-write protection remains current")
	require.False(t, own[0].frozenSnapshot)
	for _, currentOnly := range []bool{false, true} {
		inherited := pipelineEntitySource{id: "n", variable: "n", latest: true, currentReadOnly: currentOnly}
		row := pipelineRow{"n": &storage.Node{ID: "n"}}
		sources := &pipelineRowSources{bindings: map[string][]pipelineEntitySource{"n": {inherited}}}
		require.Equal(t, []pipelineEntitySource{inherited}, pipelineBindingEntitySources("n", row, sources, nil),
			"native alias inheritance preserves the producer's own-write versus current-only authority")
	}
	for _, certify := range []func([]pipelineEntitySource, pipelineEntitySource) []pipelineEntitySource{
		pipelineMarkEntitySourceLatest, pipelineMarkGateSourceLatest,
	} {
		refreshed := certify([]pipelineEntitySource{identity}, pipelineEntitySource{id: "n", latest: true})
		require.True(t, refreshed[0].latest)
		require.False(t, refreshed[0].currentReadOnly, "canonical live-image refresh provides own-write protection")
		frozen := pipelineRetainedValueSources(int64(2), []pipelineEntitySource{identity})
		certified := certify(frozen, pipelineEntitySource{id: "n", latest: true})
		require.False(t, certified[0].latest, "certification cannot upgrade an already detached scalar")
		require.True(t, certified[0].frozenSnapshot)
	}
}

func TestMutationSourceCurrentIdentityAuthoritySurvivesSourceMerge(t *testing.T) {
	for _, size := range []int{1, 9} {
		for _, identityFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/%t", size, identityFirst), func(t *testing.T) {
				identity := pipelineEntitySource{id: "n", latest: true, currentReadOnly: true}
				own := pipelineEntitySource{id: "n", latest: true, required: true}
				first, last := own, identity
				if identityFirst {
					first, last = identity, own
				}
				var set pipelineEntitySourceSet
				set.add(first)
				for index := 1; index < size; index++ {
					set.add(pipelineEntitySource{id: fmt.Sprint(index), latest: true})
				}
				set.add(last)
				require.True(t, set.list[0].currentReadOnly)
				require.True(t, set.list[0].required)
				require.False(t, set.list[0].latest, "independent identity authority cannot become own-write protection")
				var promoted pipelineEntitySourceSet
				promoted.mergeAsRequired([]pipelineEntitySource{identity})
				require.False(t, promoted.list[0].latest)
				require.True(t, promoted.list[0].required)
			})
		}
	}
}
