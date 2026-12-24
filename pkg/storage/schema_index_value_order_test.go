package storage

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// indexOrderTestTemporal is a temporal property value of the kind it names.
type indexOrderTestTemporal struct {
	kind string
	at   time.Time
}

func (v indexOrderTestTemporal) PropertyValueKind() string { return v.kind }
func (v indexOrderTestTemporal) TemporalTime() time.Time   { return v.at }
func (v indexOrderTestTemporal) String() string            { return v.at.Format(time.RFC3339Nano) }

type indexOrderTestTyped struct{ kind, text string }

func (v indexOrderTestTyped) PropertyValueKind() string { return v.kind }
func (v indexOrderTestTyped) String() string            { return v.text }

// TestIndexValuesHaveATotalOrder: the order of index values has no
// contradiction, whatever values an index holds together. Texts that look like
// numbers made it one: 10 < "15a" < 2, although 2 < 10.
func TestIndexValuesHaveATotalOrder(t *testing.T) {
	random := rand.New(rand.NewSource(1077))
	texts := []string{"", "2", "10", "9", "15a", "007", "7", "1e3", "inf", "nan", "0x10", "1.5", "1.50", "abc", "true", "2026-12-23"}
	kinds := []string{"zoned-date-time", "local-date-time", "date", "time", "local-time", "a kind of its own"}
	value := func() interface{} {
		n := int64(random.Intn(30))
		switch random.Intn(10) {
		case 0:
			return texts[random.Intn(len(texts))]
		case 1:
			return fmt.Sprint(n)
		case 2:
			return n
		case 3:
			return float64(n) / 2
		case 4:
			return int64(1)<<53 + n
		case 5:
			return uint64(math.MaxInt64) + uint64(n)
		case 6:
			return []interface{}{math.NaN(), math.Inf(1), math.Inf(-1), math.Copysign(0, -1)}[random.Intn(4)]
		case 7:
			return n%2 == 0
		case 8:
			return []interface{}{indexOrderTestTyped{"uuid", fmt.Sprintf("%08x", n)}, indexOrderTestTyped{"", fmt.Sprint(n)}}[random.Intn(2)]
		}
		zone := time.FixedZone("", random.Intn(5)*3600-7200)
		return indexOrderTestTemporal{kinds[random.Intn(len(kinds))], time.Date(1968+random.Intn(4), 1, 1+random.Intn(2), random.Intn(3)*11, 0, 0, random.Intn(2), zone)}
	}
	var keys []interface{}
	for range 160 {
		key, filed, err := indexNonNilMembershipKey(t.Context(), value())
		require.NoError(t, err)
		require.True(t, filed)
		require.False(t, unorderedIndexMembership(key), "%v", key)
		keys = append(keys, key)
	}
	for _, a := range keys {
		require.Zero(t, compareSchemaIndexValues(a, a))
		for _, b := range keys {
			ab := compareSchemaIndexValues(a, b)
			require.Equal(t, -ab, compareSchemaIndexValues(b, a), "%v and %v", a, b)
			for _, c := range keys {
				bc := compareSchemaIndexValues(b, c)
				if ab <= 0 && bc <= 0 && compareSchemaIndexValues(a, c) != min(ab, bc) {
					t.Fatalf("%v <= %v <= %v, but the first compares %d with the last", a, b, c, compareSchemaIndexValues(a, c))
				}
			}
		}
	}
	for _, unordered := range []interface{}{[]interface{}{int64(1)}, map[string]interface{}{"a": int64(1)}, []byte{1}, indexOrderTestTyped{"point", "p"}, indexOrderTestTyped{"duration", "P1D"}} {
		key, _, err := indexNonNilMembershipKey(t.Context(), unordered)
		require.NoError(t, err)
		require.True(t, unorderedIndexMembership(key), "%v", unordered)
	}
}

// TestNaNStaysInOrderedReads: NaN equals nothing, but a node that holds it is
// still one of the index's nodes, after every other number and once.
func TestNaNStaysInOrderedReads(t *testing.T) {
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	idx, _ := sm.GetCompositeIndex("item_rank")
	nan := map[string]interface{}{"rank": math.NaN()}
	require.NoError(t, idx.ReplaceNode(t.Context(), "nan", nil, nan))
	require.NoError(t, idx.ReplaceNode(t.Context(), "nan", nan, nan))
	require.NoError(t, idx.ReplaceNode(t.Context(), "inf", nil, map[string]interface{}{"rank": math.Inf(1)}))
	require.Equal(t, []NodeID{"inf", "nan"}, checkedIndexRead[[]NodeID](t)(sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", false)))
	require.Empty(t, checkedIndexRead[[]NodeID](t)(sm.PropertyIndexLookup(t.Context(), "Item", "rank", math.NaN())))
	for _, inclusive := range []bool{false, true} {
		// Nothing is smaller than NaN, or equal to it.
		ids, ok := checkedIndexRange[[]NodeID](t)(sm.PropertyIndexRange(t.Context(), "Item", "rank", PropertyIndexBounds{Lower: int64(0), HasLower: true, Upper: math.NaN(), HasUpper: true, UpperInclusive: inclusive}))
		require.True(t, ok)
		require.Empty(t, ids)
	}
	require.Equal(t, 1, idx.Stats()["valueEntries"], "NaN is no value an equality can find")
	stats := sm.GetIndexStats()
	require.Len(t, stats, 1)
	require.Equal(t, int64(1), stats[0].TotalEntries)
	require.Equal(t, int64(1), stats[0].UniqueValues)
	require.NoError(t, idx.ReplaceNode(t.Context(), "nan", nan, map[string]interface{}{"rank": int64(1)}))
	require.Equal(t, []NodeID{"nan", "inf"}, checkedIndexRead[[]NodeID](t)(sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", false)))
}
