package storage

import (
	"errors"
	"reflect"
	"testing"
	"unsafe"
)

func TestMutationReadNamesUnionReserved(t *testing.T) {
	empty := &MutationReadNames{}
	x := &MutationReadNames{Properties: []string{"x"}}
	xy := &MutationReadNames{Properties: []string{"x", "y"}}
	all := &MutationReadNames{AllLabels: true}
	for _, tc := range []struct {
		name              string
		left, right, want *MutationReadNames
		borrowed          bool
	}{
		{"same", x, x, x, true}, {"whole_left", nil, x, nil, true}, {"whole_right", x, nil, nil, true},
		{"empty_left", empty, x, x, true}, {"empty_right", x, empty, x, true}, {"covered", xy, x, xy, true},
		{"reverse_coverage", x, xy, xy, false}, {"all_labels_covers", all, &MutationReadNames{AllLabels: true}, all, true},
		{"all_labels_added", x, all, &MutationReadNames{Properties: []string{"x"}, AllLabels: true}, false},
		{"duplicates_and_labels", &MutationReadNames{Properties: []string{"a", "a"}, Labels: []string{"A", "A"}}, &MutationReadNames{Properties: []string{"b", "b"}, Labels: []string{"B", "B"}}, &MutationReadNames{Properties: []string{"a", "b"}, Labels: []string{"A", "B"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			var reserved int64
			result, bytes, err := tc.left.UnionReserved(tc.right, func(n int64) error { calls++; reserved = n; return nil })
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(result, tc.want) {
				t.Fatalf("got %#v want %#v", result, tc.want)
			}
			if !reflect.DeepEqual(result, tc.left.Union(tc.right)) {
				t.Fatal("ordinary union semantics differ")
			}
			if tc.borrowed {
				if bytes != 0 || calls != 0 || result != tc.want {
					t.Fatalf("borrowed result charged/copied: %d %d", bytes, calls)
				}
			} else {
				expected := int64(unsafe.Sizeof(MutationReadNames{})) + int64(cap(result.Properties)+cap(result.Labels))*int64(unsafe.Sizeof(""))
				if calls != 1 || bytes != expected || reserved != expected {
					t.Fatalf("allocation charge calls=%d bytes=%d reserved=%d expected=%d", calls, bytes, reserved, expected)
				}
				if cap(result.Properties) != len(tc.left.Properties)+len(tc.right.Properties) || cap(result.Labels) != len(tc.left.Labels)+len(tc.right.Labels) {
					t.Fatal("reserved buffers must have exact capacities")
				}
				without, untracked, err := tc.left.UnionReserved(tc.right, nil)
				if err != nil || !reflect.DeepEqual(result, without) || untracked != bytes || cap(without.Properties) != cap(result.Properties) || cap(without.Labels) != cap(result.Labels) {
					t.Fatal("nil reservation must still use exact allocation mode")
				}
			}
		})
	}
}

func TestMutationReadNamesUnionReservedRefusal(t *testing.T) {
	left := &MutationReadNames{Properties: []string{"x"}, Labels: []string{"A"}}
	right := &MutationReadNames{Properties: []string{"y"}, Labels: []string{"B"}}
	denied := errors.New("budget denied")
	calls := 0
	got, bytes, err := left.UnionReserved(right, func(n int64) error {
		calls++
		if n != int64(unsafe.Sizeof(MutationReadNames{}))+4*int64(unsafe.Sizeof("")) {
			t.Fatalf("unexpected requested payload %d", n)
		}
		return denied
	})
	if got != nil || bytes != 0 || err != denied || calls != 1 {
		t.Fatalf("refusal got=%v bytes=%d err=%v calls=%d", got, bytes, err, calls)
	}
	if !reflect.DeepEqual(left.Properties, []string{"x"}) || !reflect.DeepEqual(right.Properties, []string{"y"}) {
		t.Fatal("refusal mutated inputs")
	}
}
