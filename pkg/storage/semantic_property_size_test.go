package storage

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func TestSemanticPropertySize(t *testing.T) {
	for _, tt := range []struct {
		name             string
		value            any
		payload, framing int
	}{
		{"string", "abc", 3, 0}, {"bytes", []byte{1, 2, 3}, 3, 0},
		{"wide integers", []int64{3, 4}, 0, 18}, {"doubles", []float64{2}, 0, 9},
		{"integers", []int32{2}, 0, 5}, {"floats", []float32{1, 2}, 0, 10},
		{"booleans", []bool{true, false}, 0, 2}, {"strings", []string{"abc", "def"}, 6, 2},
		{"heterogeneous", []any{int64(4), []byte{4}}, 0, 2},
		{"nested", map[string]any{"inner": []byte{1, 2}}, 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var sz semanticPropertySize
			sz.add(map[string]any{"k": tt.value})
			if sz.payload != tt.payload || sz.framing != tt.framing+1 {
				t.Fatalf("size = %+v", sz)
			}
		})
	}
	sz := semanticPropertySize{payload: maxSemanticReservation - 2, framing: maxSemanticReservation - 1}
	sz.add(map[string]any{"wide": []int64{4}})
	sz.add(map[string]any{"bytes": []byte{1, 2, 3}})
	if sz.payload != maxSemanticReservation || sz.framing != maxSemanticReservation {
		t.Fatalf("unbounded estimate: %+v", sz)
	}
}
func TestSemanticReservationLargeBodyRoundTrip(t *testing.T) {
	blob := bytes.Repeat([]byte("abcd"), defaultSnapshotRecordSize/4)
	list := []int64{123, 456}
	node := &Node{ID: "test:n", Properties: map[string]any{"blob": blob, "list": list}}
	req := EntityTransactionRequest{Namespace: "test", LogicalID: "large", Mode: CommitModeExplicit, Operations: []Operation{{Type: OpCreateNode, Node: node}}}
	var enc valueEncoder
	enc.buffer.Grow(4096)
	data, err := enc.entityTransaction(req)
	if err != nil {
		t.Fatal(err)
	}
	_, ops, err := DecodeEntityTransaction(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 1 || ops[0].Node == nil {
		t.Fatal("missing decoded node")
	}
	saved := ops[0].Node.Properties
	got, ok := saved["blob"].([]byte)
	if !ok || !bytes.Equal(got, blob) {
		t.Fatal("blob changed")
	}
	ns, ok := saved["list"].([]int64)
	if !ok || len(ns) != 2 || ns[0] != 123 || ns[1] != 456 {
		t.Fatalf("list changed: %v", saved["list"])
	}
}

func TestWarmSemanticSizingSample(t *testing.T) {
	if mayNeedLargeSemanticBuffer(nil) {
		t.Fatal("empty transaction selected for sizing")
	}
	big := bytes.Repeat([]byte("q"), 1<<20)
	ops := make([]Operation, 32)
	for i := range ops {
		ops[i] = Operation{Type: OpUpdateEdge, Edge: &Edge{ID: "db:e", StartNode: "db:a", EndNode: "db:b", Type: "LINK", Properties: map[string]any{"count": int64(i)}}}
	}
	if mayNeedLargeSemanticBuffer(ops) {
		t.Fatal("small edge batch selected for large sizing")
	}
	for i := range ops {
		ops[i].Edge.Properties["large"] = big
	}
	if !mayNeedLargeSemanticBuffer(ops) {
		t.Fatal("large edge batch missed")
	}
	for i := range ops {
		delete(ops[i].Edge.Properties, "large")
	}
	ops[1].Edge.Properties["large"] = big
	if mayNeedLargeSemanticBuffer(ops) {
		t.Fatal("expected an unsampled outlier")
	}
	var e valueEncoder
	e.buffer.Grow(4096)
	req := EntityTransactionRequest{Namespace: "db", LogicalID: "outlier", Mode: CommitModeExplicit, Operations: ops}
	data, err := e.entityTransaction(req)
	if err != nil {
		t.Fatal(err)
	}
	_, decoded, err := DecodeEntityTransaction(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != len(ops) {
		t.Fatalf("decoded %d operations", len(decoded))
	}
	for i, op := range decoded {
		if op.Edge == nil || op.Edge.Properties["count"] != int64(i) {
			t.Fatalf("edge %d changed", i)
		}
		v, ok := op.Edge.Properties["large"].([]byte)
		if i == 1 {
			if !ok || !bytes.Equal(v, big) {
				t.Fatal("outlier changed")
			}
		} else if ok {
			t.Fatalf("unexpected blob on edge %d", i)
		}
	}
}

func TestSemanticReservationBoundaries(t *testing.T) {
	const ordinary = ordinarySemanticReservation
	const maximum = maxSemanticReservation
	for _, tc := range []struct {
		name                   string
		payload, framing, want int
	}{
		{"small hint", 32 << 20, 0, 36 << 20},
		{"slack alone crosses ordinary ceiling", 60 << 20, 0, ordinary},
		{"exact ordinary ceiling", ordinary - 1, 1, ordinary},
		{"framing crosses ordinary ceiling", ordinary - 1, 2, ordinary + 1 + ordinary/8},
		{"wide document", 80 << 20, 0, 90 << 20},
		{"upper ceiling", maximum - 1, maximum, maximum},
	} {
		t.Run(tc.name, func(t *testing.T) {
			size := semanticPropertySize{payload: tc.payload, framing: tc.framing}
			if got := size.reservation(); got != tc.want {
				t.Fatalf("reservation = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestSemanticListReservationRoundTrip(t *testing.T) {
	for _, tt := range []struct {
		name  string
		value any
	}{
		{"strings", []string{strings.Repeat("a", 400000), strings.Repeat("b", 400000), strings.Repeat("c", 400000)}},
		{"integers", make([]int64, 140000)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			props := map[string]any{"values": tt.value}
			req := EntityTransactionRequest{Namespace: "db", LogicalID: "list", Mode: CommitModeExplicit,
				Operations: []Operation{{Type: OpUpdateEdge, Edge: &Edge{ID: "db:e", StartNode: "db:a", EndNode: "db:b", Type: "LINK", Properties: props}}}}
			var reference valueEncoder
			reference.buffer.Grow(4 << 20)
			want, err := reference.entityTransaction(req)
			if err != nil {
				t.Fatal(err)
			}
			for _, warm := range []int{0, 4096} {
				var enc valueEncoder
				enc.buffer.Grow(warm)
				wire, err := enc.entityTransaction(req)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(wire, want) {
					t.Fatal("sizing changed encoded transaction")
				}
				_, ops, err := DecodeEntityTransaction(wire)
				if err != nil {
					t.Fatal(err)
				}
				if len(ops) != 1 || ops[0].Edge == nil || !reflect.DeepEqual(ops[0].Edge.Properties, props) {
					t.Fatal("list changed on replay")
				}
				if got := enc.buffer.Cap(); got > len(wire)+len(wire)/4 {
					t.Errorf("initial capacity %d, reserved %d bytes for %d bytes of wire data", warm, got, len(wire))
				}
			}
		})
	}
}
